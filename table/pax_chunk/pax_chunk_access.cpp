/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <algorithm>
#include <array>
#include <utility>

#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb::pax_detail {

// Logical int64 value at local index idx (doubles arrive bitcast).
// region_end bounds the region for schemes that derive their payload extent
// from the region itself (DICT dictionary); nullptr disables the bound for
// legacy callers that cannot supply one (validated regions only).
// NOTE: these helpers duplicate the arms inside Int64RegionAt below
// (kPlain/kConst/kBitWeave/kEliasFano here, plus the kArith/kPla
// twins right above Int64AtFast). The canonical arms stay
// inline in the switch so every Int64RegionAt caller (binary-search
// fallbacks, bulk scans, RegionLowerBound) keeps the tuned
// single-function codegen; the row-reassembly path goes through
// Int64AtFast -> helpers instead. When changing an arm, change both.
// Canonical Int64RegionAt kPlain arm, split out for the row path.
int64_t Int64AtPlain(const char* r, uint32_t /*unused*/, uint32_t /*unused*/,
                     uint32_t idx, const char* region_end,
                     const uint32_t* /*unused*/) {
  // region_end may be null only for callers that validated the region
  // already; with a bound, reject a cell whose 8B payload extends past
  // it (a hand-built footer can claim a 4B varchar-floor region).
  if (region_end != nullptr &&
      r + (static_cast<size_t>(idx) * 8) + 8 > region_end) {
    return 0;
  }
  return static_cast<int64_t>(ReadBE64(r + (static_cast<size_t>(idx) * 8)));
}

// Canonical Int64RegionAt kConst arm, split out for the row path.
int64_t Int64AtConst(const char* r, uint32_t /*unused*/, uint32_t /*unused*/,
                     uint32_t /*unused*/, const char* region_end,
                     const uint32_t* /*unused*/) {
  if (region_end != nullptr && r + 8 > region_end) {
    return 0;
  }
  return static_cast<int64_t>(ReadBE64(r));
}

// Shared FOR-byte decoder for random access and row reassembly.
int64_t Int64AtForBp(const char* r, uint32_t param, uint32_t /*unused*/,
                     uint32_t idx, const char* region_end,
                     const uint32_t* /*unused*/) {
  // The offset assembly below shifts by b*8 for b < param: param past
  // 8 (the validator's [1,8] cap) is hostile-metadata-only territory
  // and shifts by >= 64 is UB. Fail closed (the generic decode treats
  // the cell as 0, matching other out-of-contract regions).
  if (param == 0 || param > 8) {
    return 0;
  }
  if (region_end != nullptr) {
    const auto remaining = region_end - r;
    if (remaining < 8 || idx >= static_cast<size_t>(remaining - 8) / param) {
      return 0;
    }
  }
  const uint64_t base = ReadBE64(r);
  const char* vp = r + 8 + (static_cast<size_t>(idx) * param);
  const uint64_t off = ReadForByteOffset(
      vp, param, region_end != nullptr && region_end - vp >= 8);
  // Two's-complement wrap: base + offset legitimately wraps for extreme
  // bases; signed + would be UB (UBSan traps on [INT64_MIN, x] data).
  return static_cast<int64_t>(base + off);
}

// Canonical Int64RegionAt kBitWeave arm, split out for the row path.
int64_t Int64AtBitWeave(const char* r, uint32_t /*unused*/, uint32_t /*unused*/,
                        uint32_t idx, const char* region_end,
                        const uint32_t* /*unused*/) {
  if (region_end != nullptr && r + 9 > region_end) {
    return 0;
  }
  const auto base_v = static_cast<int64_t>(ReadBE64(r));
  const int w = static_cast<int>(static_cast<uint8_t>(r[8]));
  // A hostile region can carry w == 0 (word >> 64 UB in the fast path) or
  // w > 64 (UnpackBitAt would walk idx*w + w bits deep past the region). The
  // footer gate caps prm at 64 for validated chunks; clamp the header byte
  // too so unvalidated decoders stay memory-safe and UB-free.
  if (w == 0 || w > 64) {
    return 0;
  }
  // Bound the packed-offset extent before UnpackBitAt: a hostile region
  // smaller than ceil((idx+1)*w/8) must not be read past.
  if (region_end != nullptr &&
      r + 9 +
              ((static_cast<size_t>(idx) * static_cast<size_t>(w) +
                static_cast<size_t>(w) + 7) /
               8) >
          region_end) {
    return 0;
  }
  const uint64_t bit_off =
      static_cast<uint64_t>(idx) * static_cast<uint64_t>(w);
  const char* vp = r + 9 + (bit_off >> 3);
  const auto sh = static_cast<uint32_t>(bit_off & 7);
  uint64_t off = 0;
  if (sh + static_cast<uint32_t>(w) <= 64 && region_end != nullptr &&
      vp + 8 <= region_end) {
    // One aligned-window load replaces the byte-assembly: same MSB-first
    // extraction UnpackBitAt performs, without the per-byte loop.
    const uint64_t word = ReadBE64(vp);
    off = (word >> (64 - sh - static_cast<uint32_t>(w))) &
          (w == 64 ? ~0ULL : ((1ULL << w) - 1));
  } else {
    off = UnpackBitAt(r + 9, bit_off, w);
  }
  return static_cast<int64_t>(static_cast<uint64_t>(base_v) + off);
}

// Canonical Int64RegionAt kEliasFano arm, split out for the row path.
int64_t Int64AtEliasFano(const char* r, uint32_t /*unused*/, uint32_t n,
                         uint32_t idx, const char* region_end,
                         const uint32_t* ef_dir) {
  if (region_end != nullptr && r + 17 > region_end) {
    return 0;
  }
  const auto base_v = static_cast<int64_t>(ReadBE64(r));
  const uint64_t maxd = ReadBE64(r + 8);
  const int l = static_cast<int>(static_cast<uint8_t>(r[16]));
  const uint64_t high_max = (l >= 64) ? 0 : (maxd >> l);
  // hlen = n + high_max must not wrap -- and neither may the byte-ceil
  // (hlen + 7) / 8: the former `high_max > UINT64_MAX - n` guard still
  // admitted the boundary high_max == UINT64_MAX - n (hlen == UINT64_MAX,
  // whose +7 wrapped the division to 0), aliasing lowbits onto hbmp and
  // sending SelectBit marching past the region. Reserve 7 bits of
  // headroom so the byte-ceil stays exact. Fail closed instead.
  if (high_max > UINT64_MAX - static_cast<uint64_t>(n) - 7) {
    return 0;
  }
  const size_t hlen = n + static_cast<size_t>(high_max);
  const char* hbmp = r + 17;
  const char* lowbits = hbmp + ((hlen + 7) / 8);
  // Region clamp: a hostile header must not walk SelectBit / the
  // low-bit reader past the region.
  if (region_end != nullptr &&
      lowbits + ((static_cast<size_t>(idx) * static_cast<size_t>(l) +
                  static_cast<size_t>(l) + 7) /
                 8) >
          region_end) {
    return 0;
  }
  const uint64_t low = UnpackBitAt(
      lowbits, static_cast<uint64_t>(idx) * static_cast<uint64_t>(l), l);
  // The select directory (when the chunk built one) skips the from-word-0
  // bitmap scan; both arms answer identically.
  const uint64_t pos = (ef_dir != nullptr)
                           ? SelectBitDir(hbmp, hlen, idx, ef_dir)
                           : SelectBit(hbmp, hlen, idx);
  const uint64_t h = pos - idx;
  // l == 64 never occurs from the encoder, but a hostile region can
  // carry it: `h << 64` is UB (and the bulk decoder below yields 0 for
  // the high part). Guard the scalar path identically.
  const uint64_t hpart = (l >= 64) ? 0 : (h << l);
  return static_cast<int64_t>(static_cast<uint64_t>(base_v) + (hpart | low));
}

// Piecewise-linear exact model (kPla) region: segment table + kArith's
// exception envelope. Shared by the scalar/bulk/predicate/SUM paths.

// Full structural parse for the BATCH paths: extent bounds, footer param
// agreement, and ends that strictly increase and tile [0, n]. The scalar
// Int64RegionAt arm re-checks the fields it trusts with O(1) clamps instead
// of paying this O(nseg) walk per probe.
bool ParsePlaRegion(const char* r, uint32_t n, uint32_t param,
                    const char* region_end, PlaRegion* out) {
  if (r == nullptr || region_end == nullptr || region_end < r ||
      static_cast<size_t>(region_end - r) < 9) {
    return false;
  }
  const uint32_t nseg = ReadBE16(r);
  if (nseg == 0 || nseg != param || nseg > n) {
    return false;
  }
  if (static_cast<size_t>(region_end - r) <
      9U + (static_cast<size_t>(nseg) * 20U)) {
    return false;
  }
  out->nseg = nseg;
  out->segs = r + 2;
  out->hdr = out->segs + (static_cast<size_t>(nseg) * 20);
  out->bmp = out->hdr + 7;
  const uint32_t nexc = ReadBE16(out->hdr + 5);
  if (nexc > n ||
      (nexc > 0 && !InnerSchemeOk(static_cast<uint8_t>(out->hdr[0])))) {
    return false;
  }
  if (static_cast<size_t>(region_end - out->bmp) <
      (static_cast<size_t>(n) + 7) / 8) {
    return false;
  }
  uint32_t prev = 0;
  for (uint32_t j = 0; j < nseg; ++j) {
    const uint32_t e = ReadBE32(out->segs + (static_cast<size_t>(j) * 20) + 16);
    if (e <= prev || e > n) {
      return false;
    }
    prev = e;
  }
  return prev == n;
}

// Segment line value at absolute row `idx`; caller has validated the region
// (ParsePlaRegion) and that start <= idx < end.
int64_t PlaSegmentValueAt(const PlaRegion& p, uint32_t j, uint32_t start,
                          uint32_t idx) {
  const uint64_t first = ReadBE64(p.segs + (static_cast<size_t>(j) * 20));
  const uint64_t d = ReadBE64(p.segs + (static_cast<size_t>(j) * 20) + 8);
  return static_cast<int64_t>(first + (static_cast<uint64_t>(idx - start) * d));
}

// Canonical Int64RegionAt kArith arm, split out for the row path (lockstep
// with the switch arm: exception rank + inner-region recursion included).
int64_t Int64AtArith(const char* r, uint32_t param, uint32_t n, uint32_t idx,
                     const char* region_end, const uint32_t* /*unused*/) {
  // [a i64][d i64][ischeme u8][iparam u32][nexc u16]
  // [bitmap ceil(n/8) B MSB-first][inner region of nexc exceptions].
  if (region_end != nullptr && r + 23 > region_end) {
    return 0;
  }
  const uint64_t a = ReadBE64(r);
  const uint64_t d = ReadBE64(r + 8);
  const auto ischeme = static_cast<uint8_t>(r[16]);
  const uint32_t iparam = ReadBE32(r + 17);
  const uint32_t nexc = ReadBE16(r + 21);
  const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
  if (region_end != nullptr && r + 23 + bmp_bytes > region_end) {
    return 0;
  }
  if (nexc != param || nexc > n || (nexc > 0 && !InnerSchemeOk(ischeme))) {
    return 0;
  }
  const auto bit = static_cast<uint8_t>(
      (static_cast<uint8_t>(r[23 + (idx >> 3)]) >> (7 - (idx & 7))) & 1);
  if (bit != 0) {
    return static_cast<int64_t>(a + (static_cast<uint64_t>(idx) * d));
  }
  if (nexc == 0) {
    return 0;  // clear bit in a pure ramp is inconsistent
  }
  const auto* bmp = reinterpret_cast<const uint8_t*>(r + 23);
  uint32_t set_before = 0;
  const size_t bfull = idx / 8;
  for (size_t w = 0; w < bfull; ++w) {
    set_before += static_cast<uint32_t>(__builtin_popcount(bmp[w]));
  }
  for (uint32_t b = 0; b < idx % 8; ++b) {
    set_before += static_cast<uint32_t>((bmp[bfull] >> (7 - b)) & 1);
  }
  const uint32_t eidx = idx - set_before;
  if (eidx >= nexc) {
    return 0;
  }
  const char* inner = r + 23 + bmp_bytes;
  return Int64RegionAt(inner, static_cast<Scheme>(ischeme), iparam, nexc, eidx,
                       region_end, nullptr);
}

// Canonical Int64RegionAt kPla arm, split out for the row path (lockstep
// with the switch arm: O(1) header bounds + segment binary search +
// bitmap/exception handling included).
int64_t Int64AtPla(const char* r, uint32_t param, uint32_t n, uint32_t idx,
                   const char* region_end, const uint32_t* /*unused*/) {
  // [nseg u16][nseg x (first 8B, d 8B, end 4B)][ischeme u8][iparam u32]
  // [nexc u16][bitmap ceil(n/8)][inner region of nexc exceptions].
  if (region_end != nullptr && r + 2 > region_end) {
    return 0;
  }
  const uint32_t nseg = ReadBE16(r);
  if (nseg == 0 || nseg != param) {
    return 0;
  }
  if (region_end != nullptr && static_cast<size_t>(region_end - r) <
                                   9U + (static_cast<size_t>(nseg) * 20U)) {
    return 0;
  }
  const char* segs = r + 2;
  const char* hdr = segs + (static_cast<size_t>(nseg) * 20);
  const auto ischeme = static_cast<uint8_t>(hdr[0]);
  const uint32_t iparam = ReadBE32(hdr + 1);
  const uint32_t nexc = ReadBE16(hdr + 5);
  if (nexc > n || (nexc != 0 && !InnerSchemeOk(ischeme))) {
    return 0;
  }
  // First segment whose exclusive end is past idx.
  uint32_t lo = 0;
  uint32_t hi = nseg;
  while (lo < hi) {
    const uint32_t mid = lo + ((hi - lo) / 2);
    if (ReadBE32(segs + (static_cast<size_t>(mid) * 20) + 16) <= idx) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  if (lo >= nseg) {
    return 0;
  }
  const uint32_t start =
      lo == 0 ? 0 : ReadBE32(segs + (static_cast<size_t>(lo - 1) * 20) + 16);
  if (idx < start) {
    return 0;  // hostile ends regression
  }
  const size_t bmp_off = 9U + (static_cast<size_t>(nseg) * 20U);
  if (region_end != nullptr &&
      r + bmp_off + ((static_cast<size_t>(n) + 7) / 8) > region_end) {
    return 0;
  }
  const auto bit = static_cast<uint8_t>(
      (static_cast<uint8_t>(r[bmp_off + (idx >> 3)]) >> (7 - (idx & 7))) & 1);
  if (bit != 0) {
    return PlaSegmentValueAt(
        {.nseg = nseg, .segs = segs, .hdr = hdr, .bmp = r + bmp_off}, lo, start,
        idx);
  }
  if (nexc == 0) {
    return 0;  // clear bit in a pure model is inconsistent
  }
  // Exception rank = clear bits before idx (kArith's popcount walk).
  const auto* bmp = reinterpret_cast<const uint8_t*>(r + bmp_off);
  uint32_t set_before = 0;
  const size_t bfull = idx / 8;
  for (size_t w = 0; w < bfull; ++w) {
    set_before += static_cast<uint32_t>(__builtin_popcount(bmp[w]));
  }
  for (uint32_t b = 0; b < idx % 8; ++b) {
    set_before += static_cast<uint32_t>((bmp[bfull] >> (7 - b)) & 1);
  }
  const uint32_t eidx = idx - set_before;
  if (eidx >= nexc) {
    return 0;  // bitmap over-counts exceptions
  }
  const char* inner = r + bmp_off + ((static_cast<size_t>(n) + 7) / 8);
  return Int64RegionAt(inner, static_cast<Scheme>(ischeme), iparam, nexc, eidx,
                       region_end, nullptr);
}

// ---- Modular affine model (kMod, scheme 58) shared helpers ------------------
//
// The region is an exact arithmetic progression in Z/mZ over its on-model
// rows. Everything below works on the parsed view; the hostile-input clamps
// mirror the kPla arm (O(1) header bounds in the scalar path, full parse in
// the batch paths).

// Full structural parse for the BATCH paths: extent bounds, footer param
// agreement, m range, and the exception envelope. The scalar Int64RegionAt
// arm re-checks the fields it trusts with O(1) clamps instead of paying this
// per probe.
bool ParseModRegion(const char* r, uint32_t n, uint32_t param,
                    const char* region_end, ModRegion* out) {
  if (r == nullptr || region_end == nullptr || region_end < r ||
      static_cast<size_t>(region_end - r) < 31) {
    return false;
  }
  out->a = ReadBE64(r);
  out->b = ReadBE64(r + 8);
  out->m = ReadBE64(r + 16);
  // The model arithmetic needs m in [2, 2^63]: residues are a mod-add apart
  // (a single conditional subtract per step) and the u128 products stay
  // under 2^74. m == 1 would make every residue 0 (kConst's niche) and
  // m >= 2^63 is rejected at encode time too.
  if (out->m < 2 || out->m > (UINT64_C(1) << 63) || out->a >= out->m ||
      out->b >= out->m || out->b == 0) {
    return false;
  }
  out->hdr = r + 24;
  out->bmp = out->hdr + 7;
  const uint32_t nexc = ReadBE16(out->hdr + 5);
  if (nexc != param || nexc > n ||
      (nexc > 0 && !InnerSchemeOk(static_cast<uint8_t>(out->hdr[0])))) {
    return false;
  }
  return static_cast<size_t>(region_end - out->bmp) >=
         (static_cast<size_t>(n) + 7) / 8;
}

// On-model value at absolute row `idx`; caller has validated the region and
// idx < n. One u128 mulmod -- b*idx < 2^63 * 2^10 = 2^73 fits comfortably.
int64_t ModValueAt(const ModRegion& p, uint32_t idx) {
  const platform::UInt128 t = static_cast<platform::UInt128>(p.b) *
                              static_cast<platform::UInt128>(idx) %
                              static_cast<platform::UInt128>(p.m);
  const uint64_t v = p.a + static_cast<uint64_t>(t);
  return static_cast<int64_t>(v >= p.m ? v - p.m : v);
}

// Sum_{0 <= i < n} floor((a + b*i) / m) over the non-negative integers, by
// the Euclidean descent (ACL's floor_sum shape: reduce the slope/intercept,
// then recurse on the crossing count with (slope, modulus) swapped). Every
// quantity stays under 2^82 for the region sizes this file calls it with
// (n <= 1024, a,b < m <= 2^63), so unsigned __int128 cannot overflow.
// (`a` is the intercept, `b` the slope.)
platform::UInt128 ModFloorSum(platform::UInt128 n, platform::UInt128 a,
                              platform::UInt128 b, platform::UInt128 m) {
  platform::UInt128 ans = 0;
  while (true) {
    if (b >= m) {
      ans += (n * (n - 1) / 2) * (b / m);
      b %= m;
    }
    if (a >= m) {
      ans += n * (a / m);
      a %= m;
    }
    // Now a < m and b < m: the largest numerator is b*(n-1) + a.
    const platform::UInt128 y_max = (b * n) + a;
    if (y_max < m) {
      break;
    }
    n = y_max / m;    // rows past the first crossing keep contributing
    a = y_max % m;    // the new intercept
    std::swap(b, m);  // the new slope is the old modulus
  }
  return ans;
}

// gcd over u64 (Euclid); m >= 2 so the result is >= 1.
uint64_t ModGcd(uint64_t x, uint64_t y) {
  while (y != 0) {
    const uint64_t t = x % y;
    x = y;
    y = t;
  }
  return x;
}

// Modular inverse of u mod q (q >= 1, gcd(u, q) == 1), extended Euclid over
// signed __int128 to dodge the u64 overflow in the coefficient products.
uint64_t ModInv(uint64_t u, uint64_t q) {
  if (q == 1) {
    return 0;
  }
  platform::Int128 t = 0;
  platform::Int128 newt = 1;
  auto r = static_cast<platform::Int128>(q);
  auto newr = static_cast<platform::Int128>(u % q);
  while (newr != 0) {
    const platform::Int128 quotient = r / newr;
    const platform::Int128 tmp = t - (quotient * newt);
    t = newt;
    newt = tmp;
    const platform::Int128 rm = r - (quotient * newr);
    r = newr;
    newr = rm;
  }
  const platform::Int128 res = t % static_cast<platform::Int128>(q);
  return static_cast<uint64_t>(res < 0 ? res + static_cast<platform::Int128>(q)
                                       : res);
}

// Canonical Int64RegionAt kMod arm, split out for the row path (lockstep
// with the switch arm: O(1) header bounds + one mulmod + bitmap/exception
// handling included).
int64_t Int64AtMod(const char* r, uint32_t param, uint32_t n, uint32_t idx,
                   const char* region_end, const uint32_t* /*unused*/) {
  // [a 8B][b 8B][m 8B][ischeme u8][iparam u32][nexc u16]
  // [bitmap ceil(n/8) B MSB-first][inner region of nexc exceptions].
  if (region_end != nullptr && r + 31 > region_end) {
    return 0;
  }
  ModRegion p;
  p.a = ReadBE64(r);
  p.b = ReadBE64(r + 8);
  p.m = ReadBE64(r + 16);
  if (p.m < 2 || p.m > (UINT64_C(1) << 63) || p.a >= p.m || p.b >= p.m ||
      p.b == 0) {
    return 0;
  }
  const auto ischeme = static_cast<uint8_t>(r[24]);
  const uint32_t iparam = ReadBE32(r + 25);
  const uint32_t nexc = ReadBE16(r + 29);
  const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
  if (region_end != nullptr && r + 31 + bmp_bytes > region_end) {
    return 0;
  }
  if (nexc != param || nexc > n || (nexc > 0 && !InnerSchemeOk(ischeme))) {
    return 0;
  }
  const auto bit = static_cast<uint8_t>(
      (static_cast<uint8_t>(r[31 + (idx >> 3)]) >> (7 - (idx & 7))) & 1);
  if (bit != 0) {
    return ModValueAt(p, idx);
  }
  if (nexc == 0) {
    return 0;  // clear bit in a pure model is inconsistent
  }
  const auto* bmp = reinterpret_cast<const uint8_t*>(r + 31);
  uint32_t set_before = 0;
  const size_t bfull = idx / 8;
  for (size_t w = 0; w < bfull; ++w) {
    set_before += static_cast<uint32_t>(__builtin_popcount(bmp[w]));
  }
  for (uint32_t b = 0; b < idx % 8; ++b) {
    set_before += static_cast<uint32_t>((bmp[bfull] >> (7 - b)) & 1);
  }
  const uint32_t eidx = idx - set_before;
  if (eidx >= nexc) {
    return 0;
  }
  const char* inner = r + 31 + bmp_bytes;
  return Int64RegionAt(inner, static_cast<Scheme>(ischeme), iparam, nexc, eidx,
                       region_end, nullptr);
}

// ---- Interleaved arithmetic lanes (kLane, scheme 62) shared helpers --------
//
// The region is K independent arithmetic progressions interleaved row-major:
// row i belongs to lane i % K at tick i / K. Same envelope discipline as
// kMod: O(1) header bounds in the scalar path, full parse in the batch
// paths, hostile-input clamps mirroring the kPla arm.

size_t LaneHeaderBytes(uint32_t nd) {
  return 8 + (static_cast<size_t>(nd) * 16);
}

// Full structural parse for the BATCH paths: extent bounds, footer param
// agreement, the nd range, and the exception envelope. The scalar
// Int64RegionAt arm re-checks the fields it trusts with O(1) clamps instead
// of paying this per probe.
bool ParseLaneRegion(const char* r, uint32_t n, uint32_t param,
                     const char* region_end, LaneRegion* out) {
  if (r == nullptr || region_end == nullptr || region_end < r ||
      static_cast<size_t>(region_end - r) < 40) {
    return false;
  }
  const uint32_t nd = static_cast<uint8_t>(r[0]);
  if (nd < 2 || nd > 16) {
    return false;
  }
  out->nd = nd;
  out->base = r + 1;
  const size_t hdr = LaneHeaderBytes(nd);
  // The header grows with nd (up to 264 bytes); the 40-byte floor above
  // only covers nd = 2. Bound it before reading the trailing fields.
  if (std::cmp_less(region_end - r, hdr)) {
    return false;
  }
  out->ischeme = static_cast<uint8_t>(r[hdr - 7]);
  out->iparam = ReadBE32(r + hdr - 6);
  out->nexc = ReadBE16(r + hdr - 2);
  if (out->nexc != param || out->nexc > n ||
      (out->nexc > 0 && !InnerSchemeOk(out->ischeme))) {
    return false;
  }
  out->bmp = r + hdr;
  return static_cast<size_t>(region_end - out->bmp) >=
         (static_cast<size_t>(n) + 7) / 8;
}

// On-model value: lane idx % nd at tick idx / nd, wrapped arithmetic (the
// u64 multiply-add is bit-exact for every int64 input, the kArith/kMod
// contract).
int64_t LaneValueAt(const LaneRegion& p, uint32_t idx) {
  const size_t off = static_cast<size_t>(idx % p.nd) * 16;
  const uint64_t v =
      ReadBE64(p.base + off) + (ReadBE64(p.base + off + 8) * (idx / p.nd));
  return static_cast<int64_t>(v);
}

// Canonical Int64RegionAt kLane arm, split out for the row path (lockstep
// with the switch arm: O(1) header bounds + one lane model eval on the
// on-model bit + kArith's popcount exception rank otherwise).
int64_t Int64AtLane(const char* r, uint32_t param, uint32_t n, uint32_t idx,
                    const char* region_end, const uint32_t* /*unused*/) {
  // [nd u8][nd x (base 8B][step 8B)][ischeme u8][iparam u32][nexc u16]
  // [bitmap ceil(n/8) B MSB-first][inner region of nexc exceptions].
  if (region_end != nullptr && r + 40 > region_end) {
    return 0;
  }
  LaneRegion p;
  p.nd = static_cast<uint8_t>(r[0]);
  if (p.nd < 2 || p.nd > 16) {
    return 0;
  }
  p.base = r + 1;
  const size_t hdr = LaneHeaderBytes(p.nd);
  const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
  // Bound the nd-sized header (and bitmap) BEFORE reading its trailing
  // ischeme/iparam/nexc fields: the 40-byte check above only covers nd = 2.
  if (region_end != nullptr &&
      static_cast<size_t>(region_end - r) < hdr + bmp_bytes) {
    return 0;
  }
  p.ischeme = static_cast<uint8_t>(r[hdr - 7]);
  p.iparam = ReadBE32(r + hdr - 6);
  p.nexc = ReadBE16(r + hdr - 2);
  if (p.nexc != param || p.nexc > n ||
      (p.nexc > 0 && !InnerSchemeOk(p.ischeme))) {
    return 0;
  }
  const auto bit = static_cast<uint8_t>(
      (static_cast<uint8_t>(r[hdr + (idx >> 3)]) >> (7 - (idx & 7))) & 1);
  if (bit != 0) {
    return LaneValueAt(p, idx);
  }
  if (p.nexc == 0) {
    return 0;  // clear bit in a pure model is inconsistent
  }
  const auto* bmp = reinterpret_cast<const uint8_t*>(r + hdr);
  uint32_t set_before = 0;
  const size_t bfull = idx / 8;
  for (size_t w = 0; w < bfull; ++w) {
    set_before += static_cast<uint32_t>(__builtin_popcount(bmp[w]));
  }
  for (uint32_t b = 0; b < idx % 8; ++b) {
    set_before += static_cast<uint32_t>((bmp[bfull] >> (7 - b)) & 1);
  }
  const uint32_t eidx = idx - set_before;
  if (eidx >= p.nexc) {
    return 0;
  }
  const char* inner = r + hdr + bmp_bytes;
  return Int64RegionAt(inner, static_cast<Scheme>(p.ischeme), p.iparam, p.nexc,
                       eidx, region_end, nullptr);
}

// Row-reassembly dispatch (ReadRowIntoImpl): a scan's per-column scheme is
// loop-invariant, so this compare chain predicts perfectly while the 40-way
// jump table inside Int64RegionAt mispredicts on every column alternation.
int64_t Int64AtFast(const char* r, Scheme s, uint32_t param, uint32_t n,
                    uint32_t idx, const char* region_end,
                    const uint32_t* ef_dir) {
  if (UNLIKELY(n == 0 || idx >= n)) {
    return 0;  // canonical entry guard
  }
  switch (s) {
    case Scheme::kEliasFano:
      return Int64AtEliasFano(r, param, n, idx, region_end, ef_dir);
    case Scheme::kBitWeave:
      return Int64AtBitWeave(r, param, n, idx, region_end, ef_dir);
    case Scheme::kPlain:
      return Int64AtPlain(r, param, n, idx, region_end, ef_dir);
    case Scheme::kForBp:
      return Int64AtForBp(r, param, n, idx, region_end, ef_dir);
    case Scheme::kConst:
      return Int64AtConst(r, param, n, idx, region_end, ef_dir);
    case Scheme::kArith:
      return Int64AtArith(r, param, n, idx, region_end, ef_dir);
    case Scheme::kPla:
      return Int64AtPla(r, param, n, idx, region_end, ef_dir);
    case Scheme::kMod:
      return Int64AtMod(r, param, n, idx, region_end, ef_dir);
    case Scheme::kLane:
      return Int64AtLane(r, param, n, idx, region_end, ef_dir);
    default:
      return Int64RegionAt(r, s, param, n, idx, region_end, ef_dir);
  }
}

int64_t Int64RegionAt(const char* r, Scheme s, uint32_t param, uint32_t n,
                      uint32_t idx, const char* region_end,
                      const uint32_t* ef_dir) {
  // Every scheme below indexes an n-row payload; an idx past the end is a
  // caller bug or hostile metadata. Fail closed instead of letting the
  // per-scheme extent checks be the only defense.
  if (n == 0 || idx >= n) {
    return 0;
  }
  switch (s) {
    case Scheme::kPlain:
      // region_end may be null only for callers that validated the region
      // already; with a bound, reject a cell whose 8B payload extends past
      // it (a hand-built footer can claim a 4B varchar-floor region).
      if (region_end != nullptr &&
          r + (static_cast<size_t>(idx) * 8) + 8 > region_end) {
        return 0;
      }
      return static_cast<int64_t>(ReadBE64(r + (static_cast<size_t>(idx) * 8)));
    case Scheme::kConst:
      if (region_end != nullptr && r + 8 > region_end) {
        return 0;
      }
      return static_cast<int64_t>(ReadBE64(r));
    case Scheme::kRle: {
      const uint32_t runs = param;
      // The run walk reads 12B per run; a hostile param (up to 2^32-1)
      // used to march gigabytes past the region even though region_end was
      // in hand (callers relied on a clamp that did not exist).
      if (region_end != nullptr &&
          r + 4 + (static_cast<size_t>(runs) * 12) > region_end) {
        return 0;
      }
      uint64_t acc = 0;
      const char* p = r + 4;
      for (uint32_t i = 0; i < runs; ++i) {
        const auto v = static_cast<int64_t>(ReadBE64(p));
        // u64 extent math: a hostile len (e.g. 0xFFFFFFFF after a short
        // run) wrapped the uint32 accumulator, regressed the walk and
        // returned 0 instead of the run's value (fixed the same way in
        // ReduceColumn / TryFastPredicateMask / GroupBySumColumn).
        const uint64_t len = ReadBE32(p + 8);
        if (static_cast<uint64_t>(idx) < acc + len) {
          return v;
        }
        acc += len;
        p += 12;
      }
      return 0;
    }
    case Scheme::kRleBp: {
      RleBpRegion p;
      if (!ParseRleBpRegion(r, n, param, region_end, &p)) {
        return 0;
      }
      uint64_t row = 0;
      for (uint32_t run = 0; run < p.runs; ++run) {
        const uint64_t length = RleBpLengthAt(p, run);
        if (idx < row + length) {
          return RleBpValueAt(p, run);
        }
        row += length;
      }
      return 0;
    }
    case Scheme::kRleIdx: {
      // Restart-indexed: the run holding `idx` is a binary search over the
      // table plus a <= 15-length walk, so a probe costs O(log runs) instead
      // of the O(runs) walk every other run scheme pays.
      RleIdxRegion p;
      if (!ParseRleIdxRegion(r, n, param, region_end, &p)) {
        return 0;
      }
      const uint32_t run = RleIdxRunAt(p, idx);
      if (run >= p.runs) {
        return 0;
      }
      return RleIdxValueAt(p, run);
    }
    case Scheme::kStreamVByte: {
      // Byte-addressable: the payload offset is one control-byte load plus at
      // most three width adds, so this is O(1) like kForBp / kEliasFano and
      // unlike the kSimple8b or run-family probes, which replay from the head.
      StreamVByteRegion p;
      if (!ParseStreamVByteRegion(r, n, param, region_end, &p)) {
        return 0;
      }
      return StreamVByteValueAt(p, idx);
    }
    case Scheme::kRleDelta: {
      RleDeltaRegion p;
      if (!ParseRleDeltaRegion(r, n, param, region_end, &p)) {
        return 0;
      }
      return RleDeltaValueAt(p, idx);
    }
    case Scheme::kForBp:
      return Int64AtForBp(r, param, n, idx, region_end, nullptr);
    case Scheme::kDict:
    case Scheme::kOpDict: {
      // kOpDict shares kDict's byte layout (its dictionary is merely sorted
      // and codes are ranks), so random access is the identical walk.
      // The header bytes and the packed-code extent must be inside the
      // region BEFORE UnpackBitAt: a hostile ncodes (up to 2^16-1) derived
      // cw up to 16 and read ~2KB of "codes" out of a 4-byte region. One
      // gate over the full layout ([count 2B][packed codes][dict n*8B]
      // sized from the caller's n) covers header, codes, and dictionary.
      if (region_end != nullptr && r + 2 > region_end) {
        return 0;
      }
      const uint16_t ncodes = ReadBE16(r);
      const int cw = BitsNeeded(ncodes > 0 ? ncodes - 1 : 0);
      // Layout: [count 2B][packed codes ceil(rows*cw/8) B][dict n x 8B].
      const size_t dict_base =
          2 + ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8);
      const char* dict = r + dict_base;
      // The validator's region_need floors the dict at 4B/entry, but an
      // int64 dict consumes 8B/entry: a region built exactly at the floor
      // (or a hand-built footer) would read code*8 bytes past the region
      // into the footer. Refuse instead of reading foreign bytes.
      if (region_end != nullptr &&
          dict + (static_cast<size_t>(ncodes) * sizeof(int64_t)) > region_end) {
        return 0;
      }
      const uint64_t code = UnpackBitAt(
          r + 2, static_cast<uint64_t>(idx) * static_cast<uint64_t>(cw), cw);
      // A cw-wide code can encode values past ncodes (cw rounds up): clamp.
      if (ncodes == 0 || code >= ncodes) {
        return 0;
      }
      return static_cast<int64_t>(
          ReadBE64(dict + (static_cast<size_t>(code) * sizeof(int64_t))));
    }
    case Scheme::kRleDict:
    case Scheme::kOpRle: {  // kRleDict layout; OpRle adds a sorted dict,
                            // which the decoder never notices.
      // [d u16][dict d x 8B][runs u32][{code cb B}{len u32}] x runs. The run
      // walk reads cb+4 bytes per run; a hostile param (up to 2^32-1) must
      // not march past the region (mirrors the kRle arm's gate).
      if (region_end != nullptr && r + 2 > region_end) {
        return 0;
      }
      const uint32_t d = ReadBE16(r);
      if (d == 0) {
        return 0;
      }
      const int cb = (BitsNeeded(d - 1) + 7) / 8;
      const char* runs_hdr = r + 2 + (static_cast<size_t>(d) * 8);
      if (region_end != nullptr && runs_hdr + 4 > region_end) {
        return 0;
      }
      const uint32_t runs = ReadBE32(runs_hdr);
      if (region_end != nullptr &&
          runs_hdr + 4 +
                  (static_cast<size_t>(runs) * (static_cast<size_t>(cb) + 4)) >
              region_end) {
        return 0;
      }
      const char* dict = r + 2;
      const char* q = runs_hdr + 4;
      uint64_t acc = 0;
      for (uint32_t i = 0; i < runs; ++i) {
        uint64_t code = 0;
        for (int b = 0; b < cb; ++b) {
          code =
              (code << 8) | static_cast<uint64_t>(static_cast<uint8_t>(q[b]));
        }
        const int64_t v =
            (code >= d) ? 0  // clamp bucket decodes as raw 0 (mirrors kDict)
                        : static_cast<int64_t>(
                              ReadBE64(dict + (static_cast<size_t>(code) * 8)));
        const uint64_t len = ReadBE32(q + cb);
        if (static_cast<uint64_t>(idx) < acc + len) {
          return v;
        }
        acc += len;
        q += static_cast<size_t>(cb) + 4;
      }
      return 0;
    }
    case Scheme::kDeltaFp: {
      const uint32_t cks =
          (n + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery;
      const uint32_t ci = idx / kDeltaCheckpointEvery;
      // Checkpoint table must be inside the region before any read.
      if (region_end != nullptr &&
          r + 8 + (static_cast<size_t>(cks) * 8) > region_end) {
        return 0;
      }
      uint64_t v = ReadBE64(r + 8 + (static_cast<size_t>(ci) * 8));
      const uint32_t start = ci * kDeltaCheckpointEvery;
      const char* packed = r + 8 + (static_cast<size_t>(cks) * 8);
      // The walk reads bits [0, idx*param) past `packed` (deltas 1..idx,
      // deltas[0] is the checkpoint value), so the exact byte ceil of
      // idx*param bounds it. The former (idx+1)*param ceil rejected
      // exact-fit regions whenever a byte boundary fell in the last delta
      // (always for prm=8): the final row of a full group silently decoded
      // as 0. Mirrors the kXorFor bound below.
      if (region_end != nullptr &&
          packed + ((static_cast<size_t>(idx) * param + 7) / 8) > region_end) {
        return 0;
      }
      for (uint32_t t = start + 1; t <= idx; ++t) {
        v += UnpackBitAt(packed, static_cast<uint64_t>(t - 1) * param,
                         static_cast<int>(param));
      }
      return static_cast<int64_t>(v);
    }
    case Scheme::kBitmap: {
      if (region_end != nullptr &&
          r + 16 + (static_cast<size_t>(idx) >> 3) + 1 > region_end) {
        return 0;
      }
      const auto tv = static_cast<int64_t>(ReadBE64(r));
      const uint64_t bit = UnpackBitAt(r + 16, idx, 1);
      return bit != 0 ? tv : static_cast<int64_t>(ReadBE64(r + 8));
    }
    case Scheme::kBitWeave: {
      if (region_end != nullptr && r + 9 > region_end) {
        return 0;
      }
      const auto base_v = static_cast<int64_t>(ReadBE64(r));
      const int w = static_cast<int>(static_cast<uint8_t>(r[8]));
      // A hostile region can carry w == 0 (word >> 64 UB in the fast path) or
      // w > 64 (UnpackBitAt would walk idx*w + w bits deep past the region).
      // The footer gate caps prm at 64 for validated chunks; clamp the header
      // byte too so unvalidated decoders stay memory-safe and UB-free.
      if (w == 0 || w > 64) {
        return 0;
      }
      // Bound the packed-offset extent before UnpackBitAt: a hostile region
      // smaller than ceil((idx+1)*w/8) must not be read past.
      if (region_end != nullptr &&
          r + 9 +
                  ((static_cast<size_t>(idx) * static_cast<size_t>(w) +
                    static_cast<size_t>(w) + 7) /
                   8) >
              region_end) {
        return 0;
      }
      const uint64_t bit_off =
          static_cast<uint64_t>(idx) * static_cast<uint64_t>(w);
      const char* vp = r + 9 + (bit_off >> 3);
      const auto sh = static_cast<uint32_t>(bit_off & 7);
      uint64_t off = 0;
      if (sh + static_cast<uint32_t>(w) <= 64 && region_end != nullptr &&
          vp + 8 <= region_end) {
        // One aligned-window load replaces the byte-assembly: same MSB-first
        // extraction UnpackBitAt performs, without the per-byte loop.
        const uint64_t word = ReadBE64(vp);
        off = (word >> (64 - sh - static_cast<uint32_t>(w))) &
              (w == 64 ? ~0ULL : ((1ULL << w) - 1));
      } else {
        off = UnpackBitAt(r + 9, bit_off, w);
      }
      return static_cast<int64_t>(static_cast<uint64_t>(base_v) + off);
    }
    case Scheme::kPfor: {
      if (region_end != nullptr && r + 11 > region_end) {
        return 0;
      }
      const auto base_v = static_cast<int64_t>(ReadBE64(r));
      const int w = static_cast<int>(static_cast<uint8_t>(r[8]));
      if (w < 0 || w > 64) {
        return 0;
      }
      const uint32_t nexc = ReadBE16(r + 9);
      const char* packed = r + 11;
      const size_t pack_bytes =
          (static_cast<size_t>(n) * static_cast<size_t>(w) + 7) / 8;
      const char* exc = packed + pack_bytes;
      // The header-derived extent must stay inside the region: a hostile
      // nexc (up to 65535) would otherwise walk 10*nexc bytes past it.
      if (region_end != nullptr &&
          exc + (static_cast<size_t>(nexc) * 10) > region_end) {
        return 0;
      }
      // Exception list is sorted by position: linear scan (nexc is tiny).
      for (uint32_t k = 0; k < nexc; ++k) {
        const uint32_t pos = ReadBE16(exc + (static_cast<size_t>(k) * 10));
        if (pos == idx) {
          return static_cast<int64_t>(
              ReadBE64(exc + (static_cast<size_t>(k) * 10) + 2));
        }
        if (pos > idx) {
          break;
        }
      }
      if (w >= 64) {
        return static_cast<int64_t>(
            static_cast<uint64_t>(base_v) +
            UnpackBitAt(packed, static_cast<uint64_t>(idx) * 64, 64));
      }
      const uint64_t off = UnpackBitAt(
          packed, static_cast<uint64_t>(idx) * static_cast<uint64_t>(w), w);
      return static_cast<int64_t>(static_cast<uint64_t>(base_v) + off);
    }
    case Scheme::kFastPfor: {
      // One metadata walk (<= 8 blocks per row group), one lane extraction,
      // and a popcount rank into the exception list when the row is one.
      FastPforRegion p;
      if (!ParseFastPforRegion(r, n, param, region_end, &p)) {
        return 0;
      }
      return FastPforValueAt(p, idx);
    }
    case Scheme::kDeltaFastPfor: {
      // One metadata walk (<= 8 blocks per row group) plus a <= 127 step
      // in-block replay of the first differences (exception deltas patched
      // from the list, others dmin + lane) -- the delta chain's price for
      // random access, priced at FastPFOR's probe tier.
      DeltaFastPforRegion p;
      if (!ParseDeltaFastPforRegion(r, n, param, region_end, &p)) {
        return 0;
      }
      return DeltaFastPforValueAt(p, idx);
    }
    case Scheme::kChimp128: {
      Chimp128Region parsed;
      if (!ParseChimp128Region(r, n, param, region_end, &parsed)) {
        return 0;
      }
      const uint32_t block_index = idx / kChimp128BlockRows;
      if (block_index >= parsed.block_count) {
        return 0;
      }
      std::array<uint64_t, kChimp128BlockRows> decoded{};
      if (!DecodeChimp128Block(parsed.blocks[block_index], decoded.data())) {
        return 0;
      }
      return static_cast<int64_t>(decoded[idx % kChimp128BlockRows]);
    }
    case Scheme::kAlpRdTans: {
      AlpRdTansRegion parsed;
      if (!ParseAlpRdTansRegion(r, n, param, region_end, &parsed)) {
        return 0;
      }
      const uint32_t block_index = idx / kAlpRdTansBlockRows;
      if (block_index >= parsed.block_count) {
        return 0;
      }
      std::array<uint64_t, kAlpRdTansBlockRows> decoded{};
      if (!AlpRdTansDecodeBlock(parsed, block_index, decoded) ||
          parsed.blocks[block_index].rows <= idx % kAlpRdTansBlockRows) {
        return 0;
      }
      return static_cast<int64_t>(decoded[idx % kAlpRdTansBlockRows]);
    }
    case Scheme::kPatas: {
      PatasRegion parsed;
      if (!ParsePatasRegion(r, n, param, region_end, &parsed)) {
        return 0;
      }
      const uint32_t block_index = idx / kPatasBlockRows;
      if (block_index >= parsed.block_count) {
        return 0;
      }
      std::array<uint64_t, kPatasBlockRows> decoded{};
      if (!DecodePatasBlock(parsed.blocks[block_index], decoded.data())) {
        return 0;
      }
      return static_cast<int64_t>(decoded[idx % kPatasBlockRows]);
    }
    case Scheme::kAlp: {
      // [exp u8][backend u8][nexc u16][exc (pos u16 + val 8B) x nexc]
      // [inner region]. The mantissa backend dispatches through the inner
      // scheme's ordinary Int64RegionAt arm; exception rows return their
      // stored full value.
      if (region_end != nullptr && r + 4 > region_end) {
        return 0;
      }
      const int exp = static_cast<uint8_t>(r[0]);
      if (exp > 18) {
        return 0;
      }
      const auto backend = static_cast<Scheme>(static_cast<uint8_t>(r[1]));
      if (backend != Scheme::kConst && backend != Scheme::kRle &&
          backend != Scheme::kDict && backend != Scheme::kBitWeave) {
        return 0;
      }
      const uint32_t nexc = ReadBE16(r + 2);
      if (nexc > n) {
        return 0;
      }
      const char* exc = r + 4;
      // Full exception extent before the walk (mirrors kPfor).
      if (region_end != nullptr &&
          exc + (static_cast<size_t>(nexc) * 10) > region_end) {
        return 0;
      }
      for (uint32_t k = 0; k < nexc; ++k) {
        const uint32_t pos = ReadBE16(exc + (static_cast<size_t>(k) * 10));
        if (pos == idx) {
          return static_cast<int64_t>(
              ReadBE64(exc + (static_cast<size_t>(k) * 10) + 2));
        }
        if (pos > idx) {
          break;
        }
      }
      const char* inner = exc + (static_cast<size_t>(nexc) * 10);
      // Inner param: RLE carries its run count in a u32 header; DICT and
      // BitWeave read their own headers (param unused); CONST has none.
      uint32_t inner_param = 0;
      if (backend == Scheme::kRle) {
        if (region_end != nullptr && inner + 4 > region_end) {
          return 0;
        }
        inner_param = ReadBE32(inner);
      }
      const int64_t m =
          Int64RegionAt(inner, backend, inner_param, n, idx, region_end);
      const double back = static_cast<double>(m) / AlpFactorOf(exp);
      uint64_t b = 0;
      std::memcpy(&b, &back, sizeof(b));
      return static_cast<int64_t>(b);
    }
    case Scheme::kEliasFano: {
      if (region_end != nullptr && r + 17 > region_end) {
        return 0;
      }
      const auto base_v = static_cast<int64_t>(ReadBE64(r));
      const uint64_t maxd = ReadBE64(r + 8);
      const int l = static_cast<int>(static_cast<uint8_t>(r[16]));
      const uint64_t high_max = (l >= 64) ? 0 : (maxd >> l);
      // hlen = n + high_max must not wrap -- and neither may the byte-ceil
      // (hlen + 7) / 8: the former `high_max > UINT64_MAX - n` guard still
      // admitted the boundary high_max == UINT64_MAX - n (hlen == UINT64_MAX,
      // whose +7 wrapped the division to 0), aliasing lowbits onto hbmp and
      // sending SelectBit marching past the region. Reserve 7 bits of
      // headroom so the byte-ceil stays exact. Fail closed instead.
      if (high_max > UINT64_MAX - static_cast<uint64_t>(n) - 7) {
        return 0;
      }
      const size_t hlen = n + static_cast<size_t>(high_max);
      const char* hbmp = r + 17;
      const char* lowbits = hbmp + ((hlen + 7) / 8);
      // Region clamp: a hostile header must not walk SelectBit / the
      // low-bit reader past the region.
      if (region_end != nullptr &&
          lowbits + ((static_cast<size_t>(idx) * static_cast<size_t>(l) +
                      static_cast<size_t>(l) + 7) /
                     8) >
              region_end) {
        return 0;
      }
      const uint64_t low = UnpackBitAt(
          lowbits, static_cast<uint64_t>(idx) * static_cast<uint64_t>(l), l);
      // The select directory (when the chunk built one) skips the from-word-0
      // bitmap scan; both arms answer identically.
      const uint64_t pos = (ef_dir != nullptr)
                               ? SelectBitDir(hbmp, hlen, idx, ef_dir)
                               : SelectBit(hbmp, hlen, idx);
      const uint64_t h = pos - idx;
      // l == 64 never occurs from the encoder, but a hostile region can
      // carry it: `h << 64` is UB (and the bulk decoder below yields 0 for
      // the high part). Guard the scalar path identically.
      const uint64_t hpart = (l >= 64) ? 0 : (h << l);
      return static_cast<int64_t>(static_cast<uint64_t>(base_v) +
                                  (hpart | low));
    }
    case Scheme::kFreq: {
      // [top i64][inner_scheme u8][inner_param u32][nexc u16]
      // [bitmap ceil(n/8) B MSB-first][inner region of nexc exceptions].
      // bit i set -> value is `top`; clear -> next exception in row order.
      if (region_end != nullptr && r + 15 > region_end) {
        return 0;
      }
      const auto top = static_cast<int64_t>(ReadBE64(r));
      const auto ischeme = static_cast<uint8_t>(r[8]);
      const uint32_t iparam = ReadBE32(r + 9);
      const uint32_t nexc = ReadBE16(r + 13);
      const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
      if (region_end != nullptr && r + 15 + bmp_bytes > region_end) {
        return 0;
      }
      const auto bit = static_cast<uint8_t>(
          (static_cast<uint8_t>(r[15 + (idx >> 3)]) >> (7 - (idx & 7))) & 1);
      if (bit != 0) {
        return top;
      }
      // Rank of this exception = number of clear bitmap bits before idx.
      uint32_t eidx = 0;
      for (uint32_t i = 0; i < idx; ++i) {
        if (((static_cast<uint8_t>(r[15 + (i >> 3)]) >> (7 - (i & 7))) & 1) ==
            0) {
          ++eidx;
        }
      }
      if (eidx >= nexc) {
        return 0;  // bitmap over-counts exceptions
      }
      const char* inner = r + 15 + bmp_bytes;
      if (!InnerSchemeOk(ischeme)) {
        return 0;
      }
      return Int64RegionAt(inner, static_cast<Scheme>(ischeme), iparam, nexc,
                           eidx, region_end);
    }
    case Scheme::kTopk: {
      // [d u16][nexc u16][hot 15 x 8B BE][freq 15 x u16 BE]
      // [ischeme u8][iparam u32][nibbles ceil(n/2) B][inner region].
      // Nibble at row i: < d -> hot[d] value; 15 -> next exception in row
      // order (rank = SWAR popcount of sentinel nibbles before i).
      constexpr size_t kTopkHeader =
          2 + 2 + (15 * 8) + (15 * 2) + 1 + 4;  // 159
      if (region_end != nullptr && r + kTopkHeader > region_end) {
        return 0;
      }
      const uint32_t d = ReadBE16(r);
      const uint32_t nexc = ReadBE16(r + 2);
      if (d == 0 || d > 15 || nexc != param) {
        return 0;
      }
      const auto ischeme = static_cast<uint8_t>(r[154]);
      const uint32_t iparam = ReadBE32(r + 155);
      const size_t nib_bytes = (static_cast<size_t>(n) + 1) / 2;
      if (region_end != nullptr && r + kTopkHeader + nib_bytes > region_end) {
        return 0;
      }
      const auto byte = static_cast<uint8_t>(r[kTopkHeader + (idx >> 1)]);
      const uint32_t code = (idx & 1) == 0 ? (byte >> 4) : (byte & 0x0F);
      if (code < d) {
        return static_cast<int64_t>(
            ReadBE64(r + 4 + (static_cast<size_t>(code) * 8)));
      }
      if (code != 15) {
        return 0;  // codes d..14 are never emitted
      }
      // Rank of this exception = number of sentinel nibbles before idx:
      // complete bytes popcounted word-wise, then the boundary byte's high
      // nibble when idx sits in a low nibble.
      uint32_t eidx = 0;
      {
        const size_t full = idx >> 1;  // complete nibble bytes before idx
        size_t b = 0;
        for (; b + 8 <= full; b += 8) {
          uint64_t w = 0;
          std::memcpy(&w, r + kTopkHeader + b, 8);
          eidx += TopKSentinelCount(w);
        }
        for (; b < full; ++b) {
          eidx += TopKSentinelCount(static_cast<uint8_t>(r[kTopkHeader + b]));
        }
        if ((idx & 1) != 0) {
          eidx += TopKSentinelCount(
              static_cast<uint8_t>(r[kTopkHeader + full] & 0xF0));
        }
      }
      if (eidx >= nexc) {
        return 0;  // sentinel over-counts exceptions
      }
      const char* inner = r + kTopkHeader + nib_bytes;
      if (nexc > 0 && !InnerSchemeOk(ischeme)) {
        return 0;
      }
      return Int64RegionAt(inner, static_cast<Scheme>(ischeme), iparam, nexc,
                           eidx, region_end);
    }
    case Scheme::kDictX: {
      // [d u16][code_scheme u8][code_param u32][clen u32]
      // [codes region: n entries][pool_scheme u8][dict d x 8B]
      if (region_end != nullptr && r + 11 > region_end) {
        return 0;
      }
      const uint16_t d = ReadBE16(r);
      const auto cs = static_cast<uint8_t>(r[2]);
      const uint32_t cparam = ReadBE32(r + 3);
      const uint64_t clen = ReadBE32(r + 7);
      const char* creg = r + 11;
      if (region_end != nullptr && std::cmp_greater(clen, region_end - creg)) {
        return 0;
      }
      const char* pool_hdr = creg + clen;
      if (region_end != nullptr && pool_hdr + 1 > region_end) {
        return 0;
      }
      const auto ps = static_cast<uint8_t>(pool_hdr[0]);
      if (ps != 0 || d == 0) {
        return 0;  // int64 pool is the flat entry list
      }
      const char* dict = pool_hdr + 1;
      if (region_end != nullptr &&
          dict + (static_cast<size_t>(d) * sizeof(int64_t)) > region_end) {
        return 0;
      }
      if (!InnerSchemeOk(cs)) {
        return 0;
      }
      const auto code = static_cast<uint64_t>(Int64RegionAt(
          creg, static_cast<Scheme>(cs), cparam, n, idx, pool_hdr));
      if (code >= d) {
        return 0;  // clamp bucket decodes as raw 0 (kDict rule)
      }
      return static_cast<int64_t>(
          ReadBE64(dict + (static_cast<size_t>(code) * sizeof(int64_t))));
    }
    case Scheme::kArith: {
      // [a i64][d i64][ischeme u8][iparam u32][nexc u16]
      // [bitmap ceil(n/8) B MSB-first][inner region of nexc exceptions].
      // bit i set -> value is a + i*d (wrapping); clear -> next exception
      // in row order. The exception rank is popcounted by word instead of
      // per-bit (kFreq's walk): PointLookup binary-searches this arm.
      if (region_end != nullptr && r + 23 > region_end) {
        return 0;
      }
      const uint64_t a = ReadBE64(r);
      const uint64_t d = ReadBE64(r + 8);
      const auto ischeme = static_cast<uint8_t>(r[16]);
      const uint32_t iparam = ReadBE32(r + 17);
      const uint32_t nexc = ReadBE16(r + 21);
      const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
      if (region_end != nullptr && r + 23 + bmp_bytes > region_end) {
        return 0;
      }
      // Header/footer agreement and the nexc == 0 layout (no inner bytes).
      if (nexc != param || nexc > n || (nexc > 0 && !InnerSchemeOk(ischeme))) {
        return 0;
      }
      const auto bit = static_cast<uint8_t>(
          (static_cast<uint8_t>(r[23 + (idx >> 3)]) >> (7 - (idx & 7))) & 1);
      if (bit != 0) {
        return static_cast<int64_t>(a + (static_cast<uint64_t>(idx) * d));
      }
      if (nexc == 0) {
        return 0;  // clear bit in a pure ramp is inconsistent
      }
      // Rank of this exception = number of clear bits before idx =
      // idx - set bits before idx (full bytes popcounted + idx's tail).
      const auto* bmp = reinterpret_cast<const uint8_t*>(r + 23);
      uint32_t set_before = 0;
      const size_t bfull = idx / 8;  // bytes strictly below idx's byte
      for (size_t w = 0; w < bfull; ++w) {
        set_before += static_cast<uint32_t>(__builtin_popcount(bmp[w]));
      }
      for (uint32_t b = 0; b < idx % 8; ++b) {
        set_before += static_cast<uint32_t>((bmp[bfull] >> (7 - b)) & 1);
      }
      const uint32_t eidx = idx - set_before;
      if (eidx >= nexc) {
        return 0;  // bitmap over-counts exceptions
      }
      const char* inner = r + 23 + bmp_bytes;
      return Int64RegionAt(inner, static_cast<Scheme>(ischeme), iparam, nexc,
                           eidx, region_end);
    }
    case Scheme::kSparse: {
      // [vscheme u8][vparam u32][vlen u32][pos_bpv u8][nnz u32 BE]
      // [FOR-BA positions: base i64 + nnz x pos_bpv LE][values region]
      // Row idx is non-null iff it appears in the strictly increasing
      // position list; its value is values[rank]. Binary search over the
      // FOR-BA positions (validator pins monotonicity); a hostile
      // duplicate/order violation just answers like an absent row.
      if (region_end != nullptr && r + 14 > region_end) {
        return 0;
      }
      const auto vs = static_cast<uint8_t>(r[0]);
      const uint32_t vprm = ReadBE32(r + 1);
      const uint32_t pbpv = static_cast<uint8_t>(r[9]);
      const uint32_t nnz = ReadBE32(r + 10);
      if (nnz != param || nnz == 0 || nnz > n || pbpv < 1 || pbpv > 8 ||
          !InnerSchemeOk(vs)) {
        return 0;
      }
      const size_t pos_bytes = 8 + (static_cast<size_t>(nnz) * pbpv);
      if (region_end != nullptr && r + 14 + pos_bytes > region_end) {
        return 0;
      }
      const char* posr = r + 14;
      uint32_t lo = 0, hi = nnz;
      while (lo < hi) {
        const uint32_t mid = lo + ((hi - lo) / 2);
        const int64_t p =
            Int64RegionAt(posr, Scheme::kForBp, pbpv, nnz, mid, region_end);
        if (std::cmp_less(p, idx)) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      if (lo >= nnz ||
          std::cmp_not_equal(
              Int64RegionAt(posr, Scheme::kForBp, pbpv, nnz, lo, region_end),
              idx)) {
        return 0;  // unlisted row: null, decodes as raw 0
      }
      return Int64RegionAt(posr + pos_bytes, static_cast<Scheme>(vs), vprm, nnz,
                           lo, region_end);
    }
    case Scheme::kBp128: {
      Bp128Region p;
      if (!ParseBp128Region(r, n, param, region_end, &p)) {
        return 0;
      }
      return Bp128ValueAt(p, idx);
    }
    case Scheme::kPla: {
      // [nseg u16][nseg x (first 8B, d 8B, end 4B)][ischeme u8][iparam u32]
      // [nexc u16][bitmap ceil(n/8)][inner region of nexc exceptions].
      // PointLookup/LowerBound binary-searches this arm, so the O(nseg)
      // ParsePlaRegion walk is replaced by O(1) header bounds + clamps:
      // the segment binary search only trusts `end`, and a hostile
      // non-increasing table collapses into the idx < start clamp.
      if (region_end != nullptr && r + 2 > region_end) {
        return 0;
      }
      const uint32_t nseg = ReadBE16(r);
      if (nseg == 0 || nseg != param) {
        return 0;
      }
      if (region_end != nullptr && static_cast<size_t>(region_end - r) <
                                       9U + (static_cast<size_t>(nseg) * 20U)) {
        return 0;
      }
      const char* segs = r + 2;
      const char* hdr = segs + (static_cast<size_t>(nseg) * 20);
      const auto ischeme = static_cast<uint8_t>(hdr[0]);
      const uint32_t iparam = ReadBE32(hdr + 1);
      const uint32_t nexc = ReadBE16(hdr + 5);
      if (nexc > n || (nexc != 0 && !InnerSchemeOk(ischeme))) {
        return 0;
      }
      // First segment whose exclusive end is past idx.
      uint32_t lo = 0;
      uint32_t hi = nseg;
      while (lo < hi) {
        const uint32_t mid = lo + ((hi - lo) / 2);
        if (ReadBE32(segs + (static_cast<size_t>(mid) * 20) + 16) <= idx) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      if (lo >= nseg) {
        return 0;
      }
      const uint32_t start =
          lo == 0 ? 0
                  : ReadBE32(segs + (static_cast<size_t>(lo - 1) * 20) + 16);
      if (idx < start) {
        return 0;  // hostile ends regression
      }
      const size_t bmp_off = 9U + (static_cast<size_t>(nseg) * 20U);
      if (region_end != nullptr &&
          r + bmp_off + ((static_cast<size_t>(n) + 7) / 8) > region_end) {
        return 0;
      }
      const auto bit = static_cast<uint8_t>(
          (static_cast<uint8_t>(r[bmp_off + (idx >> 3)]) >> (7 - (idx & 7))) &
          1);
      if (bit != 0) {
        return PlaSegmentValueAt(
            {.nseg = nseg, .segs = segs, .hdr = hdr, .bmp = r + bmp_off}, lo,
            start, idx);
      }
      if (nexc == 0) {
        return 0;  // clear bit in a pure model is inconsistent
      }
      // Exception rank = clear bits before idx (kArith's popcount walk).
      const auto* bmp = reinterpret_cast<const uint8_t*>(r + bmp_off);
      uint32_t set_before = 0;
      const size_t bfull = idx / 8;
      for (size_t w = 0; w < bfull; ++w) {
        set_before += static_cast<uint32_t>(__builtin_popcount(bmp[w]));
      }
      for (uint32_t b = 0; b < idx % 8; ++b) {
        set_before += static_cast<uint32_t>((bmp[bfull] >> (7 - b)) & 1);
      }
      const uint32_t eidx = idx - set_before;
      if (eidx >= nexc) {
        return 0;  // bitmap over-counts exceptions
      }
      const char* inner = r + bmp_off + ((static_cast<size_t>(n) + 7) / 8);
      return Int64RegionAt(inner, static_cast<Scheme>(ischeme), iparam, nexc,
                           eidx, region_end);
    }
    case Scheme::kMod:
      // Canonical arm split out for the row path (Int64AtMod): O(1) header
      // bounds, one mulmod on the on-model bit, kArith's popcount exception
      // rank otherwise.
      return Int64AtMod(r, param, n, idx, region_end, ef_dir);
    case Scheme::kLane:
      // Canonical arm split out for the row path (Int64AtLane): O(1) header
      // bounds, one lane model eval on the on-model bit, kArith's popcount
      // exception rank otherwise.
      return Int64AtLane(r, param, n, idx, region_end, ef_dir);
    case Scheme::kFsst:
    case Scheme::kFrontCode:
    case Scheme::kTemplate:
    case Scheme::kDStream:
      break;  // varchar-only schemes: never stored for an int64 column
  }
  return 0;
}

bool CellIsNull(const PaxChunk::Footer& f, uint32_t g, uint32_t c,
                uint32_t local) {
  if (!f.null_present) {
    return false;
  }
  if (f.null_summary_valid && !f.null_any) {
    return false;
  }
  // A hand-built footer whose row_counts/null_bitmaps are shorter than the
  // declared row_group_count would index OOB below: report "not null" (the
  // region itself is validated, so reading the raw value is memory-safe;
  // only the null claim is unavailable).
  if (g >= f.row_counts.size() ||
      f.row_counts.size() < static_cast<size_t>(f.row_group_count)) {
    return false;
  }
  const uint32_t cc = f.column_count;
  size_t off = 0;
  if (f.null_summary_valid && g < f.null_uniform_groups) {
    off = static_cast<size_t>(g) * static_cast<size_t>(f.null_uniform_stride);
  } else {
    for (uint32_t gg = 0; gg < g; ++gg) {
      off += static_cast<size_t>(cc) *
             static_cast<size_t>((f.row_counts[gg] + 7U) / 8U);
    }
  }
  off +=
      static_cast<size_t>(c) * static_cast<size_t>((f.row_counts[g] + 7U) / 8U);
  if (off + (local >> 3) >= f.null_bitmaps.size()) {
    // Match RgColHasNull's defensive answer: a truncated null bitmap is
    // treated as "may contain NULL" rather than silently reading raw 0 as
    // a real value.
    return true;  // truncated
  }
  const uint8_t b = f.null_bitmaps[off + (local >> 3)];
  return ((b >> (7 - (local & 7))) & 1) != 0;
}

// True if column c of row group g has any NULL cell. The all-column zone
// maps are built over NON-null values (nulls `continue` before min/max), yet
// nulls are encoded as raw 0 and DecodeInt64ColumnRg reports them as 0 -- so
// the "fully inside" aggregate fast path must only be taken when a group has
// no nulls, otherwise it would count null rows the row-evaluation path (and
// the WASM module) would reject.
bool RgColHasNull(const PaxChunk::Footer& f, uint32_t g, uint32_t c) {
  if (!f.null_present) {
    return false;
  }
  if (f.null_summary_valid && !f.null_any) {
    return false;
  }
  const uint32_t cc = f.column_count;
  // row_counts can be shorter than row_group_count in a hand-built footer:
  // the offset walk below indexes row_counts[gg] for gg < g.
  if (c >= cc || g >= f.row_group_count || g >= f.row_counts.size()) {
    return true;  // be conservative
  }
  const uint32_t rc = f.row_counts[g];
  if (rc == 0) {
    return false;
  }
  size_t off = 0;
  if (f.null_summary_valid && g < f.null_uniform_groups) {
    off = static_cast<size_t>(g) * static_cast<size_t>(f.null_uniform_stride);
  } else {
    for (uint32_t gg = 0; gg < g; ++gg) {
      off += static_cast<size_t>(cc) *
             static_cast<size_t>((f.row_counts[gg] + 7U) / 8U);
    }
  }
  off += static_cast<size_t>(c) * static_cast<size_t>((rc + 7U) / 8U);
  const auto bytes = static_cast<size_t>((rc + 7U) / 8U);
  if (off + bytes > f.null_bitmaps.size()) {
    return true;  // defensive
  }
  for (size_t i = 0; i < bytes; ++i) {
    if (static_cast<uint8_t>(f.null_bitmaps[off + i]) != 0) {
      return true;
    }
  }
  return false;
}

// Null-bitmap pointer for cell (g, c), or nullptr when the cell provably
// has no nulls (feature off or null_any == false) OR when the footer/bitmap
// is truncated or out of range (no bitmap available). Callers that need
// conservative NULL semantics on a malformed/truncated footer (treating
// missing bitmap bytes as "may contain NULL") must use CellIsNull or check
// RgColHasNull first. Replaces per-row CellIsNull calls in scan loops:
// CellIsNull re-walks all preceding row groups for its offset, so calling
// it per row is O(row_groups) per row.
const uint8_t* RgColNullBits(const PaxChunk::Footer& f, uint32_t g, uint32_t c,
                             bool* truncated) {
  if (truncated != nullptr) {
    *truncated = false;
  }
  if (!f.null_present) {
    return nullptr;
  }
  if (f.null_summary_valid && !f.null_any) {
    return nullptr;
  }
  if (c >= f.column_count || g >= f.row_group_count ||
      g >= f.row_counts.size()) {
    if (truncated != nullptr) {
      *truncated = true;
    }
    return nullptr;
  }
  const uint32_t cc = f.column_count;
  size_t off = 0;
  if (f.null_summary_valid && g < f.null_uniform_groups) {
    off = static_cast<size_t>(g) * static_cast<size_t>(f.null_uniform_stride);
  } else {
    for (uint32_t gg = 0; gg < g; ++gg) {
      off += static_cast<size_t>(cc) *
             static_cast<size_t>((f.row_counts[gg] + 7U) / 8U);
    }
  }
  off +=
      static_cast<size_t>(c) * static_cast<size_t>((f.row_counts[g] + 7U) / 8U);
  const auto bytes = static_cast<size_t>((f.row_counts[g] + 7U) / 8U);
  if (off + bytes > f.null_bitmaps.size()) {
    if (truncated != nullptr) {
      *truncated = true;
    }
    return nullptr;
  }
  return f.null_bitmaps.data() + off;
}

// End of the encoded region for cell (g, col): the successor cell's offset,
// or the end of the data area for the final cell. Returns nullptr only when
// the footer is too malformed to derive ANY bound (callers must then take
// the generic/defensive path instead of trusting the region). A hostile
// SUCCESSOR OFFSET VALUE (past the data area) clamps to the data-area end:
// the decoders interpret nullptr as "unbounded, caller pre-validated", so
// returning nullptr here would silently disarm every per-scheme extent
// check in Int64RegionAt / RegionLowerBound and let a hand-built footer
// read hundreds of KB past the buffer.
const char* RegionEndAt(const PaxChunk::Footer& f, uint32_t g, uint32_t col,
                        const std::vector<char>& data) {
  if (col >= f.column_count) {
    return nullptr;
  }
  const size_t off_idx =
      (static_cast<size_t>(g) * static_cast<size_t>(f.column_count)) + col;
  if (off_idx >= f.column_offsets.size()) {
    return nullptr;
  }
  if (data.size() <= static_cast<size_t>(f.footer_size) + 4) {
    return nullptr;
  }
  const size_t data_end = data.size() - f.footer_size - 4;
  if (off_idx + 1 < f.column_offsets.size()) {
    if (f.column_offsets[off_idx + 1] > data_end) {
      // Hostile successor offset: clamp to the data-area end (see comment
      // above) instead of returning nullptr, which the region decoders
      // treat as "no bound".
      return data.data() + data_end;
    }
    return data.data() + f.column_offsets[off_idx + 1];
  }
  return data.data() + data_end;
}

// Bulk-decode one whitelisted inner region (see InnerSchemeOk) into
// out[0..cnt). Callers discard the composite on an inner decode failure.
bool DecodeInnerI64All(const char* r, uint8_t scheme, uint32_t param,
                       uint32_t cnt, const char* end, int64_t* out) {
  if (!InnerSchemeOk(scheme)) {
    return false;
  }
  if (static_cast<Scheme>(scheme) == Scheme::kRle) {
    // Single-pass run expansion; the per-element Int64RegionAt walk is
    // O(runs) per row.
    const auto remaining = end - r;
    if (remaining < 4 || param > static_cast<size_t>(remaining - 4) / 12) {
      return false;
    }
    uint32_t row = 0;
    const char* p = r + 4;
    for (uint32_t i = 0; i < param && row < cnt; ++i) {
      const auto v = static_cast<int64_t>(ReadBE64(p));
      const uint64_t len = ReadBE32(p + 8);
      const uint32_t e =
          (row + len > cnt) ? cnt : static_cast<uint32_t>(row + len);
      std::fill(out + row, out + e, v);
      row = e;
      p += 12;
    }
    std::fill(out + row, out + cnt, 0);
    return true;
  }
  for (uint32_t i = 0; i < cnt; ++i) {
    out[i] = Int64RegionAt(r, static_cast<Scheme>(scheme), param, cnt, i, end);
  }
  return true;
}

// Bulk decode for cascaded codecs, shared by DecodeInt64All and
// DecodeInt64ColumnRg. True means that the output was filled, including
// zero-filled output for malformed regions. False selects another decoder.
bool DecodeCascadeI64All(const char* region, Scheme s, uint32_t param,
                         uint32_t n, const char* region_end, int64_t* out) {
  const auto zero = [&] { std::fill(out, out + n, 0); };
  if (s == Scheme::kBp128) {
    Bp128Region parsed;
    if (!ParseBp128Region(region, n, param, region_end, &parsed)) {
      zero();
      return true;
    }
    DecodeBp128All(parsed, out);
    return true;
  }
  if (s == Scheme::kFastPfor) {
    // Same shape as the kBp128 arm: one parse, then a per-block lane decode
    // (the AVX2 kernels when compiled in) plus a bitmap-driven exception
    // patch (the per-row arm would re-walk the metadata per probe).
    FastPforRegion parsed;
    if (!ParseFastPforRegion(region, n, param, region_end, &parsed)) {
      zero();
      return true;
    }
    DecodeFastPforAll(parsed, out);
    return true;
  }
  if (s == Scheme::kDeltaFastPfor) {
    // Same shape as the kFastPfor arm: one parse, then a per-block lane
    // decode (AVX2 kernels) plus an exception patch and the sequential
    // in-block replay the delta chain requires (<= 127 dependent adds).
    DeltaFastPforRegion parsed;
    if (!ParseDeltaFastPforRegion(region, n, param, region_end, &parsed)) {
      zero();
      return true;
    }
    DecodeDeltaFastPforAll(parsed, out);
    return true;
  }
  if (s == Scheme::kRleBp) {
    RleBpRegion p;
    if (!ParseRleBpRegion(region, n, param, region_end, &p)) {
      zero();
      return true;
    }
    uint64_t row = 0;
    for (uint32_t run = 0; run < p.runs; ++run) {
      const uint32_t length = RleBpLengthAt(p, run);
      const int64_t value = RleBpValueAt(p, run);
      std::fill(out + row, out + row + length, value);
      row += length;
    }
    return true;
  }
  if (s == Scheme::kRleIdx) {
    // Single-pass run expansion (the kRleBp shape, but the two payloads are
    // byte-aligned FOR-BA streams so each run is two byte-assembly loads
    // instead of two bit-unpacks). Rows past the last run -- only reachable
    // from a malformed stream, since ValidateWalk proves the runs tile n --
    // decode as raw 0, matching the kRle / kRleBp rule.
    RleIdxRegion p;
    if (!ParseRleIdxRegion(region, n, param, region_end, &p)) {
      zero();
      return true;
    }
    uint32_t run = 0;
    uint64_t row = 0;
    while (run < p.runs && row < n) {
      const uint32_t length = RleIdxLengthAt(p, run);
      const int64_t value = RleIdxValueAt(p, run);
      const uint32_t end =
          (row + length > n) ? n : static_cast<uint32_t>(row + length);
      std::fill(out + row, out + end, value);
      row = end;
      ++run;
    }
    if (row < n) {
      std::fill(out + row, out + n, 0);
    }
    return true;
  }
  if (s == Scheme::kStreamVByte) {
    // One forward pass: the width selector and the payload cursor advance
    // together, so the whole cell costs one control-byte load and one
    // width-sized payload load per value -- no bit unpacking and no walk
    // from a checkpoint.
    StreamVByteRegion p;
    if (!ParseStreamVByteRegion(region, n, param, region_end, &p)) {
      zero();
      return true;
    }
    DecodeStreamVByteAll(p, out);
    return true;
  }
  if (s == Scheme::kChimp128) {
    Chimp128Region parsed;
    if (!ParseChimp128Region(region, n, param, region_end, &parsed)) {
      zero();
      return true;
    }
    std::array<uint64_t, kChimp128BlockRows> decoded{};
    for (uint32_t block = 0; block < parsed.block_count; ++block) {
      if (!DecodeChimp128Block(parsed.blocks[block], decoded.data())) {
        zero();
        return true;
      }
      const uint32_t start = block * kChimp128BlockRows;
      const uint32_t rows = parsed.blocks[block].rows;
      for (uint32_t row = 0; row < rows; ++row) {
        out[start + row] = static_cast<int64_t>(decoded[row]);
      }
    }
    return true;
  }
  if (s == Scheme::kAlpRdTans) {
    AlpRdTansRegion parsed;
    if (!ParseAlpRdTansRegion(region, n, param, region_end, &parsed)) {
      zero();
      return true;
    }
    for (uint32_t block = 0; block < parsed.block_count; ++block) {
      std::vector<uint64_t> decoded;
      if (!AlpRdTansDecodeBlock(parsed, block, &decoded)) {
        zero();
        return true;
      }
      const uint32_t start = block * kAlpRdTansBlockRows;
      for (uint32_t row = 0; row < decoded.size(); ++row) {
        out[start + row] = static_cast<int64_t>(decoded[row]);
      }
    }
    return true;
  }
  if (s == Scheme::kPatas) {
    PatasRegion parsed;
    if (!ParsePatasRegion(region, n, param, region_end, &parsed)) {
      zero();
      return true;
    }
    std::array<uint64_t, kPatasBlockRows> decoded{};
    for (uint32_t block = 0; block < parsed.block_count; ++block) {
      if (!DecodePatasBlock(parsed.blocks[block], decoded.data())) {
        zero();
        return true;
      }
      const uint32_t start = block * kPatasBlockRows;
      const uint32_t rows = parsed.blocks[block].rows;
      for (uint32_t row = 0; row < rows; ++row) {
        out[start + row] = static_cast<int64_t>(decoded[row]);
      }
    }
    return true;
  }
  if (s == Scheme::kRleDelta) {
    if (!DecodeRleDeltaAll(region, n, param, region_end, out)) {
      zero();
    }
    return true;
  }
  if (s == Scheme::kFreq) {
    // [top i64][ischeme u8][iparam u32][nexc u16][bitmap][inner region].
    if (region_end == nullptr || region + 15 > region_end) {
      zero();
      return true;
    }
    const auto top = static_cast<int64_t>(ReadBE64(region));
    const auto ischeme = static_cast<uint8_t>(region[8]);
    const uint32_t iparam = ReadBE32(region + 9);
    const uint32_t nexc = ReadBE16(region + 13);
    const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
    if (region + 15 + bmp_bytes > region_end || !InnerSchemeOk(ischeme)) {
      zero();
      return true;
    }
    const char* bmp = region + 15;
    const char* inner = bmp + bmp_bytes;
    std::vector<int64_t> exc(nexc, 0);
    if (nexc > 0 && !DecodeInnerI64All(inner, ischeme, iparam, nexc, region_end,
                                       exc.data())) {
      zero();
      return true;
    }
    // Clear bits beyond nexc decode as 0 (the scalar arm's eidx >= nexc
    // clamp), so the walk does NOT pre-fill with top.
    uint32_t eidx = 0;
    for (uint32_t i = 0; i < n; ++i) {
      const auto bit = static_cast<uint8_t>(
          (static_cast<uint8_t>(bmp[i >> 3]) >> (7 - (i & 7))) & 1);
      if (bit != 0) {
        out[i] = top;
      } else {
        out[i] = (eidx < nexc) ? exc[eidx] : 0;
        ++eidx;
      }
    }
    return true;
  }
  if (s == Scheme::kTopk) {
    // [d u16][nexc u16][hot 15x8B][freq 15xu16][ischeme u8][iparam u32]
    // [nibbles ceil(n/2)][inner region]. Nibble < d -> hot[d]; 15 -> next
    // exception. Codes d..14 never appear from the encoder; a hostile one
    // decodes as 0 like the clamp arms.
    constexpr size_t kTopkHeader = 2 + 2 + (15 * 8) + (15 * 2) + 1 + 4;  // 159
    if (region_end == nullptr || region + kTopkHeader > region_end) {
      zero();
      return true;
    }
    const uint32_t d = ReadBE16(region);
    const uint32_t nexc = ReadBE16(region + 2);
    const auto ischeme = static_cast<uint8_t>(region[154]);
    const uint32_t iparam = ReadBE32(region + 155);
    const size_t nib_bytes = (static_cast<size_t>(n) + 1) / 2;
    if (d == 0 || d > 15 || region + kTopkHeader + nib_bytes > region_end ||
        (nexc > 0 && !InnerSchemeOk(ischeme))) {
      zero();
      return true;
    }
    std::vector<int64_t> exc(nexc, 0);
    if (nexc > 0 &&
        !DecodeInnerI64All(region + kTopkHeader + nib_bytes, ischeme, iparam,
                           nexc, region_end, exc.data())) {
      zero();
      return true;
    }
    uint32_t eidx = 0;
    for (uint32_t i = 0; i < n; ++i) {
      const auto byte = static_cast<uint8_t>(region[kTopkHeader + (i >> 1)]);
      const uint32_t code = (i & 1) == 0 ? (byte >> 4) : (byte & 0x0F);
      if (code < d) {
        out[i] = static_cast<int64_t>(
            ReadBE64(region + 4 + (static_cast<size_t>(code) * 8)));
      } else if (code == 15 && eidx < nexc) {
        out[i] = exc[eidx++];
      } else {
        out[i] = 0;  // hostile code or sentinel over-run: raw-0 clamp
      }
    }
    return true;
  }
  if (s == Scheme::kDictX) {
    if (region_end == nullptr || region + 11 > region_end) {
      zero();
      return true;
    }
    const uint16_t d = ReadBE16(region);
    const auto cs = static_cast<uint8_t>(region[2]);
    const uint32_t cparam = ReadBE32(region + 3);
    const uint64_t clen = ReadBE32(region + 7);
    const char* creg = region + 11;
    if (d == 0 || std::cmp_greater(clen, region_end - creg) ||
        !InnerSchemeOk(cs)) {
      zero();
      return true;
    }
    const char* pool_hdr = creg + clen;
    if (pool_hdr + 1 > region_end || static_cast<uint8_t>(pool_hdr[0]) != 0 ||
        pool_hdr + 1 + (static_cast<size_t>(d) * 8) > region_end) {
      zero();
      return true;
    }
    const char* dict = pool_hdr + 1;
    std::vector<int64_t> codes(n, 0);
    if (!DecodeInnerI64All(creg, cs, cparam, n, pool_hdr, codes.data())) {
      zero();
      return true;
    }
    for (uint32_t i = 0; i < n; ++i) {
      const auto code = static_cast<uint64_t>(codes[i]);
      out[i] = (code >= d) ? 0
                           : static_cast<int64_t>(ReadBE64(
                                 dict + (static_cast<size_t>(code) * 8)));
    }
    return true;
  }
  if (s == Scheme::kArith) {
    // [a i64][d i64][ischeme u8][iparam u32][nexc u16][bitmap][inner].
    if (region_end == nullptr || region + 23 > region_end) {
      zero();
      return true;
    }
    const uint64_t a = ReadBE64(region);
    const uint64_t d = ReadBE64(region + 8);
    const auto ischeme = static_cast<uint8_t>(region[16]);
    const uint32_t iparam = ReadBE32(region + 17);
    const uint32_t nexc = ReadBE16(region + 21);
    const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
    if (region + 23 + bmp_bytes > region_end ||
        (nexc > 0 && !InnerSchemeOk(ischeme))) {
      zero();
      return true;
    }
    const auto* bmp = reinterpret_cast<const uint8_t*>(region + 23);
    std::vector<int64_t> exc(nexc, 0);
    if (nexc > 0 && !DecodeInnerI64All(region + 23 + bmp_bytes, ischeme, iparam,
                                       nexc, region_end, exc.data())) {
      zero();
      return true;
    }
    // Clear bits beyond nexc decode as raw 0 (the scalar arm's clamp), so
    // the walk does not read past the exception list.
    uint32_t eidx = 0;
    for (uint32_t i = 0; i < n; ++i) {
      const auto bit = static_cast<uint8_t>((bmp[i >> 3] >> (7 - (i & 7))) & 1);
      if (bit != 0) {
        out[i] = static_cast<int64_t>(a + (static_cast<uint64_t>(i) * d));
      } else if (eidx < nexc) {
        out[i] = exc[eidx];
      } else {
        out[i] = 0;
      }
      if (bit == 0) {
        ++eidx;
      }
    }
    return true;
  }
  if (s == Scheme::kMod) {
    // [a 8B][b 8B][m 8B][ischeme u8][iparam u32][nexc u16][bitmap][inner].
    // One add-and-wrap walk for the on-model rows, exceptions inner-decoded
    // once up front. ParseModRegion pins the header fields (m range, param
    // echo, inner whitelist) that the scalar arm re-derives with clamps.
    ModRegion p;
    if (region_end == nullptr ||
        !ParseModRegion(region, n, param, region_end, &p)) {
      zero();
      return true;
    }
    const uint32_t nexc = ReadBE16(p.hdr + 5);
    std::vector<int64_t> exc(static_cast<size_t>(nexc), 0);
    if (nexc > 0 &&
        !DecodeInnerI64All(p.bmp + ((static_cast<size_t>(n) + 7) / 8),
                           static_cast<uint8_t>(p.hdr[0]), ReadBE32(p.hdr + 1),
                           nexc, region_end, exc.data())) {
      zero();
      return true;
    }
    uint32_t eidx = 0;
    uint64_t cur = p.a;
    for (uint32_t i = 0; i < n; ++i) {
      const auto bit =
          static_cast<uint8_t>((p.bmp[i >> 3] >> (7 - (i & 7))) & 1);
      if (bit != 0) {
        out[i] = static_cast<int64_t>(cur);
      } else if (eidx < nexc) {
        out[i] = exc[eidx];
        ++eidx;
      } else {
        out[i] = 0;
      }
      cur += p.b;
      if (cur >= p.m) {
        cur -= p.m;
      }
    }
    return true;
  }
  if (s == Scheme::kLane) {
    // [nd u8][nd x (base 8B][step 8B)][ischeme u8][iparam u32][nexc u16]
    // [bitmap][inner]. One add-per-row walk over K per-lane running cursors,
    // exceptions inner-decoded once up front. ParseLaneRegion pins the
    // header fields (nd range, param echo, inner whitelist) that the scalar
    // arm re-derives with clamps.
    LaneRegion p;
    if (region_end == nullptr ||
        !ParseLaneRegion(region, n, param, region_end, &p)) {
      zero();
      return true;
    }
    std::vector<int64_t> exc(static_cast<size_t>(p.nexc), 0);
    if (p.nexc > 0 && !DecodeInnerI64All(
                          p.bmp + ((static_cast<size_t>(n) + 7) / 8), p.ischeme,
                          p.iparam, p.nexc, region_end, exc.data())) {
      zero();
      return true;
    }
    std::array<uint64_t, 16> cur{};
    std::array<uint64_t, 16> step{};
    for (uint32_t l = 0; l < p.nd; ++l) {
      cur[l] = ReadBE64(p.base + (static_cast<size_t>(l) * 16));
      step[l] = ReadBE64(p.base + (static_cast<size_t>(l) * 16) + 8);
    }
    uint32_t eidx = 0;
    uint32_t l = 0;
    for (uint32_t i = 0; i < n; ++i) {
      const auto bit =
          static_cast<uint8_t>((p.bmp[i >> 3] >> (7 - (i & 7))) & 1);
      if (bit != 0) {
        out[i] = static_cast<int64_t>(cur[l]);
      } else if (eidx < p.nexc) {
        out[i] = exc[eidx];
        ++eidx;
      } else {
        out[i] = 0;
      }
      cur[l] += step[l];  // the lane grid advances through exception rows too
      if (++l == p.nd) {
        l = 0;
      }
    }
    return true;
  }
  if (s == Scheme::kPla) {
    // [nseg u16][nseg x (first, d, end)][ischeme u8][iparam u32][nexc u16]
    // [bitmap][inner]. One cursor walk: the segment cursor only moves
    // forward, exceptions inner-decode once up front, on-line rows are an
    // FMA off the current segment line.
    PlaRegion p;
    if (region_end == nullptr ||
        !ParsePlaRegion(region, n, param, region_end, &p)) {
      zero();
      return true;
    }
    const uint32_t nexc = ReadBE16(p.hdr + 5);
    std::vector<int64_t> exc(static_cast<size_t>(nexc), 0);
    if (nexc > 0 &&
        !DecodeInnerI64All(p.bmp + ((static_cast<size_t>(n) + 7) / 8),
                           static_cast<uint8_t>(p.hdr[0]), ReadBE32(p.hdr + 1),
                           nexc, region_end, exc.data())) {
      zero();
      return true;
    }
    uint32_t j = 0;
    uint32_t start = 0;
    uint32_t eidx = 0;
    for (uint32_t i = 0; i < n; ++i) {
      while (i >= ReadBE32(p.segs + (static_cast<size_t>(j) * 20) + 16)) {
        start = ReadBE32(p.segs + (static_cast<size_t>(j) * 20) + 16);
        ++j;
      }
      const auto bit = static_cast<uint8_t>(
          (static_cast<uint8_t>(p.bmp[i >> 3]) >> (7 - (i & 7))) & 1);
      if (bit != 0) {
        out[i] = PlaSegmentValueAt(p, j, start, i);
      } else if (eidx < nexc) {
        out[i] = exc[eidx];
        ++eidx;
      } else {
        out[i] = 0;  // clear bits beyond nexc decode as raw 0 (scalar clamp)
      }
    }
    return true;
  }
  if (s == Scheme::kSparse) {
    // [vs u8][vprm u32][vlen u32][pos_bpv u8][nnz u32 BE]
    // [FOR-BA positions][values]. O(nnz): zero-fill, decode the nnz
    // positions and dense values, scatter. Bit-equal to per-row
    // Int64RegionAt (binary-search rank per row).
    if (region_end == nullptr || region + 14 > region_end) {
      zero();
      return true;
    }
    const auto vs = static_cast<uint8_t>(region[0]);
    const uint32_t vprm = ReadBE32(region + 1);
    const uint32_t pbpv = static_cast<uint8_t>(region[9]);
    const uint32_t nnz = ReadBE32(region + 10);
    if (nnz == 0 || nnz > n || pbpv < 1 || pbpv > 8 || !InnerSchemeOk(vs)) {
      zero();
      return true;
    }
    const size_t pos_bytes = 8 + (static_cast<size_t>(nnz) * pbpv);
    if (region + 14 + pos_bytes > region_end) {
      zero();
      return true;
    }
    const char* posr = region + 14;
    const char* vreg = posr + pos_bytes;
    zero();
    for (uint32_t r = 0; r < nnz; ++r) {
      const int64_t p =
          Int64RegionAt(posr, Scheme::kForBp, pbpv, nnz, r, region_end);
      if (p < 0 || std::cmp_greater_equal(p, n)) {
        continue;  // hostile pos
      }
      out[p] = Int64RegionAt(vreg, static_cast<Scheme>(vs), vprm, nnz, r,
                             region_end);
    }
    return true;
  }
  return false;
}

// RegionStartAt returns a pointer to the start of column `col` in row group `g`
// after verifying that the footer index is in range and that the stored offset
// VALUE lands inside the data area (or exactly at its end for a zero-size
// region) with at least `need_bytes` remaining. The array-index checks several
// callers already perform only prove the offset exists; a hostile offset VALUE
// (e.g. 0xFFFFFFFF) still formed a wild pointer before any dereference. Returns
// nullptr on a hostile offset so callers fail closed (kCorruption / skip)
// instead of dereferencing. need_bytes is a caller's minimum payload (0 = only
// the pointer-formation check); fine-grained per-scheme bounds live in the
// decoders via region_end, since the minimum region size is scheme- and
// rowcount-dependent (a 1-row ByteSlice cell is 2 bytes).
const char* RegionStartAt(const PaxChunk::Footer& f, uint32_t g, uint32_t col,
                          const std::vector<char>& data, size_t need_bytes) {
  if (col >= f.column_count) {
    return nullptr;
  }
  const size_t off_idx =
      (static_cast<size_t>(g) * static_cast<size_t>(f.column_count)) + col;
  if (off_idx >= f.column_offsets.size()) {
    return nullptr;
  }
  if (data.size() <= static_cast<size_t>(f.footer_size) + 4) {
    return nullptr;
  }
  const size_t data_end = data.size() - f.footer_size - 4;
  const size_t off = f.column_offsets[off_idx];
  if (off > data_end || data_end - off < need_bytes) {
    return nullptr;
  }
  return data.data() + off;
}

// Popcount of selection bits on [start, end).
uint64_t SelPopcountRange(const PaxSelectionVector& sel, uint32_t start,
                          uint32_t end) {
  if (start >= end) {
    return 0;
  }
  uint64_t cnt = 0;
  uint32_t i = start;
  if ((i & 63U) != 0) {
    const uint32_t head_end = std::min(end, (i | 63U) + 1U);
    uint64_t w = sel.bits[i >> 6] >> (i & 63U);
    const uint32_t bits = head_end - i;
    if (bits < 64U) {
      w &= (uint64_t{1} << bits) - 1ULL;
    }
    cnt += static_cast<uint64_t>(__builtin_popcountll(w));
    i = head_end;
  }
  while (i + 64 <= end) {
    cnt += static_cast<uint64_t>(__builtin_popcountll(sel.bits[i >> 6]));
    i += 64;
  }
  if (i < end) {
    const uint64_t w = sel.bits[i >> 6] & ((uint64_t{1} << (end - i)) - 1ULL);
    cnt += static_cast<uint64_t>(__builtin_popcountll(w));
  }
  return cnt;
}

// Selected rows on [start, end) that are NOT null. With no bitmap every
// selected row is non-null (nulls are exactly the bitmap-set rows).
uint64_t SelNonNullCount(const PaxSelectionVector& sel, const uint8_t* nulls,
                         uint32_t start, uint32_t end) {
  if (nulls == nullptr) {
    return SelPopcountRange(sel, start, end);
  }
  uint64_t cnt = 0;
  for (uint32_t i = start; i < end; ++i) {
    // static_cast: a bare uint8_t promotes to int, and -Wsign-conversion
    // flags the int -> unsigned conversion at the `& 1U` below.
    if (((sel.bits[i >> 6] >> (i & 63)) & 1ULL) != 0 &&
        ((static_cast<unsigned>(nulls[i >> 3]) >> (7U - (i & 7U))) & 1U) == 0) {
      ++cnt;
    }
  }
  return cnt;
}

Value VarcharRegionAtFsstFallback(const char* r, uint32_t n, uint32_t idx,
                                  const char* region_end) {
  if (r == nullptr || region_end == nullptr || region_end < r || idx >= n) {
    return Value(std::string());
  }
  const auto region_len = static_cast<size_t>(region_end - r);
  if (region_len < 6) {
    return Value(std::string());
  }
  const uint16_t nsym = ReadBE16(r);
  const uint32_t tsl = ReadBE32(r + 2);
  if (nsym > 256) {
    return Value(std::string());
  }
  std::array<std::string_view, 256> symbols{};
  size_t pos = 6;
  for (uint16_t c = 0; c < nsym; ++c) {
    if (pos >= region_len) {
      return Value(std::string());
    }
    const auto slen = static_cast<uint8_t>(r[pos++]);
    if (slen > region_len - pos) {
      return Value(std::string());
    }
    symbols[c] = std::string_view(r + pos, slen);
    pos += slen;
  }
  const size_t table_bytes = static_cast<size_t>(n) * 4;
  if (table_bytes > region_len - pos) {
    return Value(std::string());
  }
  const char* otable = r + pos;
  pos += table_bytes;
  if (tsl > region_len - pos) {
    return Value(std::string());
  }
  const char* stream = r + pos;
  const uint32_t code_off = ReadBE32(otable + (static_cast<size_t>(idx) * 4));
  const uint32_t next_off =
      (idx + 1 < n) ? ReadBE32(otable + (static_cast<size_t>(idx + 1) * 4))
                    : tsl;
  if (code_off > next_off || next_off > tsl) {
    return Value(std::string());
  }
  std::string out;
  const auto encoded_len = static_cast<size_t>(next_off - code_off);
  if (encoded_len > out.capacity() && encoded_len <= 65536) {
    out.reserve(encoded_len);
  }
  const auto* cp = reinterpret_cast<const uint8_t*>(stream + code_off);
  const auto* end = reinterpret_cast<const uint8_t*>(stream + next_off);
  while (cp < end) {
    const uint8_t code = *cp++;
    if (code == 0) {
      if (cp >= end) {
        break;
      }
      out.push_back(static_cast<char>(*cp++));
    } else if (code <= nsym) {
      out.append(symbols[code - 1].data(), symbols[code - 1].size());
    }
  }
  return Value(std::move(out));
}

bool DecodeFrontCodeAtInto(const char* r, uint32_t param, uint32_t n,
                           uint32_t idx, const char* region_end,
                           std::string* out) {
  if (r == nullptr || region_end == nullptr || region_end < r ||
      out == nullptr || idx >= n) {
    return false;
  }
  const uint32_t re = param & 0x7FFFU;
  if (re == 0 || r + 6 > region_end) {
    return false;
  }
  const uint32_t nrestart = ReadBE16(r);
  const uint32_t stream_len = ReadBE32(r + 2);
  const char* rtable = r + 6;
  if (rtable + (static_cast<size_t>(nrestart) * 4) > region_end) {
    return false;
  }
  const char* stream = rtable + (static_cast<size_t>(nrestart) * 4);
  if (stream + stream_len > region_end) {
    return false;
  }
  const uint32_t block = idx / re;
  if (block >= nrestart) {
    return false;
  }
  const uint32_t ro = ReadBE32(rtable + (static_cast<size_t>(block) * 4));
  if (ro > stream_len) {
    return false;
  }
  const char* send = stream + stream_len;
  const char* q = stream + ro;
  out->clear();
  for (uint32_t i = block * re; i <= idx; ++i) {
    if (q + 4 > send) {
      return false;
    }
    const uint32_t hdr = ReadBE32(q);
    const uint32_t plen = hdr >> 16;
    const uint32_t slen = hdr & 0xFFFFU;
    if (plen > out->size() || slen > static_cast<uint64_t>(send - q) - 4U) {
      return false;
    }
    out->resize(plen);
    out->append(q + 4, slen);
    q += 4 + slen;
  }
  return true;
}

// ---------------------------------------------------------------------------
// kTemplate (scheme 64): structured strings as a literal skeleton plus
// fixed-width digit runs stored as int64 leaf regions. One parse serves the
// random-access decoder, the EQ kernel, and ValidateWalk case 64, so all
// three share the same offset arithmetic (the encoder/parser/validator
// single-parse convention the other composite schemes follow).
// ---------------------------------------------------------------------------

// Bounds-checked structural parse. `param` must echo nexc (the kArith
// convention). Returns false on any disagreement; callers fail closed.
bool ParseTemplateRegion(const char* r, uint32_t n, uint32_t param,
                         const char* region_end, TemplateRegion* out) {
  if (r == nullptr || region_end == nullptr || region_end < r || n == 0 ||
      n > PaxChunk::kRowGroupSize) {
    return false;
  }
  const auto have = static_cast<size_t>(region_end - r);
  if (have < 3) {
    return false;
  }
  const uint32_t nseg = static_cast<uint8_t>(r[0]);
  const uint32_t nexc = ReadBE16(r + 1);
  if (nseg < 1 || nseg > kTemplateMaxSegments) {
    return false;
  }
  if (nexc > n || nexc != param) {
    return false;
  }
  size_t pos = 3;
  // Digit widths.
  if (pos + nseg > have) {
    return false;
  }
  std::array<uint32_t, kTemplateMaxSegments> widths{};
  for (uint32_t s = 0; s < nseg; ++s) {
    widths[s] = static_cast<uint8_t>(r[pos + s]);
    if (widths[s] < 1 || widths[s] > kTemplateMaxWidth) {
      return false;
    }
  }
  pos += nseg;
  // Literal skeleton: (nseg+1) length-prefixed pieces, stored once.
  std::array<const char*, kTemplateMaxSegments + 1> lit{};
  std::array<uint32_t, kTemplateMaxSegments + 1> lit_len{};
  for (uint32_t k = 0; k <= nseg; ++k) {
    if (pos + 2 > have) {
      return false;
    }
    const uint32_t len = ReadBE16(r + pos);
    pos += 2;
    if (pos + len > have) {
      return false;
    }
    lit[k] = r + pos;
    lit_len[k] = len;
    pos += len;
  }
  // Conformance bitmap (bit set = row conforms, the kArith convention).
  const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
  if (pos + bmp_bytes > have) {
    return false;
  }
  const auto* bmp = reinterpret_cast<const uint8_t*>(r + pos);
  pos += bmp_bytes;
  // Digit planes: nseg self-contained inner regions of nconf values.
  const uint32_t nconf = n - nexc;
  std::array<const char*, kTemplateMaxSegments> seg{};
  std::array<Scheme, kTemplateMaxSegments> seg_scheme{};
  std::array<uint32_t, kTemplateMaxSegments> seg_param{};
  std::array<const char*, kTemplateMaxSegments> seg_end{};
  for (uint32_t s = 0; s < nseg; ++s) {
    if (pos + 9 > have) {
      return false;
    }
    const auto ischeme = static_cast<uint8_t>(r[pos]);
    if (!InnerSchemeOk(ischeme)) {
      return false;
    }
    const uint32_t iparam = ReadBE32(r + pos + 1);
    const uint32_t vlen = ReadBE32(r + pos + 5);
    pos += 9;
    if (pos + vlen > have) {
      return false;
    }
    seg[s] = r + pos;
    seg_scheme[s] = static_cast<Scheme>(ischeme);
    seg_param[s] = iparam;
    seg_end[s] = r + pos + vlen;
    pos += vlen;
  }
  // Exception chain: nexc plain length-prefixed strings tiling the tail.
  const char* exc = r + pos;
  for (uint32_t e = 0; e < nexc; ++e) {
    if (static_cast<size_t>(region_end - exc) < 4) {
      return false;
    }
    const uint32_t len = ReadBE32(exc);
    if (static_cast<size_t>(region_end - exc) - 4 < len) {
      return false;
    }
    exc += 4 + len;
  }
  if (exc != region_end) {
    return false;
  }
  out->n = n;
  out->nseg = nseg;
  out->nexc = nexc;
  out->nconf = nconf;
  for (uint32_t s = 0; s < nseg; ++s) {
    out->widths[s] = widths[s];
    out->seg[s] = seg[s];
    out->seg_scheme[s] = seg_scheme[s];
    out->seg_param[s] = seg_param[s];
    out->seg_end[s] = seg_end[s];
  }
  for (uint32_t k = 0; k <= nseg; ++k) {
    out->lit[k] = lit[k];
    out->lit_len[k] = lit_len[k];
  }
  out->bmp = bmp;
  out->exc =
      r + pos;  // exception chain start (now proven to end at region_end)
  return true;
}

// Rank helpers over the conformance bitmap. Bitmap bits are MSB-first per
// byte (the file-wide convention).
bool TemplateConforms(const TemplateRegion& t, uint32_t idx) {
  return ((t.bmp[idx >> 3] >> (7 - (idx & 7))) & 1) != 0;
}

// Number of set (conforming) bits strictly before idx. The rank is paid per
// random access, so the full bytes popcount word-wise (one unaligned 8-byte
// load per 8 bitmap bytes instead of one popcount each).
uint32_t TemplateSetBefore(const TemplateRegion& t, uint32_t idx) {
  uint32_t set = 0;
  size_t w = 0;
  const size_t words = idx >> 6;
  for (; w < words; ++w) {
    uint64_t word = 0;
    std::memcpy(&word, t.bmp + (w * 8), sizeof(word));
    set += static_cast<uint32_t>(__builtin_popcountll(word));
  }
  for (size_t b = w * 8; b < idx / 8; ++b) {
    set += static_cast<uint32_t>(__builtin_popcount(t.bmp[b]));
  }
  for (uint32_t b = 0; b < (idx & 7); ++b) {
    set += static_cast<uint32_t>((t.bmp[idx / 8] >> (7 - b)) & 1);
  }
  return set;
}

// Tight per-value walk of an inner digit plane. The encoder only ever emits
// the EncodeInnerI64 whitelist members {kPlain, kConst, kRle, kForBp, kDict,
// kBitWeave} and all of them have a direct sequential read, so the EQ fold
// never pays DecodeInnerI64All's per-row Int64RegionAt dispatch. Returns
// false for any other scheme (hostile or future inners; the caller falls
// back to the generic bulk decoder, which fails closed identically).
bool TemplateSegmentBulk(const char* r, Scheme s, uint32_t param, uint32_t cnt,
                         const char* end, int64_t* out) {
  switch (s) {
    case Scheme::kPlain: {
      if (end != nullptr && r + (static_cast<size_t>(cnt) * 8) > end) {
        return false;
      }
      for (uint32_t i = 0; i < cnt; ++i) {
        out[i] =
            static_cast<int64_t>(ReadBE64(r + (static_cast<size_t>(i) * 8)));
      }
      return true;
    }
    case Scheme::kConst: {
      if (end != nullptr && r + 8 > end) {
        return false;
      }
      const auto v = static_cast<int64_t>(ReadBE64(r));
      for (uint32_t i = 0; i < cnt; ++i) {
        out[i] = v;
      }
      return true;
    }
    case Scheme::kRle: {
      if (end != nullptr && r + 4 + (static_cast<size_t>(param) * 12) > end) {
        return false;
      }
      uint32_t row = 0;
      const char* p = r + 4;
      for (uint32_t i = 0; i < param && row < cnt; ++i) {
        const auto v = static_cast<int64_t>(ReadBE64(p));
        const uint64_t len = ReadBE32(p + 8);
        const uint32_t e =
            (row + len > cnt) ? cnt : static_cast<uint32_t>(row + len);
        std::fill(out + row, out + e, v);
        row = e;
        p += 12;
      }
      std::fill(out + row, out + cnt, 0);
      return true;
    }
    case Scheme::kForBp: {
      if (param < 1 || param > 8) {
        return false;
      }
      if (end != nullptr && r + 8 + (static_cast<size_t>(cnt) * param) > end) {
        return false;
      }
      const uint64_t base = ReadBE64(r);
      const char* const payloads = r + 8;
      for (uint32_t i = 0; i < cnt; ++i) {
        const char* const vp = payloads + (static_cast<size_t>(i) * param);
        const uint64_t off =
            ReadForByteOffset(vp, param, end != nullptr && end - vp >= 8);
        out[i] = static_cast<int64_t>(base + off);
      }
      return true;
    }
    case Scheme::kBitWeave: {
      if (end != nullptr && r + 9 > end) {
        return false;
      }
      const auto base = static_cast<int64_t>(ReadBE64(r));
      const uint32_t w = static_cast<uint8_t>(r[8]);
      if (w == 0 || w > 64) {
        return false;
      }
      if (end != nullptr &&
          r + 9 + ((static_cast<size_t>(cnt) * w + 7) / 8) > end) {
        return false;
      }
      const char* packed = r + 9;
      uint64_t bit = 0;
      for (uint32_t i = 0; i < cnt; ++i) {
        out[i] = base + static_cast<int64_t>(
                            UnpackBitAt(packed, bit, static_cast<int>(w)));
        bit += w;
      }
      return true;
    }
    case Scheme::kDict: {
      if (end != nullptr && r + 2 > end) {
        return false;
      }
      const uint16_t d = ReadBE16(r);
      const int cw = BitsNeeded(d > 0 ? d - 1 : 0);
      const size_t dict_base =
          2 + ((static_cast<size_t>(cnt) * static_cast<size_t>(cw) + 7) / 8);
      if (end != nullptr &&
          r + dict_base + (static_cast<size_t>(d) * 8) > end) {
        return false;
      }
      const char* dict = r + dict_base;
      uint64_t bit = 0;
      for (uint32_t i = 0; i < cnt; ++i) {
        const uint64_t code = UnpackBitAt(r + 2, bit, static_cast<int>(cw));
        bit += static_cast<uint64_t>(cw);
        out[i] = code < d ? static_cast<int64_t>(ReadBE64(
                                dict + (static_cast<size_t>(code) * 8)))
                          : 0;  // clamp bucket decodes as raw 0 (kDict rule)
      }
      return true;
    }
    default:
      return false;
  }
}

// Rebuild row idx's string from the template. Returns false on a structural
// surprise; callers fail closed to "".
bool TemplateValueAt(const TemplateRegion& t, uint32_t idx, std::string* out) {
  if (idx >= t.n) {
    return false;
  }
  const uint32_t set_before = TemplateSetBefore(t, idx);
  if (!TemplateConforms(t, idx)) {
    // Rank among the exception strings = clear bits before idx.
    const uint32_t rank = idx - set_before;
    if (rank >= t.nexc) {
      return false;
    }
    const char* q = t.exc;
    for (uint32_t e = 0; e < rank; ++e) {
      q += 4 + ReadBE32(q);
    }
    const uint32_t len = ReadBE32(q);
    out->assign(q + 4, len);
    return true;
  }
  const uint32_t rank = set_before;  // conforming rows ahead of idx
  if (rank >= t.nconf) {
    return false;
  }
  out->clear();
  for (uint32_t s = 0; s < t.nseg; ++s) {
    out->append(t.lit[s], t.lit_len[s]);
    const int64_t v = Int64RegionAt(t.seg[s], t.seg_scheme[s], t.seg_param[s],
                                    t.nconf, rank, t.seg_end[s]);
    // Zero-pad the segment back to its stored digit width (the width is
    // what preserves leading zeros bit-honestly).
    auto u = static_cast<uint64_t>(v);
    std::array<char, kTemplateMaxWidth> digits{};
    for (uint32_t d = t.widths[s]; d > 0; --d) {
      digits[d - 1] = static_cast<char>('0' + (u % 10));
      u /= 10;
    }
    out->append(digits.data(), t.widths[s]);
  }
  out->append(t.lit[t.nseg], t.lit_len[t.nseg]);
  return true;
}

// ---------------------------------------------------------------------------
// kDStream (scheme 65): mined symbol dictionary with greedy longest-match
// codes stored as length-delimited records. The wire contract lives in the
// Scheme enum block; these helpers are shared by the value decoder, the
// EQ/NE fold, and ValidateWalk.
// ---------------------------------------------------------------------------

// Bounds-checked structural parse (the read-path contract: every extent must
// be provable inside the region before a pointer is formed; semantic
// consistency -- popcount, restart tiling -- is ValidateWalk's job and the
// per-row walks re-check as they go). `param` must echo nexc (the kArith
// convention). Returns false on any disagreement; callers fail closed.
bool ParseDStreamRegion(const char* r, uint32_t n, uint32_t param,
                        const char* region_end, DStreamRegion* out) {
  if (r == nullptr || region_end == nullptr || region_end < r || n == 0 ||
      n > PaxChunk::kRowGroupSize) {
    return false;
  }
  const auto have = static_cast<size_t>(region_end - r);
  if (have < 7) {
    return false;  // nsym + ndir + stream_len minimums
  }
  const uint32_t nsym = static_cast<uint8_t>(r[0]);
  if (nsym < 1 || nsym > kDStreamMaxSymbols) {
    return false;
  }
  size_t pos = 1;
  for (uint32_t c = 0; c < nsym; ++c) {
    if (pos + 1 > have) {
      return false;
    }
    const uint32_t len = static_cast<uint8_t>(r[pos]);
    if (len < 1 || len > kDStreamMaxSymbolLen) {
      return false;
    }
    if (pos + 1 + len > have) {
      return false;
    }
    out->sym[c] = r + pos + 1;
    out->sym_len[c] = static_cast<uint8_t>(len);
    pos += 1 + len;
  }
  if (pos + 6 > have) {
    return false;
  }
  const uint32_t ndir = ReadBE16(r + pos);
  pos += 2;
  const uint32_t stream_len = ReadBE32(r + pos);
  pos += 4;
  const uint32_t nexc = param;
  if (nexc > n) {
    return false;
  }
  const uint32_t nconf = n - nexc;
  // The encoder always emits one restart per kDStreamRestart conforming
  // rows (possibly one for zero). A region that disagrees with the derived
  // count has no owner among our encoders.
  if (ndir != (nconf + kDStreamRestart - 1) / kDStreamRestart) {
    return false;
  }
  if (pos + (static_cast<size_t>(ndir) * 4) > have) {
    return false;
  }
  out->dir = r + pos;
  pos += static_cast<size_t>(ndir) * 4;
  if (pos + stream_len > have) {
    return false;
  }
  out->stream = r + pos;
  pos += stream_len;
  const size_t bmp_bytes = (static_cast<size_t>(n) + 7) / 8;
  if (pos + bmp_bytes > have) {
    return false;
  }
  out->bmp = reinterpret_cast<const uint8_t*>(r + pos);
  pos += bmp_bytes;
  // Exception chain: nexc plain length-prefixed strings tiling the tail.
  const char* exc = r + pos;
  for (uint32_t e = 0; e < nexc; ++e) {
    if (static_cast<size_t>(region_end - exc) < 4) {
      return false;
    }
    const uint32_t len = ReadBE32(exc);
    if (static_cast<size_t>(region_end - exc) - 4 < len) {
      return false;
    }
    exc += 4 + len;
  }
  if (exc != region_end) {
    return false;
  }
  out->n = n;
  out->nexc = nexc;
  out->nconf = nconf;
  out->nsym = nsym;
  out->ndir = ndir;
  out->stream_len = stream_len;
  out->exc = r + pos;
  return true;
}

// Bitmap helpers over the conformance bitmap, MSB-first per byte (the
// file-wide convention); identical arithmetic to the Template pair.
bool DStreamConforms(const DStreamRegion& t, uint32_t idx) {
  return ((t.bmp[idx >> 3] >> (7 - (idx & 7))) & 1) != 0;
}

uint32_t DStreamSetBefore(const DStreamRegion& t, uint32_t idx) {
  uint32_t set = 0;
  size_t w = 0;
  const size_t words = idx >> 6;
  for (; w < words; ++w) {
    uint64_t word = 0;
    std::memcpy(&word, t.bmp + (w * 8), sizeof(word));
    set += static_cast<uint32_t>(__builtin_popcountll(word));
  }
  for (size_t b = w * 8; b < idx / 8; ++b) {
    set += static_cast<uint32_t>(__builtin_popcount(t.bmp[b]));
  }
  for (uint32_t b = 0; b < (idx & 7); ++b) {
    set += static_cast<uint32_t>((t.bmp[idx / 8] >> (7 - b)) & 1);
  }
  return set;
}

// Locate the rank-th conforming record (0-based over conforming rows) and
// hand out its code bytes. Bounds-checked: a hostile restart table or a
// clen that runs past the stream fails closed.
bool DStreamRecordAt(const DStreamRegion& t, uint32_t rank, const char** codes,
                     uint32_t* clen) {
  if (rank >= t.nconf) {
    return false;
  }
  const uint32_t block = rank / kDStreamRestart;
  if (block >= t.ndir) {
    return false;
  }
  const uint32_t off = ReadBE32(t.dir + (static_cast<size_t>(block) * 4));
  if (off > t.stream_len) {
    return false;
  }
  const char* p = t.stream + off;
  const uint32_t in_block = rank % kDStreamRestart;
  for (uint32_t k = 0; k <= in_block; ++k) {
    if (p + 1 > t.stream + t.stream_len) {
      return false;
    }
    const uint32_t len = static_cast<uint8_t>(*p++);
    if (std::cmp_less(t.stream + t.stream_len - p, len)) {
      return false;
    }
    if (k == in_block) {
      *codes = p;
      *clen = len;
      return true;
    }
    p += len;
  }
  return false;
}

// Rebuild row idx's string. Returns false on a structural surprise; callers
// fail closed to "".
bool DStreamValueAt(const DStreamRegion& t, uint32_t idx, std::string* out) {
  if (idx >= t.n) {
    return false;
  }
  const uint32_t set_before = DStreamSetBefore(t, idx);
  if (!DStreamConforms(t, idx)) {
    // Rank among the exception strings = clear bits before idx.
    const uint32_t rank = idx - set_before;
    if (rank >= t.nexc) {
      return false;
    }
    const char* q = t.exc;
    for (uint32_t e = 0; e < rank; ++e) {
      q += 4 + ReadBE32(q);
    }
    const uint32_t len = ReadBE32(q);
    out->assign(q + 4, len);
    return true;
  }
  const uint32_t rank = set_before;  // conforming rows ahead of idx
  const char* codes = nullptr;
  uint32_t clen = 0;
  if (!DStreamRecordAt(t, rank, &codes, &clen)) {
    return false;
  }
  out->clear();
  out->reserve(clen);
  for (uint32_t i = 0; i < clen; ++i) {
    const uint32_t c = static_cast<uint8_t>(codes[i]);
    if (c == 0) {
      // Escape: the raw byte follows. A trailing escape with no byte is a
      // structural surprise -- the record walk proved the byte exists
      // inside the stream, but stay defensive.
      if (i + 1 >= clen) {
        return false;
      }
      out->push_back(codes[++i]);
    } else if (c <= t.nsym) {
      out->append(t.sym[c - 1], t.sym_len[c - 1]);
    } else {
      return false;  // code past the table: hostile or torn region
    }
  }
  return true;
}

// Encode `s` through the region's stored symbol table with the encoder's
// greedy longest-match rule (the match is unique -- symbols are distinct
// byte strings -- so encoder-side and read-side implementations always
// agree). Returns false only on an internal inconsistency; equal strings
// always produce equal code sequences, which is what makes the memcmp fold
// below exact.
bool DStreamEncodeNeedle(const DStreamRegion& t, std::string_view s,
                         std::string* out) {
  out->clear();
  size_t pos = 0;
  while (pos < s.size()) {
    const size_t max_l = std::min<size_t>(kDStreamMaxSymbolLen, s.size() - pos);
    size_t hit = 0;  // longest match length, 0 = none
    uint32_t hit_code = 0;
    // Linear scan over the (<= 255) symbol records; the needle is encoded
    // once per query, so the map-free walk wins on simplicity.
    for (uint32_t c = 0; c < t.nsym; ++c) {
      const size_t l = t.sym_len[c];
      if (l <= hit || l > max_l) {
        continue;  // keep only STRICTLY longer hits
      }
      if (s.compare(pos, l, t.sym[c], l) == 0) {
        hit = l;
        hit_code = c + 1;
      }
    }
    if (hit == 0) {
      out->push_back(static_cast<char>(0));  // escape
      out->push_back(s[pos]);
      pos += 1;
    } else {
      out->push_back(static_cast<char>(static_cast<uint8_t>(hit_code)));
      pos += hit;
    }
  }
  return true;
}

// Varchar value at local index idx (PLAIN/CONST/DICT/FSST/FRONT-CODE).
Value VarcharRegionAt(const char* r, Scheme s, uint32_t param, uint32_t n,
                      uint32_t idx, const char* region_end,
                      const FsstDecodeView* fsst_view) {
  const char* p = r;
  // Defense in depth: length chains are only trustworthy for validated
  // chunks. Never step past the region boundary -- return empty instead of
  // reading out of bounds on hostile bytes.
  switch (s) {
    case Scheme::kConst:
      break;  // single entry
    case Scheme::kPlain:
      for (uint32_t i = 0; i < idx && p + 4 <= region_end; ++i) {
        const uint32_t len = ReadBE32(p);
        if (p + 4 + len > region_end) {
          p = region_end;
          break;
        }
        p += 4 + len;
      }
      break;
    case Scheme::kDict:
    case Scheme::kOpDict: {
      // kOpDict shares kDict's byte layout (sorted dictionary, rank codes);
      // positionally walking the entries to `code` is the identical walk.
      // Mirror Int64RegionAt's kDict gates: the header and the packed-code
      // extent must be inside the region BEFORE UnpackBitAt. A hostile
      // ncodes (up to 2^16-1) derived cw up to 16 and made idx*cw reach
      // ~131KB past region_end for a trailing cell.
      if (r + 2 > region_end) {
        return Value(std::string());
      }
      const uint16_t ncodes = ReadBE16(r);
      if (ncodes == 0) {
        return Value(std::string());
      }
      const int cw = BitsNeeded(ncodes - 1);
      // Layout: [count 2B][packed codes ceil(rows*cw/8) B][dictionary].
      const size_t packed_bits =
          static_cast<size_t>(n) * static_cast<uint64_t>(cw);
      const size_t dict_base = (packed_bits + 7U) / 8U;
      if (r + 2 + dict_base > region_end) {
        return Value(std::string());
      }
      const uint64_t code = UnpackBitAt(
          r + 2, static_cast<uint64_t>(idx) * static_cast<uint64_t>(cw), cw);
      // A cw-wide code can encode values past ncodes (cw rounds up): clamp.
      if (code >= ncodes) {
        return Value(std::string());
      }
      const char* d = r + 2 + dict_base;
      for (uint16_t i = 0; i < code && d + 4 <= region_end; ++i) {
        const uint32_t l = ReadBE32(d);
        if (d + 4 + l > region_end) {
          return Value(std::string());
        }
        d += sizeof(uint32_t) + l;
      }
      p = d;
      break;
    }
    case Scheme::kFsst: {
      if (r == nullptr || region_end == nullptr || region_end < r || idx >= n) {
        return Value(std::string());
      }
      const auto region_len = static_cast<size_t>(region_end - r);
      const FsstDecodeMeta* meta =
          fsst_view != nullptr ? fsst_view->meta : nullptr;
      if (meta == nullptr || !meta->valid || meta->row_count != n) {
        return VarcharRegionAtFsstFallback(r, n, idx, region_end);
      }
      const size_t table_bytes = static_cast<size_t>(n) * 4;
      if (static_cast<size_t>(meta->offset_table) > region_len ||
          table_bytes > region_len - meta->offset_table ||
          static_cast<size_t>(meta->stream) > region_len ||
          static_cast<size_t>(meta->stream_len) > region_len - meta->stream ||
          (meta->symbol_count != 0 && (fsst_view->symbol_offsets == nullptr ||
                                       fsst_view->symbol_lengths == nullptr))) {
        return VarcharRegionAtFsstFallback(r, n, idx, region_end);
      }
      const uint16_t nsym = meta->symbol_count;
      const uint32_t tsl = meta->stream_len;
      const char* otable = r + meta->offset_table;
      const char* stream = r + meta->stream;
      const uint32_t code_off =
          ReadBE32(otable + (static_cast<size_t>(idx) * 4));
      const uint32_t next_off =
          (idx + 1 < n) ? ReadBE32(otable + (static_cast<size_t>(idx + 1) * 4))
                        : tsl;
      if (code_off > next_off || next_off > tsl) {
        return Value(std::string());
      }
      std::string out;
      const auto encoded_len = static_cast<size_t>(next_off - code_off);
      if (encoded_len > out.capacity() && encoded_len <= 65536) {
        out.reserve(encoded_len);
      }
      const auto* cp = reinterpret_cast<const uint8_t*>(stream + code_off);
      const auto* end = reinterpret_cast<const uint8_t*>(stream + next_off);
      while (cp < end) {
        const uint8_t code = *cp++;
        if (code == 0) {
          if (cp >= end) {
            break;
          }
          out.push_back(static_cast<char>(*cp++));
        } else if (code <= nsym) {
          if (fsst_view->symbol_offsets == nullptr ||
              fsst_view->symbol_lengths == nullptr ||
              std::cmp_greater_equal(code - 1, nsym)) {
            return Value(std::string());
          }
          const uint32_t soff = fsst_view->symbol_offsets[code - 1];
          const uint8_t slen = fsst_view->symbol_lengths[code - 1];
          if (static_cast<size_t>(soff) > region_len ||
              slen > region_len - soff) {
            return Value(std::string());
          }
          out.append(r + soff, slen);
        }
      }
      return Value(std::move(out));
    }
    case Scheme::kFrontCode: {
      // Restart-chain decode: jump to the entry's block, then replay the
      // plen chain forward. Every extent is bounded by the region; a
      // hostile plen (past the chained prefix) or slen (past the stream)
      // fails closed to "" exactly like the other varchar clamps.
      const uint32_t re = param & 0x7FFFU;
      if (re == 0 || r + 6 > region_end) {
        return Value(std::string());
      }
      const uint32_t nrestart = ReadBE16(r);
      const uint32_t stream_len = ReadBE32(r + 2);
      const char* rtable = r + 6;
      if (rtable + (static_cast<size_t>(nrestart) * 4) > region_end) {
        return Value(std::string());
      }
      const char* stream = rtable + (static_cast<size_t>(nrestart) * 4);
      if (stream + stream_len > region_end) {
        return Value(std::string());
      }
      const uint32_t block = idx / re;
      if (block >= nrestart) {
        return Value(std::string());
      }
      const uint32_t ro = ReadBE32(rtable + (static_cast<size_t>(block) * 4));
      if (ro > stream_len) {
        return Value(std::string());
      }
      const char* send = stream + stream_len;
      const char* q = stream + ro;
      std::string cur;
      for (uint32_t i = block * re; i <= idx; ++i) {
        // One 4B header load covers both halves ([plen u16][slen u16] BE);
        // its extent check subsumes the bare q+4 gate.
        if (q + 4 > send) {
          return Value(std::string());
        }
        const uint32_t hdr = ReadBE32(q);
        const uint32_t plen = hdr >> 16;
        const uint32_t slen = hdr & 0xFFFFU;
        if (plen > cur.size() || slen > static_cast<uint64_t>(send - q) - 4U) {
          return Value(std::string());
        }
        cur.resize(plen);
        cur.append(q + 4, slen);
        q += 4 + slen;
      }
      return Value(std::move(cur));
    }
    case Scheme::kDictX: {
      // [d u16][code_scheme u8][code_param u32][clen u32][codes region: n]
      // [pool_scheme u8][pool]. Codes come from the inner region; pool 0 is
      // the flat entry list (same walk as kDict), pool 15 is an FSST region
      // whose "rows" are the dictionary entries.
      if (r + 11 > region_end) {
        return Value(std::string());
      }
      const uint16_t dx_d = ReadBE16(r);
      if (dx_d == 0) {
        return Value(std::string());
      }
      const auto dx_cs = static_cast<uint8_t>(r[2]);
      const uint32_t dx_cparam = ReadBE32(r + 3);
      const uint64_t dx_clen = ReadBE32(r + 7);
      const char* dx_creg = r + 11;
      if (std::cmp_greater(dx_clen, region_end - dx_creg)) {
        return Value(std::string());
      }
      const char* dx_pool_hdr = dx_creg + dx_clen;
      if (dx_pool_hdr + 1 > region_end) {
        return Value(std::string());
      }
      if (!InnerSchemeOk(dx_cs)) {
        return Value(std::string());
      }
      const auto dx_code = static_cast<uint64_t>(Int64RegionAt(
          dx_creg, static_cast<Scheme>(dx_cs), dx_cparam, n, idx, dx_pool_hdr));
      if (dx_code >= dx_d) {
        return Value(std::string());
      }
      const auto dx_ps = static_cast<uint8_t>(dx_pool_hdr[0]);
      const char* dx_pool = dx_pool_hdr + 1;
      if (dx_ps == static_cast<uint8_t>(Scheme::kFsst)) {
        // Ordinary FSST region over the dictionary entries (kFsst is a
        // leaf, so this recursion is depth-1 bounded).
        if (dx_pool + 2 > region_end) {
          return Value(std::string());
        }
        return VarcharRegionAt(dx_pool, Scheme::kFsst, ReadBE16(dx_pool), dx_d,
                               static_cast<uint32_t>(dx_code), region_end);
      }
      if (dx_ps != 0) {
        return Value(std::string());
      }
      const char* dd = dx_pool;
      for (uint64_t i = 0; i < dx_code && dd + 4 <= region_end; ++i) {
        const uint32_t l = ReadBE32(dd);
        if (dd + 4 + l > region_end) {
          return Value(std::string());
        }
        dd += sizeof(uint32_t) + l;
      }
      p = dd;
      break;
    }
    case Scheme::kTemplate: {
      // One shared parse (also used by the EQ kernel and ValidateWalk),
      // then either the digit-plane reconstruction or the exception chain.
      TemplateRegion t;
      if (!ParseTemplateRegion(r, n, param, region_end, &t)) {
        return Value(std::string());
      }
      std::string out;
      if (!TemplateValueAt(t, idx, &out)) {
        return Value(std::string());
      }
      return Value(std::move(out));
    }
    case Scheme::kDStream: {
      // One shared parse (also used by the EQ/NE fold and ValidateWalk),
      // then either the code-record expansion or the exception chain.
      DStreamRegion t;
      if (!ParseDStreamRegion(r, n, param, region_end, &t)) {
        return Value(std::string());
      }
      std::string out;
      if (!DStreamValueAt(t, idx, &out)) {
        return Value(std::string());
      }
      return Value(std::move(out));
    }
    default:
      return {};
  }
  if (p + 4 > region_end) {
    return Value(std::string());
  }
  const uint32_t len = ReadBE32(p);
  if (p + 4 + len > region_end) {
    return Value(std::string());
  }
  // Empty varchars must decode as empty kVarChar values, not as nulls --
  // all-empty columns (CONST) and embedded empties (PLAIN/DICT) hit this.
  if (len == 0) {
    return Value(std::string());
  }
  return Value(std::string(p + sizeof(uint32_t), len));
}

// First local index whose logical value >= key; false when all < key.
bool RegionLowerBound(const char* r, Scheme s, uint32_t param, uint32_t n,
                      int64_t key, uint32_t* pos, const char* region_end,
                      const uint32_t* ef_dir) {
  switch (s) {
    case Scheme::kPlain:
    case Scheme::kConst:
    case Scheme::kDict:
    case Scheme::kOpDict:
    case Scheme::kForBp:
    case Scheme::kBitmap:
    case Scheme::kBitWeave:
    case Scheme::kPfor:
    case Scheme::kFastPfor:
    case Scheme::kDeltaFastPfor:
    case Scheme::kEliasFano:
    case Scheme::kAlp:
    case Scheme::kFreq:
    case Scheme::kTopk:
    case Scheme::kDictX:
    case Scheme::kArith:
    case Scheme::kSparse:
    case Scheme::kPla:
    case Scheme::kMod:
    case Scheme::kLane:
    case Scheme::kAlpRdTans:
    case Scheme::kPatas:
    case Scheme::kChimp128: {
      // Random-accessible: plain binary search over the decoder. The hot
      // schemes go through the compact compare-chain dispatch (Int64AtFast):
      // the generic 40-way switch's cold arms cost an I-cache stall per
      // probe on this ~log2(n)-iteration loop.
      uint32_t lo = 0, hi = n;
      while (lo < hi) {
        const uint32_t mid = lo + ((hi - lo) / 2);
        if (Int64AtFast(r, s, param, n, mid, region_end, ef_dir) < key) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      *pos = lo;
      return lo < n;
    }
    case Scheme::kRleDelta: {
      RleDeltaRegion parsed;
      if (n == 0 || !ParseRleDeltaRegion(r, n, param, region_end, &parsed)) {
        *pos = n;
        return false;
      }
      uint32_t lo = 0;
      uint32_t hi = n;
      while (lo < hi) {
        const uint32_t mid = lo + ((hi - lo) / 2);
        if (RleDeltaValueAt(parsed, mid) < key) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      *pos = lo;
      return lo < n;
    }
    case Scheme::kBp128: {
      Bp128Region parsed;
      if (n == 0 || !ParseBp128Region(r, n, param, region_end, &parsed)) {
        *pos = n;
        return false;
      }
      uint32_t lo = 0;
      uint32_t hi = n;
      while (lo < hi) {
        const uint32_t mid = lo + ((hi - lo) / 2);
        if (Bp128ValueAt(parsed, mid) < key) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      *pos = lo;
      return lo < n;
    }
    case Scheme::kRleBp: {
      RleBpRegion p;
      if (n == 0 || !ParseRleBpRegion(r, n, param, region_end, &p)) {
        *pos = n;
        return false;
      }
      uint64_t row = 0;
      for (uint32_t run = 0; run < p.runs; ++run) {
        const int64_t value = RleBpValueAt(p, run);
        if (value >= key) {
          *pos = static_cast<uint32_t>(row);
          return row < n;
        }
        row += RleBpLengthAt(p, run);
      }
      *pos = n;
      return false;
    }
    case Scheme::kRleIdx: {
      // The one run-length arm that binary searches: the run values are sorted
      // (monotone-input gate), so the first run at-or-after `key` is O(log
      // runs) and its row index is a restart lookup. The kRle / kRleBp / kRle8
      // / kRleDict / kRleX arms above all walk every run instead.
      RleIdxRegion p;
      if (n == 0 || !ParseRleIdxRegion(r, n, param, region_end, &p)) {
        *pos = n;
        return false;
      }
      const uint32_t run = RleIdxLowerBound(p, key);
      const uint32_t row = RleIdxRowBefore(p, run);
      *pos = row > n ? n : row;
      return *pos < n;
    }
    case Scheme::kStreamVByte: {
      // Not order-aware: the values are stored in row order, so the answer is
      // a plain lower-bound bisection. It still gets its OWN arm rather than
      // joining the generic list above, because that list re-enters
      // Int64RegionAt on every probe and Int64RegionAt re-runs
      // ParseStreamVByteRegion -- a full O(n) width walk. Parsing once here
      // makes the seek O(log n) probes over an O(1) value read instead.
      StreamVByteRegion p;
      if (n == 0 || !ParseStreamVByteRegion(r, n, param, region_end, &p)) {
        *pos = n;
        return false;
      }
      const uint32_t lo = StreamVByteLowerBound(p, key);
      *pos = lo;
      return lo < n;
    }
    case Scheme::kRle: {
      // u64 extent math: a hostile len wrapped the uint32 accumulator and
      // produced an out-of-range *pos (or a regressed walk) — mirror the
      // fix in Int64RegionAt's kRle arm.
      // An empty row group (n == 0) must fail closed: the run walk below
      // would otherwise report a hit at pos 0 for the first run value, and
      // PointLookup would then compare key 0 against Int64RegionAt's
      // out-of-range 0 and falsely match. Every other scheme's generic arm
      // already returns lo < n (false when n == 0).
      if (n == 0) {
        *pos = 0;
        return false;
      }
      uint64_t acc = 0;
      const char* p = r + 4;
      for (uint32_t i = 0; i < param; ++i) {
        // The run walk reads 12B per run; a hostile param used to march
        // gigabytes past the region (the region_end the caller supplied
        // was ignored on this path). Mirror Int64RegionAt's gate.
        if (region_end != nullptr && p + 12 > region_end) {
          break;
        }
        const auto v = static_cast<int64_t>(ReadBE64(p));
        const uint64_t len = ReadBE32(p + 8);
        if (v >= key) {
          // A prior hostile run length can push acc past n: "found at n" is
          // past-the-end (Int64RegionAt would return its out-of-range 0 and
          // PointLookup would phantom-match key 0 / hand back the next
          // group's first row). Fail closed; well-formed regions always hit
          // with acc < n.
          if (acc >= n) {
            *pos = n;
            return false;
          }
          *pos = static_cast<uint32_t>(acc);
          return true;
        }
        acc += len;
        p += 12;
      }
      *pos = n;
      return false;
    }
    case Scheme::kRleDict:
    case Scheme::kOpRle: {
      // Run walk with dictionary dereference: the run value is dict[code],
      // everything else mirrors the kRle arm above (hostile-len u64 math,
      // empty-cell fail-closed, acc >= n guard).
      if (n == 0) {
        *pos = 0;
        return false;
      }
      if (region_end != nullptr && r + 2 > region_end) {
        *pos = n;
        return false;
      }
      const uint32_t d = ReadBE16(r);
      if (d == 0) {
        *pos = n;
        return false;
      }
      const int cb = (BitsNeeded(d - 1) + 7) / 8;
      const char* runs_hdr = r + 2 + (static_cast<size_t>(d) * 8);
      if (region_end != nullptr && runs_hdr + 4 > region_end) {
        *pos = n;
        return false;
      }
      const uint32_t runs = ReadBE32(runs_hdr);
      if (region_end != nullptr &&
          runs_hdr + 4 +
                  (static_cast<size_t>(runs) * (static_cast<size_t>(cb) + 4)) >
              region_end) {
        *pos = n;
        return false;
      }
      const char* dict = r + 2;
      const char* q = runs_hdr + 4;
      uint64_t acc = 0;
      for (uint32_t i = 0; i < runs; ++i) {
        if (region_end != nullptr &&
            q + static_cast<size_t>(cb) + 4 > region_end) {
          break;
        }
        uint64_t code = 0;
        for (int b = 0; b < cb; ++b) {
          code =
              (code << 8) | static_cast<uint64_t>(static_cast<uint8_t>(q[b]));
        }
        const int64_t v =
            (code >= d) ? 0
                        : static_cast<int64_t>(
                              ReadBE64(dict + (static_cast<size_t>(code) * 8)));
        const uint64_t len = ReadBE32(q + cb);
        if (v >= key) {
          if (acc >= n) {
            *pos = n;
            return false;
          }
          *pos = static_cast<uint32_t>(acc);
          return true;
        }
        acc += len;
        q += static_cast<size_t>(cb) + 4;
      }
      *pos = n;
      return false;
    }
    case Scheme::kDeltaFp: {
      // Empty cell: the header-only extent checks below cannot validate a
      // checkpoint read, and returning "found at 0" sent PointLookup chasing
      // an Int64RegionAt the n==0 gate then rejected -- a phantom key hit.
      // Mirror the kRle arm's explicit guard.
      if (n == 0) {
        *pos = 0;
        return false;
      }
      // Jump to the LAST checkpoint strictly below the key: guarantees every
      // skipped prefix row is < key even when duplicates straddle the
      // checkpoint boundary.
      const uint32_t cks =
          (n + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery;
      // Header + checkpoint-table extent before any read, and the delta
      // walk bound: this path used to ignore region_end entirely (hostile
      // n/param walked the reads far past the region).
      if (region_end != nullptr &&
          (r + 8 + (static_cast<size_t>(cks) * 8) > region_end ||
           r + 8 + (static_cast<size_t>(cks) * 8) +
                   ((static_cast<size_t>(n - 1) * param + 7) / 8) >
               region_end)) {
        *pos = n;
        return false;
      }
      uint32_t ci = 0;
      while (ci + 1 < cks) {
        const auto next_ck = static_cast<int64_t>(
            ReadBE64(r + 8 + (static_cast<size_t>(ci + 1) * 8)));
        if (next_ck >= key) {
          break;
        }
        ++ci;
      }
      uint64_t v = ReadBE64(r + 8 + (static_cast<size_t>(ci) * 8));
      uint32_t start = ci * kDeltaCheckpointEvery;
      const auto sv0 = static_cast<int64_t>(v);
      if (sv0 >= key) {
        *pos = start;
        return true;
      }
      const char* packed = r + 8 + (static_cast<size_t>(cks) * 8);
      for (uint32_t t = start + 1; t < n; ++t) {
        v += UnpackBitAt(packed, static_cast<uint64_t>(t - 1) * param,
                         static_cast<int>(param));
        const auto sv = static_cast<int64_t>(v);
        if (sv >= key) {
          *pos = t;
          return true;
        }
      }
      *pos = n;
      return false;
    }
    case Scheme::kFsst:
    case Scheme::kFrontCode:
    case Scheme::kTemplate:
    case Scheme::kDStream:
      // Varchar/non-numeric schemes: no int64 lower bound to speak of.
      break;
  }
  return false;
}

}  // namespace tinylamb::pax_detail
