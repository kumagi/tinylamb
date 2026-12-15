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
// (kPlain/kConst/kBitWeave here). The canonical arms stay inline in
// the switch so every Int64RegionAt caller (binary-search fallbacks,
// bulk scans, RegionLowerBound) keeps the tuned single-function codegen;
// the row-reassembly path goes through Int64AtFast -> helpers instead. When
// changing an arm, change both.
// Canonical Int64RegionAt kPlain arm, split out for the row path.
int64_t Int64AtPlain(const char* r, uint32_t /*unused*/, uint32_t /*unused*/,
                     uint32_t idx, const char* region_end) {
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
                     uint32_t /*unused*/, const char* region_end) {
  if (region_end != nullptr && r + 8 > region_end) {
    return 0;
  }
  return static_cast<int64_t>(ReadBE64(r));
}

// Shared FOR-byte decoder for random access and row reassembly.
int64_t Int64AtForBp(const char* r, uint32_t param, uint32_t /*unused*/,
                     uint32_t idx, const char* region_end) {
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
                        uint32_t idx, const char* region_end) {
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

// Row-reassembly dispatch (ReadRowIntoImpl): a scan's per-column scheme is
// loop-invariant, so this compare chain predicts perfectly.
int64_t Int64AtFast(const char* r, Scheme s, uint32_t param, uint32_t n,
                    uint32_t idx, const char* region_end) {
  if (UNLIKELY(n == 0 || idx >= n)) {
    return 0;  // canonical entry guard
  }
  switch (s) {
    case Scheme::kBitWeave:
      return Int64AtBitWeave(r, param, n, idx, region_end);
    case Scheme::kPlain:
      return Int64AtPlain(r, param, n, idx, region_end);
    case Scheme::kForBp:
      return Int64AtForBp(r, param, n, idx, region_end);
    case Scheme::kConst:
      return Int64AtConst(r, param, n, idx, region_end);
    default:
      return Int64RegionAt(r, s, param, n, idx, region_end);
  }
}

int64_t Int64RegionAt(const char* r, Scheme s, uint32_t param, uint32_t n,
                      uint32_t idx, const char* region_end) {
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
    case Scheme::kForBp:
      return Int64AtForBp(r, param, n, idx, region_end);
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
      // as 0.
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
      // Full exception extent before the walk.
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
    case Scheme::kFsst:
      break;  // varchar-only scheme: never stored for an int64 column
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
  if (s == Scheme::kChimp128) {
    const auto zero = [&] { std::fill(out, out + n, 0); };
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

// Varchar value at local index idx (PLAIN/CONST/DICT/OP-DICT/FSST).
Value VarcharRegionAt(const char* r, Scheme s, uint32_t /*param*/, uint32_t n,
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
                      int64_t key, uint32_t* pos, const char* region_end) {
  switch (s) {
    case Scheme::kPlain:
    case Scheme::kConst:
    case Scheme::kDict:
    case Scheme::kOpDict:
    case Scheme::kForBp:
    case Scheme::kBitWeave:
    case Scheme::kAlp:
    case Scheme::kChimp128: {
      // Random-accessible: plain binary search over the decoder. The hot
      // schemes go through the compact compare-chain dispatch (Int64AtFast).
      uint32_t lo = 0, hi = n;
      while (lo < hi) {
        const uint32_t mid = lo + ((hi - lo) / 2);
        if (Int64AtFast(r, s, param, n, mid, region_end) < key) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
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
      // Varchar/non-numeric scheme: no int64 lower bound to speak of.
      break;
  }
  return false;
}

}  // namespace tinylamb::pax_detail
