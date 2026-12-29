/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Hot-path runtime helpers compiled to LLVM bitcode (.bc) at build time and
// selectively linked + inlined into JIT modules (A7-2).
//
// Invariants:
//  - Compiled with -O2 -fno-exceptions -fno-rtti -fno-fast-math
//    -fno-associative-math -ffp-contract=off -fno-math-errno
//    -fno-stack-protector -DNDEBUG.
//  - Zero fast-math flags, zero ptrtoint/inttoptr, zero heap allocations.
//  - Cold fallback routines (allocation, normalization, non-ASCII collation)
//    remain external `[[clang::preserve_most]]` declarations resolved by ORC
//    `absoluteSymbols` so hot JIT loops incur zero caller-saved register spill.

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "common/hash.hpp"
#include "common/string_util.hpp"
#include "expression/exact_sum.hpp"
#include "expression/in_expression.hpp"
#include "expression/phys_type.hpp"

#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
#define TINYLAMB_BC_COLD_CC [[clang::preserve_most]] [[gnu::cold]]
#else
#define TINYLAMB_BC_COLD_CC [[gnu::cold]]
#endif

#define TINYLAMB_BC_HOT [[gnu::always_inline]]

extern "C" {

// External cold fallbacks registered via ORC `absoluteSymbols` in
// `expression/jit_helpers.cpp`.
TINYLAMB_BC_COLD_CC uint64_t TinylambExactAddBits(tinylamb::ExactF64Sum* dst,
                                                  uint64_t bits,
                                                  uint64_t valid) noexcept;
TINYLAMB_BC_COLD_CC uint64_t TinylambExactAddWindow3(tinylamb::ExactF64Sum* dst,
                                                     int32_t w0, int64_t l0,
                                                     int64_t l1, int64_t l2,
                                                     uint32_t flags) noexcept;
TINYLAMB_BC_COLD_CC [[gnu::pure]] int32_t TinylambMemcmp(const void* lhs,
                                                         const void* rhs,
                                                         size_t len) noexcept;

namespace {

// Standard-layout mirror of ExactF64Sum verified against ExactF64Sum::Layout
// at compile time so the bitcode fast path never duplicates magic offsets.
struct ExactF64SumRaw {
  int64_t local[5];
  int64_t* wide_digits;
  uint32_t pending;
  int8_t base;
  int8_t last;
  uint8_t flags;
  uint8_t pad;
};
static_assert(sizeof(ExactF64SumRaw) == sizeof(tinylamb::ExactF64Sum));
static_assert(offsetof(ExactF64SumRaw, local) ==
              tinylamb::ExactF64Sum::Layout::digits);
static_assert(offsetof(ExactF64SumRaw, wide_digits) ==
              tinylamb::ExactF64Sum::Layout::wide);
static_assert(offsetof(ExactF64SumRaw, pending) ==
              tinylamb::ExactF64Sum::Layout::pending);
static_assert(offsetof(ExactF64SumRaw, base) ==
              tinylamb::ExactF64Sum::Layout::base);
static_assert(offsetof(ExactF64SumRaw, last) ==
              tinylamb::ExactF64Sum::Layout::last);
static_assert(offsetof(ExactF64SumRaw, flags) ==
              tinylamb::ExactF64Sum::Layout::flags);
static_assert(sizeof(tinylamb::StringSlice) == 16);
static_assert(offsetof(tinylamb::StringSlice, length) == 0);
static_assert(offsetof(tinylamb::StringSlice, prefix) == 4);
static_assert(offsetof(tinylamb::StringSlice, tail) == 8);
static_assert(tinylamb::StringSlice::kInlineLimit == 12);

inline uint64_t LoadU64(const void* p) noexcept {
  uint64_t v = 0;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

}  // namespace

// ---------------------------------------------------------------------------
// 1. ExactF64Sum hot-path inlinable helpers (strictly bit-exact, zero FMF)
// ---------------------------------------------------------------------------

TINYLAMB_BC_HOT uint64_t TinylambBcExactAddBits(tinylamb::ExactF64Sum* dst,
                                                uint64_t bits,
                                                uint64_t valid) noexcept {
  if (!valid) return 1;
  auto* raw = reinterpret_cast<ExactF64SumRaw*>(dst);
  const uint64_t shift = ((bits >> 52U) & 0x7FFULL) - 1ULL;
  const uint64_t word = shift >> 5U;
  const uint64_t base = static_cast<uint64_t>(static_cast<uint8_t>(raw->base));
  const uint64_t last = static_cast<uint64_t>(static_cast<uint8_t>(raw->last));
  const uint32_t pending = raw->pending;
  // Normal in-window fast path (1 branch; empty window has base == 255).
  if (shift < 2046ULL && word >= base && word <= last &&
      pending + 1U < tinylamb::ExactF64Sum::Layout::carry) [[likely]] {
    raw->pending = pending + 1U;
    raw->flags |= tinylamb::ExactF64Sum::Layout::finite;
    int64_t* l = (raw->wide_digits != nullptr ? raw->wide_digits : raw->local) +
                 (word - base);
    const uint64_t m =
        (bits & ((uint64_t{1} << 52U) - 1ULL)) | (uint64_t{1} << 52U);
    const int64_t sign_mask = static_cast<int64_t>(bits) >> 63U;
    const int64_t signed_m = (static_cast<int64_t>(m) ^ sign_mask) - sign_mask;
    const uint64_t off = shift & 31ULL;
    l[0] += static_cast<int64_t>(
        static_cast<uint32_t>(static_cast<uint64_t>(signed_m) << off));
    l[1] += signed_m >> (32U - off);
    return 1;
  }
  if ((bits << 1U) == 0ULL) {
    const uint8_t zf =
        static_cast<int64_t>(bits) < 0
            ? tinylamb::ExactF64Sum::kFlagSeen
            : static_cast<uint8_t>(tinylamb::ExactF64Sum::kFlagSeen |
                                   tinylamb::ExactF64Sum::kFlagNonNegativeZero);
    raw->flags |= zf;
    return 1;
  }
  return TinylambExactAddBits(dst, bits, 1);
}

TINYLAMB_BC_HOT uint64_t TinylambBcExactAddWindow3(tinylamb::ExactF64Sum* dst,
                                                   int32_t w0, int64_t l0,
                                                   int64_t l1, int64_t l2,
                                                   uint32_t flags) noexcept {
  auto* raw = reinterpret_cast<ExactF64SumRaw*>(dst);
  if ((l0 | l1 | l2) == 0) [[unlikely]] {
    raw->flags |= static_cast<uint8_t>(flags);
    return 1;
  }
  const int64_t base = static_cast<int64_t>(raw->base);
  const int64_t last = static_cast<int64_t>(raw->last);
  // Fast path: already covered inline (or wide), zero pending carries, and
  // inline 5-limb carry stays self-contained when not wide.
  if (raw->wide_digits == nullptr && raw->pending == 0U && raw->base >= 0 &&
      base <= w0 && w0 + 1 <= last && (w0 - base) <= 2) [[likely]] {
    int64_t* d = raw->local;
    const int64_t idx = static_cast<int64_t>(w0) - base;
    d[idx] += l0;
    d[idx + 1] += l1;
    d[idx + 2] += l2;
    raw->flags |= static_cast<uint8_t>(flags);
    // Single-pass base-2^32 carry normalization over the 5 inline limbs.
    constexpr int64_t kDigit = int64_t{1} << 32U;
    for (int i = 0; i < 4; ++i) {
      const int64_t c = d[i] >> 32U;
      d[i] -= c * kDigit;
      d[i + 1] += c;
    }
    return 1;
  }
  return TinylambExactAddWindow3(dst, w0, l0, l1, l2, flags);
}

// ---------------------------------------------------------------------------
// 2. Unified K14 Hash helpers (bit-identical to common/hash.hpp)
// ---------------------------------------------------------------------------

TINYLAMB_BC_HOT uint64_t TinylambBcHashInt64(int64_t key) noexcept {
  return tinylamb::HashInt64(key);
}

TINYLAMB_BC_HOT uint64_t TinylambBcHashCombine64(uint64_t h1,
                                                 uint64_t h2) noexcept {
  const uint64_t mix = (h2 + 0x9E3779B97F4A7C15ULL) + ((h1 << 6U) + (h1 >> 2U));
  return h1 ^ mix;
}

TINYLAMB_BC_HOT uint64_t TinylambBcHashBytes(const void* data, uint64_t len,
                                             uint64_t seed) noexcept {
  return tinylamb::hash_detail::HashBytes64Impl<false>(data, len, seed);
}

TINYLAMB_BC_HOT uint64_t TinylambBcHashBytesAsciiCi(const void* data,
                                                    uint64_t len,
                                                    uint64_t seed) noexcept {
  return tinylamb::hash_detail::HashBytes64Impl<true>(data, len, seed);
}

TINYLAMB_BC_HOT uint64_t TinylambBcHashSlice(const tinylamb::StringSlice* s,
                                             uint64_t seed) noexcept {
  const uint32_t len = s->length;
  const void* ptr =
      len <= tinylamb::StringSlice::kInlineLimit ? s->prefix : s->tail.ptr;
  return tinylamb::hash_detail::HashBytes64Impl<false>(ptr, len, seed);
}

// ---------------------------------------------------------------------------
// 3. StringSlice fast inline comparisons (zero ptrtoint, zero allocations)
// ---------------------------------------------------------------------------

TINYLAMB_BC_HOT uint64_t
TinylambBcSliceEq(const tinylamb::StringSlice* lhs,
                  const tinylamb::StringSlice* rhs) noexcept {
  const uint64_t l0 = LoadU64(lhs);
  const uint64_t r0 = LoadU64(rhs);
  if (l0 != r0) return 0;
  const uint32_t len = lhs->length;
  if (len <= tinylamb::StringSlice::kInlineLimit) {
    const uint64_t l1 = LoadU64(reinterpret_cast<const char*>(lhs) + 8);
    const uint64_t r1 = LoadU64(reinterpret_cast<const char*>(rhs) + 8);
    return l1 == r1 ? 1ULL : 0ULL;
  }
  if (lhs->tail.ptr == nullptr || rhs->tail.ptr == nullptr) return 0ULL;
  return TinylambMemcmp(lhs->tail.ptr + 4, rhs->tail.ptr + 4, len - 4U) == 0
             ? 1ULL
             : 0ULL;
}

TINYLAMB_BC_HOT int32_t
TinylambBcSliceCmp(const tinylamb::StringSlice* lhs,
                   const tinylamb::StringSlice* rhs) noexcept {
  const uint32_t llen = lhs->length;
  const uint32_t rlen = rhs->length;
  // Compare 4-byte prefix in big-endian order first (resolves >95% of pairs).
  uint32_t lp = 0;
  uint32_t rp = 0;
  std::memcpy(&lp, lhs->prefix, 4);
  std::memcpy(&rp, rhs->prefix, 4);
  const uint32_t lbe =
      std::endian::native == std::endian::little ? __builtin_bswap32(lp) : lp;
  const uint32_t rbe =
      std::endian::native == std::endian::little ? __builtin_bswap32(rp) : rp;
  if (lbe != rbe) {
    return lbe < rbe ? -1 : 1;
  }
  const uint32_t min_len = llen < rlen ? llen : rlen;
  if (min_len > 4U) {
    const char* ldata = llen <= tinylamb::StringSlice::kInlineLimit
                            ? lhs->prefix
                            : lhs->tail.ptr;
    const char* rdata = rlen <= tinylamb::StringSlice::kInlineLimit
                            ? rhs->prefix
                            : rhs->tail.ptr;
    if (ldata == nullptr || rdata == nullptr) return 0;
    const int32_t c = TinylambMemcmp(ldata + 4, rdata + 4, min_len - 4U);
    if (c != 0) return c < 0 ? -1 : 1;
  }
  return llen < rlen ? -1 : (llen > rlen ? 1 : 0);
}

// Fast ASCII case-insensitive equality (`und:ci`). Returns 1 (equal),
// 0 (not equal), or 2 (non-ASCII encountered — caller falls back to ICU).
TINYLAMB_BC_HOT uint64_t
TinylambBcSliceAsciiEqCi(const tinylamb::StringSlice* lhs,
                         const tinylamb::StringSlice* rhs) noexcept {
  const uint32_t len = lhs->length;
  if (len != rhs->length) return 0;
  if (len == 0U) return 1;
  const char* lp =
      len <= tinylamb::StringSlice::kInlineLimit ? lhs->prefix : lhs->tail.ptr;
  const char* rp =
      len <= tinylamb::StringSlice::kInlineLimit ? rhs->prefix : rhs->tail.ptr;
  if (lp == nullptr || rp == nullptr) return 2;
  uint32_t i = 0;
  for (; i + 8U <= len; i += 8U) {
    const uint64_t lw = LoadU64(lp + i);
    const uint64_t rw = LoadU64(rp + i);
    if (((lw | rw) & 0x8080808080808080ULL) != 0ULL) [[unlikely]] {
      return 2;
    }
    if (tinylamb::AsciiToLowerWord(lw) != tinylamb::AsciiToLowerWord(rw)) {
      return 0;
    }
  }
  for (; i < len; ++i) {
    const unsigned char lc = static_cast<unsigned char>(lp[i]);
    const unsigned char rc = static_cast<unsigned char>(rp[i]);
    if (((lc | rc) & 0x80U) != 0U) [[unlikely]] {
      return 2;
    }
    if (tinylamb::AsciiToLower(static_cast<char>(lc)) !=
        tinylamb::AsciiToLower(static_cast<char>(rc))) {
      return 0;
    }
  }
  return 1;
}

// ---------------------------------------------------------------------------
// 4. CompiledInPhysicalView fast inline probe (0=false, 1=true, 2=null, 3=fb)
// ---------------------------------------------------------------------------

TINYLAMB_BC_HOT uint64_t TinylambBcProbeInInt64(
    const tinylamb::CompiledInPhysicalView* view, int64_t val) noexcept {
  using V = tinylamb::CompiledInPhysicalView;
  if (view == nullptr) return 3ULL;
  const uint64_t miss = view->has_null != 0ULL ? 2ULL : 0ULL;
  if (val < view->min_val || val > view->max_val) return miss;
  const uint64_t k = view->kind;
  if (k == V::kMask64) {
    const uint64_t off =
        static_cast<uint64_t>(val) - static_cast<uint64_t>(view->min_val);
    if (off >= 64ULL) return miss;
    return ((view->mask_or_count >> off) & 1ULL) != 0ULL ? 1ULL : miss;
  }
  if (k == V::kInlineInt) {
    const uint64_t n = view->mask_or_count;
    if (n > V::kMaxInlineKeys) return 3ULL;
    for (uint64_t i = 0; i < n; ++i) {
      if (view->inline_keys[i] == val) return 1ULL;
    }
    return miss;
  }
  if (k == V::kBitset) {
    if (view->bitset == nullptr) return 3ULL;
    const uint64_t off =
        static_cast<uint64_t>(val) - static_cast<uint64_t>(view->min_val);
    const uint64_t word = view->bitset[off >> 6U];
    return ((word >> (off & 63ULL)) & 1ULL) != 0ULL ? 1ULL : miss;
  }
  if (k == V::kIntHash) {
    if (view->hash_occupied == nullptr || view->hash_keys == nullptr) {
      return 3ULL;
    }
    const uint64_t mask = view->mask_or_count;
    // Matches CompiledInConstantSet::ProbeInt64 (expression/in_expression.cpp).
    uint64_t slot = tinylamb::Fmix64(static_cast<uint64_t>(val)) & mask;
    for (uint64_t probes = 0; probes <= mask; ++probes) {
      if (view->hash_occupied[slot] == 0U) return miss;
      if (view->hash_keys[slot] == val) return 1ULL;
      slot = (slot + 1ULL) & mask;
    }
    return miss;
  }
  return 3ULL;
}

// ---------------------------------------------------------------------------
// 5. Decimal64 exact register arithmetic (half-away-from-zero rounding)
// ---------------------------------------------------------------------------

// Computes round_half_away(a * b / scale_div) with exact 128-bit intermediate.
// Returns 1 on success (writing *out), 0 on INT64 overflow.
TINYLAMB_BC_HOT uint64_t TinylambBcDec64MulDiv(int64_t a, int64_t b,
                                               int64_t scale_div,
                                               int64_t* out) noexcept {
  if (scale_div <= 0 || out == nullptr) return 0;
  __extension__ using I128 = __int128;
  __extension__ using U128 = unsigned __int128;
  const I128 prod = static_cast<I128>(a) * static_cast<I128>(b);
  const bool neg = prod < 0;
  const U128 mag =
      neg ? (U128{0} - static_cast<U128>(prod)) : static_cast<U128>(prod);
  const U128 d = static_cast<U128>(scale_div);
  U128 q = mag / d;
  const U128 r = mag % d;
  if (r * 2U >= d) ++q;
  constexpr U128 kMaxPos = static_cast<U128>(INT64_MAX);
  constexpr U128 kMaxNeg = kMaxPos + 1U;
  if (neg) {
    if (q > kMaxNeg) return 0;
    *out = q == kMaxNeg ? INT64_MIN : -static_cast<int64_t>(q);
  } else {
    if (q > kMaxPos) return 0;
    *out = static_cast<int64_t>(q);
  }
  return 1;
}

}  // extern "C"
