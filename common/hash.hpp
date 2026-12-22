/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#if defined(__x86_64__) && (defined(__clang__) || defined(__GNUC__))
#define TINYLAMB_HASH_X86_SIMD 1
#include <immintrin.h>
#elif defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "common/string_util.hpp"

namespace tinylamb {

// Stafford variant 13 (Mix13) 64-bit bit-mixer / finalizer.
// Preserves the bit-exact mixing sequence used by SplitMix64 after increment.
constexpr uint64_t SplitMix64Finalizer(uint64_t z) noexcept {
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  return z ^ (z >> 31);
}

// Standard SplitMix64 mixing function (golden-ratio Weyl step + Mix13).
constexpr uint64_t SplitMix64(uint64_t x) noexcept {
  return SplitMix64Finalizer(x + 0x9E3779B97F4A7C15ULL);
}

// MurmurHash3 64-bit finalizer (fmix64).
constexpr uint64_t Fmix64(uint64_t k) noexcept {
  k ^= k >> 33;
  k *= 0xFF51AFD7ED558CCDULL;
  k ^= k >> 33;
  k *= 0xC4CEB9FE1A85EC53ULL;
  k ^= k >> 33;
  return k;
}

// ---------------------------------------------------------------------------
// K14: Unified 64-bit HashSpec (disjoint bucket / salt / radix slices)
// ---------------------------------------------------------------------------
//
// Bit layout of a canonical 64-bit hash `h`:
//   [ 0 .. 31] (32b): HT bucket index (`h & mask`, up to 2^32 buckets) and
//                     Split-Block Bloom in-block 32-bit lane key.
//   [32 .. 47] (16b): Slot salt (`Salt16`) and SwissTable 7-bit H2 (`Tag7`).
//   [48 .. 63] (16b): OOC radix partition bits (`Radix`, MSB-first, up to 16b).
//                     For recursive depth beyond 16 bits, re-mix with
//                     `HashUint64(h, level_seed)`.
enum class HashAlgo : uint8_t {
  kSplitMix64WyhashV1 = 0,
};

struct HashSpec {
  static constexpr unsigned kBucketShift = 0;
  static constexpr unsigned kBucketBits = 32;
  static constexpr unsigned kSaltShift = 32;
  static constexpr unsigned kSaltBits = 16;
  static constexpr unsigned kRadixShift = 48;
  static constexpr unsigned kRadixBits = 16;
  static constexpr uint8_t kTag7Mask = 0x7FU;

  HashAlgo algo{HashAlgo::kSplitMix64WyhashV1};
  uint8_t collation{0};      // 0 = none/binary, matches Collation ordinal
  bool null_eq_null{false};  // GROUP BY / DISTINCT / IS NOT DISTINCT FROM
  bool nan_canonical{false};
  uint64_t seed{0};

  [[nodiscard]] static constexpr size_t Bucket(uint64_t h,
                                               size_t mask) noexcept {
    return static_cast<size_t>(h) & mask;
  }
  [[nodiscard]] static constexpr uint16_t Salt16(uint64_t h) noexcept {
    return static_cast<uint16_t>((h >> kSaltShift) & 0xFFFFU);
  }
  [[nodiscard]] static constexpr uint8_t Tag7(uint64_t h) noexcept {
    return static_cast<uint8_t>((h >> kSaltShift) & kTag7Mask);
  }
  [[nodiscard]] static constexpr uint32_t Radix(
      uint64_t h, unsigned radix_bits, unsigned level_offset = 0) noexcept {
    if (radix_bits == 0 || level_offset > kRadixBits ||
        radix_bits > kRadixBits - level_offset) {
      return 0;
    }
    const unsigned shift = 64U - level_offset - radix_bits;
    return static_cast<uint32_t>((h >> shift) &
                                 ((uint64_t{1} << radix_bits) - 1U));
  }
  [[nodiscard]] static constexpr bool DisjointFor(
      unsigned bucket_bits, unsigned radix_bits) noexcept {
    return bucket_bits <= kBucketBits && radix_bits <= kRadixBits;
  }
  [[nodiscard]] constexpr bool CompatibleWith(
      const HashSpec& other) const noexcept {
    return *this == other;
  }
  bool operator==(const HashSpec&) const = default;
};

// Canonical IEEE-754 quiet NaN bit pattern shared by GROUP BY / DISTINCT /
// IS NOT DISTINCT FROM hashing (matches CanonicalDistinctValue folding).
inline constexpr uint64_t kCanonicalNanHashBits = 0x7FF8000000000000ULL;

// Canonical K14 64-bit integer hash (matches BlockedBloomRuntimeFilter::MixKey
// and MixJoinHash when `seed == 0`, enabling K7 hash reuse across RF/HT/OOC).
[[nodiscard]] constexpr uint64_t HashUint64(uint64_t key,
                                            uint64_t seed = 0) noexcept {
  return SplitMix64Finalizer(key ^ seed);
}

[[nodiscard]] constexpr uint64_t HashInt64(int64_t key,
                                           uint64_t seed = 0) noexcept {
  return HashUint64(static_cast<uint64_t>(key), seed);
}

[[nodiscard]] constexpr uint64_t HashNull64(uint64_t seed = 0) noexcept {
  return HashUint64(0x9E3779B97F4A7C15ULL, seed);
}

// Canonical K14 DOUBLE hash: folds -0.0 -> +0.0 and all NaN payloads/signs ->
// `kCanonicalNanHashBits`. Callers implementing SQL `=` (where NaN != NaN)
// must reject NaN before probing.
[[nodiscard]] inline uint64_t HashDouble64(double value,
                                           uint64_t seed = 0) noexcept {
  uint64_t bits = 0;
  if (std::isnan(value)) {
    bits = kCanonicalNanHashBits;
  } else if (value != 0.0) {
    bits = std::bit_cast<uint64_t>(value);
  }
  return HashUint64(bits, seed);
}

// ---------------------------------------------------------------------------
// K14: Bit-identical wyhash-final4 byte-slice hash (LE, scalar/x86/ARM exact)
// ---------------------------------------------------------------------------
namespace hash_detail {

inline constexpr std::array<uint64_t, 4> kWySecret = {
    0x2d358dccaa6c78a5ULL,
    0x8bb84b93962eacc9ULL,
    0x4b33a62ed433d4a3ULL,
    0x4d5a2da51de1aa47ULL,
};

[[nodiscard]] constexpr uint64_t WyMix(uint64_t a, uint64_t b) noexcept {
  __extension__ using U128 = unsigned __int128;
  const U128 r = static_cast<U128>(a) * static_cast<U128>(b);
  return static_cast<uint64_t>(r) ^ static_cast<uint64_t>(r >> 64U);
}

template <bool kAsciiCi>
[[nodiscard]] inline uint64_t WyRead8(const unsigned char* p) noexcept {
  uint64_t v = 0;
  if constexpr (std::endian::native == std::endian::little) {
    std::memcpy(&v, p, sizeof(v));
  } else {
    for (unsigned i = 0; i < 8U; ++i) {
      v |= static_cast<uint64_t>(p[i]) << (i * 8U);
    }
  }
  if constexpr (kAsciiCi) v = AsciiToLowerWord(v);
  return v;
}

template <bool kAsciiCi>
[[nodiscard]] inline uint64_t WyRead4(const unsigned char* p) noexcept {
  uint32_t v = 0;
  if constexpr (std::endian::native == std::endian::little) {
    std::memcpy(&v, p, sizeof(v));
  } else {
    for (unsigned i = 0; i < 4U; ++i) {
      v |= static_cast<uint32_t>(p[i]) << (i * 8U);
    }
  }
  uint64_t out = v;
  if constexpr (kAsciiCi) out = AsciiToLowerWord(out);
  return out;
}

template <bool kAsciiCi>
[[nodiscard]] inline uint64_t WyRead1(unsigned char c) noexcept {
  if constexpr (kAsciiCi) {
    return static_cast<unsigned char>(AsciiToLower(static_cast<char>(c)));
  }
  return c;
}

template <bool kAsciiCi>
[[nodiscard]] inline uint64_t WyRead3(const unsigned char* p,
                                      size_t k) noexcept {
  return (WyRead1<kAsciiCi>(p[0]) << 16U) |
         (WyRead1<kAsciiCi>(p[k >> 1U]) << 8U) | WyRead1<kAsciiCi>(p[k - 1U]);
}

template <bool kAsciiCi>
[[nodiscard]] inline uint64_t HashBytes64Impl(const void* data, size_t len,
                                              uint64_t seed) noexcept {
  const auto* p = static_cast<const unsigned char*>(data);
  seed ^= WyMix(seed ^ kWySecret[0], kWySecret[1]);
  uint64_t a = 0;
  uint64_t b = 0;
  if (len <= 16U) [[likely]] {
    if (len >= 4U) [[likely]] {
      const size_t shift = (len >> 3U) << 2U;
      a = (WyRead4<kAsciiCi>(p) << 32U) | WyRead4<kAsciiCi>(p + shift);
      b = (WyRead4<kAsciiCi>(p + len - 4U) << 32U) |
          WyRead4<kAsciiCi>(p + len - 4U - shift);
    } else if (len > 0U) [[likely]] {
      a = WyRead3<kAsciiCi>(p, len);
      b = 0;
    }
  } else {
    size_t i = len;
    if (i > 48U) [[unlikely]] {
      uint64_t see1 = seed;
      uint64_t see2 = seed;
      do {
        seed = WyMix(WyRead8<kAsciiCi>(p) ^ kWySecret[1],
                     WyRead8<kAsciiCi>(p + 8U) ^ seed);
        see1 = WyMix(WyRead8<kAsciiCi>(p + 16U) ^ kWySecret[2],
                     WyRead8<kAsciiCi>(p + 24U) ^ see1);
        see2 = WyMix(WyRead8<kAsciiCi>(p + 32U) ^ kWySecret[3],
                     WyRead8<kAsciiCi>(p + 40U) ^ see2);
        p += 48U;
        i -= 48U;
      } while (i > 48U);
      seed ^= see1 ^ see2;
    }
    while (i > 16U) [[unlikely]] {
      seed = WyMix(WyRead8<kAsciiCi>(p) ^ kWySecret[1],
                   WyRead8<kAsciiCi>(p + 8U) ^ seed);
      i -= 16U;
      p += 16U;
    }
    a = WyRead8<kAsciiCi>(p + i - 16U);
    b = WyRead8<kAsciiCi>(p + i - 8U);
  }
  return WyMix(kWySecret[1] ^ static_cast<uint64_t>(len),
               WyMix(a ^ kWySecret[1], b ^ seed));
}

inline void HashInt64BatchScalar(const int64_t* keys, size_t count,
                                 uint64_t* out, uint64_t seed) noexcept {
  for (size_t i = 0; i < count; ++i) {
    out[i] = HashInt64(keys[i], seed);
  }
}

#if defined(TINYLAMB_HASH_X86_SIMD)
[[nodiscard]] inline bool HasAvx2() noexcept {
#if defined(__AVX2__)
  return true;
#else
  static const bool ok = __builtin_cpu_supports("avx2") != 0;
  return ok;
#endif
}

[[nodiscard]] inline bool HasAvx512F() noexcept {
#if defined(__AVX512F__) && defined(__AVX2__)
  return true;
#else
  static const bool ok = __builtin_cpu_supports("avx512f") != 0 &&
                         __builtin_cpu_supports("avx2") != 0;
  return ok;
#endif
}

[[nodiscard]] inline bool HasAvx512FDq() noexcept {
#if defined(__AVX512F__) && defined(__AVX512DQ__)
  return true;
#else
  static const bool ok = __builtin_cpu_supports("avx512f") != 0 &&
                         __builtin_cpu_supports("avx512dq") != 0;
  return ok;
#endif
}

[[nodiscard]] __attribute__((target("avx2"))) inline __m256i MulLo64Avx2(
    __m256i a, __m256i c_lo, __m256i c_hi) noexcept {
  const __m256i lo = _mm256_mul_epu32(a, c_lo);
  const __m256i hi1 = _mm256_mul_epu32(_mm256_srli_epi64(a, 32), c_lo);
  const __m256i hi2 = _mm256_mul_epu32(a, c_hi);
  return _mm256_add_epi64(lo,
                          _mm256_slli_epi64(_mm256_add_epi64(hi1, hi2), 32));
}

__attribute__((target("avx2"))) inline void HashInt64BatchAvx2(
    const int64_t* keys, size_t count, uint64_t* out, uint64_t seed) noexcept {
  constexpr uint64_t kM1 = 0xBF58476D1CE4E5B9ULL;
  constexpr uint64_t kM2 = 0x94D049BB133111EBULL;
  const __m256i vseed = _mm256_set1_epi64x(static_cast<int64_t>(seed));
  const __m256i m1_lo = _mm256_set1_epi64x(static_cast<int64_t>(kM1));
  const __m256i m1_hi = _mm256_set1_epi64x(static_cast<int64_t>(kM1 >> 32U));
  const __m256i m2_lo = _mm256_set1_epi64x(static_cast<int64_t>(kM2));
  const __m256i m2_hi = _mm256_set1_epi64x(static_cast<int64_t>(kM2 >> 32U));
  size_t i = 0;
  for (; i + 4U <= count; i += 4U) {
    __m256i z = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(keys + i));
    z = _mm256_xor_si256(z, vseed);
    z = MulLo64Avx2(_mm256_xor_si256(z, _mm256_srli_epi64(z, 30)), m1_lo,
                    m1_hi);
    z = MulLo64Avx2(_mm256_xor_si256(z, _mm256_srli_epi64(z, 27)), m2_lo,
                    m2_hi);
    z = _mm256_xor_si256(z, _mm256_srli_epi64(z, 31));
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(out + i), z);
  }
  HashInt64BatchScalar(keys + i, count - i, out + i, seed);
}
__attribute__((target("avx512f,avx512dq"))) inline void HashInt64BatchAvx512(
    const int64_t* keys, size_t count, uint64_t* out, uint64_t seed) noexcept {
  const __m512i vseed = _mm512_set1_epi64(static_cast<int64_t>(seed));
  const __m512i m1 =
      _mm512_set1_epi64(static_cast<int64_t>(0xBF58476D1CE4E5B9ULL));
  const __m512i m2 =
      _mm512_set1_epi64(static_cast<int64_t>(0x94D049BB133111EBULL));
  size_t i = 0;
  for (; i + 8U <= count; i += 8U) {
    __m512i z = _mm512_loadu_si512(keys + i);
    z = _mm512_xor_si512(z, vseed);
    z = _mm512_mullo_epi64(_mm512_xor_si512(z, _mm512_srli_epi64(z, 30)), m1);
    z = _mm512_mullo_epi64(_mm512_xor_si512(z, _mm512_srli_epi64(z, 27)), m2);
    z = _mm512_xor_si512(z, _mm512_srli_epi64(z, 31));
    _mm512_storeu_si512(out + i, z);
  }
  HashInt64BatchScalar(keys + i, count - i, out + i, seed);
}
#endif

#if defined(__aarch64__)
[[nodiscard]] inline uint64x2_t MulLo64Neon(uint64x2_t a, uint64_t c) noexcept {
  const uint32x2_t a_lo = vmovn_u64(a);
  const uint32x2_t a_hi = vshrn_n_u64(a, 32);
  const auto c_lo = static_cast<uint32_t>(c);
  const auto c_hi = static_cast<uint32_t>(c >> 32U);
  const uint64x2_t lo = vmull_n_u32(a_lo, c_lo);
  const uint64x2_t mid = vmlal_n_u32(vmull_n_u32(a_hi, c_lo), a_lo, c_hi);
  return vaddq_u64(lo, vshlq_n_u64(mid, 32));
}

inline void HashInt64BatchNeon(const int64_t* keys, size_t count, uint64_t* out,
                               uint64_t seed) noexcept {
  const uint64x2_t vseed = vdupq_n_u64(seed);
  size_t i = 0;
  for (; i + 2U <= count; i += 2U) {
    uint64x2_t z = vld1q_u64(reinterpret_cast<const uint64_t*>(keys + i));
    z = veorq_u64(z, vseed);
    z = MulLo64Neon(veorq_u64(z, vshrq_n_u64(z, 30)), 0xBF58476D1CE4E5B9ULL);
    z = MulLo64Neon(veorq_u64(z, vshrq_n_u64(z, 27)), 0x94D049BB133111EBULL);
    z = veorq_u64(z, vshrq_n_u64(z, 31));
    vst1q_u64(out + i, z);
  }
  HashInt64BatchScalar(keys + i, count - i, out + i, seed);
}
#endif

}  // namespace hash_detail

[[nodiscard]] inline uint64_t HashBytes64(const void* data, size_t size,
                                          uint64_t seed = 0) noexcept {
  return hash_detail::HashBytes64Impl<false>(data, size, seed);
}

[[nodiscard]] inline uint64_t HashBytes64(std::string_view sv,
                                          uint64_t seed = 0) noexcept {
  return hash_detail::HashBytes64Impl<false>(sv.data(), sv.size(), seed);
}

// Bit-identical to `HashBytes64(AsciiToLower(sv), seed)` for all lengths.
[[nodiscard]] inline uint64_t HashBytes64AsciiCi(std::string_view sv,
                                                 uint64_t seed = 0) noexcept {
  return hash_detail::HashBytes64Impl<true>(sv.data(), sv.size(), seed);
}

// Bit-identical to `out[i] = HashInt64(keys[i], seed)` across scalar, AVX2,
// AVX-512DQ, and AArch64 NEON. Safe for `count == 0` with null pointers.
inline void HashInt64Batch(const int64_t* keys, size_t count, uint64_t* out,
                           uint64_t seed = 0) noexcept {
  if (count == 0) return;
#if defined(TINYLAMB_HASH_X86_SIMD)
  if (hash_detail::HasAvx512FDq()) {
    hash_detail::HashInt64BatchAvx512(keys, count, out, seed);
    return;
  }
  if (hash_detail::HasAvx2()) {
    hash_detail::HashInt64BatchAvx2(keys, count, out, seed);
    return;
  }
  hash_detail::HashInt64BatchScalar(keys, count, out, seed);
#elif defined(__aarch64__)
  hash_detail::HashInt64BatchNeon(keys, count, out, seed);
#else
  hash_detail::HashInt64BatchScalar(keys, count, out, seed);
#endif
}

// ---------------------------------------------------------------------------
// K14: SIMD 512-bit (8 x uint64_t, 1 cache line) Split-Block Bloom primitives
// ---------------------------------------------------------------------------
// Shared by BlockedBloomRuntimeFilter and JIT `rf.apply` / `rf.insert`.
// Bit-identical across scalar, AVX2, AVX-512F, and AArch64 NEON.
inline constexpr std::array<uint32_t, 8> kSplitBlockBloomSalts = {
    0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
    0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U,
};

namespace hash_detail {

inline void SplitBlockBloomInsertScalar(uint64_t* block,
                                        uint32_t lane) noexcept {
  for (size_t j = 0; j < kSplitBlockBloomSalts.size(); ++j) {
    const unsigned bit = (lane * kSplitBlockBloomSalts[j]) >> 26U;
    block[j] |= (uint64_t{1} << bit);
  }
}

[[nodiscard]] inline bool SplitBlockBloomRejectScalar(const uint64_t* block,
                                                      uint32_t lane) noexcept {
  uint64_t miss = 0;
  for (size_t j = 0; j < kSplitBlockBloomSalts.size(); ++j) {
    const unsigned bit = (lane * kSplitBlockBloomSalts[j]) >> 26U;
    miss |= ((block[j] >> bit) & uint64_t{1}) ^ uint64_t { 1 };
  }
  return miss != 0;
}

#if defined(TINYLAMB_HASH_X86_SIMD)
__attribute__((target("avx2"))) inline void SplitBlockBloomInsertAvx2(
    uint64_t* block, uint32_t lane) noexcept {
  const __m256i salts = _mm256_loadu_si256(
      reinterpret_cast<const __m256i*>(kSplitBlockBloomSalts.data()));
  const __m256i bits32 = _mm256_srli_epi32(
      _mm256_mullo_epi32(_mm256_set1_epi32(static_cast<int>(lane)), salts), 26);
  const __m256i ones = _mm256_set1_epi64x(1);
  const __m256i m0 = _mm256_sllv_epi64(
      ones, _mm256_cvtepu32_epi64(_mm256_castsi256_si128(bits32)));
  const __m256i m1 = _mm256_sllv_epi64(
      ones, _mm256_cvtepu32_epi64(_mm256_extracti128_si256(bits32, 1)));
  auto* p0 = reinterpret_cast<__m256i*>(block);
  auto* p1 = reinterpret_cast<__m256i*>(block + 4);
  _mm256_storeu_si256(p0, _mm256_or_si256(_mm256_loadu_si256(p0), m0));
  _mm256_storeu_si256(p1, _mm256_or_si256(_mm256_loadu_si256(p1), m1));
}

[[nodiscard]] __attribute__((target("avx2"))) inline bool
SplitBlockBloomRejectAvx2(const uint64_t* block, uint32_t lane) noexcept {
  const __m256i salts = _mm256_loadu_si256(
      reinterpret_cast<const __m256i*>(kSplitBlockBloomSalts.data()));
  const __m256i bits32 = _mm256_srli_epi32(
      _mm256_mullo_epi32(_mm256_set1_epi32(static_cast<int>(lane)), salts), 26);
  const __m256i ones = _mm256_set1_epi64x(1);
  const __m256i m0 = _mm256_sllv_epi64(
      ones, _mm256_cvtepu32_epi64(_mm256_castsi256_si128(bits32)));
  const __m256i m1 = _mm256_sllv_epi64(
      ones, _mm256_cvtepu32_epi64(_mm256_extracti128_si256(bits32, 1)));
  const __m256i b0 =
      _mm256_loadu_si256(reinterpret_cast<const __m256i*>(block));
  const __m256i b1 =
      _mm256_loadu_si256(reinterpret_cast<const __m256i*>(block + 4));
  const __m256i miss =
      _mm256_or_si256(_mm256_andnot_si256(b0, m0), _mm256_andnot_si256(b1, m1));
  return _mm256_testz_si256(miss, miss) == 0;
}
__attribute__((target("avx512f,avx2"))) inline void SplitBlockBloomInsertAvx512(
    uint64_t* block, uint32_t lane) noexcept {
  const __m256i salts = _mm256_loadu_si256(
      reinterpret_cast<const __m256i*>(kSplitBlockBloomSalts.data()));
  const __m256i bits32 = _mm256_srli_epi32(
      _mm256_mullo_epi32(_mm256_set1_epi32(static_cast<int>(lane)), salts), 26);
  const __m512i mask =
      _mm512_sllv_epi64(_mm512_set1_epi64(1), _mm512_cvtepu32_epi64(bits32));
  _mm512_storeu_si512(block, _mm512_or_si512(_mm512_loadu_si512(block), mask));
}

[[nodiscard]] __attribute__((target("avx512f,avx2"))) inline bool
SplitBlockBloomRejectAvx512(const uint64_t* block, uint32_t lane) noexcept {
  const __m256i salts = _mm256_loadu_si256(
      reinterpret_cast<const __m256i*>(kSplitBlockBloomSalts.data()));
  const __m256i bits32 = _mm256_srli_epi32(
      _mm256_mullo_epi32(_mm256_set1_epi32(static_cast<int>(lane)), salts), 26);
  const __m512i mask =
      _mm512_sllv_epi64(_mm512_set1_epi64(1), _mm512_cvtepu32_epi64(bits32));
  return _mm512_test_epi64_mask(_mm512_loadu_si512(block), mask) != 0xFFU;
}
#endif

#if defined(__aarch64__)
inline void SplitBlockBloomInsertNeon(uint64_t* block, uint32_t lane) noexcept {
  const uint64x2_t ones = vdupq_n_u64(1);
  for (size_t half = 0; half < 2U; ++half) {
    const uint32x4_t salts = vld1q_u32(kSplitBlockBloomSalts.data() + half * 4);
    const uint32x4_t bits = vshrq_n_u32(vmulq_n_u32(salts, lane), 26);
    const uint64x2_t m0 =
        vshlq_u64(ones, vreinterpretq_s64_u64(vmovl_u32(vget_low_u32(bits))));
    const uint64x2_t m1 =
        vshlq_u64(ones, vreinterpretq_s64_u64(vmovl_u32(vget_high_u32(bits))));
    uint64_t* dst = block + half * 4;
    vst1q_u64(dst, vorrq_u64(vld1q_u64(dst), m0));
    vst1q_u64(dst + 2, vorrq_u64(vld1q_u64(dst + 2), m1));
  }
}

[[nodiscard]] inline bool SplitBlockBloomRejectNeon(const uint64_t* block,
                                                    uint32_t lane) noexcept {
  const uint64x2_t ones = vdupq_n_u64(1);
  uint64x2_t miss = vdupq_n_u64(0);
  for (size_t half = 0; half < 2U; ++half) {
    const uint32x4_t salts = vld1q_u32(kSplitBlockBloomSalts.data() + half * 4);
    const uint32x4_t bits = vshrq_n_u32(vmulq_n_u32(salts, lane), 26);
    const uint64x2_t m0 =
        vshlq_u64(ones, vreinterpretq_s64_u64(vmovl_u32(vget_low_u32(bits))));
    const uint64x2_t m1 =
        vshlq_u64(ones, vreinterpretq_s64_u64(vmovl_u32(vget_high_u32(bits))));
    const uint64_t* src = block + half * 4;
    miss = vorrq_u64(miss, vbicq_u64(m0, vld1q_u64(src)));
    miss = vorrq_u64(miss, vbicq_u64(m1, vld1q_u64(src + 2)));
  }
  return vmaxvq_u32(vreinterpretq_u32_u64(miss)) != 0U;
}
#endif

}  // namespace hash_detail

inline void SplitBlockBloomInsert(uint64_t* block, uint32_t lane) noexcept {
#if defined(TINYLAMB_HASH_X86_SIMD)
  if (hash_detail::HasAvx512F()) {
    hash_detail::SplitBlockBloomInsertAvx512(block, lane);
    return;
  }
  if (hash_detail::HasAvx2()) {
    hash_detail::SplitBlockBloomInsertAvx2(block, lane);
    return;
  }
  hash_detail::SplitBlockBloomInsertScalar(block, lane);
#elif defined(__aarch64__)
  hash_detail::SplitBlockBloomInsertNeon(block, lane);
#else
  hash_detail::SplitBlockBloomInsertScalar(block, lane);
#endif
}

[[nodiscard]] inline bool SplitBlockBloomReject(const uint64_t* block,
                                                uint32_t lane) noexcept {
#if defined(TINYLAMB_HASH_X86_SIMD)
  if (hash_detail::HasAvx512F()) {
    return hash_detail::SplitBlockBloomRejectAvx512(block, lane);
  }
  if (hash_detail::HasAvx2()) {
    return hash_detail::SplitBlockBloomRejectAvx2(block, lane);
  }
  return hash_detail::SplitBlockBloomRejectScalar(block, lane);
#elif defined(__aarch64__)
  return hash_detail::SplitBlockBloomRejectNeon(block, lane);
#else
  return hash_detail::SplitBlockBloomRejectScalar(block, lane);
#endif
}

// Deprecated (K14): 1-byte-at-a-time 64-bit FNV-1a retained only until
// remaining non-persistent callers migrate to `HashBytes64`.
constexpr uint64_t Fnv1a64(const void* data, size_t size,
                           uint64_t seed = 14695981039346656037ULL) noexcept {
  uint64_t h = seed;
  const auto* bytes = static_cast<const unsigned char*>(data);
  for (size_t i = 0; i < size; ++i) {
    h ^= static_cast<uint64_t>(bytes[i]);
    h *= 1099511628211ULL;
  }
  return h;
}

constexpr uint64_t Fnv1a64(std::string_view sv,
                           uint64_t seed = 14695981039346656037ULL) noexcept {
  uint64_t h = seed;
  for (unsigned char c : sv) {
    h ^= static_cast<uint64_t>(c);
    h *= 1099511628211ULL;
  }
  return h;
}

// 64-bit hash combination (Boost/Wyhash-style golden ratio avalanche fold).
constexpr uint64_t HashCombine64(uint64_t h1, uint64_t h2) noexcept {
  return h1 ^ (h2 + 0x9E3779B97F4A7C15ULL + (h1 << 6) + (h1 >> 2));
}

}  // namespace tinylamb
