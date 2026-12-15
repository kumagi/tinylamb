/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/platform/range_selection.hpp"

#include <array>
#include <bit>
#include <cstdint>

#if (defined(__x86_64__) || defined(__i386__)) && \
    (defined(__GNUC__) || defined(__clang__))
#include <immintrin.h>
#define TINYLAMB_RANGE_X86 1
#endif

namespace tinylamb::platform {
namespace {

enum class SimdTier : uint8_t { kScalar, kAvx2, kAvx512 };

SimdTier DetectSimdTier() {
#ifdef TINYLAMB_RANGE_X86
  if (__builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vl")) {
    return SimdTier::kAvx512;
  }
  if (__builtin_cpu_supports("avx2")) {
    return SimdTier::kAvx2;
  }
#endif
  return SimdTier::kScalar;
}

template <bool kLowInc, bool kHighInc>
bool InDoubleRange(double v, double lo, double hi) {
  return (kLowInc ? v >= lo : v > lo) && (kHighInc ? v <= hi : v < hi);
}

template <bool kCompact>
uint32_t Int64RangeScalar(const int64_t* values, uint32_t* buf, uint32_t count,
                          int64_t lower, int64_t upper) {
  if (lower > upper) {
    return 0;
  }
  const auto lo = static_cast<uint64_t>(lower);
  const uint64_t span = static_cast<uint64_t>(upper) - lo;
  uint32_t out = 0;
  for (uint32_t i = 0; i < count; ++i) {
    const uint32_t row = kCompact ? buf[i] : i;
    const bool hit = static_cast<uint64_t>(values[row]) - lo <= span;
    buf[out] = row;
    out += static_cast<uint32_t>(hit);
  }
  return out;
}

template <bool kLowInc, bool kHighInc>
uint32_t CompactDoubleScalar(const int64_t* values, uint32_t* positions,
                             uint32_t count, double lower, double upper) {
  uint32_t out = 0;
  for (uint32_t i = 0; i < count; ++i) {
    const uint32_t row = positions[i];
    const bool hit = InDoubleRange<kLowInc, kHighInc>(
        std::bit_cast<double>(values[row]), lower, upper);
    positions[out] = row;
    out += static_cast<uint32_t>(hit);
  }
  return out;
}

#ifdef TINYLAMB_RANGE_X86
template <bool kCompact>
__attribute__((target("avx2"))) uint32_t Int64RangeAvx2(const int64_t* values,
                                                        uint32_t* buf,
                                                        uint32_t count,
                                                        int64_t lower,
                                                        int64_t upper) {
  const __m256i lo = _mm256_set1_epi64x(lower);
  const __m256i hi = _mm256_set1_epi64x(upper);
  uint32_t out = 0;
  uint32_t i = 0;
  const uint32_t end = count & ~uint32_t{3};
  for (; i < end; i += 4) {
    std::array<uint32_t, 4> rows{};
    __m256i v{};
    if constexpr (kCompact) {
      rows = {buf[i], buf[i + 1], buf[i + 2], buf[i + 3]};
      v = _mm256_set_epi64x(values[rows[3]], values[rows[2]], values[rows[1]],
                            values[rows[0]]);
    } else {
      v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(values + i));
    }
    const __m256i rejected =
        _mm256_or_si256(_mm256_cmpgt_epi64(lo, v), _mm256_cmpgt_epi64(v, hi));
    uint32_t mask = static_cast<uint32_t>(
                        ~_mm256_movemask_pd(_mm256_castsi256_pd(rejected))) &
                    15U;
    while (mask != 0) {
      const uint32_t lane = std::countr_zero(mask);
      buf[out++] = kCompact ? rows[lane] : (i + lane);
      mask &= mask - 1;
    }
  }
  const auto lo_u = static_cast<uint64_t>(lower);
  const uint64_t span = static_cast<uint64_t>(upper) - lo_u;
  for (; i < count; ++i) {
    const uint32_t row = kCompact ? buf[i] : i;
    if (static_cast<uint64_t>(values[row]) - lo_u <= span) {
      buf[out++] = row;
    }
  }
  return out;
}

template <bool kCompact>
__attribute__((target("avx512f,avx512vl"))) uint32_t
Int64RangeAvx512(const int64_t* values, uint32_t* buf, uint32_t count,
                 int64_t lower, int64_t upper) {
  const __m512i lo = _mm512_set1_epi64(lower);
  const __m512i hi = _mm512_set1_epi64(upper);
  const __m256i offsets = _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7);
  uint32_t out = 0;
  uint32_t i = 0;
  const uint32_t end = count & ~uint32_t{7};
  for (; i < end; i += 8) {
    __m256i rows{};
    __m512i v{};
    if constexpr (kCompact) {
      rows = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(buf + i));
      // Use unsigned 32-bit positions even when the caller spans >2^31 rows.
      v = _mm512_i64gather_epi64(_mm512_cvtepu32_epi64(rows), values, 8);
    } else {
      rows = _mm256_add_epi32(offsets,
                              _mm256_set1_epi32(std::bit_cast<int32_t>(i)));
      v = _mm512_loadu_si512(values + i);
    }
    const __mmask8 mask = _mm512_cmp_epi64_mask(v, lo, _MM_CMPINT_GE) &
                          _mm512_cmp_epi64_mask(v, hi, _MM_CMPINT_LE);
    _mm256_mask_compressstoreu_epi32(buf + out, mask, rows);
    out += std::popcount(static_cast<uint32_t>(mask));
  }
  const auto lo_u = static_cast<uint64_t>(lower);
  const uint64_t span = static_cast<uint64_t>(upper) - lo_u;
  for (; i < count; ++i) {
    const uint32_t row = kCompact ? buf[i] : i;
    if (static_cast<uint64_t>(values[row]) - lo_u <= span) {
      buf[out++] = row;
    }
  }
  return out;
}

template <bool kLowInc, bool kHighInc>
__attribute__((target("avx2"))) uint32_t
CompactDoubleAvx2(const int64_t* values, uint32_t* positions, uint32_t count,
                  double lower, double upper) {
  const __m256d lo = _mm256_set1_pd(lower);
  const __m256d hi = _mm256_set1_pd(upper);
  uint32_t out = 0;
  uint32_t i = 0;
  const uint32_t end = count & ~uint32_t{3};
  for (; i < end; i += 4) {
    const std::array<uint32_t, 4> rows{positions[i], positions[i + 1],
                                       positions[i + 2], positions[i + 3]};
    const __m256d v = _mm256_set_pd(std::bit_cast<double>(values[rows[3]]),
                                    std::bit_cast<double>(values[rows[2]]),
                                    std::bit_cast<double>(values[rows[1]]),
                                    std::bit_cast<double>(values[rows[0]]));
    const __m256d ge = _mm256_cmp_pd(v, lo, kLowInc ? _CMP_GE_OQ : _CMP_GT_OQ);
    const __m256d le = _mm256_cmp_pd(v, hi, kHighInc ? _CMP_LE_OQ : _CMP_LT_OQ);
    auto mask =
        static_cast<uint32_t>(_mm256_movemask_pd(_mm256_and_pd(ge, le)));
    while (mask != 0) {
      positions[out++] = rows[std::countr_zero(mask)];
      mask &= mask - 1;
    }
  }
  for (; i < count; ++i) {
    const uint32_t row = positions[i];
    if (InDoubleRange<kLowInc, kHighInc>(std::bit_cast<double>(values[row]),
                                         lower, upper)) {
      positions[out++] = row;
    }
  }
  return out;
}

template <bool kLowInc, bool kHighInc>
__attribute__((target("avx512f,avx512vl"))) uint32_t
CompactDoubleAvx512(const int64_t* values, uint32_t* positions, uint32_t count,
                    double lower, double upper) {
  const __m512d lo = _mm512_set1_pd(lower);
  const __m512d hi = _mm512_set1_pd(upper);
  uint32_t out = 0;
  uint32_t i = 0;
  const uint32_t end = count & ~uint32_t{7};
  for (; i < end; i += 8) {
    const __m256i rows =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(positions + i));
    // Use unsigned 32-bit positions even when the caller spans >2^31 rows.
    const __m512d v = _mm512_castsi512_pd(
        _mm512_i64gather_epi64(_mm512_cvtepu32_epi64(rows), values, 8));
    const __mmask8 mask =
        _mm512_cmp_pd_mask(v, lo, kLowInc ? _CMP_GE_OQ : _CMP_GT_OQ) &
        _mm512_cmp_pd_mask(v, hi, kHighInc ? _CMP_LE_OQ : _CMP_LT_OQ);
    _mm256_mask_compressstoreu_epi32(positions + out, mask, rows);
    out += std::popcount(static_cast<uint32_t>(mask));
  }
  for (; i < count; ++i) {
    const uint32_t row = positions[i];
    if (InDoubleRange<kLowInc, kHighInc>(std::bit_cast<double>(values[row]),
                                         lower, upper)) {
      positions[out++] = row;
    }
  }
  return out;
}
#endif

template <bool kCompact>
auto SelectInt64Kernel() {
  switch (DetectSimdTier()) {
#ifdef TINYLAMB_RANGE_X86
    case SimdTier::kAvx512:
      return Int64RangeAvx512<kCompact>;
    case SimdTier::kAvx2:
      return Int64RangeAvx2<kCompact>;
#endif
    default:
      return Int64RangeScalar<kCompact>;
  }
}

}  // namespace

uint32_t SelectInt64ClosedRange(const int64_t* values, uint32_t count,
                                int64_t lower, int64_t upper,
                                uint32_t* output) {
  if (lower > upper || count == 0) {
    return 0;
  }
  static const auto kernel = SelectInt64Kernel<false>();
  return kernel(values, output, count, lower, upper);
}

uint32_t CompactInt64ClosedRange(const int64_t* values, uint32_t* positions,
                                 uint32_t count, int64_t lower, int64_t upper) {
  if (lower > upper || count == 0) {
    return 0;
  }
  static const auto kernel = SelectInt64Kernel<true>();
  return kernel(values, positions, count, lower, upper);
}

uint32_t CompactDoubleRange(const int64_t* values, uint32_t* positions,
                            uint32_t count, double lower, double upper,
                            bool lower_inclusive, bool upper_inclusive) {
  using Kernel = decltype(&CompactDoubleScalar<true, true>);
  static const auto kernels = []() -> std::array<Kernel, 4> {
    switch (DetectSimdTier()) {
#ifdef TINYLAMB_RANGE_X86
      case SimdTier::kAvx512:
        return {
            CompactDoubleAvx512<false, false>, CompactDoubleAvx512<false, true>,
            CompactDoubleAvx512<true, false>, CompactDoubleAvx512<true, true>};
      case SimdTier::kAvx2:
        return {CompactDoubleAvx2<false, false>, CompactDoubleAvx2<false, true>,
                CompactDoubleAvx2<true, false>, CompactDoubleAvx2<true, true>};
#endif
      default:
        return {
            CompactDoubleScalar<false, false>, CompactDoubleScalar<false, true>,
            CompactDoubleScalar<true, false>, CompactDoubleScalar<true, true>};
    }
  }();
  return kernels[(2 * static_cast<size_t>(lower_inclusive)) +
                 static_cast<size_t>(upper_inclusive)](values, positions, count,
                                                       lower, upper);
}

}  // namespace tinylamb::platform
