/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/simd_comparison.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <string_view>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#elif defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "common/constants.hpp"
#include "common/platform/endian.hpp"
#include "executor/selection_vector.hpp"

namespace tinylamb {

namespace {

inline void StoreWordMask(ValidityBitmap* out_mask, size_t word_index,
                          uint64_t word_mask, size_t valid_bits) {
  auto& words = out_mask->Words();
  if (valid_bits == 64) {
    words[word_index] = word_mask;
    return;
  }
  const uint64_t valid_mask = (uint64_t{1} << valid_bits) - 1;
  words[word_index] = word_mask & valid_mask;
}

[[maybe_unused]] inline void OrWordMask(ValidityBitmap* out_mask,
                                        size_t word_index, uint64_t word_mask,
                                        size_t valid_bits) {
  auto& words = out_mask->Words();
  const uint64_t valid_mask = (uint64_t{1} << valid_bits) - 1;
  words[word_index] |= word_mask & valid_mask;
}

// BinaryExpression::TryEvaluateBinary returns TRUE for `NaN != anything`
// (including NaN != NaN). Every CompareDouble path -- vector body, scalar
// tail and generic fallback -- must use the same unordered predicate so the
// answer cannot depend on the row count or the host CPU.
inline bool DoubleNotEquals(double value, double target) {
  return value != target || std::isnan(value) || std::isnan(target);
}

// Loads up to the first 8 bytes of `s` into a big-endian uint64_t (zero-padded
// on the right when `s.size() < 8`). Unsigned comparison of two prefixes is a
// sound prefilter for lexicographical byte order even when strings contain
// embedded NUL bytes: prefix(a) < prefix(b) implies a < b, prefix(a) >
// prefix(b) implies a > b, and ties fall back to full string_view comparison.
[[maybe_unused]] inline uint64_t LoadPrefix8BE(std::string_view s) {
  uint64_t raw = 0;
  const size_t n = std::min<size_t>(s.size(), 8);
  if (n > 0) {
    std::memcpy(&raw, s.data(), n);
  }
  return be64toh(raw);
}

[[maybe_unused]] inline bool CompareStringScalar(std::string_view a,
                                                 BinaryOperation op,
                                                 std::string_view b) {
  switch (op) {
    case BinaryOperation::kEquals:
      return a == b;
    case BinaryOperation::kNotEquals:
      return a != b;
    case BinaryOperation::kLessThan:
      return a < b;
    case BinaryOperation::kLessThanEquals:
      return a <= b;
    case BinaryOperation::kGreaterThan:
      return a > b;
    case BinaryOperation::kGreaterThanEquals:
      return a >= b;
    default:
      return false;
  }
}

template <typename T, typename Cmp>
void EvaluateScalarComparison(const T* data, size_t count, T target,
                              Cmp compare, ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t full_words = count / 64;
  for (size_t w = 0; w < full_words; ++w) {
    uint64_t word_mask = 0;
    const size_t base = w * 64;
    for (size_t i = 0; i < 64; ++i) {
      word_mask |= static_cast<uint64_t>(compare(data[base + i], target)) << i;
    }
    StoreWordMask(out_mask, w, word_mask, 64);
  }
  const size_t tail = count % 64;
  if (tail != 0) {
    uint64_t word_mask = 0;
    const size_t base = full_words * 64;
    for (size_t i = 0; i < tail; ++i) {
      word_mask |= static_cast<uint64_t>(compare(data[base + i], target)) << i;
    }
    StoreWordMask(out_mask, full_words, word_mask, tail);
  }
}

template <typename T, typename Cmp>
void EvaluateVectorComparison(const T* lhs, const T* rhs, size_t count,
                              Cmp compare, ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t full_words = count / 64;
  for (size_t w = 0; w < full_words; ++w) {
    uint64_t word_mask = 0;
    const size_t base = w * 64;
    for (size_t i = 0; i < 64; ++i) {
      const size_t index = base + i;
      word_mask |= static_cast<uint64_t>(compare(lhs[index], rhs[index])) << i;
    }
    StoreWordMask(out_mask, w, word_mask, 64);
  }
  const size_t tail = count % 64;
  if (tail != 0) {
    uint64_t word_mask = 0;
    const size_t base = full_words * 64;
    for (size_t i = 0; i < tail; ++i) {
      const size_t index = base + i;
      word_mask |= static_cast<uint64_t>(compare(lhs[index], rhs[index])) << i;
    }
    StoreWordMask(out_mask, full_words, word_mask, tail);
  }
}

#if defined(__x86_64__) || defined(__i386__)
#if defined(__GNUC__) || defined(__clang__)
#define TINYLAMB_AVX2_TARGET __attribute__((target("avx2")))
#else
#define TINYLAMB_AVX2_TARGET
#endif

TINYLAMB_AVX2_TARGET
void EvaluateScalarInt64Avx2(const int64_t* data, size_t count,
                             BinaryOperation op, int64_t target,
                             ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const __m256i target_vector = _mm256_set1_epi64x(target);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const __m256i values =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + base));
    __m256i comparison;
    switch (op) {
      case BinaryOperation::kEquals:
        comparison = _mm256_cmpeq_epi64(values, target_vector);
        break;
      case BinaryOperation::kNotEquals:
        comparison = _mm256_xor_si256(_mm256_cmpeq_epi64(values, target_vector),
                                      _mm256_set1_epi64x(-1));
        break;
      case BinaryOperation::kLessThan:
        comparison = _mm256_cmpgt_epi64(target_vector, values);
        break;
      case BinaryOperation::kLessThanEquals:
        comparison = _mm256_xor_si256(_mm256_cmpgt_epi64(values, target_vector),
                                      _mm256_set1_epi64x(-1));
        break;
      case BinaryOperation::kGreaterThan:
        comparison = _mm256_cmpgt_epi64(values, target_vector);
        break;
      case BinaryOperation::kGreaterThanEquals:
        comparison = _mm256_xor_si256(_mm256_cmpgt_epi64(target_vector, values),
                                      _mm256_set1_epi64x(-1));
        break;
      default:
        return;
    }
    const auto mask = static_cast<uint64_t>(
        _mm256_movemask_pd(_mm256_castsi256_pd(comparison)));
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      const int64_t value = data[base + i];
      const bool matches =
          (op == BinaryOperation::kEquals && value == target) ||
          (op == BinaryOperation::kNotEquals && value != target) ||
          (op == BinaryOperation::kLessThan && value < target) ||
          (op == BinaryOperation::kLessThanEquals && value <= target) ||
          (op == BinaryOperation::kGreaterThan && value > target) ||
          (op == BinaryOperation::kGreaterThanEquals && value >= target);
      word_mask |= static_cast<uint64_t>(matches) << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_AVX2_TARGET
void EvaluateVectorInt64Avx2(const int64_t* lhs, const int64_t* rhs,
                             size_t count, BinaryOperation op,
                             ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const __m256i left =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(lhs + base));
    const __m256i right =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(rhs + base));
    __m256i comparison;
    switch (op) {
      case BinaryOperation::kEquals:
        comparison = _mm256_cmpeq_epi64(left, right);
        break;
      case BinaryOperation::kNotEquals:
        comparison = _mm256_xor_si256(_mm256_cmpeq_epi64(left, right),
                                      _mm256_set1_epi64x(-1));
        break;
      case BinaryOperation::kLessThan:
        comparison = _mm256_cmpgt_epi64(right, left);
        break;
      case BinaryOperation::kLessThanEquals:
        comparison = _mm256_xor_si256(_mm256_cmpgt_epi64(left, right),
                                      _mm256_set1_epi64x(-1));
        break;
      case BinaryOperation::kGreaterThan:
        comparison = _mm256_cmpgt_epi64(left, right);
        break;
      case BinaryOperation::kGreaterThanEquals:
        comparison = _mm256_xor_si256(_mm256_cmpgt_epi64(right, left),
                                      _mm256_set1_epi64x(-1));
        break;
      default:
        return;
    }
    const auto mask = static_cast<uint64_t>(
        _mm256_movemask_pd(_mm256_castsi256_pd(comparison)));
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      const int64_t left = lhs[base + i];
      const int64_t right = rhs[base + i];
      const bool matches =
          (op == BinaryOperation::kEquals && left == right) ||
          (op == BinaryOperation::kNotEquals && left != right) ||
          (op == BinaryOperation::kLessThan && left < right) ||
          (op == BinaryOperation::kLessThanEquals && left <= right) ||
          (op == BinaryOperation::kGreaterThan && left > right) ||
          (op == BinaryOperation::kGreaterThanEquals && left >= right);
      word_mask |= static_cast<uint64_t>(matches) << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

template <int Comparison>
TINYLAMB_AVX2_TARGET void EvaluateScalarDoubleAvx2Op(const double* data,
                                                     size_t count,
                                                     double target,
                                                     BinaryOperation op,
                                                     ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const __m256d target_vector = _mm256_set1_pd(target);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const __m256d values = _mm256_loadu_pd(data + base);
    const __m256d comparison = _mm256_cmp_pd(values, target_vector, Comparison);
    const auto mask = static_cast<uint64_t>(_mm256_movemask_pd(comparison));
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      const double value = data[base + i];
      const bool matches =
          (op == BinaryOperation::kEquals && value == target) ||
          (op == BinaryOperation::kNotEquals &&
           DoubleNotEquals(value, target)) ||
          (op == BinaryOperation::kLessThan && value < target) ||
          (op == BinaryOperation::kLessThanEquals && value <= target) ||
          (op == BinaryOperation::kGreaterThan && value > target) ||
          (op == BinaryOperation::kGreaterThanEquals && value >= target);
      word_mask |= static_cast<uint64_t>(matches) << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_AVX2_TARGET
void EvaluateScalarDoubleAvx2(const double* data, size_t count,
                              BinaryOperation op, double target,
                              ValidityBitmap* out_mask) {
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateScalarDoubleAvx2Op<_CMP_EQ_OQ>(data, count, target, op, out_mask);
      return;
    case BinaryOperation::kNotEquals:
      // UQ (unordered) matches the engine's `NaN != anything == true` rule.
      // OQ made the vector body disagree with the scalar tail whenever a NaN
      // row was involved, so the answer depended on the row count.
      EvaluateScalarDoubleAvx2Op<_CMP_NEQ_UQ>(data, count, target, op,
                                              out_mask);
      return;
    case BinaryOperation::kLessThan:
      EvaluateScalarDoubleAvx2Op<_CMP_LT_OQ>(data, count, target, op, out_mask);
      return;
    case BinaryOperation::kLessThanEquals:
      EvaluateScalarDoubleAvx2Op<_CMP_LE_OQ>(data, count, target, op, out_mask);
      return;
    case BinaryOperation::kGreaterThan:
      EvaluateScalarDoubleAvx2Op<_CMP_GT_OQ>(data, count, target, op, out_mask);
      return;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateScalarDoubleAvx2Op<_CMP_GE_OQ>(data, count, target, op, out_mask);
      return;
    default:
      out_mask->Reset(count, false);
      return;
  }
}

template <int Comparison>
TINYLAMB_AVX2_TARGET void EvaluateVectorDoubleAvx2Op(const double* lhs,
                                                     const double* rhs,
                                                     size_t count,
                                                     BinaryOperation op,
                                                     ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const __m256d left = _mm256_loadu_pd(lhs + base);
    const __m256d right = _mm256_loadu_pd(rhs + base);
    const __m256d comparison = _mm256_cmp_pd(left, right, Comparison);
    const auto mask = static_cast<uint64_t>(_mm256_movemask_pd(comparison));
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      const double left = lhs[base + i];
      const double right = rhs[base + i];
      const bool matches =
          (op == BinaryOperation::kEquals && left == right) ||
          (op == BinaryOperation::kNotEquals && DoubleNotEquals(left, right)) ||
          (op == BinaryOperation::kLessThan && left < right) ||
          (op == BinaryOperation::kLessThanEquals && left <= right) ||
          (op == BinaryOperation::kGreaterThan && left > right) ||
          (op == BinaryOperation::kGreaterThanEquals && left >= right);
      word_mask |= static_cast<uint64_t>(matches) << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_AVX2_TARGET
void EvaluateVectorDoubleAvx2(const double* lhs, const double* rhs,
                              size_t count, BinaryOperation op,
                              ValidityBitmap* out_mask) {
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateVectorDoubleAvx2Op<_CMP_EQ_OQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kNotEquals:
      EvaluateVectorDoubleAvx2Op<_CMP_NEQ_UQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kLessThan:
      EvaluateVectorDoubleAvx2Op<_CMP_LT_OQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kLessThanEquals:
      EvaluateVectorDoubleAvx2Op<_CMP_LE_OQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kGreaterThan:
      EvaluateVectorDoubleAvx2Op<_CMP_GT_OQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateVectorDoubleAvx2Op<_CMP_GE_OQ>(lhs, rhs, count, op, out_mask);
      return;
    default:
      out_mask->Reset(count, false);
      return;
  }
}

TINYLAMB_AVX2_TARGET
void EvaluateScalarStringAvx2(const std::string_view* data, size_t count,
                              BinaryOperation op, std::string_view target,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{3};
  if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
    const size_t target_len = target.size();
    const __m256i target_len_vec =
        _mm256_set1_epi64x(static_cast<int64_t>(target_len));
    const uint64_t target_prefix = LoadPrefix8BE(target);
    for (size_t base = 0; base < vector_count; base += 4) {
      const __m256i lens =
          _mm256_set_epi64x(static_cast<int64_t>(data[base + 3].size()),
                            static_cast<int64_t>(data[base + 2].size()),
                            static_cast<int64_t>(data[base + 1].size()),
                            static_cast<int64_t>(data[base].size()));
      uint32_t len_mask = static_cast<uint32_t>(_mm256_movemask_pd(
          _mm256_castsi256_pd(_mm256_cmpeq_epi64(lens, target_len_vec))));
      uint32_t eq_bits = 0;
      while (len_mask != 0) {
        const uint32_t lane = static_cast<uint32_t>(std::countr_zero(len_mask));
        len_mask &= len_mask - 1;
        const std::string_view s = data[base + lane];
        bool match = true;
        if (target_len > 0) {
          match =
              (LoadPrefix8BE(s) == target_prefix) &&
              (target_len <= 8 || std::memcmp(s.data() + 8, target.data() + 8,
                                              target_len - 8) == 0);
        }
        if (match) {
          eq_bits |= (1U << lane);
        }
      }
      const uint64_t mask =
          op == BinaryOperation::kEquals ? eq_bits : ((~eq_bits) & 0xFU);
      out_mask->Words()[base / 64] |= mask << (base % 64);
    }
  } else if (op == BinaryOperation::kLessThan ||
             op == BinaryOperation::kLessThanEquals ||
             op == BinaryOperation::kGreaterThan ||
             op == BinaryOperation::kGreaterThanEquals) {
    constexpr uint64_t kSignBit = uint64_t{1} << 63;
    const int64_t target_key =
        static_cast<int64_t>(LoadPrefix8BE(target) ^ kSignBit);
    const __m256i target_vec = _mm256_set1_epi64x(target_key);
    const bool is_less = (op == BinaryOperation::kLessThan ||
                          op == BinaryOperation::kLessThanEquals);
    for (size_t base = 0; base < vector_count; base += 4) {
      const __m256i p_vec = _mm256_set_epi64x(
          static_cast<int64_t>(LoadPrefix8BE(data[base + 3]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(data[base + 2]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(data[base + 1]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(data[base]) ^ kSignBit));
      const __m256i cmp = is_less ? _mm256_cmpgt_epi64(target_vec, p_vec)
                                  : _mm256_cmpgt_epi64(p_vec, target_vec);
      uint32_t res_mask =
          static_cast<uint32_t>(_mm256_movemask_pd(_mm256_castsi256_pd(cmp)));
      uint32_t eq_mask = static_cast<uint32_t>(_mm256_movemask_pd(
          _mm256_castsi256_pd(_mm256_cmpeq_epi64(p_vec, target_vec))));
      while (eq_mask != 0) {
        const uint32_t lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
        eq_mask &= eq_mask - 1;
        if (CompareStringScalar(data[base + lane], op, target)) {
          res_mask |= (1U << lane);
        }
      }
      out_mask->Words()[base / 64] |= static_cast<uint64_t>(res_mask)
                                      << (base % 64);
    }
  } else {
    return;
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |=
          static_cast<uint64_t>(CompareStringScalar(data[base + i], op, target))
          << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

bool HasAvx2() {
  static const bool supported = __builtin_cpu_supports("avx2");
  return supported;
}
#elif defined(__aarch64__)

inline uint64_t PackNeonMask4(uint64x2_t cmp0, uint64x2_t cmp1) {
  static constexpr uint32_t kWeights[4] = {1U, 2U, 4U, 8U};
  const uint32x4_t weights = vld1q_u32(kWeights);
  const uint32x4_t packed =
      vuzp1q_u32(vreinterpretq_u32_u64(cmp0), vreinterpretq_u32_u64(cmp1));
  return static_cast<uint64_t>(vaddvq_u32(vandq_u32(packed, weights)));
}

void EvaluateScalarInt64Neon(const int64_t* data, size_t count,
                             BinaryOperation op, int64_t target,
                             ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const int64x2_t target_vec = vdupq_n_s64(target);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const int64x2_t v0 = vld1q_s64(data + base);
    const int64x2_t v1 = vld1q_s64(data + base + 2);
    uint64x2_t c0;
    uint64x2_t c1;
    switch (op) {
      case BinaryOperation::kEquals:
        c0 = vceqq_s64(v0, target_vec);
        c1 = vceqq_s64(v1, target_vec);
        break;
      case BinaryOperation::kNotEquals:
        c0 = vreinterpretq_u64_u32(
            vmvnq_u32(vreinterpretq_u32_u64(vceqq_s64(v0, target_vec))));
        c1 = vreinterpretq_u64_u32(
            vmvnq_u32(vreinterpretq_u32_u64(vceqq_s64(v1, target_vec))));
        break;
      case BinaryOperation::kLessThan:
        c0 = vcltq_s64(v0, target_vec);
        c1 = vcltq_s64(v1, target_vec);
        break;
      case BinaryOperation::kLessThanEquals:
        c0 = vcleq_s64(v0, target_vec);
        c1 = vcleq_s64(v1, target_vec);
        break;
      case BinaryOperation::kGreaterThan:
        c0 = vcgtq_s64(v0, target_vec);
        c1 = vcgtq_s64(v1, target_vec);
        break;
      case BinaryOperation::kGreaterThanEquals:
        c0 = vcgeq_s64(v0, target_vec);
        c1 = vcgeq_s64(v1, target_vec);
        break;
      default:
        return;
    }
    const uint64_t mask = PackNeonMask4(c0, c1);
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      const int64_t value = data[base + i];
      const bool matches =
          (op == BinaryOperation::kEquals && value == target) ||
          (op == BinaryOperation::kNotEquals && value != target) ||
          (op == BinaryOperation::kLessThan && value < target) ||
          (op == BinaryOperation::kLessThanEquals && value <= target) ||
          (op == BinaryOperation::kGreaterThan && value > target) ||
          (op == BinaryOperation::kGreaterThanEquals && value >= target);
      word_mask |= static_cast<uint64_t>(matches) << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

void EvaluateVectorInt64Neon(const int64_t* lhs, const int64_t* rhs,
                             size_t count, BinaryOperation op,
                             ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const int64x2_t l0 = vld1q_s64(lhs + base);
    const int64x2_t l1 = vld1q_s64(lhs + base + 2);
    const int64x2_t r0 = vld1q_s64(rhs + base);
    const int64x2_t r1 = vld1q_s64(rhs + base + 2);
    uint64x2_t c0;
    uint64x2_t c1;
    switch (op) {
      case BinaryOperation::kEquals:
        c0 = vceqq_s64(l0, r0);
        c1 = vceqq_s64(l1, r1);
        break;
      case BinaryOperation::kNotEquals:
        c0 = vreinterpretq_u64_u32(
            vmvnq_u32(vreinterpretq_u32_u64(vceqq_s64(l0, r0))));
        c1 = vreinterpretq_u64_u32(
            vmvnq_u32(vreinterpretq_u32_u64(vceqq_s64(l1, r1))));
        break;
      case BinaryOperation::kLessThan:
        c0 = vcltq_s64(l0, r0);
        c1 = vcltq_s64(l1, r1);
        break;
      case BinaryOperation::kLessThanEquals:
        c0 = vcleq_s64(l0, r0);
        c1 = vcleq_s64(l1, r1);
        break;
      case BinaryOperation::kGreaterThan:
        c0 = vcgtq_s64(l0, r0);
        c1 = vcgtq_s64(l1, r1);
        break;
      case BinaryOperation::kGreaterThanEquals:
        c0 = vcgeq_s64(l0, r0);
        c1 = vcgeq_s64(l1, r1);
        break;
      default:
        return;
    }
    const uint64_t mask = PackNeonMask4(c0, c1);
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      const int64_t left = lhs[base + i];
      const int64_t right = rhs[base + i];
      const bool matches =
          (op == BinaryOperation::kEquals && left == right) ||
          (op == BinaryOperation::kNotEquals && left != right) ||
          (op == BinaryOperation::kLessThan && left < right) ||
          (op == BinaryOperation::kLessThanEquals && left <= right) ||
          (op == BinaryOperation::kGreaterThan && left > right) ||
          (op == BinaryOperation::kGreaterThanEquals && left >= right);
      word_mask |= static_cast<uint64_t>(matches) << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

void EvaluateScalarDoubleNeon(const double* data, size_t count,
                              BinaryOperation op, double target,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const float64x2_t target_vec = vdupq_n_f64(target);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const float64x2_t v0 = vld1q_f64(data + base);
    const float64x2_t v1 = vld1q_f64(data + base + 2);
    uint64x2_t c0;
    uint64x2_t c1;
    switch (op) {
      case BinaryOperation::kEquals:
        c0 = vceqq_f64(v0, target_vec);
        c1 = vceqq_f64(v1, target_vec);
        break;
      case BinaryOperation::kNotEquals:
        // Inverting the ordered-equal mask yields the *unordered* not-equal
        // mask (true for NaN lanes), which is what the engine's
        // TryEvaluateBinary and the scalar tail below both return.
        c0 = vreinterpretq_u64_u32(
            vmvnq_u32(vreinterpretq_u32_u64(vceqq_f64(v0, target_vec))));
        c1 = vreinterpretq_u64_u32(
            vmvnq_u32(vreinterpretq_u32_u64(vceqq_f64(v1, target_vec))));
        break;
      case BinaryOperation::kLessThan:
        c0 = vcltq_f64(v0, target_vec);
        c1 = vcltq_f64(v1, target_vec);
        break;
      case BinaryOperation::kLessThanEquals:
        c0 = vcleq_f64(v0, target_vec);
        c1 = vcleq_f64(v1, target_vec);
        break;
      case BinaryOperation::kGreaterThan:
        c0 = vcgtq_f64(v0, target_vec);
        c1 = vcgtq_f64(v1, target_vec);
        break;
      case BinaryOperation::kGreaterThanEquals:
        c0 = vcgeq_f64(v0, target_vec);
        c1 = vcgeq_f64(v1, target_vec);
        break;
      default:
        return;
    }
    const uint64_t mask = PackNeonMask4(c0, c1);
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      const double value = data[base + i];
      const bool matches =
          (op == BinaryOperation::kEquals && value == target) ||
          (op == BinaryOperation::kNotEquals &&
           DoubleNotEquals(value, target)) ||
          (op == BinaryOperation::kLessThan && value < target) ||
          (op == BinaryOperation::kLessThanEquals && value <= target) ||
          (op == BinaryOperation::kGreaterThan && value > target) ||
          (op == BinaryOperation::kGreaterThanEquals && value >= target);
      word_mask |= static_cast<uint64_t>(matches) << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

void EvaluateVectorDoubleNeon(const double* lhs, const double* rhs,
                              size_t count, BinaryOperation op,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const float64x2_t l0 = vld1q_f64(lhs + base);
    const float64x2_t l1 = vld1q_f64(lhs + base + 2);
    const float64x2_t r0 = vld1q_f64(rhs + base);
    const float64x2_t r1 = vld1q_f64(rhs + base + 2);
    uint64x2_t c0;
    uint64x2_t c1;
    switch (op) {
      case BinaryOperation::kEquals:
        c0 = vceqq_f64(l0, r0);
        c1 = vceqq_f64(l1, r1);
        break;
      case BinaryOperation::kNotEquals:
        c0 = vreinterpretq_u64_u32(
            vmvnq_u32(vreinterpretq_u32_u64(vceqq_f64(l0, r0))));
        c1 = vreinterpretq_u64_u32(
            vmvnq_u32(vreinterpretq_u32_u64(vceqq_f64(l1, r1))));
        break;
      case BinaryOperation::kLessThan:
        c0 = vcltq_f64(l0, r0);
        c1 = vcltq_f64(l1, r1);
        break;
      case BinaryOperation::kLessThanEquals:
        c0 = vcleq_f64(l0, r0);
        c1 = vcleq_f64(l1, r1);
        break;
      case BinaryOperation::kGreaterThan:
        c0 = vcgtq_f64(l0, r0);
        c1 = vcgtq_f64(l1, r1);
        break;
      case BinaryOperation::kGreaterThanEquals:
        c0 = vcgeq_f64(l0, r0);
        c1 = vcgeq_f64(l1, r1);
        break;
      default:
        return;
    }
    const uint64_t mask = PackNeonMask4(c0, c1);
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      const double left = lhs[base + i];
      const double right = rhs[base + i];
      const bool matches =
          (op == BinaryOperation::kEquals && left == right) ||
          (op == BinaryOperation::kNotEquals && DoubleNotEquals(left, right)) ||
          (op == BinaryOperation::kLessThan && left < right) ||
          (op == BinaryOperation::kLessThanEquals && left <= right) ||
          (op == BinaryOperation::kGreaterThan && left > right) ||
          (op == BinaryOperation::kGreaterThanEquals && left >= right);
      word_mask |= static_cast<uint64_t>(matches) << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

void EvaluateScalarStringNeon(const std::string_view* data, size_t count,
                              BinaryOperation op, std::string_view target,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{3};
  if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
    const size_t target_len = target.size();
    const uint64x2_t target_len_vec =
        vdupq_n_u64(static_cast<uint64_t>(target_len));
    const uint64_t target_prefix = LoadPrefix8BE(target);
    for (size_t base = 0; base < vector_count; base += 4) {
      const uint64_t lens_arr[4] = {
          static_cast<uint64_t>(data[base].size()),
          static_cast<uint64_t>(data[base + 1].size()),
          static_cast<uint64_t>(data[base + 2].size()),
          static_cast<uint64_t>(data[base + 3].size()),
      };
      const uint64x2_t l0 = vld1q_u64(lens_arr);
      const uint64x2_t l1 = vld1q_u64(lens_arr + 2);
      uint32_t len_mask = static_cast<uint32_t>(PackNeonMask4(
          vceqq_u64(l0, target_len_vec), vceqq_u64(l1, target_len_vec)));
      uint32_t eq_bits = 0;
      while (len_mask != 0) {
        const uint32_t lane = static_cast<uint32_t>(std::countr_zero(len_mask));
        len_mask &= len_mask - 1;
        const std::string_view s = data[base + lane];
        bool match = true;
        if (target_len > 0) {
          match =
              (LoadPrefix8BE(s) == target_prefix) &&
              (target_len <= 8 || std::memcmp(s.data() + 8, target.data() + 8,
                                              target_len - 8) == 0);
        }
        if (match) {
          eq_bits |= (1U << lane);
        }
      }
      const uint64_t mask =
          op == BinaryOperation::kEquals ? eq_bits : ((~eq_bits) & 0xFU);
      out_mask->Words()[base / 64] |= mask << (base % 64);
    }
  } else if (op == BinaryOperation::kLessThan ||
             op == BinaryOperation::kLessThanEquals ||
             op == BinaryOperation::kGreaterThan ||
             op == BinaryOperation::kGreaterThanEquals) {
    const uint64x2_t target_vec = vdupq_n_u64(LoadPrefix8BE(target));
    const bool is_less = (op == BinaryOperation::kLessThan ||
                          op == BinaryOperation::kLessThanEquals);
    for (size_t base = 0; base < vector_count; base += 4) {
      const uint64_t p_arr[4] = {
          LoadPrefix8BE(data[base]),
          LoadPrefix8BE(data[base + 1]),
          LoadPrefix8BE(data[base + 2]),
          LoadPrefix8BE(data[base + 3]),
      };
      const uint64x2_t p0 = vld1q_u64(p_arr);
      const uint64x2_t p1 = vld1q_u64(p_arr + 2);
      const uint64x2_t c0 =
          is_less ? vcltq_u64(p0, target_vec) : vcgtq_u64(p0, target_vec);
      const uint64x2_t c1 =
          is_less ? vcltq_u64(p1, target_vec) : vcgtq_u64(p1, target_vec);
      uint32_t res_mask = static_cast<uint32_t>(PackNeonMask4(c0, c1));
      uint32_t eq_mask = static_cast<uint32_t>(
          PackNeonMask4(vceqq_u64(p0, target_vec), vceqq_u64(p1, target_vec)));
      while (eq_mask != 0) {
        const uint32_t lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
        eq_mask &= eq_mask - 1;
        if (CompareStringScalar(data[base + lane], op, target)) {
          res_mask |= (1U << lane);
        }
      }
      out_mask->Words()[base / 64] |= static_cast<uint64_t>(res_mask)
                                      << (base % 64);
    }
  } else {
    return;
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |=
          static_cast<uint64_t>(CompareStringScalar(data[base + i], op, target))
          << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}
#endif

}  // namespace

void SimdComparisonKernel::CompareInt64(const int64_t* data, size_t count,
                                        BinaryOperation op, int64_t target,
                                        ValidityBitmap* out_mask) {
  if (out_mask == nullptr) {
    return;
  }
#if defined(__x86_64__) || defined(__i386__)
  if (HasAvx2()) {
    EvaluateScalarInt64Avx2(data, count, op, target, out_mask);
    return;
  }
#elif defined(__aarch64__)
  EvaluateScalarInt64Neon(data, count, op, target, out_mask);
  return;
#endif
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateScalarComparison(data, count, target, std::equal_to<>(),
                               out_mask);
      break;
    case BinaryOperation::kNotEquals:
      EvaluateScalarComparison(data, count, target, std::not_equal_to<>(),
                               out_mask);
      break;
    case BinaryOperation::kLessThan:
      EvaluateScalarComparison(data, count, target, std::less<>(), out_mask);
      break;
    case BinaryOperation::kLessThanEquals:
      EvaluateScalarComparison(data, count, target, std::less_equal<>(),
                               out_mask);
      break;
    case BinaryOperation::kGreaterThan:
      EvaluateScalarComparison(data, count, target, std::greater<>(), out_mask);
      break;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateScalarComparison(data, count, target, std::greater_equal<>(),
                               out_mask);
      break;
    default:
      out_mask->Reset(count, false);
      break;
  }
}

void SimdComparisonKernel::CompareDouble(const double* data, size_t count,
                                         BinaryOperation op, double target,
                                         ValidityBitmap* out_mask) {
  if (out_mask == nullptr) {
    return;
  }
#if defined(__x86_64__) || defined(__i386__)
  if (HasAvx2()) {
    EvaluateScalarDoubleAvx2(data, count, op, target, out_mask);
    return;
  }
#elif defined(__aarch64__)
  EvaluateScalarDoubleNeon(data, count, op, target, out_mask);
  return;
#endif
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateScalarComparison(data, count, target, std::equal_to<>(),
                               out_mask);
      break;
    case BinaryOperation::kNotEquals:
      EvaluateScalarComparison(
          data, count, target,
          [](double a, double b) { return DoubleNotEquals(a, b); }, out_mask);
      break;
    case BinaryOperation::kLessThan:
      EvaluateScalarComparison(data, count, target, std::less<>(), out_mask);
      break;
    case BinaryOperation::kLessThanEquals:
      EvaluateScalarComparison(data, count, target, std::less_equal<>(),
                               out_mask);
      break;
    case BinaryOperation::kGreaterThan:
      EvaluateScalarComparison(data, count, target, std::greater<>(), out_mask);
      break;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateScalarComparison(data, count, target, std::greater_equal<>(),
                               out_mask);
      break;
    default:
      out_mask->Reset(count, false);
      break;
  }
}

void SimdComparisonKernel::CompareString(const std::string_view* data,
                                         size_t count, BinaryOperation op,
                                         std::string_view target,
                                         ValidityBitmap* out_mask) {
  if (out_mask == nullptr) {
    return;
  }
#if defined(__x86_64__) || defined(__i386__)
  if (HasAvx2()) {
    EvaluateScalarStringAvx2(data, count, op, target, out_mask);
    return;
  }
#elif defined(__aarch64__)
  EvaluateScalarStringNeon(data, count, op, target, out_mask);
  return;
#endif
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateScalarComparison(data, count, target, std::equal_to<>(),
                               out_mask);
      break;
    case BinaryOperation::kNotEquals:
      EvaluateScalarComparison(data, count, target, std::not_equal_to<>(),
                               out_mask);
      break;
    case BinaryOperation::kLessThan:
      EvaluateScalarComparison(data, count, target, std::less<>(), out_mask);
      break;
    case BinaryOperation::kLessThanEquals:
      EvaluateScalarComparison(data, count, target, std::less_equal<>(),
                               out_mask);
      break;
    case BinaryOperation::kGreaterThan:
      EvaluateScalarComparison(data, count, target, std::greater<>(), out_mask);
      break;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateScalarComparison(data, count, target, std::greater_equal<>(),
                               out_mask);
      break;
    default:
      out_mask->Reset(count, false);
      break;
  }
}

void SimdComparisonKernel::CompareInt64Vectors(const int64_t* lhs,
                                               const int64_t* rhs, size_t count,
                                               BinaryOperation op,
                                               ValidityBitmap* out_mask) {
  if (out_mask == nullptr) {
    return;
  }
#if defined(__x86_64__) || defined(__i386__)
  if (HasAvx2()) {
    EvaluateVectorInt64Avx2(lhs, rhs, count, op, out_mask);
    return;
  }
#elif defined(__aarch64__)
  EvaluateVectorInt64Neon(lhs, rhs, count, op, out_mask);
  return;
#endif
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateVectorComparison(lhs, rhs, count, std::equal_to<>(), out_mask);
      break;
    case BinaryOperation::kNotEquals:
      EvaluateVectorComparison(lhs, rhs, count, std::not_equal_to<>(),
                               out_mask);
      break;
    case BinaryOperation::kLessThan:
      EvaluateVectorComparison(lhs, rhs, count, std::less<>(), out_mask);
      break;
    case BinaryOperation::kLessThanEquals:
      EvaluateVectorComparison(lhs, rhs, count, std::less_equal<>(), out_mask);
      break;
    case BinaryOperation::kGreaterThan:
      EvaluateVectorComparison(lhs, rhs, count, std::greater<>(), out_mask);
      break;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateVectorComparison(lhs, rhs, count, std::greater_equal<>(),
                               out_mask);
      break;
    default:
      out_mask->Reset(count, false);
      break;
  }
}

void SimdComparisonKernel::CompareDoubleVectors(const double* lhs,
                                                const double* rhs, size_t count,
                                                BinaryOperation op,
                                                ValidityBitmap* out_mask) {
  if (out_mask == nullptr) {
    return;
  }
#if defined(__x86_64__) || defined(__i386__)
  if (HasAvx2()) {
    EvaluateVectorDoubleAvx2(lhs, rhs, count, op, out_mask);
    return;
  }
#elif defined(__aarch64__)
  EvaluateVectorDoubleNeon(lhs, rhs, count, op, out_mask);
  return;
#endif
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateVectorComparison(lhs, rhs, count, std::equal_to<>(), out_mask);
      break;
    case BinaryOperation::kNotEquals:
      EvaluateVectorComparison(
          lhs, rhs, count,
          [](double a, double b) { return DoubleNotEquals(a, b); }, out_mask);
      break;
    case BinaryOperation::kLessThan:
      EvaluateVectorComparison(lhs, rhs, count, std::less<>(), out_mask);
      break;
    case BinaryOperation::kLessThanEquals:
      EvaluateVectorComparison(lhs, rhs, count, std::less_equal<>(), out_mask);
      break;
    case BinaryOperation::kGreaterThan:
      EvaluateVectorComparison(lhs, rhs, count, std::greater<>(), out_mask);
      break;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateVectorComparison(lhs, rhs, count, std::greater_equal<>(),
                               out_mask);
      break;
    default:
      out_mask->Reset(count, false);
      break;
  }
}

}  // namespace tinylamb
