/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/simd_comparison.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <string>
#include <string_view>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#elif defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "common/constants.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/process.hpp"
#include "executor/selection_vector.hpp"

namespace tinylamb {

namespace {

thread_local SimdIsa g_tls_isa_override = SimdIsa::kAuto;

inline void StoreWordMask(ValidityBitmap* out_mask, size_t word_index,
                          uint64_t word_mask, size_t valid_bits) {
  auto& words = out_mask->Words();
  if (valid_bits >= 64) {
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
  if (valid_bits >= 64) {
    words[word_index] |= word_mask;
    return;
  }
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

[[maybe_unused]] inline bool CompareInt64Scalar(int64_t a, BinaryOperation op,
                                                int64_t b) {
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

[[maybe_unused]] inline bool CompareDoubleScalar(double a, BinaryOperation op,
                                                 double b) {
  switch (op) {
    case BinaryOperation::kEquals:
      return a == b;
    case BinaryOperation::kNotEquals:
      return DoubleNotEquals(a, b);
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
#define TINYLAMB_AVX512_TARGET __attribute__((target("avx512f,avx512vl")))
#define TINYLAMB_AVX2_TARGET __attribute__((target("avx2")))
#define TINYLAMB_SSE2_TARGET __attribute__((target("sse2")))
#else
#define TINYLAMB_AVX512_TARGET
#define TINYLAMB_AVX2_TARGET
#define TINYLAMB_SSE2_TARGET
#endif

bool HasSse2() {
#ifdef __SSE2__
  return true;
#elif defined(__GNUC__) || defined(__clang__)
  static const bool supported = __builtin_cpu_supports("sse2");
  return supported;
#else
  return false;
#endif
}

bool HasAvx2() {
#ifdef __AVX2__
  return true;
#elif defined(__GNUC__) || defined(__clang__)
  static const bool supported = __builtin_cpu_supports("avx2");
  return supported;
#else
  return false;
#endif
}

bool HasAvx512() {
#if defined(__AVX512F__) && defined(__AVX512VL__)
  return true;
#elif defined(__GNUC__) || defined(__clang__)
  static const bool supported =
      __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vl");
  return supported;
#else
  return false;
#endif
}

// ---------- SSE2 (2x128 = 4 lanes/iter) ----------

TINYLAMB_SSE2_TARGET inline __m128i Sse2CmpEqEpi64(__m128i a, __m128i b) {
  const __m128i eq32 = _mm_cmpeq_epi32(a, b);
  const __m128i eq32_swapped = _mm_shuffle_epi32(eq32, _MM_SHUFFLE(2, 3, 0, 1));
  return _mm_and_si128(eq32, eq32_swapped);
}

TINYLAMB_SSE2_TARGET inline __m128i Sse2CmpGtEpi64(__m128i a, __m128i b) {
  const __m128i sign_bit_lo = _mm_set_epi32(0, static_cast<int>(0x80000000U), 0,
                                            static_cast<int>(0x80000000U));
  const __m128i a_adj = _mm_xor_si128(a, sign_bit_lo);
  const __m128i b_adj = _mm_xor_si128(b, sign_bit_lo);
  const __m128i gt32 = _mm_cmpgt_epi32(a_adj, b_adj);
  const __m128i eq32 = _mm_cmpeq_epi32(a, b);
  const __m128i gt_lo_in_hi = _mm_shuffle_epi32(gt32, _MM_SHUFFLE(2, 2, 0, 0));
  return _mm_or_si128(gt32, _mm_and_si128(eq32, gt_lo_in_hi));
}

TINYLAMB_SSE2_TARGET inline uint64_t Sse2CompareInt64Pair(
    __m128i l0, __m128i l1, __m128i r0, __m128i r1, BinaryOperation op) {
  __m128i c0;
  __m128i c1;
  bool invert = false;
  switch (op) {
    case BinaryOperation::kEquals:
      c0 = Sse2CmpEqEpi64(l0, r0);
      c1 = Sse2CmpEqEpi64(l1, r1);
      break;
    case BinaryOperation::kNotEquals:
      c0 = Sse2CmpEqEpi64(l0, r0);
      c1 = Sse2CmpEqEpi64(l1, r1);
      invert = true;
      break;
    case BinaryOperation::kLessThan:
      c0 = Sse2CmpGtEpi64(r0, l0);
      c1 = Sse2CmpGtEpi64(r1, l1);
      break;
    case BinaryOperation::kLessThanEquals:
      c0 = Sse2CmpGtEpi64(l0, r0);
      c1 = Sse2CmpGtEpi64(l1, r1);
      invert = true;
      break;
    case BinaryOperation::kGreaterThan:
      c0 = Sse2CmpGtEpi64(l0, r0);
      c1 = Sse2CmpGtEpi64(l1, r1);
      break;
    case BinaryOperation::kGreaterThanEquals:
      c0 = Sse2CmpGtEpi64(r0, l0);
      c1 = Sse2CmpGtEpi64(r1, l1);
      invert = true;
      break;
    default:
      return 0;
  }
  const auto m0 = static_cast<uint64_t>(_mm_movemask_pd(_mm_castsi128_pd(c0)));
  const auto m1 = static_cast<uint64_t>(_mm_movemask_pd(_mm_castsi128_pd(c1)));
  const uint64_t mask = m0 | (m1 << 2);
  return invert ? ((~mask) & 0xFULL) : mask;
}

TINYLAMB_SSE2_TARGET
void EvaluateScalarInt64Sse2(const int64_t* data, size_t count,
                             BinaryOperation op, int64_t target,
                             ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  if (!IsComparison(op)) {
    return;
  }
  const __m128i target_vec = _mm_set1_epi64x(target);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const __m128i v0 =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + base));
    const __m128i v1 =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + base + 2));
    const uint64_t mask =
        Sse2CompareInt64Pair(v0, v1, target_vec, target_vec, op);
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |=
          static_cast<uint64_t>(CompareInt64Scalar(data[base + i], op, target))
          << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_SSE2_TARGET
void EvaluateVectorInt64Sse2(const int64_t* lhs, const int64_t* rhs,
                             size_t count, BinaryOperation op,
                             ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  if (!IsComparison(op)) {
    return;
  }
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const __m128i l0 =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(lhs + base));
    const __m128i l1 =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(lhs + base + 2));
    const __m128i r0 =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(rhs + base));
    const __m128i r1 =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(rhs + base + 2));
    const uint64_t mask = Sse2CompareInt64Pair(l0, l1, r0, r1, op);
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |= static_cast<uint64_t>(
                       CompareInt64Scalar(lhs[base + i], op, rhs[base + i]))
                   << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_SSE2_TARGET inline uint64_t Sse2CompareDoublePair(
    __m128d l0, __m128d l1, __m128d r0, __m128d r1, BinaryOperation op) {
  __m128d c0;
  __m128d c1;
  switch (op) {
    case BinaryOperation::kEquals:
      c0 = _mm_cmpeq_pd(l0, r0);
      c1 = _mm_cmpeq_pd(l1, r1);
      break;
    case BinaryOperation::kNotEquals:
      // _mm_cmpneq_pd uses unordered not-equal (CMPPD imm=4, NEQ_UQ), so NaN
      // lanes return true, matching DoubleNotEquals.
      c0 = _mm_cmpneq_pd(l0, r0);
      c1 = _mm_cmpneq_pd(l1, r1);
      break;
    case BinaryOperation::kLessThan:
      c0 = _mm_cmplt_pd(l0, r0);
      c1 = _mm_cmplt_pd(l1, r1);
      break;
    case BinaryOperation::kLessThanEquals:
      c0 = _mm_cmple_pd(l0, r0);
      c1 = _mm_cmple_pd(l1, r1);
      break;
    case BinaryOperation::kGreaterThan:
      c0 = _mm_cmpgt_pd(l0, r0);
      c1 = _mm_cmpgt_pd(l1, r1);
      break;
    case BinaryOperation::kGreaterThanEquals:
      c0 = _mm_cmpge_pd(l0, r0);
      c1 = _mm_cmpge_pd(l1, r1);
      break;
    default:
      return 0;
  }
  const auto m0 = static_cast<uint64_t>(_mm_movemask_pd(c0));
  const auto m1 = static_cast<uint64_t>(_mm_movemask_pd(c1));
  return m0 | (m1 << 2);
}

TINYLAMB_SSE2_TARGET
void EvaluateScalarDoubleSse2(const double* data, size_t count,
                              BinaryOperation op, double target,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  if (!IsComparison(op)) {
    return;
  }
  const __m128d target_vec = _mm_set1_pd(target);
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const __m128d v0 = _mm_loadu_pd(data + base);
    const __m128d v1 = _mm_loadu_pd(data + base + 2);
    const uint64_t mask =
        Sse2CompareDoublePair(v0, v1, target_vec, target_vec, op);
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |=
          static_cast<uint64_t>(CompareDoubleScalar(data[base + i], op, target))
          << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_SSE2_TARGET
void EvaluateVectorDoubleSse2(const double* lhs, const double* rhs,
                              size_t count, BinaryOperation op,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  if (!IsComparison(op)) {
    return;
  }
  const size_t vector_count = count & ~size_t{3};
  for (size_t base = 0; base < vector_count; base += 4) {
    const __m128d l0 = _mm_loadu_pd(lhs + base);
    const __m128d l1 = _mm_loadu_pd(lhs + base + 2);
    const __m128d r0 = _mm_loadu_pd(rhs + base);
    const __m128d r1 = _mm_loadu_pd(rhs + base + 2);
    const uint64_t mask = Sse2CompareDoublePair(l0, l1, r0, r1, op);
    out_mask->Words()[base / 64] |= mask << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |= static_cast<uint64_t>(
                       CompareDoubleScalar(lhs[base + i], op, rhs[base + i]))
                   << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_SSE2_TARGET
void EvaluateScalarStringSse2(const std::string_view* data, size_t count,
                              BinaryOperation op, std::string_view target,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{3};
  if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
    const size_t target_len = target.size();
    const __m128i target_len_vec =
        _mm_set1_epi64x(static_cast<int64_t>(target_len));
    const uint64_t target_prefix = LoadPrefix8BE(target);
    for (size_t base = 0; base < vector_count; base += 4) {
      const __m128i l0 =
          _mm_set_epi64x(static_cast<int64_t>(data[base + 1].size()),
                         static_cast<int64_t>(data[base].size()));
      const __m128i l1 =
          _mm_set_epi64x(static_cast<int64_t>(data[base + 3].size()),
                         static_cast<int64_t>(data[base + 2].size()));
      auto len_mask = static_cast<uint32_t>(Sse2CompareInt64Pair(
          l0, l1, target_len_vec, target_len_vec, BinaryOperation::kEquals));
      uint32_t eq_bits = 0;
      while (len_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(len_mask));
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
    const auto target_key =
        static_cast<int64_t>(LoadPrefix8BE(target) ^ kSignBit);
    const __m128i target_vec = _mm_set1_epi64x(target_key);
    const BinaryOperation strict_op = (op == BinaryOperation::kLessThan ||
                                       op == BinaryOperation::kLessThanEquals)
                                          ? BinaryOperation::kLessThan
                                          : BinaryOperation::kGreaterThan;
    for (size_t base = 0; base < vector_count; base += 4) {
      const __m128i p0 = _mm_set_epi64x(
          static_cast<int64_t>(LoadPrefix8BE(data[base + 1]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(data[base]) ^ kSignBit));
      const __m128i p1 = _mm_set_epi64x(
          static_cast<int64_t>(LoadPrefix8BE(data[base + 3]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(data[base + 2]) ^ kSignBit));
      auto res_mask = static_cast<uint32_t>(
          Sse2CompareInt64Pair(p0, p1, target_vec, target_vec, strict_op));
      auto eq_mask = static_cast<uint32_t>(Sse2CompareInt64Pair(
          p0, p1, target_vec, target_vec, BinaryOperation::kEquals));
      while (eq_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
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

TINYLAMB_SSE2_TARGET
void EvaluateVectorStringSse2(const std::string_view* lhs,
                              const std::string_view* rhs, size_t count,
                              BinaryOperation op, ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{3};
  if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
    for (size_t base = 0; base < vector_count; base += 4) {
      const __m128i l0 =
          _mm_set_epi64x(static_cast<int64_t>(lhs[base + 1].size()),
                         static_cast<int64_t>(lhs[base].size()));
      const __m128i l1 =
          _mm_set_epi64x(static_cast<int64_t>(lhs[base + 3].size()),
                         static_cast<int64_t>(lhs[base + 2].size()));
      const __m128i r0 =
          _mm_set_epi64x(static_cast<int64_t>(rhs[base + 1].size()),
                         static_cast<int64_t>(rhs[base].size()));
      const __m128i r1 =
          _mm_set_epi64x(static_cast<int64_t>(rhs[base + 3].size()),
                         static_cast<int64_t>(rhs[base + 2].size()));
      auto len_mask = static_cast<uint32_t>(
          Sse2CompareInt64Pair(l0, l1, r0, r1, BinaryOperation::kEquals));
      uint32_t eq_bits = 0;
      while (len_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(len_mask));
        len_mask &= len_mask - 1;
        if (lhs[base + lane] == rhs[base + lane]) {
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
    const BinaryOperation strict_op = (op == BinaryOperation::kLessThan ||
                                       op == BinaryOperation::kLessThanEquals)
                                          ? BinaryOperation::kLessThan
                                          : BinaryOperation::kGreaterThan;
    for (size_t base = 0; base < vector_count; base += 4) {
      const __m128i l0 = _mm_set_epi64x(
          static_cast<int64_t>(LoadPrefix8BE(lhs[base + 1]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(lhs[base]) ^ kSignBit));
      const __m128i l1 = _mm_set_epi64x(
          static_cast<int64_t>(LoadPrefix8BE(lhs[base + 3]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(lhs[base + 2]) ^ kSignBit));
      const __m128i r0 = _mm_set_epi64x(
          static_cast<int64_t>(LoadPrefix8BE(rhs[base + 1]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(rhs[base]) ^ kSignBit));
      const __m128i r1 = _mm_set_epi64x(
          static_cast<int64_t>(LoadPrefix8BE(rhs[base + 3]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(rhs[base + 2]) ^ kSignBit));
      auto res_mask = static_cast<uint32_t>(
          Sse2CompareInt64Pair(l0, l1, r0, r1, strict_op));
      auto eq_mask = static_cast<uint32_t>(
          Sse2CompareInt64Pair(l0, l1, r0, r1, BinaryOperation::kEquals));
      while (eq_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
        eq_mask &= eq_mask - 1;
        if (CompareStringScalar(lhs[base + lane], op, rhs[base + lane])) {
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
      word_mask |= static_cast<uint64_t>(
                       CompareStringScalar(lhs[base + i], op, rhs[base + i]))
                   << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

// ---------- AVX2 (4 lanes/iter) ----------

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
      word_mask |=
          static_cast<uint64_t>(CompareInt64Scalar(data[base + i], op, target))
          << i;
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
      word_mask |= static_cast<uint64_t>(
                       CompareInt64Scalar(lhs[base + i], op, rhs[base + i]))
                   << i;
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
      word_mask |=
          static_cast<uint64_t>(CompareDoubleScalar(data[base + i], op, target))
          << i;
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
      word_mask |= static_cast<uint64_t>(
                       CompareDoubleScalar(lhs[base + i], op, rhs[base + i]))
                   << i;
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
      auto len_mask = static_cast<uint32_t>(_mm256_movemask_pd(
          _mm256_castsi256_pd(_mm256_cmpeq_epi64(lens, target_len_vec))));
      uint32_t eq_bits = 0;
      while (len_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(len_mask));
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
    const auto target_key =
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
      auto res_mask =
          static_cast<uint32_t>(_mm256_movemask_pd(_mm256_castsi256_pd(cmp)));
      auto eq_mask = static_cast<uint32_t>(_mm256_movemask_pd(
          _mm256_castsi256_pd(_mm256_cmpeq_epi64(p_vec, target_vec))));
      while (eq_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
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

TINYLAMB_AVX2_TARGET
void EvaluateVectorStringAvx2(const std::string_view* lhs,
                              const std::string_view* rhs, size_t count,
                              BinaryOperation op, ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{3};
  if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
    for (size_t base = 0; base < vector_count; base += 4) {
      const __m256i l_lens =
          _mm256_set_epi64x(static_cast<int64_t>(lhs[base + 3].size()),
                            static_cast<int64_t>(lhs[base + 2].size()),
                            static_cast<int64_t>(lhs[base + 1].size()),
                            static_cast<int64_t>(lhs[base].size()));
      const __m256i r_lens =
          _mm256_set_epi64x(static_cast<int64_t>(rhs[base + 3].size()),
                            static_cast<int64_t>(rhs[base + 2].size()),
                            static_cast<int64_t>(rhs[base + 1].size()),
                            static_cast<int64_t>(rhs[base].size()));
      auto len_mask = static_cast<uint32_t>(_mm256_movemask_pd(
          _mm256_castsi256_pd(_mm256_cmpeq_epi64(l_lens, r_lens))));
      uint32_t eq_bits = 0;
      while (len_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(len_mask));
        len_mask &= len_mask - 1;
        if (lhs[base + lane] == rhs[base + lane]) {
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
    const bool is_less = (op == BinaryOperation::kLessThan ||
                          op == BinaryOperation::kLessThanEquals);
    for (size_t base = 0; base < vector_count; base += 4) {
      const __m256i l_vec = _mm256_set_epi64x(
          static_cast<int64_t>(LoadPrefix8BE(lhs[base + 3]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(lhs[base + 2]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(lhs[base + 1]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(lhs[base]) ^ kSignBit));
      const __m256i r_vec = _mm256_set_epi64x(
          static_cast<int64_t>(LoadPrefix8BE(rhs[base + 3]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(rhs[base + 2]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(rhs[base + 1]) ^ kSignBit),
          static_cast<int64_t>(LoadPrefix8BE(rhs[base]) ^ kSignBit));
      const __m256i cmp = is_less ? _mm256_cmpgt_epi64(r_vec, l_vec)
                                  : _mm256_cmpgt_epi64(l_vec, r_vec);
      auto res_mask =
          static_cast<uint32_t>(_mm256_movemask_pd(_mm256_castsi256_pd(cmp)));
      auto eq_mask = static_cast<uint32_t>(_mm256_movemask_pd(
          _mm256_castsi256_pd(_mm256_cmpeq_epi64(l_vec, r_vec))));
      while (eq_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
        eq_mask &= eq_mask - 1;
        if (CompareStringScalar(lhs[base + lane], op, rhs[base + lane])) {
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
      word_mask |= static_cast<uint64_t>(
                       CompareStringScalar(lhs[base + i], op, rhs[base + i]))
                   << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

// ---------- AVX-512 (8 lanes/iter, native mask registers) ----------

template <int Comparison>
TINYLAMB_AVX512_TARGET void EvaluateScalarInt64Avx512Op(
    const int64_t* data, size_t count, int64_t target, BinaryOperation op,
    ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const __m512i target_vec = _mm512_set1_epi64(target);
  const size_t vector_count = count & ~size_t{7};
  for (size_t base = 0; base < vector_count; base += 8) {
    const __m512i values = _mm512_loadu_si512(data + base);
    const __mmask8 mask = _mm512_cmp_epi64_mask(values, target_vec, Comparison);
    out_mask->Words()[base / 64] |= static_cast<uint64_t>(mask) << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |=
          static_cast<uint64_t>(CompareInt64Scalar(data[base + i], op, target))
          << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_AVX512_TARGET
void EvaluateScalarInt64Avx512(const int64_t* data, size_t count,
                               BinaryOperation op, int64_t target,
                               ValidityBitmap* out_mask) {
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateScalarInt64Avx512Op<_MM_CMPINT_EQ>(data, count, target, op,
                                                 out_mask);
      return;
    case BinaryOperation::kNotEquals:
      EvaluateScalarInt64Avx512Op<_MM_CMPINT_NE>(data, count, target, op,
                                                 out_mask);
      return;
    case BinaryOperation::kLessThan:
      EvaluateScalarInt64Avx512Op<_MM_CMPINT_LT>(data, count, target, op,
                                                 out_mask);
      return;
    case BinaryOperation::kLessThanEquals:
      EvaluateScalarInt64Avx512Op<_MM_CMPINT_LE>(data, count, target, op,
                                                 out_mask);
      return;
    case BinaryOperation::kGreaterThan:
      EvaluateScalarInt64Avx512Op<_MM_CMPINT_NLE>(data, count, target, op,
                                                  out_mask);
      return;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateScalarInt64Avx512Op<_MM_CMPINT_NLT>(data, count, target, op,
                                                  out_mask);
      return;
    default:
      out_mask->Reset(count, false);
      return;
  }
}

template <int Comparison>
TINYLAMB_AVX512_TARGET void EvaluateVectorInt64Avx512Op(
    const int64_t* lhs, const int64_t* rhs, size_t count, BinaryOperation op,
    ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{7};
  for (size_t base = 0; base < vector_count; base += 8) {
    const __m512i left = _mm512_loadu_si512(lhs + base);
    const __m512i right = _mm512_loadu_si512(rhs + base);
    const __mmask8 mask = _mm512_cmp_epi64_mask(left, right, Comparison);
    out_mask->Words()[base / 64] |= static_cast<uint64_t>(mask) << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |= static_cast<uint64_t>(
                       CompareInt64Scalar(lhs[base + i], op, rhs[base + i]))
                   << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_AVX512_TARGET
void EvaluateVectorInt64Avx512(const int64_t* lhs, const int64_t* rhs,
                               size_t count, BinaryOperation op,
                               ValidityBitmap* out_mask) {
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateVectorInt64Avx512Op<_MM_CMPINT_EQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kNotEquals:
      EvaluateVectorInt64Avx512Op<_MM_CMPINT_NE>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kLessThan:
      EvaluateVectorInt64Avx512Op<_MM_CMPINT_LT>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kLessThanEquals:
      EvaluateVectorInt64Avx512Op<_MM_CMPINT_LE>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kGreaterThan:
      EvaluateVectorInt64Avx512Op<_MM_CMPINT_NLE>(lhs, rhs, count, op,
                                                  out_mask);
      return;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateVectorInt64Avx512Op<_MM_CMPINT_NLT>(lhs, rhs, count, op,
                                                  out_mask);
      return;
    default:
      out_mask->Reset(count, false);
      return;
  }
}

template <int Comparison>
TINYLAMB_AVX512_TARGET void EvaluateScalarDoubleAvx512Op(
    const double* data, size_t count, double target, BinaryOperation op,
    ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const __m512d target_vec = _mm512_set1_pd(target);
  const size_t vector_count = count & ~size_t{7};
  for (size_t base = 0; base < vector_count; base += 8) {
    const __m512d values = _mm512_loadu_pd(data + base);
    const __mmask8 mask = _mm512_cmp_pd_mask(values, target_vec, Comparison);
    out_mask->Words()[base / 64] |= static_cast<uint64_t>(mask) << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |=
          static_cast<uint64_t>(CompareDoubleScalar(data[base + i], op, target))
          << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_AVX512_TARGET
void EvaluateScalarDoubleAvx512(const double* data, size_t count,
                                BinaryOperation op, double target,
                                ValidityBitmap* out_mask) {
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateScalarDoubleAvx512Op<_CMP_EQ_OQ>(data, count, target, op,
                                               out_mask);
      return;
    case BinaryOperation::kNotEquals:
      EvaluateScalarDoubleAvx512Op<_CMP_NEQ_UQ>(data, count, target, op,
                                                out_mask);
      return;
    case BinaryOperation::kLessThan:
      EvaluateScalarDoubleAvx512Op<_CMP_LT_OQ>(data, count, target, op,
                                               out_mask);
      return;
    case BinaryOperation::kLessThanEquals:
      EvaluateScalarDoubleAvx512Op<_CMP_LE_OQ>(data, count, target, op,
                                               out_mask);
      return;
    case BinaryOperation::kGreaterThan:
      EvaluateScalarDoubleAvx512Op<_CMP_GT_OQ>(data, count, target, op,
                                               out_mask);
      return;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateScalarDoubleAvx512Op<_CMP_GE_OQ>(data, count, target, op,
                                               out_mask);
      return;
    default:
      out_mask->Reset(count, false);
      return;
  }
}

template <int Comparison>
TINYLAMB_AVX512_TARGET void EvaluateVectorDoubleAvx512Op(
    const double* lhs, const double* rhs, size_t count, BinaryOperation op,
    ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{7};
  for (size_t base = 0; base < vector_count; base += 8) {
    const __m512d left = _mm512_loadu_pd(lhs + base);
    const __m512d right = _mm512_loadu_pd(rhs + base);
    const __mmask8 mask = _mm512_cmp_pd_mask(left, right, Comparison);
    out_mask->Words()[base / 64] |= static_cast<uint64_t>(mask) << (base % 64);
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |= static_cast<uint64_t>(
                       CompareDoubleScalar(lhs[base + i], op, rhs[base + i]))
                   << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

TINYLAMB_AVX512_TARGET
void EvaluateVectorDoubleAvx512(const double* lhs, const double* rhs,
                                size_t count, BinaryOperation op,
                                ValidityBitmap* out_mask) {
  switch (op) {
    case BinaryOperation::kEquals:
      EvaluateVectorDoubleAvx512Op<_CMP_EQ_OQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kNotEquals:
      EvaluateVectorDoubleAvx512Op<_CMP_NEQ_UQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kLessThan:
      EvaluateVectorDoubleAvx512Op<_CMP_LT_OQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kLessThanEquals:
      EvaluateVectorDoubleAvx512Op<_CMP_LE_OQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kGreaterThan:
      EvaluateVectorDoubleAvx512Op<_CMP_GT_OQ>(lhs, rhs, count, op, out_mask);
      return;
    case BinaryOperation::kGreaterThanEquals:
      EvaluateVectorDoubleAvx512Op<_CMP_GE_OQ>(lhs, rhs, count, op, out_mask);
      return;
    default:
      out_mask->Reset(count, false);
      return;
  }
}

TINYLAMB_AVX512_TARGET
void EvaluateScalarStringAvx512(const std::string_view* data, size_t count,
                                BinaryOperation op, std::string_view target,
                                ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{7};
  if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
    const size_t target_len = target.size();
    const __m512i target_len_vec =
        _mm512_set1_epi64(static_cast<int64_t>(target_len));
    const uint64_t target_prefix = LoadPrefix8BE(target);
    for (size_t base = 0; base < vector_count; base += 8) {
      const __m512i lens =
          _mm512_set_epi64(static_cast<int64_t>(data[base + 7].size()),
                           static_cast<int64_t>(data[base + 6].size()),
                           static_cast<int64_t>(data[base + 5].size()),
                           static_cast<int64_t>(data[base + 4].size()),
                           static_cast<int64_t>(data[base + 3].size()),
                           static_cast<int64_t>(data[base + 2].size()),
                           static_cast<int64_t>(data[base + 1].size()),
                           static_cast<int64_t>(data[base].size()));
      auto len_mask = static_cast<uint32_t>(
          _mm512_cmp_epi64_mask(lens, target_len_vec, _MM_CMPINT_EQ));
      uint32_t eq_bits = 0;
      while (len_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(len_mask));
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
          op == BinaryOperation::kEquals ? eq_bits : ((~eq_bits) & 0xFFU);
      out_mask->Words()[base / 64] |= mask << (base % 64);
    }
  } else if (op == BinaryOperation::kLessThan ||
             op == BinaryOperation::kLessThanEquals ||
             op == BinaryOperation::kGreaterThan ||
             op == BinaryOperation::kGreaterThanEquals) {
    const __m512i target_vec =
        _mm512_set1_epi64(static_cast<int64_t>(LoadPrefix8BE(target)));
    const bool is_less = (op == BinaryOperation::kLessThan ||
                          op == BinaryOperation::kLessThanEquals);
    for (size_t base = 0; base < vector_count; base += 8) {
      const __m512i p_vec =
          _mm512_set_epi64(static_cast<int64_t>(LoadPrefix8BE(data[base + 7])),
                           static_cast<int64_t>(LoadPrefix8BE(data[base + 6])),
                           static_cast<int64_t>(LoadPrefix8BE(data[base + 5])),
                           static_cast<int64_t>(LoadPrefix8BE(data[base + 4])),
                           static_cast<int64_t>(LoadPrefix8BE(data[base + 3])),
                           static_cast<int64_t>(LoadPrefix8BE(data[base + 2])),
                           static_cast<int64_t>(LoadPrefix8BE(data[base + 1])),
                           static_cast<int64_t>(LoadPrefix8BE(data[base])));
      auto res_mask = static_cast<uint32_t>(
          is_less ? _mm512_cmp_epu64_mask(p_vec, target_vec, _MM_CMPINT_LT)
                  : _mm512_cmp_epu64_mask(p_vec, target_vec, _MM_CMPINT_NLE));
      auto eq_mask = static_cast<uint32_t>(
          _mm512_cmp_epu64_mask(p_vec, target_vec, _MM_CMPINT_EQ));
      while (eq_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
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

TINYLAMB_AVX512_TARGET
void EvaluateVectorStringAvx512(const std::string_view* lhs,
                                const std::string_view* rhs, size_t count,
                                BinaryOperation op, ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const size_t vector_count = count & ~size_t{7};
  if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
    for (size_t base = 0; base < vector_count; base += 8) {
      const __m512i l_lens =
          _mm512_set_epi64(static_cast<int64_t>(lhs[base + 7].size()),
                           static_cast<int64_t>(lhs[base + 6].size()),
                           static_cast<int64_t>(lhs[base + 5].size()),
                           static_cast<int64_t>(lhs[base + 4].size()),
                           static_cast<int64_t>(lhs[base + 3].size()),
                           static_cast<int64_t>(lhs[base + 2].size()),
                           static_cast<int64_t>(lhs[base + 1].size()),
                           static_cast<int64_t>(lhs[base].size()));
      const __m512i r_lens =
          _mm512_set_epi64(static_cast<int64_t>(rhs[base + 7].size()),
                           static_cast<int64_t>(rhs[base + 6].size()),
                           static_cast<int64_t>(rhs[base + 5].size()),
                           static_cast<int64_t>(rhs[base + 4].size()),
                           static_cast<int64_t>(rhs[base + 3].size()),
                           static_cast<int64_t>(rhs[base + 2].size()),
                           static_cast<int64_t>(rhs[base + 1].size()),
                           static_cast<int64_t>(rhs[base].size()));
      auto len_mask = static_cast<uint32_t>(
          _mm512_cmp_epi64_mask(l_lens, r_lens, _MM_CMPINT_EQ));
      uint32_t eq_bits = 0;
      while (len_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(len_mask));
        len_mask &= len_mask - 1;
        if (lhs[base + lane] == rhs[base + lane]) {
          eq_bits |= (1U << lane);
        }
      }
      const uint64_t mask =
          op == BinaryOperation::kEquals ? eq_bits : ((~eq_bits) & 0xFFU);
      out_mask->Words()[base / 64] |= mask << (base % 64);
    }
  } else if (op == BinaryOperation::kLessThan ||
             op == BinaryOperation::kLessThanEquals ||
             op == BinaryOperation::kGreaterThan ||
             op == BinaryOperation::kGreaterThanEquals) {
    const bool is_less = (op == BinaryOperation::kLessThan ||
                          op == BinaryOperation::kLessThanEquals);
    for (size_t base = 0; base < vector_count; base += 8) {
      const __m512i l_vec =
          _mm512_set_epi64(static_cast<int64_t>(LoadPrefix8BE(lhs[base + 7])),
                           static_cast<int64_t>(LoadPrefix8BE(lhs[base + 6])),
                           static_cast<int64_t>(LoadPrefix8BE(lhs[base + 5])),
                           static_cast<int64_t>(LoadPrefix8BE(lhs[base + 4])),
                           static_cast<int64_t>(LoadPrefix8BE(lhs[base + 3])),
                           static_cast<int64_t>(LoadPrefix8BE(lhs[base + 2])),
                           static_cast<int64_t>(LoadPrefix8BE(lhs[base + 1])),
                           static_cast<int64_t>(LoadPrefix8BE(lhs[base])));
      const __m512i r_vec =
          _mm512_set_epi64(static_cast<int64_t>(LoadPrefix8BE(rhs[base + 7])),
                           static_cast<int64_t>(LoadPrefix8BE(rhs[base + 6])),
                           static_cast<int64_t>(LoadPrefix8BE(rhs[base + 5])),
                           static_cast<int64_t>(LoadPrefix8BE(rhs[base + 4])),
                           static_cast<int64_t>(LoadPrefix8BE(rhs[base + 3])),
                           static_cast<int64_t>(LoadPrefix8BE(rhs[base + 2])),
                           static_cast<int64_t>(LoadPrefix8BE(rhs[base + 1])),
                           static_cast<int64_t>(LoadPrefix8BE(rhs[base])));
      auto res_mask = static_cast<uint32_t>(
          is_less ? _mm512_cmp_epu64_mask(l_vec, r_vec, _MM_CMPINT_LT)
                  : _mm512_cmp_epu64_mask(l_vec, r_vec, _MM_CMPINT_NLE));
      auto eq_mask = static_cast<uint32_t>(
          _mm512_cmp_epu64_mask(l_vec, r_vec, _MM_CMPINT_EQ));
      while (eq_mask != 0) {
        const auto lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
        eq_mask &= eq_mask - 1;
        if (CompareStringScalar(lhs[base + lane], op, rhs[base + lane])) {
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
      word_mask |= static_cast<uint64_t>(
                       CompareStringScalar(lhs[base + i], op, rhs[base + i]))
                   << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

#elif defined(__aarch64__)

inline uint32x4_t LoadNeonWeights() {
  static constexpr uint32_t kWeights[4] = {1U, 2U, 4U, 8U};
  return vld1q_u32(kWeights);
}

inline uint64_t PackNeonMask4(uint64x2_t cmp0, uint64x2_t cmp1,
                              uint32x4_t weights) {
  const uint32x4_t packed =
      vuzp1q_u32(vreinterpretq_u32_u64(cmp0), vreinterpretq_u32_u64(cmp1));
  return static_cast<uint64_t>(vaddvq_u32(vandq_u32(packed, weights)));
}

template <typename CmpFn>
inline void RunNeonMaskLoop(size_t vector_count, ValidityBitmap* out_mask,
                            uint32x4_t weights, CmpFn&& cmp4) {
  for (size_t base = 0; base < vector_count; base += 4) {
    out_mask->Words()[base / 64] |= cmp4(base, weights) << (base % 64);
  }
}

template <typename Cmp4Fn, typename TailScalarFn>
inline void DispatchNeon6Compare(size_t count, BinaryOperation op,
                                 ValidityBitmap* out_mask, uint32x4_t weights,
                                 Cmp4Fn&& cmp4, TailScalarFn&& tail_cmp) {
  const size_t vector_count = count & ~size_t{3};
  if (!cmp4(vector_count)) {
    return;
  }
  if (vector_count != count) {
    const size_t base = vector_count;
    const size_t remaining = count - vector_count;
    uint64_t word_mask = 0;
    for (size_t i = 0; i < remaining; ++i) {
      word_mask |= static_cast<uint64_t>(tail_cmp(base + i, op)) << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}

void EvaluateScalarInt64Neon(const int64_t* data, size_t count,
                             BinaryOperation op, int64_t target,
                             ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const int64x2_t target_vec = vdupq_n_s64(target);
  const uint32x4_t weights = LoadNeonWeights();
  const auto cmp4 = [&](size_t vector_count) -> bool {
    auto run = [&](auto pred) {
      RunNeonMaskLoop(
          vector_count, out_mask, weights, [&](size_t base, uint32x4_t w) {
            const int64x2_t v0 = vld1q_s64(data + base);
            const int64x2_t v1 = vld1q_s64(data + base + 2);
            return PackNeonMask4(pred(v0, target_vec), pred(v1, target_vec), w);
          });
    };
    switch (op) {
      case BinaryOperation::kEquals:
        run([](int64x2_t a, int64x2_t b) { return vceqq_s64(a, b); });
        return true;
      case BinaryOperation::kNotEquals:
        run([](int64x2_t a, int64x2_t b) {
          return vreinterpretq_u64_u32(
              vmvnq_u32(vreinterpretq_u32_u64(vceqq_s64(a, b))));
        });
        return true;
      case BinaryOperation::kLessThan:
        run([](int64x2_t a, int64x2_t b) { return vcltq_s64(a, b); });
        return true;
      case BinaryOperation::kLessThanEquals:
        run([](int64x2_t a, int64x2_t b) { return vcleq_s64(a, b); });
        return true;
      case BinaryOperation::kGreaterThan:
        run([](int64x2_t a, int64x2_t b) { return vcgtq_s64(a, b); });
        return true;
      case BinaryOperation::kGreaterThanEquals:
        run([](int64x2_t a, int64x2_t b) { return vcgeq_s64(a, b); });
        return true;
      default:
        return false;
    }
  };
  DispatchNeon6Compare(count, op, out_mask, weights, cmp4,
                       [&](size_t i, BinaryOperation cmp_op) {
                         return CompareInt64Scalar(data[i], cmp_op, target);
                       });
}

void EvaluateVectorInt64Neon(const int64_t* lhs, const int64_t* rhs,
                             size_t count, BinaryOperation op,
                             ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const uint32x4_t weights = LoadNeonWeights();
  const auto cmp4 = [&](size_t vector_count) -> bool {
    auto run = [&](auto pred) {
      RunNeonMaskLoop(vector_count, out_mask, weights,
                      [&](size_t base, uint32x4_t w) {
                        const int64x2_t l0 = vld1q_s64(lhs + base);
                        const int64x2_t l1 = vld1q_s64(lhs + base + 2);
                        const int64x2_t r0 = vld1q_s64(rhs + base);
                        const int64x2_t r1 = vld1q_s64(rhs + base + 2);
                        return PackNeonMask4(pred(l0, r0), pred(l1, r1), w);
                      });
    };
    switch (op) {
      case BinaryOperation::kEquals:
        run([](int64x2_t a, int64x2_t b) { return vceqq_s64(a, b); });
        return true;
      case BinaryOperation::kNotEquals:
        run([](int64x2_t a, int64x2_t b) {
          return vreinterpretq_u64_u32(
              vmvnq_u32(vreinterpretq_u32_u64(vceqq_s64(a, b))));
        });
        return true;
      case BinaryOperation::kLessThan:
        run([](int64x2_t a, int64x2_t b) { return vcltq_s64(a, b); });
        return true;
      case BinaryOperation::kLessThanEquals:
        run([](int64x2_t a, int64x2_t b) { return vcleq_s64(a, b); });
        return true;
      case BinaryOperation::kGreaterThan:
        run([](int64x2_t a, int64x2_t b) { return vcgtq_s64(a, b); });
        return true;
      case BinaryOperation::kGreaterThanEquals:
        run([](int64x2_t a, int64x2_t b) { return vcgeq_s64(a, b); });
        return true;
      default:
        return false;
    }
  };
  DispatchNeon6Compare(count, op, out_mask, weights, cmp4,
                       [&](size_t i, BinaryOperation cmp_op) {
                         return CompareInt64Scalar(lhs[i], cmp_op, rhs[i]);
                       });
}

void EvaluateScalarDoubleNeon(const double* data, size_t count,
                              BinaryOperation op, double target,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const float64x2_t target_vec = vdupq_n_f64(target);
  const uint32x4_t weights = LoadNeonWeights();
  const auto cmp4 = [&](size_t vector_count) -> bool {
    auto run = [&](auto pred) {
      RunNeonMaskLoop(
          vector_count, out_mask, weights, [&](size_t base, uint32x4_t w) {
            const float64x2_t v0 = vld1q_f64(data + base);
            const float64x2_t v1 = vld1q_f64(data + base + 2);
            return PackNeonMask4(pred(v0, target_vec), pred(v1, target_vec), w);
          });
    };
    switch (op) {
      case BinaryOperation::kEquals:
        run([](float64x2_t a, float64x2_t b) { return vceqq_f64(a, b); });
        return true;
      case BinaryOperation::kNotEquals:
        // Inverting the ordered-equal mask yields the *unordered* not-equal
        // mask (true for NaN lanes), which is what TryEvaluateBinary and the
        // scalar tail below both return.
        run([](float64x2_t a, float64x2_t b) {
          return vreinterpretq_u64_u32(
              vmvnq_u32(vreinterpretq_u32_u64(vceqq_f64(a, b))));
        });
        return true;
      case BinaryOperation::kLessThan:
        run([](float64x2_t a, float64x2_t b) { return vcltq_f64(a, b); });
        return true;
      case BinaryOperation::kLessThanEquals:
        run([](float64x2_t a, float64x2_t b) { return vcleq_f64(a, b); });
        return true;
      case BinaryOperation::kGreaterThan:
        run([](float64x2_t a, float64x2_t b) { return vcgtq_f64(a, b); });
        return true;
      case BinaryOperation::kGreaterThanEquals:
        run([](float64x2_t a, float64x2_t b) { return vcgeq_f64(a, b); });
        return true;
      default:
        return false;
    }
  };
  DispatchNeon6Compare(count, op, out_mask, weights, cmp4,
                       [&](size_t i, BinaryOperation cmp_op) {
                         return CompareDoubleScalar(data[i], cmp_op, target);
                       });
}

void EvaluateVectorDoubleNeon(const double* lhs, const double* rhs,
                              size_t count, BinaryOperation op,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const uint32x4_t weights = LoadNeonWeights();
  const auto cmp4 = [&](size_t vector_count) -> bool {
    auto run = [&](auto pred) {
      RunNeonMaskLoop(vector_count, out_mask, weights,
                      [&](size_t base, uint32x4_t w) {
                        const float64x2_t l0 = vld1q_f64(lhs + base);
                        const float64x2_t l1 = vld1q_f64(lhs + base + 2);
                        const float64x2_t r0 = vld1q_f64(rhs + base);
                        const float64x2_t r1 = vld1q_f64(rhs + base + 2);
                        return PackNeonMask4(pred(l0, r0), pred(l1, r1), w);
                      });
    };
    switch (op) {
      case BinaryOperation::kEquals:
        run([](float64x2_t a, float64x2_t b) { return vceqq_f64(a, b); });
        return true;
      case BinaryOperation::kNotEquals:
        run([](float64x2_t a, float64x2_t b) {
          return vreinterpretq_u64_u32(
              vmvnq_u32(vreinterpretq_u32_u64(vceqq_f64(a, b))));
        });
        return true;
      case BinaryOperation::kLessThan:
        run([](float64x2_t a, float64x2_t b) { return vcltq_f64(a, b); });
        return true;
      case BinaryOperation::kLessThanEquals:
        run([](float64x2_t a, float64x2_t b) { return vcleq_f64(a, b); });
        return true;
      case BinaryOperation::kGreaterThan:
        run([](float64x2_t a, float64x2_t b) { return vcgtq_f64(a, b); });
        return true;
      case BinaryOperation::kGreaterThanEquals:
        run([](float64x2_t a, float64x2_t b) { return vcgeq_f64(a, b); });
        return true;
      default:
        return false;
    }
  };
  DispatchNeon6Compare(count, op, out_mask, weights, cmp4,
                       [&](size_t i, BinaryOperation cmp_op) {
                         return CompareDoubleScalar(lhs[i], cmp_op, rhs[i]);
                       });
}

void EvaluateScalarStringNeon(const std::string_view* data, size_t count,
                              BinaryOperation op, std::string_view target,
                              ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const uint32x4_t weights = LoadNeonWeights();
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
      uint32_t len_mask = static_cast<uint32_t>(
          PackNeonMask4(vceqq_u64(l0, target_len_vec),
                        vceqq_u64(l1, target_len_vec), weights));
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
      uint32_t res_mask = static_cast<uint32_t>(PackNeonMask4(c0, c1, weights));
      uint32_t eq_mask = static_cast<uint32_t>(PackNeonMask4(
          vceqq_u64(p0, target_vec), vceqq_u64(p1, target_vec), weights));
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

void EvaluateVectorStringNeon(const std::string_view* lhs,
                              const std::string_view* rhs, size_t count,
                              BinaryOperation op, ValidityBitmap* out_mask) {
  out_mask->Reset(count, false);
  const uint32x4_t weights = LoadNeonWeights();
  const size_t vector_count = count & ~size_t{3};
  if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
    for (size_t base = 0; base < vector_count; base += 4) {
      const uint64_t l_arr[4] = {
          static_cast<uint64_t>(lhs[base].size()),
          static_cast<uint64_t>(lhs[base + 1].size()),
          static_cast<uint64_t>(lhs[base + 2].size()),
          static_cast<uint64_t>(lhs[base + 3].size()),
      };
      const uint64_t r_arr[4] = {
          static_cast<uint64_t>(rhs[base].size()),
          static_cast<uint64_t>(rhs[base + 1].size()),
          static_cast<uint64_t>(rhs[base + 2].size()),
          static_cast<uint64_t>(rhs[base + 3].size()),
      };
      const uint64x2_t l0 = vld1q_u64(l_arr);
      const uint64x2_t l1 = vld1q_u64(l_arr + 2);
      const uint64x2_t r0 = vld1q_u64(r_arr);
      const uint64x2_t r1 = vld1q_u64(r_arr + 2);
      uint32_t len_mask = static_cast<uint32_t>(
          PackNeonMask4(vceqq_u64(l0, r0), vceqq_u64(l1, r1), weights));
      uint32_t eq_bits = 0;
      while (len_mask != 0) {
        const uint32_t lane = static_cast<uint32_t>(std::countr_zero(len_mask));
        len_mask &= len_mask - 1;
        if (lhs[base + lane] == rhs[base + lane]) {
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
    const bool is_less = (op == BinaryOperation::kLessThan ||
                          op == BinaryOperation::kLessThanEquals);
    for (size_t base = 0; base < vector_count; base += 4) {
      const uint64_t l_arr[4] = {
          LoadPrefix8BE(lhs[base]),
          LoadPrefix8BE(lhs[base + 1]),
          LoadPrefix8BE(lhs[base + 2]),
          LoadPrefix8BE(lhs[base + 3]),
      };
      const uint64_t r_arr[4] = {
          LoadPrefix8BE(rhs[base]),
          LoadPrefix8BE(rhs[base + 1]),
          LoadPrefix8BE(rhs[base + 2]),
          LoadPrefix8BE(rhs[base + 3]),
      };
      const uint64x2_t l0 = vld1q_u64(l_arr);
      const uint64x2_t l1 = vld1q_u64(l_arr + 2);
      const uint64x2_t r0 = vld1q_u64(r_arr);
      const uint64x2_t r1 = vld1q_u64(r_arr + 2);
      const uint64x2_t c0 = is_less ? vcltq_u64(l0, r0) : vcgtq_u64(l0, r0);
      const uint64x2_t c1 = is_less ? vcltq_u64(l1, r1) : vcgtq_u64(l1, r1);
      uint32_t res_mask = static_cast<uint32_t>(PackNeonMask4(c0, c1, weights));
      uint32_t eq_mask = static_cast<uint32_t>(
          PackNeonMask4(vceqq_u64(l0, r0), vceqq_u64(l1, r1), weights));
      while (eq_mask != 0) {
        const uint32_t lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
        eq_mask &= eq_mask - 1;
        if (CompareStringScalar(lhs[base + lane], op, rhs[base + lane])) {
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
      word_mask |= static_cast<uint64_t>(
                       CompareStringScalar(lhs[base + i], op, rhs[base + i]))
                   << i;
    }
    OrWordMask(out_mask, vector_count / 64, word_mask << (vector_count % 64),
               (vector_count % 64) + remaining);
  }
}
#endif

SimdIsa AutoDetectIsa() {
#if defined(__x86_64__) || defined(__i386__)
  if (HasAvx512()) {
    return SimdIsa::kAvx512;
  }
  if (HasAvx2()) {
    return SimdIsa::kAvx2;
  }
  if (HasSse2()) {
    return SimdIsa::kSse2;
  }
  return SimdIsa::kScalar;
#elif defined(__aarch64__)
  return SimdIsa::kNeon;
#else
  return SimdIsa::kScalar;
#endif
}

SimdIsa EnvIsaOverride() {
  static const SimdIsa kEnvIsa = []() {
    const char* raw = ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_SIMD_ISA");
    if (raw == nullptr || raw[0] == '\0') {
      return SimdIsa::kAuto;
    }
    return SimdComparisonKernel::ParseIsaName(raw);
  }();
  return kEnvIsa;
}

}  // namespace

SimdIsa SimdComparisonKernel::ParseIsaName(std::string_view name) {
  std::string lower;
  lower.reserve(name.size());
  for (char c : name) {
    lower.push_back(
        static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  if (lower == "scalar") {
    return SimdIsa::kScalar;
  }
  if (lower == "sse2") {
    return SimdIsa::kSse2;
  }
  if (lower == "avx2") {
    return SimdIsa::kAvx2;
  }
  if (lower == "avx512" || lower == "avx-512") {
    return SimdIsa::kAvx512;
  }
  if (lower == "neon") {
    return SimdIsa::kNeon;
  }
  return SimdIsa::kAuto;
}

bool SimdComparisonKernel::IsIsaSupported(SimdIsa isa) {
  switch (isa) {
    case SimdIsa::kAuto:
    case SimdIsa::kScalar:
      return true;
    case SimdIsa::kSse2:
#if defined(__x86_64__) || defined(__i386__)
      return HasSse2();
#else
      return false;
#endif
    case SimdIsa::kAvx2:
#if defined(__x86_64__) || defined(__i386__)
      return HasAvx2();
#else
      return false;
#endif
    case SimdIsa::kAvx512:
#if defined(__x86_64__) || defined(__i386__)
      return HasAvx512();
#else
      return false;
#endif
    case SimdIsa::kNeon:
#ifdef __aarch64__
      return true;
#else
      return false;
#endif
  }
  return false;
}

void SimdComparisonKernel::SetThreadLocalIsaOverride(SimdIsa isa) {
  g_tls_isa_override = isa;
}

SimdIsa SimdComparisonKernel::ThreadLocalIsaOverride() {
  return g_tls_isa_override;
}

SimdIsa SimdComparisonKernel::ActiveIsa() {
  const SimdIsa requested = g_tls_isa_override != SimdIsa::kAuto
                                ? g_tls_isa_override
                                : EnvIsaOverride();
  if (requested != SimdIsa::kAuto && IsIsaSupported(requested)) {
    return requested;
  }
  return AutoDetectIsa();
}

void SimdComparisonKernel::CompareInt64(const int64_t* data, size_t count,
                                        BinaryOperation op, int64_t target,
                                        ValidityBitmap* out_mask) {
  if (out_mask == nullptr) {
    return;
  }
  const SimdIsa isa = ActiveIsa();
#if defined(__x86_64__) || defined(__i386__)
  if (isa == SimdIsa::kAvx512) {
    EvaluateScalarInt64Avx512(data, count, op, target, out_mask);
    return;
  }
  if (isa == SimdIsa::kAvx2) {
    EvaluateScalarInt64Avx2(data, count, op, target, out_mask);
    return;
  }
  if (isa == SimdIsa::kSse2) {
    EvaluateScalarInt64Sse2(data, count, op, target, out_mask);
    return;
  }
#elif defined(__aarch64__)
  if (isa == SimdIsa::kNeon) {
    EvaluateScalarInt64Neon(data, count, op, target, out_mask);
    return;
  }
#else
  (void)isa;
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
  const SimdIsa isa = ActiveIsa();
#if defined(__x86_64__) || defined(__i386__)
  if (isa == SimdIsa::kAvx512) {
    EvaluateScalarDoubleAvx512(data, count, op, target, out_mask);
    return;
  }
  if (isa == SimdIsa::kAvx2) {
    EvaluateScalarDoubleAvx2(data, count, op, target, out_mask);
    return;
  }
  if (isa == SimdIsa::kSse2) {
    EvaluateScalarDoubleSse2(data, count, op, target, out_mask);
    return;
  }
#elif defined(__aarch64__)
  if (isa == SimdIsa::kNeon) {
    EvaluateScalarDoubleNeon(data, count, op, target, out_mask);
    return;
  }
#else
  (void)isa;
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
  const SimdIsa isa = ActiveIsa();
#if defined(__x86_64__) || defined(__i386__)
  if (isa == SimdIsa::kAvx512) {
    EvaluateScalarStringAvx512(data, count, op, target, out_mask);
    return;
  }
  if (isa == SimdIsa::kAvx2) {
    EvaluateScalarStringAvx2(data, count, op, target, out_mask);
    return;
  }
  if (isa == SimdIsa::kSse2) {
    EvaluateScalarStringSse2(data, count, op, target, out_mask);
    return;
  }
#elif defined(__aarch64__)
  if (isa == SimdIsa::kNeon) {
    EvaluateScalarStringNeon(data, count, op, target, out_mask);
    return;
  }
#else
  (void)isa;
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
  const SimdIsa isa = ActiveIsa();
#if defined(__x86_64__) || defined(__i386__)
  if (isa == SimdIsa::kAvx512) {
    EvaluateVectorInt64Avx512(lhs, rhs, count, op, out_mask);
    return;
  }
  if (isa == SimdIsa::kAvx2) {
    EvaluateVectorInt64Avx2(lhs, rhs, count, op, out_mask);
    return;
  }
  if (isa == SimdIsa::kSse2) {
    EvaluateVectorInt64Sse2(lhs, rhs, count, op, out_mask);
    return;
  }
#elif defined(__aarch64__)
  if (isa == SimdIsa::kNeon) {
    EvaluateVectorInt64Neon(lhs, rhs, count, op, out_mask);
    return;
  }
#else
  (void)isa;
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
  const SimdIsa isa = ActiveIsa();
#if defined(__x86_64__) || defined(__i386__)
  if (isa == SimdIsa::kAvx512) {
    EvaluateVectorDoubleAvx512(lhs, rhs, count, op, out_mask);
    return;
  }
  if (isa == SimdIsa::kAvx2) {
    EvaluateVectorDoubleAvx2(lhs, rhs, count, op, out_mask);
    return;
  }
  if (isa == SimdIsa::kSse2) {
    EvaluateVectorDoubleSse2(lhs, rhs, count, op, out_mask);
    return;
  }
#elif defined(__aarch64__)
  if (isa == SimdIsa::kNeon) {
    EvaluateVectorDoubleNeon(lhs, rhs, count, op, out_mask);
    return;
  }
#else
  (void)isa;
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

void SimdComparisonKernel::CompareStringVectors(const std::string_view* lhs,
                                                const std::string_view* rhs,
                                                size_t count,
                                                BinaryOperation op,
                                                ValidityBitmap* out_mask) {
  if (out_mask == nullptr) {
    return;
  }
  const SimdIsa isa = ActiveIsa();
#if defined(__x86_64__) || defined(__i386__)
  if (isa == SimdIsa::kAvx512) {
    EvaluateVectorStringAvx512(lhs, rhs, count, op, out_mask);
    return;
  }
  if (isa == SimdIsa::kAvx2) {
    EvaluateVectorStringAvx2(lhs, rhs, count, op, out_mask);
    return;
  }
  if (isa == SimdIsa::kSse2) {
    EvaluateVectorStringSse2(lhs, rhs, count, op, out_mask);
    return;
  }
#elif defined(__aarch64__)
  if (isa == SimdIsa::kNeon) {
    EvaluateVectorStringNeon(lhs, rhs, count, op, out_mask);
    return;
  }
#else
  (void)isa;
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

}  // namespace tinylamb
