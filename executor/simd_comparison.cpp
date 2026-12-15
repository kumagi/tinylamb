/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/simd_comparison.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <type_traits>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#elif defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "common/constants.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/process.hpp"
#include "expression/selection_vector.hpp"

namespace tinylamb {

namespace {

using BO = BinaryOperation;
using SV = std::string_view;
using VB = ValidityBitmap;

template <typename T>
struct CmpCtx {
  const T* lhs;
  const T* rhs;
  size_t n;
  BO op;
  T target;
  VB* out;
};

thread_local SimdIsa g_tls_isa_override = SimdIsa::kAuto;

inline void WriteWordMask(VB* out_mask, size_t word_index, uint64_t word_mask,
                          size_t valid_bits, bool is_or = false) {
  const uint64_t masked = valid_bits >= 64
                              ? word_mask
                              : (word_mask & ((uint64_t{1} << valid_bits) - 1));
  auto& words = out_mask->Words();
  if (is_or) {
    words[word_index] |= masked;
  } else {
    words[word_index] = masked;
  }
}

// BinaryExpression::TryEvaluateBinary returns TRUE for `NaN != anything`.
// Every CompareDouble path must use this same unordered predicate.
inline bool DoubleNotEquals(double value, double target) {
  return value != target || std::isnan(value) || std::isnan(target);
}

[[maybe_unused]] inline uint64_t LoadPrefix8BE(std::string_view s) {
  uint64_t raw = 0;
  const size_t n = std::min<size_t>(s.size(), 8);
  if (n > 0) {
    std::memcpy(&raw, s.data(), n);
  }
  return be64toh(raw);
}

template <typename T>
inline bool CompareScalarVal(T a, BO op, T b) {
  switch (op) {
    case BO::kEquals:
      return a == b;
    case BO::kNotEquals:
      if constexpr (std::is_same_v<T, double>) {
        return DoubleNotEquals(a, b);
      } else {
        return a != b;
      }
    case BO::kLessThan:
      return a < b;
    case BO::kLessThanEquals:
      return a <= b;
    case BO::kGreaterThan:
      return a > b;
    case BO::kGreaterThanEquals:
      return a >= b;
    default:
      return false;
  }
}

template <typename PredAtIdx>
void EvaluateScalarLoop(size_t count, VB* out_mask, PredAtIdx&& pred) {
  out_mask->Reset(count, false);
  for (size_t base = 0; base < count; base += 64) {
    const size_t bits = std::min<size_t>(64, count - base);
    uint64_t word_mask = 0;
    for (size_t i = 0; i < bits; ++i) {
      word_mask |= static_cast<uint64_t>(pred(base + i)) << i;
    }
    WriteWordMask(out_mask, base / 64, word_mask, bits);
  }
}

template <typename T, bool IsScalar>
void EvaluateFallback(const CmpCtx<T>& c) {
  if (!IsComparison(c.op)) {
    c.out->Reset(c.n, false);
    return;
  }
  EvaluateScalarLoop(c.n, c.out, [&](size_t idx) {
    return CompareScalarVal<T>(c.lhs[idx], c.op,
                               IsScalar ? c.target : c.rhs[idx]);
  });
}

template <typename T, bool IsScalar>
[[maybe_unused]] void RunTail(const CmpCtx<T>& c, size_t nvec) {
  if (nvec == c.n) {
    return;
  }
  uint64_t word_mask = 0;
  for (size_t i = nvec; i < c.n; ++i) {
    word_mask |= static_cast<uint64_t>(CompareScalarVal<T>(
                     c.lhs[i], c.op, IsScalar ? c.target : c.rhs[i]))
                 << (i - nvec);
  }
  WriteWordMask(c.out, nvec / 64, word_mask << (nvec % 64),
                (nvec % 64) + (c.n - nvec), /*is_or=*/true);
}

template <bool IsScalar>
[[maybe_unused]] inline uint64_t ResolveStringEqMask(const CmpCtx<SV>& c,
                                                     uint32_t len_mask,
                                                     uint64_t target_prefix,
                                                     size_t base,
                                                     uint32_t all_lanes_mask) {
  const size_t tlen = c.target.size();
  uint32_t eq_bits = 0;
  while (len_mask != 0) {
    const auto lane = static_cast<uint32_t>(std::countr_zero(len_mask));
    len_mask &= len_mask - 1;
    const SV s = c.lhs[base + lane];
    bool match = false;
    if constexpr (IsScalar) {
      match = (tlen == 0) ||
              ((LoadPrefix8BE(s) == target_prefix) &&
               (tlen <= 8 ||
                std::memcmp(s.data() + 8, c.target.data() + 8, tlen - 8) == 0));
    } else {
      match = (s == c.rhs[base + lane]);
    }
    if (match) {
      eq_bits |= (1U << lane);
    }
  }
  return c.op == BO::kEquals ? eq_bits : ((~eq_bits) & all_lanes_mask);
}

template <bool IsScalar>
[[maybe_unused]] inline uint64_t ResolveStringOrdMask(const CmpCtx<SV>& c,
                                                      uint32_t res_mask,
                                                      uint32_t eq_mask,
                                                      size_t base) {
  while (eq_mask != 0) {
    const auto lane = static_cast<uint32_t>(std::countr_zero(eq_mask));
    eq_mask &= eq_mask - 1;
    const SV r = IsScalar ? c.target : c.rhs[base + lane];
    if (CompareScalarVal<SV>(c.lhs[base + lane], c.op, r)) {
      res_mask |= (1U << lane);
    }
  }
  return static_cast<uint64_t>(res_mask);
}

[[maybe_unused]] constexpr bool IsEqOrNeq(BO op) {
  return op == BO::kEquals || op == BO::kNotEquals;
}

[[maybe_unused]] constexpr bool IsOrdOp(BO op) {
  return op == BO::kLessThan || op == BO::kLessThanEquals ||
         op == BO::kGreaterThan || op == BO::kGreaterThanEquals;
}

template <int Eq, int Ne, int Lt, int Le, int Gt, int Ge, typename Fn>
inline void DispatchCmpImm(BO op, size_t n, VB* out, Fn&& fn) {
  switch (op) {
    case BO::kEquals:
      return fn(std::integral_constant<int, Eq>{});
    case BO::kNotEquals:
      return fn(std::integral_constant<int, Ne>{});
    case BO::kLessThan:
      return fn(std::integral_constant<int, Lt>{});
    case BO::kLessThanEquals:
      return fn(std::integral_constant<int, Le>{});
    case BO::kGreaterThan:
      return fn(std::integral_constant<int, Gt>{});
    case BO::kGreaterThanEquals:
      return fn(std::integral_constant<int, Ge>{});
    default:
      out->Reset(n, false);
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
  static const bool ok = __builtin_cpu_supports("sse2");
  return ok;
#else
  return false;
#endif
}

bool HasAvx2() {
#ifdef __AVX2__
  return true;
#elif defined(__GNUC__) || defined(__clang__)
  static const bool ok = __builtin_cpu_supports("avx2");
  return ok;
#else
  return false;
#endif
}

bool HasAvx512() {
#if defined(__AVX512F__) && defined(__AVX512VL__)
  return true;
#elif defined(__GNUC__) || defined(__clang__)
  static const bool ok =
      __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vl");
  return ok;
#else
  return false;
#endif
}

// ---------- SSE2 (2x128 = 4 lanes/iter) ----------

TINYLAMB_SSE2_TARGET inline __m128i Sse2CmpEqEpi64(__m128i a, __m128i b) {
  const __m128i eq32 = _mm_cmpeq_epi32(a, b);
  return _mm_and_si128(eq32, _mm_shuffle_epi32(eq32, _MM_SHUFFLE(2, 3, 0, 1)));
}

TINYLAMB_SSE2_TARGET inline __m128i Sse2CmpGtEpi64(__m128i a, __m128i b) {
  const __m128i sign_bit_lo = _mm_set_epi32(0, static_cast<int>(0x80000000U), 0,
                                            static_cast<int>(0x80000000U));
  const __m128i gt32 = _mm_cmpgt_epi32(_mm_xor_si128(a, sign_bit_lo),
                                       _mm_xor_si128(b, sign_bit_lo));
  const __m128i eq32 = _mm_cmpeq_epi32(a, b);
  return _mm_or_si128(
      gt32,
      _mm_and_si128(eq32, _mm_shuffle_epi32(gt32, _MM_SHUFFLE(2, 2, 0, 0))));
}

TINYLAMB_SSE2_TARGET inline uint64_t Sse2CompareInt64Pair(
    __m128i l0, __m128i l1, __m128i r0, __m128i r1, BinaryOperation op) {
  __m128i c0{};
  __m128i c1{};
  bool inv = false;
  auto set_eq = [&](__m128i a0, __m128i b0, __m128i a1, __m128i b1) {
    c0 = Sse2CmpEqEpi64(a0, b0);
    c1 = Sse2CmpEqEpi64(a1, b1);
  };
  auto set_gt = [&](__m128i a0, __m128i b0, __m128i a1, __m128i b1) {
    c0 = Sse2CmpGtEpi64(a0, b0);
    c1 = Sse2CmpGtEpi64(a1, b1);
  };
  switch (op) {
    case BinaryOperation::kNotEquals:
      inv = true;
      [[fallthrough]];
    case BinaryOperation::kEquals:
      set_eq(l0, r0, l1, r1);
      break;
    case BinaryOperation::kGreaterThanEquals:
      inv = true;
      [[fallthrough]];
    case BinaryOperation::kLessThan:
      set_gt(r0, l0, r1, l1);
      break;
    case BinaryOperation::kLessThanEquals:
      inv = true;
      [[fallthrough]];
    case BinaryOperation::kGreaterThan:
      set_gt(l0, r0, l1, r1);
      break;
    default:
      return 0;
  }
  const uint64_t mask =
      static_cast<uint64_t>(_mm_movemask_pd(_mm_castsi128_pd(c0))) |
      (static_cast<uint64_t>(_mm_movemask_pd(_mm_castsi128_pd(c1))) << 2);
  return inv ? ((~mask) & 0xFULL) : mask;
}

template <bool IsScalar>
TINYLAMB_SSE2_TARGET void EvaluateInt64Sse2(const CmpCtx<int64_t>& c) {
  c.out->Reset(c.n, false);
  if (!IsComparison(c.op)) {
    return;
  }
  const __m128i tv = _mm_set1_epi64x(c.target);
  const size_t nvec = c.n & ~size_t{3};
  for (size_t b = 0; b < nvec; b += 4) {
    const __m128i l0 =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(c.lhs + b));
    const __m128i l1 =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(c.lhs + b + 2));
    const __m128i r0 =
        IsScalar ? tv
                 : _mm_loadu_si128(reinterpret_cast<const __m128i*>(c.rhs + b));
    const __m128i r1 =
        IsScalar
            ? tv
            : _mm_loadu_si128(reinterpret_cast<const __m128i*>(c.rhs + b + 2));
    c.out->Words()[b / 64] |= Sse2CompareInt64Pair(l0, l1, r0, r1, c.op)
                              << (b % 64);
  }
  RunTail<int64_t, IsScalar>(c, nvec);
}

template <bool IsScalar>
TINYLAMB_SSE2_TARGET void EvaluateDoubleSse2(const CmpCtx<double>& c) {
  c.out->Reset(c.n, false);
  const __m128d tv = _mm_set1_pd(c.target);
  const size_t nvec = c.n & ~size_t{3};
  auto run = [&](auto cmp) {
    for (size_t b = 0; b < nvec; b += 4) {
      const __m128d r0 = IsScalar ? tv : _mm_loadu_pd(c.rhs + b);
      const __m128d r1 = IsScalar ? tv : _mm_loadu_pd(c.rhs + b + 2);
      const auto m0 = static_cast<uint64_t>(
          _mm_movemask_pd(cmp(_mm_loadu_pd(c.lhs + b), r0)));
      const auto m1 = static_cast<uint64_t>(
          _mm_movemask_pd(cmp(_mm_loadu_pd(c.lhs + b + 2), r1)));
      c.out->Words()[b / 64] |= (m0 | (m1 << 2)) << (b % 64);
    }
    RunTail<double, IsScalar>(c, nvec);
  };
  switch (c.op) {
    case BO::kEquals:
      return run([](__m128d a, __m128d b) { return _mm_cmpeq_pd(a, b); });
    case BO::kNotEquals:
      return run([](__m128d a, __m128d b) { return _mm_cmpneq_pd(a, b); });
    case BO::kLessThan:
      return run([](__m128d a, __m128d b) { return _mm_cmplt_pd(a, b); });
    case BO::kLessThanEquals:
      return run([](__m128d a, __m128d b) { return _mm_cmple_pd(a, b); });
    case BO::kGreaterThan:
      return run([](__m128d a, __m128d b) { return _mm_cmpgt_pd(a, b); });
    case BO::kGreaterThanEquals:
      return run([](__m128d a, __m128d b) { return _mm_cmpge_pd(a, b); });
    default:
      return;
  }
}

template <bool IsScalar>
TINYLAMB_SSE2_TARGET void EvaluateStringSse2(const CmpCtx<SV>& c) {
  c.out->Reset(c.n, false);
  const size_t nvec = c.n & ~size_t{3};
  auto load2 = [](const SV* p, size_t off, auto fn) {
    return _mm_set_epi64x(static_cast<int64_t>(fn(p[off + 1])),
                          static_cast<int64_t>(fn(p[off])));
  };
  if (IsEqOrNeq(c.op)) {
    const __m128i tlen = _mm_set1_epi64x(static_cast<int64_t>(c.target.size()));
    const uint64_t tpref = IsScalar ? LoadPrefix8BE(c.target) : 0;
    auto get_len = [](SV s) { return s.size(); };
    for (size_t b = 0; b < nvec; b += 4) {
      const __m128i l0 = load2(c.lhs, b, get_len);
      const __m128i l1 = load2(c.lhs, b + 2, get_len);
      const __m128i r0 = IsScalar ? tlen : load2(c.rhs, b, get_len);
      const __m128i r1 = IsScalar ? tlen : load2(c.rhs, b + 2, get_len);
      const auto len_mask = static_cast<uint32_t>(
          Sse2CompareInt64Pair(l0, l1, r0, r1, BO::kEquals));
      c.out->Words()[b / 64] |=
          ResolveStringEqMask<IsScalar>(c, len_mask, tpref, b, 0xFU)
          << (b % 64);
    }
  } else if (IsOrdOp(c.op)) {
    constexpr uint64_t kSignBit = uint64_t{1} << 63;
    const __m128i tv = _mm_set1_epi64x(
        static_cast<int64_t>(LoadPrefix8BE(c.target) ^ kSignBit));
    const BO sop = (c.op == BO::kLessThan || c.op == BO::kLessThanEquals)
                       ? BO::kLessThan
                       : BO::kGreaterThan;
    auto get_pref = [](SV s) { return LoadPrefix8BE(s) ^ kSignBit; };
    for (size_t b = 0; b < nvec; b += 4) {
      const __m128i l0 = load2(c.lhs, b, get_pref);
      const __m128i l1 = load2(c.lhs, b + 2, get_pref);
      const __m128i r0 = IsScalar ? tv : load2(c.rhs, b, get_pref);
      const __m128i r1 = IsScalar ? tv : load2(c.rhs, b + 2, get_pref);
      const auto res_mask =
          static_cast<uint32_t>(Sse2CompareInt64Pair(l0, l1, r0, r1, sop));
      const auto eq_mask = static_cast<uint32_t>(
          Sse2CompareInt64Pair(l0, l1, r0, r1, BO::kEquals));
      c.out->Words()[b / 64] |=
          ResolveStringOrdMask<IsScalar>(c, res_mask, eq_mask, b) << (b % 64);
    }
  } else {
    return;
  }
  RunTail<SV, IsScalar>(c, nvec);
}

// ---------- AVX2 (4 lanes/iter) ----------

template <bool IsScalar, BO Op>
TINYLAMB_AVX2_TARGET void EvaluateInt64Avx2Op(const CmpCtx<int64_t>& c) {
  c.out->Reset(c.n, false);
  const __m256i tv = _mm256_set1_epi64x(c.target);
  const __m256i ones = _mm256_set1_epi64x(-1);
  const size_t nvec = c.n & ~size_t{3};
  for (size_t b = 0; b < nvec; b += 4) {
    const __m256i l =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(c.lhs + b));
    const __m256i r =
        IsScalar
            ? tv
            : _mm256_loadu_si256(reinterpret_cast<const __m256i*>(c.rhs + b));
    __m256i cmp;
    if constexpr (Op == BO::kEquals) {
      cmp = _mm256_cmpeq_epi64(l, r);
    } else if constexpr (Op == BO::kNotEquals) {
      cmp = _mm256_xor_si256(_mm256_cmpeq_epi64(l, r), ones);
    } else if constexpr (Op == BO::kLessThan) {
      cmp = _mm256_cmpgt_epi64(r, l);
    } else if constexpr (Op == BO::kLessThanEquals) {
      cmp = _mm256_xor_si256(_mm256_cmpgt_epi64(l, r), ones);
    } else if constexpr (Op == BO::kGreaterThan) {
      cmp = _mm256_cmpgt_epi64(l, r);
    } else {
      cmp = _mm256_xor_si256(_mm256_cmpgt_epi64(r, l), ones);
    }
    const auto m =
        static_cast<uint64_t>(_mm256_movemask_pd(_mm256_castsi256_pd(cmp)));
    c.out->Words()[b / 64] |= m << (b % 64);
  }
  RunTail<int64_t, IsScalar>(c, nvec);
}

template <bool IsScalar>
TINYLAMB_AVX2_TARGET void EvaluateInt64Avx2(const CmpCtx<int64_t>& c) {
  switch (c.op) {
    case BO::kEquals:
      return EvaluateInt64Avx2Op<IsScalar, BO::kEquals>(c);
    case BO::kNotEquals:
      return EvaluateInt64Avx2Op<IsScalar, BO::kNotEquals>(c);
    case BO::kLessThan:
      return EvaluateInt64Avx2Op<IsScalar, BO::kLessThan>(c);
    case BO::kLessThanEquals:
      return EvaluateInt64Avx2Op<IsScalar, BO::kLessThanEquals>(c);
    case BO::kGreaterThan:
      return EvaluateInt64Avx2Op<IsScalar, BO::kGreaterThan>(c);
    case BO::kGreaterThanEquals:
      return EvaluateInt64Avx2Op<IsScalar, BO::kGreaterThanEquals>(c);
    default:
      c.out->Reset(c.n, false);
      return;
  }
}

template <bool IsScalar, int Cmp>
TINYLAMB_AVX2_TARGET void EvaluateDoubleAvx2Op(const CmpCtx<double>& c) {
  c.out->Reset(c.n, false);
  const __m256d tv = _mm256_set1_pd(c.target);
  const size_t nvec = c.n & ~size_t{3};
  for (size_t b = 0; b < nvec; b += 4) {
    const __m256d l = _mm256_loadu_pd(c.lhs + b);
    const __m256d r = IsScalar ? tv : _mm256_loadu_pd(c.rhs + b);
    const auto m =
        static_cast<uint64_t>(_mm256_movemask_pd(_mm256_cmp_pd(l, r, Cmp)));
    c.out->Words()[b / 64] |= m << (b % 64);
  }
  RunTail<double, IsScalar>(c, nvec);
}

template <bool IsScalar>
TINYLAMB_AVX2_TARGET void EvaluateDoubleAvx2(const CmpCtx<double>& c) {
  DispatchCmpImm<_CMP_EQ_OQ, _CMP_NEQ_UQ, _CMP_LT_OQ, _CMP_LE_OQ, _CMP_GT_OQ,
                 _CMP_GE_OQ>(c.op, c.n, c.out, [&](auto imm) {
    EvaluateDoubleAvx2Op<IsScalar, decltype(imm)::value>(c);
  });
}

template <typename Fn>
TINYLAMB_AVX2_TARGET inline __m256i Load4Avx2(const SV* p, size_t b, Fn fn) {
  return _mm256_set_epi64x(
      static_cast<int64_t>(fn(p[b + 3])), static_cast<int64_t>(fn(p[b + 2])),
      static_cast<int64_t>(fn(p[b + 1])), static_cast<int64_t>(fn(p[b])));
}

template <bool IsScalar>
TINYLAMB_AVX2_TARGET void EvaluateStringAvx2(const CmpCtx<SV>& c) {
  c.out->Reset(c.n, false);
  const size_t nvec = c.n & ~size_t{3};
  if (IsEqOrNeq(c.op)) {
    const __m256i tlen =
        _mm256_set1_epi64x(static_cast<int64_t>(c.target.size()));
    const uint64_t tpref = IsScalar ? LoadPrefix8BE(c.target) : 0;
    auto get_len = [](SV s) { return s.size(); };
    for (size_t b = 0; b < nvec; b += 4) {
      const __m256i lv = Load4Avx2(c.lhs, b, get_len);
      const __m256i rv = IsScalar ? tlen : Load4Avx2(c.rhs, b, get_len);
      const auto len_mask = static_cast<uint32_t>(
          _mm256_movemask_pd(_mm256_castsi256_pd(_mm256_cmpeq_epi64(lv, rv))));
      c.out->Words()[b / 64] |=
          ResolveStringEqMask<IsScalar>(c, len_mask, tpref, b, 0xFU)
          << (b % 64);
    }
  } else if (IsOrdOp(c.op)) {
    constexpr uint64_t kSignBit = uint64_t{1} << 63;
    const __m256i tv = _mm256_set1_epi64x(
        static_cast<int64_t>(LoadPrefix8BE(c.target) ^ kSignBit));
    const bool is_lt = (c.op == BO::kLessThan || c.op == BO::kLessThanEquals);
    auto get_pref = [](SV s) { return LoadPrefix8BE(s) ^ kSignBit; };
    for (size_t b = 0; b < nvec; b += 4) {
      const __m256i lv = Load4Avx2(c.lhs, b, get_pref);
      const __m256i rv = IsScalar ? tv : Load4Avx2(c.rhs, b, get_pref);
      const __m256i cmp =
          is_lt ? _mm256_cmpgt_epi64(rv, lv) : _mm256_cmpgt_epi64(lv, rv);
      const auto res_mask =
          static_cast<uint32_t>(_mm256_movemask_pd(_mm256_castsi256_pd(cmp)));
      const auto eq_mask = static_cast<uint32_t>(
          _mm256_movemask_pd(_mm256_castsi256_pd(_mm256_cmpeq_epi64(lv, rv))));
      c.out->Words()[b / 64] |=
          ResolveStringOrdMask<IsScalar>(c, res_mask, eq_mask, b) << (b % 64);
    }
  } else {
    return;
  }
  RunTail<SV, IsScalar>(c, nvec);
}

// ---------- AVX-512 (8 lanes/iter, native mask registers) ----------

template <bool IsScalar, int Cmp>
TINYLAMB_AVX512_TARGET void EvaluateInt64Avx512Op(const CmpCtx<int64_t>& c) {
  c.out->Reset(c.n, false);
  const __m512i tv = _mm512_set1_epi64(c.target);
  const size_t nvec = c.n & ~size_t{7};
  for (size_t b = 0; b < nvec; b += 8) {
    const __m512i l = _mm512_loadu_si512(c.lhs + b);
    const __m512i r = IsScalar ? tv : _mm512_loadu_si512(c.rhs + b);
    c.out->Words()[b / 64] |=
        static_cast<uint64_t>(_mm512_cmp_epi64_mask(l, r, Cmp)) << (b % 64);
  }
  RunTail<int64_t, IsScalar>(c, nvec);
}

template <bool IsScalar>
TINYLAMB_AVX512_TARGET void EvaluateInt64Avx512(const CmpCtx<int64_t>& c) {
  DispatchCmpImm<_MM_CMPINT_EQ, _MM_CMPINT_NE, _MM_CMPINT_LT, _MM_CMPINT_LE,
                 _MM_CMPINT_NLE, _MM_CMPINT_NLT>(
      c.op, c.n, c.out, [&](auto imm) {
        EvaluateInt64Avx512Op<IsScalar, decltype(imm)::value>(c);
      });
}

template <bool IsScalar, int Cmp>
TINYLAMB_AVX512_TARGET void EvaluateDoubleAvx512Op(const CmpCtx<double>& c) {
  c.out->Reset(c.n, false);
  const __m512d tv = _mm512_set1_pd(c.target);
  const size_t nvec = c.n & ~size_t{7};
  for (size_t b = 0; b < nvec; b += 8) {
    const __m512d l = _mm512_loadu_pd(c.lhs + b);
    const __m512d r = IsScalar ? tv : _mm512_loadu_pd(c.rhs + b);
    c.out->Words()[b / 64] |=
        static_cast<uint64_t>(_mm512_cmp_pd_mask(l, r, Cmp)) << (b % 64);
  }
  RunTail<double, IsScalar>(c, nvec);
}

template <bool IsScalar>
TINYLAMB_AVX512_TARGET void EvaluateDoubleAvx512(const CmpCtx<double>& c) {
  DispatchCmpImm<_CMP_EQ_OQ, _CMP_NEQ_UQ, _CMP_LT_OQ, _CMP_LE_OQ, _CMP_GT_OQ,
                 _CMP_GE_OQ>(c.op, c.n, c.out, [&](auto imm) {
    EvaluateDoubleAvx512Op<IsScalar, decltype(imm)::value>(c);
  });
}

template <typename Fn>
TINYLAMB_AVX512_TARGET inline __m512i Load8Avx512(const SV* p, size_t b,
                                                  Fn fn) {
  return _mm512_set_epi64(
      static_cast<int64_t>(fn(p[b + 7])), static_cast<int64_t>(fn(p[b + 6])),
      static_cast<int64_t>(fn(p[b + 5])), static_cast<int64_t>(fn(p[b + 4])),
      static_cast<int64_t>(fn(p[b + 3])), static_cast<int64_t>(fn(p[b + 2])),
      static_cast<int64_t>(fn(p[b + 1])), static_cast<int64_t>(fn(p[b])));
}

template <bool IsScalar>
TINYLAMB_AVX512_TARGET void EvaluateStringAvx512(const CmpCtx<SV>& c) {
  c.out->Reset(c.n, false);
  const size_t nvec = c.n & ~size_t{7};
  if (IsEqOrNeq(c.op)) {
    const __m512i tlen =
        _mm512_set1_epi64(static_cast<int64_t>(c.target.size()));
    const uint64_t tpref = IsScalar ? LoadPrefix8BE(c.target) : 0;
    auto get_len = [](SV s) { return s.size(); };
    for (size_t b = 0; b < nvec; b += 8) {
      const __m512i lv = Load8Avx512(c.lhs, b, get_len);
      const __m512i rv = IsScalar ? tlen : Load8Avx512(c.rhs, b, get_len);
      const auto len_mask =
          static_cast<uint32_t>(_mm512_cmp_epi64_mask(lv, rv, _MM_CMPINT_EQ));
      c.out->Words()[b / 64] |=
          ResolveStringEqMask<IsScalar>(c, len_mask, tpref, b, 0xFFU)
          << (b % 64);
    }
  } else if (IsOrdOp(c.op)) {
    const __m512i tv =
        _mm512_set1_epi64(static_cast<int64_t>(LoadPrefix8BE(c.target)));
    const bool is_lt = (c.op == BO::kLessThan || c.op == BO::kLessThanEquals);
    auto get_pref = [](SV s) { return LoadPrefix8BE(s); };
    for (size_t b = 0; b < nvec; b += 8) {
      const __m512i lv = Load8Avx512(c.lhs, b, get_pref);
      const __m512i rv = IsScalar ? tv : Load8Avx512(c.rhs, b, get_pref);
      const auto res_mask = static_cast<uint32_t>(
          is_lt ? _mm512_cmp_epu64_mask(lv, rv, _MM_CMPINT_LT)
                : _mm512_cmp_epu64_mask(lv, rv, _MM_CMPINT_NLE));
      const auto eq_mask =
          static_cast<uint32_t>(_mm512_cmp_epu64_mask(lv, rv, _MM_CMPINT_EQ));
      c.out->Words()[b / 64] |=
          ResolveStringOrdMask<IsScalar>(c, res_mask, eq_mask, b) << (b % 64);
    }
  } else {
    return;
  }
  RunTail<SV, IsScalar>(c, nvec);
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

template <typename T, bool IsScalar, typename CmpFn>
void RunNeon4(const CmpCtx<T>& c, CmpFn&& cmp) {
  c.out->Reset(c.n, false);
  const uint32x4_t weights = LoadNeonWeights();
  const size_t nvec = c.n & ~size_t{3};
  for (size_t b = 0; b < nvec; b += 4) {
    uint64x2_t c0{};
    uint64x2_t c1{};
    if constexpr (std::is_same_v<T, int64_t>) {
      const int64x2_t tv = vdupq_n_s64(c.target);
      c0 = cmp(vld1q_s64(c.lhs + b), IsScalar ? tv : vld1q_s64(c.rhs + b));
      c1 = cmp(vld1q_s64(c.lhs + b + 2),
               IsScalar ? tv : vld1q_s64(c.rhs + b + 2));
    } else {
      const float64x2_t tv = vdupq_n_f64(c.target);
      c0 = cmp(vld1q_f64(c.lhs + b), IsScalar ? tv : vld1q_f64(c.rhs + b));
      c1 = cmp(vld1q_f64(c.lhs + b + 2),
               IsScalar ? tv : vld1q_f64(c.rhs + b + 2));
    }
    c.out->Words()[b / 64] |= PackNeonMask4(c0, c1, weights) << (b % 64);
  }
  RunTail<T, IsScalar>(c, nvec);
}

inline uint64x2_t NeonInv64(uint64x2_t v) {
  return vreinterpretq_u64_u32(vmvnq_u32(vreinterpretq_u32_u64(v)));
}

template <bool IsScalar>
void EvaluateInt64Neon(const CmpCtx<int64_t>& c) {
  auto run = [&](auto fn) { RunNeon4<int64_t, IsScalar>(c, fn); };
  switch (c.op) {
    case BO::kEquals:
      return run([](int64x2_t a, int64x2_t b) { return vceqq_s64(a, b); });
    case BO::kNotEquals:
      return run(
          [](int64x2_t a, int64x2_t b) { return NeonInv64(vceqq_s64(a, b)); });
    case BO::kLessThan:
      return run([](int64x2_t a, int64x2_t b) { return vcltq_s64(a, b); });
    case BO::kLessThanEquals:
      return run([](int64x2_t a, int64x2_t b) { return vcleq_s64(a, b); });
    case BO::kGreaterThan:
      return run([](int64x2_t a, int64x2_t b) { return vcgtq_s64(a, b); });
    case BO::kGreaterThanEquals:
      return run([](int64x2_t a, int64x2_t b) { return vcgeq_s64(a, b); });
    default:
      c.out->Reset(c.n, false);
  }
}

template <bool IsScalar>
void EvaluateDoubleNeon(const CmpCtx<double>& c) {
  auto run = [&](auto fn) { RunNeon4<double, IsScalar>(c, fn); };
  switch (c.op) {
    case BO::kEquals:
      return run([](float64x2_t a, float64x2_t b) { return vceqq_f64(a, b); });
    case BO::kNotEquals:
      return run([](float64x2_t a, float64x2_t b) {
        return NeonInv64(vceqq_f64(a, b));
      });
    case BO::kLessThan:
      return run([](float64x2_t a, float64x2_t b) { return vcltq_f64(a, b); });
    case BO::kLessThanEquals:
      return run([](float64x2_t a, float64x2_t b) { return vcleq_f64(a, b); });
    case BO::kGreaterThan:
      return run([](float64x2_t a, float64x2_t b) { return vcgtq_f64(a, b); });
    case BO::kGreaterThanEquals:
      return run([](float64x2_t a, float64x2_t b) { return vcgeq_f64(a, b); });
    default:
      c.out->Reset(c.n, false);
  }
}

template <bool IsScalar>
void EvaluateStringNeon(const CmpCtx<SV>& c) {
  c.out->Reset(c.n, false);
  const uint32x4_t weights = LoadNeonWeights();
  const size_t nvec = c.n & ~size_t{3};
  auto load_u64 = [](const SV* p, size_t b, auto fn, uint64x2_t& out0,
                     uint64x2_t& out1) {
    const uint64_t arr[4] = {fn(p[b]), fn(p[b + 1]), fn(p[b + 2]),
                             fn(p[b + 3])};
    out0 = vld1q_u64(arr);
    out1 = vld1q_u64(arr + 2);
  };
  if (IsEqOrNeq(c.op)) {
    const uint64x2_t tlen = vdupq_n_u64(c.target.size());
    const uint64_t tpref = IsScalar ? LoadPrefix8BE(c.target) : 0;
    auto get_len = [](SV s) -> uint64_t { return s.size(); };
    for (size_t b = 0; b < nvec; b += 4) {
      uint64x2_t l0, l1, r0 = tlen, r1 = tlen;
      load_u64(c.lhs, b, get_len, l0, l1);
      if constexpr (!IsScalar) {
        load_u64(c.rhs, b, get_len, r0, r1);
      }
      const auto len_mask = static_cast<uint32_t>(
          PackNeonMask4(vceqq_u64(l0, r0), vceqq_u64(l1, r1), weights));
      c.out->Words()[b / 64] |=
          ResolveStringEqMask<IsScalar>(c, len_mask, tpref, b, 0xFU)
          << (b % 64);
    }
  } else if (IsOrdOp(c.op)) {
    const uint64x2_t tv = vdupq_n_u64(LoadPrefix8BE(c.target));
    const bool is_lt = (c.op == BO::kLessThan || c.op == BO::kLessThanEquals);
    auto get_pref = [](SV s) -> uint64_t { return LoadPrefix8BE(s); };
    for (size_t b = 0; b < nvec; b += 4) {
      uint64x2_t l0, l1, r0 = tv, r1 = tv;
      load_u64(c.lhs, b, get_pref, l0, l1);
      if constexpr (!IsScalar) {
        load_u64(c.rhs, b, get_pref, r0, r1);
      }
      const uint64x2_t c0 = is_lt ? vcltq_u64(l0, r0) : vcgtq_u64(l0, r0);
      const uint64x2_t c1 = is_lt ? vcltq_u64(l1, r1) : vcgtq_u64(l1, r1);
      const auto res_mask =
          static_cast<uint32_t>(PackNeonMask4(c0, c1, weights));
      const auto eq_mask = static_cast<uint32_t>(
          PackNeonMask4(vceqq_u64(l0, r0), vceqq_u64(l1, r1), weights));
      c.out->Words()[b / 64] |=
          ResolveStringOrdMask<IsScalar>(c, res_mask, eq_mask, b) << (b % 64);
    }
  } else {
    return;
  }
  RunTail<SV, IsScalar>(c, nvec);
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

template <typename T, bool IsScalar>
void DispatchCompare(const CmpCtx<T>& c) {
  if (c.out == nullptr) {
    return;
  }
  const SimdIsa isa = SimdComparisonKernel::ActiveIsa();
#if defined(__x86_64__) || defined(__i386__)
  auto call_isa = [&](auto avx512_fn, auto avx2_fn, auto sse2_fn) {
    if (isa == SimdIsa::kAvx512) {
      avx512_fn(c);
    } else if (isa == SimdIsa::kAvx2) {
      avx2_fn(c);
    } else if (isa == SimdIsa::kSse2) {
      sse2_fn(c);
    } else {
      return false;
    }
    return true;
  };
  if constexpr (std::is_same_v<T, int64_t>) {
    if (call_isa(EvaluateInt64Avx512<IsScalar>, EvaluateInt64Avx2<IsScalar>,
                 EvaluateInt64Sse2<IsScalar>)) {
      return;
    }
  } else if constexpr (std::is_same_v<T, double>) {
    if (call_isa(EvaluateDoubleAvx512<IsScalar>, EvaluateDoubleAvx2<IsScalar>,
                 EvaluateDoubleSse2<IsScalar>)) {
      return;
    }
  } else {
    if (call_isa(EvaluateStringAvx512<IsScalar>, EvaluateStringAvx2<IsScalar>,
                 EvaluateStringSse2<IsScalar>)) {
      return;
    }
  }
#elif defined(__aarch64__)
  if (isa == SimdIsa::kNeon) {
    if constexpr (std::is_same_v<T, int64_t>) {
      EvaluateInt64Neon<IsScalar>(c);
    } else if constexpr (std::is_same_v<T, double>) {
      EvaluateDoubleNeon<IsScalar>(c);
    } else {
      EvaluateStringNeon<IsScalar>(c);
    }
    return;
  }
#else
  (void)isa;
#endif
  EvaluateFallback<T, IsScalar>(c);
}

}  // namespace

SimdIsa SimdComparisonKernel::ParseIsaName(std::string_view name) {
  std::string lower(name);
  for (char& c : lower) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  static constexpr std::array<std::pair<SV, SimdIsa>, 6> kTable{{
      {"scalar", SimdIsa::kScalar},
      {"sse2", SimdIsa::kSse2},
      {"avx2", SimdIsa::kAvx2},
      {"avx512", SimdIsa::kAvx512},
      {"avx-512", SimdIsa::kAvx512},
      {"neon", SimdIsa::kNeon},
  }};
  for (const auto& [k, v] : kTable) {
    if (lower == k) {
      return v;
    }
  }
  return SimdIsa::kAuto;
}

bool SimdComparisonKernel::IsIsaSupported(SimdIsa isa) {
  switch (isa) {
    case SimdIsa::kAuto:
    case SimdIsa::kScalar:
      return true;
#if defined(__x86_64__) || defined(__i386__)
    case SimdIsa::kSse2:
      return HasSse2();
    case SimdIsa::kAvx2:
      return HasAvx2();
    case SimdIsa::kAvx512:
      return HasAvx512();
#elif defined(__aarch64__)
    case SimdIsa::kNeon:
      return true;
#endif
    default:
      return false;
  }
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
                                        BO op, int64_t target, VB* out_mask) {
  DispatchCompare<int64_t, true>({.lhs = data,
                                  .rhs = nullptr,
                                  .n = count,
                                  .op = op,
                                  .target = target,
                                  .out = out_mask});
}

void SimdComparisonKernel::CompareDouble(const double* data, size_t count,
                                         BO op, double target, VB* out_mask) {
  DispatchCompare<double, true>({.lhs = data,
                                 .rhs = nullptr,
                                 .n = count,
                                 .op = op,
                                 .target = target,
                                 .out = out_mask});
}

void SimdComparisonKernel::CompareString(const SV* data, size_t count, BO op,
                                         SV target, VB* out_mask) {
  DispatchCompare<SV, true>({.lhs = data,
                             .rhs = nullptr,
                             .n = count,
                             .op = op,
                             .target = target,
                             .out = out_mask});
}

void SimdComparisonKernel::CompareInt64Vectors(const int64_t* lhs,
                                               const int64_t* rhs, size_t count,
                                               BO op, VB* out_mask) {
  DispatchCompare<int64_t, false>({.lhs = lhs,
                                   .rhs = rhs,
                                   .n = count,
                                   .op = op,
                                   .target = 0,
                                   .out = out_mask});
}

void SimdComparisonKernel::CompareDoubleVectors(const double* lhs,
                                                const double* rhs, size_t count,
                                                BO op, VB* out_mask) {
  DispatchCompare<double, false>({.lhs = lhs,
                                  .rhs = rhs,
                                  .n = count,
                                  .op = op,
                                  .target = 0.0,
                                  .out = out_mask});
}

void SimdComparisonKernel::CompareStringVectors(const SV* lhs, const SV* rhs,
                                                size_t count, BO op,
                                                VB* out_mask) {
  DispatchCompare<SV, false>({.lhs = lhs,
                              .rhs = rhs,
                              .n = count,
                              .op = op,
                              .target = {},
                              .out = out_mask});
}

}  // namespace tinylamb
