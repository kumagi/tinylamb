/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/fastlanes_bitpack.hpp"

#include <array>
#include <bit>
#include <cstring>
#include <string_view>
#include <utility>

#if defined(__aarch64__) || defined(_M_ARM64)
#include <arm_neon.h>
#define TINYLAMB_FASTLANES_NEON 1
#else
#define TINYLAMB_FASTLANES_NEON 0
#endif

#if (defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || \
     defined(_M_IX86)) &&                                           \
    (defined(__AVX512F__) || defined(__AVX2__))
#include <immintrin.h>
#if defined(__AVX512F__)
#define TINYLAMB_FASTLANES_AVX512 1
#else
#define TINYLAMB_FASTLANES_AVX512 0
#endif
#if defined(__AVX2__)
#define TINYLAMB_FASTLANES_AVX2 1
#else
#define TINYLAMB_FASTLANES_AVX2 0
#endif
#else
#define TINYLAMB_FASTLANES_AVX512 0
#define TINYLAMB_FASTLANES_AVX2 0
#endif

#include "common/platform/process.hpp"

namespace tinylamb::fastlanes {
namespace {

template <typename WordT>
inline WordT LoadLe(const uint8_t* p) noexcept {
  WordT v = 0;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

template <typename WordT>
inline void StoreLe(uint8_t* p, WordT v) noexcept {
  std::memcpy(p, &v, sizeof(v));
}

template <typename WordT>
constexpr WordT BitMask(unsigned bw) noexcept {
  constexpr unsigned kBits = sizeof(WordT) * 8U;
  return (bw == kBits) ? ~WordT{0}
                       : static_cast<WordT>((uint64_t{1} << bw) - 1ULL);
}

template <typename WordT, uint32_t Lanes, uint32_t Steps>
void PackTile1024Impl(const uint64_t* src, unsigned bw, uint8_t* dst) noexcept {
  constexpr unsigned kWordBits = sizeof(WordT) * 8U;
  std::memset(dst, 0, TileByteSize(bw));
  const auto mask = BitMask<WordT>(bw);
  for (uint32_t step = 0; step < Steps; ++step) {
    const uint32_t bit_pos = step * bw;
    const unsigned off = bit_pos % kWordBits;
    uint8_t* w0 = dst + (static_cast<size_t>(bit_pos / kWordBits) * 128U);
    const uint64_t* srow = src + (static_cast<size_t>(step) * Lanes);
    const bool split = (off + bw > kWordBits);
    for (uint32_t lane = 0; lane < Lanes; ++lane) {
      const size_t boff = static_cast<size_t>(lane) * sizeof(WordT);
      const WordT v = static_cast<WordT>(srow[lane]) & mask;
      StoreLe<WordT>(w0 + boff, LoadLe<WordT>(w0 + boff) | (v << off));
      if (split) {
        StoreLe<WordT>(w0 + 128U + boff, LoadLe<WordT>(w0 + 128U + boff) |
                                             (v >> (kWordBits - off)));
      }
    }
  }
}

template <typename WordT, uint32_t Lanes, uint32_t Steps>
void UnpackTile1024ScalarImpl(const uint8_t* src, unsigned bw, uint64_t base_u,
                              uint64_t stride, int64_t* dst) noexcept {
  constexpr unsigned kWordBits = sizeof(WordT) * 8U;
  const auto mask = BitMask<WordT>(bw);
  const bool unit = (stride == 1ULL);
  for (uint32_t step = 0; step < Steps; ++step) {
    const uint32_t bit_pos = step * bw;
    const unsigned off = bit_pos % kWordBits;
    const uint8_t* w0 = src + (static_cast<size_t>(bit_pos / kWordBits) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(step) * Lanes);
    const bool split = (off + bw > kWordBits);
    for (uint32_t lane = 0; lane < Lanes; ++lane) {
      const size_t boff = static_cast<size_t>(lane) * sizeof(WordT);
      WordT q = LoadLe<WordT>(w0 + boff) >> off;
      if (split) {
        q |= LoadLe<WordT>(w0 + 128U + boff) << (kWordBits - off);
      }
      const auto uq = static_cast<uint64_t>(q & mask);
      out_row[lane] =
          static_cast<int64_t>(base_u + (unit ? uq : (uq * stride)));
    }
  }
}

template <typename WordT, uint32_t Lanes>
uint64_t UnpackOneImpl(const uint8_t* tile_src, unsigned bw,
                       uint32_t local_idx) noexcept {
  constexpr unsigned kWordBits = sizeof(WordT) * 8U;
  const uint32_t bit_pos = (local_idx / Lanes) * bw;
  const unsigned off = bit_pos % kWordBits;
  const uint8_t* w0 = tile_src +
                      (static_cast<size_t>(bit_pos / kWordBits) * 128U) +
                      (size_t{local_idx % Lanes} * sizeof(WordT));
  WordT q = LoadLe<WordT>(w0) >> off;
  if (off + bw > kWordBits) {
    q |= LoadLe<WordT>(w0 + 128U) << (kWordBits - off);
  }
  return static_cast<uint64_t>(q & BitMask<WordT>(bw));
}

#if TINYLAMB_FASTLANES_NEON
struct SimdBackend {
  using Vec32 = uint32x4_t;
  using Vec64 = uint64x2_t;
  static constexpr uint32_t kLanes32 = 4U;
  static constexpr uint32_t kLanes64 = 2U;

  static Vec32 Load32(const uint8_t* p) noexcept {
    alignas(16) uint32_t t[4];
    std::memcpy(t, p, sizeof(t));
    return vld1q_u32(t);
  }
  static Vec64 Load64(const uint8_t* p) noexcept {
    alignas(16) uint64_t t[2];
    std::memcpy(t, p, sizeof(t));
    return vld1q_u64(t);
  }
  static Vec32 Set32(uint32_t x) noexcept { return vdupq_n_u32(x); }
  static Vec64 Set64(uint64_t x) noexcept { return vdupq_n_u64(x); }
  template <unsigned S>
  static Vec32 Srli32(Vec32 v) noexcept {
    return vshrq_n_u32(v, S);
  }
  template <unsigned S>
  static Vec32 Slli32(Vec32 v) noexcept {
    return vshlq_n_u32(v, S);
  }
  static Vec32 Srl32(Vec32 v, unsigned s) noexcept {
    return vshlq_u32(v, vdupq_n_s32(-static_cast<int32_t>(s)));
  }
  static Vec32 Sll32(Vec32 v, unsigned s) noexcept {
    return vshlq_u32(v, vdupq_n_s32(static_cast<int32_t>(s)));
  }
  static Vec32 And32(Vec32 a, Vec32 b) noexcept { return vandq_u32(a, b); }
  static Vec32 Or32(Vec32 a, Vec32 b) noexcept { return vorrq_u32(a, b); }
  static Vec64 Extract64(const uint8_t* w0, const uint8_t* w1, unsigned off,
                         unsigned bw, Vec64 vmask) noexcept {
    Vec64 r = vshlq_u64(Load64(w0), vdupq_n_s64(-static_cast<int64_t>(off)));
    if (off + bw > 64U) {
      r = vorrq_u64(r, vshlq_u64(Load64(w1),
                                 vdupq_n_s64(static_cast<int64_t>(64U - off))));
    }
    return vandq_u64(r, vmask);
  }
  template <bool kUnit>
  static void Emit32(Vec32 v, Vec64 vbase, [[maybe_unused]] uint64_t base_u,
                     [[maybe_unused]] uint64_t stride,
                     int64_t* out_p) noexcept {
    if constexpr (kUnit) {
      vst1q_s64(out_p, vreinterpretq_s64_u64(
                           vaddq_u64(vbase, vmovl_u32(vget_low_u32(v)))));
      vst1q_s64(out_p + 2, vreinterpretq_s64_u64(
                               vaddq_u64(vbase, vmovl_u32(vget_high_u32(v)))));
    } else {
      alignas(16) uint32_t t[4];
      vst1q_u32(t, v);
      for (uint32_t k = 0; k < 4U; ++k) {
        out_p[k] = static_cast<int64_t>(base_u +
                                        (static_cast<uint64_t>(t[k]) * stride));
      }
    }
  }
  static void Emit64(Vec64 v, Vec64 vbase, uint64_t base_u, uint64_t stride,
                     bool unit, int64_t* out_p) noexcept {
    if (unit) {
      vst1q_s64(out_p, vreinterpretq_s64_u64(vaddq_u64(vbase, v)));
    } else {
      alignas(16) uint64_t t[2];
      vst1q_u64(t, v);
      out_p[0] = static_cast<int64_t>(base_u + (t[0] * stride));
      out_p[1] = static_cast<int64_t>(base_u + (t[1] * stride));
    }
  }
  static void FilterAppend(Vec32 v, uint32_t ulo, uint32_t uhi,
                           uint32_t row_base, uint32_t* out_rows,
                           size_t& out_n) noexcept {
    const Vec32 cmp =
        vandq_u32(vcgeq_u32(v, Set32(ulo)), vcleq_u32(v, Set32(uhi)));
    if (vmaxvq_u32(cmp) != 0U) {
      alignas(16) uint32_t m[4];
      vst1q_u32(m, cmp);
      for (uint32_t k = 0; k < 4U; ++k) {
        if (m[k] != 0U) {
          out_rows[out_n++] = row_base + k;
        }
      }
    }
  }
};
#elif TINYLAMB_FASTLANES_AVX512 || TINYLAMB_FASTLANES_AVX2
struct SimdBackend {
#if TINYLAMB_FASTLANES_AVX512
#define TL_MM(fn) _mm512_##fn
#define TL_AND _mm512_and_si512
#define TL_OR _mm512_or_si512
  using Vec = __m512i;
  static constexpr uint32_t kLanes32 = 16U;
  static constexpr uint32_t kLanes64 = 8U;
  static Vec LoadV(const uint8_t* p) noexcept { return _mm512_loadu_si512(p); }
  static void StoreV(void* p, Vec v) noexcept { _mm512_storeu_si512(p, v); }
  static Vec Set64(uint64_t x) noexcept {
    return _mm512_set1_epi64(static_cast<long long>(x));
  }
  static Vec CvtLo(Vec v) noexcept {
    return _mm512_cvtepu32_epi64(_mm512_castsi512_si256(v));
  }
  static Vec CvtHi(Vec v) noexcept {
    return _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64(v, 1));
  }
  static void FilterAppend(Vec v, uint32_t ulo, uint32_t uhi, uint32_t row_base,
                           uint32_t* out_rows, size_t& out_n) noexcept {
    const __mmask16 km = _mm512_cmp_epu32_mask(_mm512_sub_epi32(v, Set32(ulo)),
                                               Set32(uhi - ulo), _MM_CMPINT_LE);
    if (km != 0U) {
      const Vec vlanes = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11,
                                           12, 13, 14, 15);
      _mm512_mask_compressstoreu_epi32(
          out_rows + out_n, km, _mm512_add_epi32(Set32(row_base), vlanes));
      out_n += static_cast<size_t>(std::popcount(static_cast<uint32_t>(km)));
    }
  }
#else
#define TL_MM(fn) _mm256_##fn
#define TL_AND _mm256_and_si256
#define TL_OR _mm256_or_si256
  using Vec = __m256i;
  static constexpr uint32_t kLanes32 = 8U;
  static constexpr uint32_t kLanes64 = 4U;
  static Vec LoadV(const uint8_t* p) noexcept {
    return _mm256_loadu_si256(reinterpret_cast<const Vec*>(p));
  }
  static void StoreV(void* p, Vec v) noexcept {
    _mm256_storeu_si256(reinterpret_cast<Vec*>(p), v);
  }
  static Vec Set64(uint64_t x) noexcept {
    return _mm256_set1_epi64x(static_cast<long long>(x));
  }
  static Vec CvtLo(Vec v) noexcept {
    return _mm256_cvtepu32_epi64(_mm256_castsi256_si128(v));
  }
  static Vec CvtHi(Vec v) noexcept {
    return _mm256_cvtepu32_epi64(_mm256_extracti128_si256(v, 1));
  }
  static void FilterAppend(Vec v, uint32_t ulo, uint32_t uhi, uint32_t row_base,
                           uint32_t* out_rows, size_t& out_n) noexcept {
    const Vec vsign = Set32(0x80000000U);
    const Vec gt = _mm256_cmpgt_epi32(
        _mm256_xor_si256(_mm256_sub_epi32(v, Set32(ulo)), vsign),
        Set32((uhi - ulo) ^ 0x80000000U));
    uint32_t m =
        (~static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(gt)))) &
        0xFFU;
    while (m != 0U) {
      const auto bit = static_cast<uint32_t>(std::countr_zero(m));
      m &= m - 1U;
      out_rows[out_n++] = row_base + bit;
    }
  }
#endif
  using Vec32 = Vec;
  using Vec64 = Vec;
  static Vec Set32(uint32_t x) noexcept {
    return TL_MM(set1_epi32)(static_cast<int>(x));
  }
  static Vec Load32(const uint8_t* p) noexcept { return LoadV(p); }
  template <unsigned S>
  static Vec Srli32(Vec v) noexcept {
    return TL_MM(srli_epi32)(v, S);
  }
  template <unsigned S>
  static Vec Slli32(Vec v) noexcept {
    return TL_MM(slli_epi32)(v, S);
  }
  static Vec Srl32(Vec v, unsigned s) noexcept {
    return TL_MM(srl_epi32)(v, _mm_cvtsi32_si128(static_cast<int>(s)));
  }
  static Vec Sll32(Vec v, unsigned s) noexcept {
    return TL_MM(sll_epi32)(v, _mm_cvtsi32_si128(static_cast<int>(s)));
  }
  static Vec And32(Vec a, Vec b) noexcept { return TL_AND(a, b); }
  static Vec Or32(Vec a, Vec b) noexcept { return TL_OR(a, b); }
  static Vec Extract64(const uint8_t* w0, const uint8_t* w1, unsigned off,
                       unsigned bw, Vec vmask) noexcept {
    Vec r =
        TL_MM(srl_epi64)(LoadV(w0), _mm_cvtsi32_si128(static_cast<int>(off)));
    if (off + bw > 64U) {
      r = TL_OR(
          r, TL_MM(sll_epi64)(LoadV(w1),
                              _mm_cvtsi32_si128(static_cast<int>(64U - off))));
    }
    return TL_AND(r, vmask);
  }
  template <bool kUnit>
  static void Emit32(Vec v, Vec vbase, uint64_t,
                     [[maybe_unused]] uint64_t stride,
                     int64_t* out_p) noexcept {
    const Vec lo = CvtLo(v), hi = CvtHi(v);
    if constexpr (kUnit) {
      StoreV(out_p, TL_MM(add_epi64)(vbase, lo));
      StoreV(out_p + (kLanes32 / 2U), TL_MM(add_epi64)(vbase, hi));
    } else {
      const Vec slo = Set64(stride & 0xFFFFFFFFULL), shi = Set64(stride >> 32U);
      auto mul = [&](Vec q) noexcept {
        return TL_MM(add_epi64)(
            vbase,
            TL_MM(add_epi64)(TL_MM(mul_epu32)(q, slo),
                             TL_MM(slli_epi64)(TL_MM(mul_epu32)(q, shi), 32)));
      };
      StoreV(out_p, mul(lo));
      StoreV(out_p + (kLanes32 / 2U), mul(hi));
    }
  }
  static void Emit64(Vec v, Vec vbase, [[maybe_unused]] uint64_t base_u,
                     uint64_t stride, bool unit, int64_t* out_p) noexcept {
    if (unit) {
      StoreV(out_p, TL_MM(add_epi64)(vbase, v));
      return;
    }
#if TINYLAMB_FASTLANES_AVX512 && defined(__AVX512DQ__)
    StoreV(out_p,
           _mm512_add_epi64(vbase, _mm512_mullo_epi64(v, Set64(stride))));
#else
    alignas(64) uint64_t t[kLanes64];
    StoreV(t, v);
    for (uint32_t k = 0; k < kLanes64; ++k) {
      out_p[k] = static_cast<int64_t>(base_u + (t[k] * stride));
    }
#endif
  }
#undef TL_MM
#undef TL_AND
#undef TL_OR
};
#else
struct SimdBackend {
  using Vec32 = uint32_t;
  static constexpr uint32_t kLanes32 = 1U;
  static Vec32 Load32(const uint8_t* p) noexcept { return LoadLe<uint32_t>(p); }
  static Vec32 Set32(uint32_t x) noexcept { return x; }
  static Vec32 Srl32(Vec32 v, unsigned s) noexcept { return v >> s; }
  static Vec32 Sll32(Vec32 v, unsigned s) noexcept { return v << s; }
  static Vec32 And32(Vec32 a, Vec32 b) noexcept { return a & b; }
  static Vec32 Or32(Vec32 a, Vec32 b) noexcept { return a | b; }
  static void FilterAppend(Vec32 v, uint32_t ulo, uint32_t uhi,
                           uint32_t row_base, uint32_t* out_rows,
                           size_t& out_n) noexcept {
    if (v >= ulo && v <= uhi) {
      out_rows[out_n++] = row_base;
    }
  }
};
#endif

#if TINYLAMB_FASTLANES_NEON || TINYLAMB_FASTLANES_AVX512 || \
    TINYLAMB_FASTLANES_AVX2
template <unsigned BW, bool kUnitStride>
void UnpackTile1024U32Simd(const uint8_t* __restrict src, uint64_t base_u,
                           uint64_t stride, int64_t* __restrict dst) noexcept {
  const auto vmask = SimdBackend::Set32(BitMask<uint32_t>(BW));
  const auto vbase = SimdBackend::Set64(base_u);
  auto run_step = [&]<uint32_t Step>() noexcept {
    constexpr uint32_t bit_pos = Step * BW;
    constexpr unsigned off = bit_pos & 31U;
    const uint8_t* w0 = src + (static_cast<size_t>(bit_pos >> 5U) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(Step) * 32U);
    for (uint32_t g = 0; g < 32U; g += SimdBackend::kLanes32) {
      const size_t boff = size_t{g} * 4U;
      auto v = SimdBackend::Load32(w0 + boff);
      if constexpr (BW < 32U && off + BW <= 32U) {
        if constexpr (off > 0U) {
          v = SimdBackend::Srli32<off>(v);
        }
        if constexpr (off + BW < 32U) {
          v = SimdBackend::And32(v, vmask);
        }
      } else if constexpr (BW < 32U) {
        v = SimdBackend::Srli32<off>(v);
        const auto hi = SimdBackend::Slli32<32U - off>(
            SimdBackend::Load32(w0 + 128U + boff));
        v = SimdBackend::And32(SimdBackend::Or32(v, hi), vmask);
      }
      SimdBackend::Emit32<kUnitStride>(v, vbase, base_u, stride, out_row + g);
    }
  };
  [&]<size_t... Steps>(std::index_sequence<Steps...>) noexcept {
    (run_step.template operator()<static_cast<uint32_t>(Steps)>(), ...);
  }(std::make_index_sequence<32>{});
}

template <bool kUnitStride, size_t... BWs>
void DispatchUnpackU32Table(const uint8_t* src, unsigned bw, uint64_t base_u,
                            uint64_t stride, int64_t* dst,
                            std::index_sequence<BWs...>) noexcept {
  using Fn = void (*)(const uint8_t*, uint64_t, uint64_t, int64_t*) noexcept;
  static constexpr std::array<Fn, sizeof...(BWs)> kTable = {
      &UnpackTile1024U32Simd<static_cast<unsigned>(BWs + 1U), kUnitStride>...};
  kTable[bw - 1U](src, base_u, stride, dst);
}

void UnpackTile1024U64Simd(const uint8_t* __restrict src, unsigned bw,
                           uint64_t base_u, uint64_t stride,
                           int64_t* __restrict dst) noexcept {
  const auto vmask = SimdBackend::Set64(BitMask<uint64_t>(bw));
  const auto vbase = SimdBackend::Set64(base_u);
  const bool unit = (stride == 1ULL);
  for (uint32_t step = 0; step < 64U; ++step) {
    const uint32_t bit_pos = step * bw;
    const unsigned off = bit_pos & 63U;
    const uint8_t* w0 = src + (static_cast<size_t>(bit_pos >> 6U) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(step) * 16U);
    for (uint32_t g = 0; g < 16U; g += SimdBackend::kLanes64) {
      const size_t boff = size_t{g} * 8U;
      SimdBackend::Emit64(
          SimdBackend::Extract64(w0 + boff, w0 + 128U + boff, off, bw, vmask),
          vbase, base_u, stride, unit, out_row + g);
    }
  }
}
#endif

}  // namespace

bool IsFastLanesEnabled() {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_FASTLANES");
  return env == nullptr || env[0] == '\0' || std::string_view(env) == "0" ||
         std::string_view(env) == "false";
}

void PackTile1024U64(const uint64_t* src, unsigned bw, uint8_t* dst) noexcept {
  if (bw == 0 || bw >= 64U) {
    return;
  }
  if (bw <= 32U) {
    PackTile1024Impl<uint32_t, 32U, 32U>(src, bw, dst);
  } else {
    PackTile1024Impl<uint64_t, 16U, 64U>(src, bw, dst);
  }
}

void UnpackTile1024ForI64Scalar(const uint8_t* src, unsigned bw,
                                uint64_t base_u, uint64_t stride,
                                int64_t* dst) noexcept {
  if (bw == 0 || bw >= 64U) {
    return;
  }
  if (bw <= 32U) {
    UnpackTile1024ScalarImpl<uint32_t, 32U, 32U>(src, bw, base_u, stride, dst);
  } else {
    UnpackTile1024ScalarImpl<uint64_t, 16U, 64U>(src, bw, base_u, stride, dst);
  }
}

void UnpackTile1024ForI64(const uint8_t* src, unsigned bw, uint64_t base_u,
                          uint64_t stride, int64_t* dst) noexcept {
  if (bw == 0 || bw >= 64U) {
    return;
  }
#if TINYLAMB_FASTLANES_NEON || TINYLAMB_FASTLANES_AVX512 || \
    TINYLAMB_FASTLANES_AVX2
  if (bw <= 32U) {
    if (stride == 1ULL) {
      DispatchUnpackU32Table<true>(src, bw, base_u, 1ULL, dst,
                                   std::make_index_sequence<32>{});
    } else {
      DispatchUnpackU32Table<false>(src, bw, base_u, stride, dst,
                                    std::make_index_sequence<32>{});
    }
    return;
  }
  UnpackTile1024U64Simd(src, bw, base_u, stride, dst);
#else
  UnpackTile1024ForI64Scalar(src, bw, base_u, stride, dst);
#endif
}

uint64_t UnpackOneFromTile1024(const uint8_t* tile_src, unsigned bw,
                               uint32_t local_idx) noexcept {
  if (bw == 0 || bw >= 64 || local_idx >= kTileSize) {
    return 0;
  }
  return bw <= 32U ? UnpackOneImpl<uint32_t, 32U>(tile_src, bw, local_idx)
                   : UnpackOneImpl<uint64_t, 16U>(tile_src, bw, local_idx);
}

size_t FilterRangeTile1024U32(const uint8_t* tile_src, unsigned bw,
                              uint32_t ulo, uint32_t uhi, uint32_t base_row,
                              uint32_t* out_rows) noexcept {
  if (bw == 0 || bw > 32U || ulo > uhi) {
    return 0;
  }
  const auto vmask = SimdBackend::Set32(BitMask<uint32_t>(bw));
  size_t out_n = 0;
  for (uint32_t step = 0; step < 32U; ++step) {
    const uint32_t bit_pos = step * bw;
    const unsigned off = bit_pos & 31U;
    const uint8_t* w0 = tile_src + (static_cast<size_t>(bit_pos >> 5U) * 128U);
    const uint32_t row_base = base_row + (step * 32U);
    const bool split = (off + bw > 32U);
    for (uint32_t g = 0; g < 32U; g += SimdBackend::kLanes32) {
      const size_t boff = size_t{g} * 4U;
      auto v = SimdBackend::Load32(w0 + boff);
      if (bw != 32U) {
        v = SimdBackend::Srl32(v, off);
        if (split) {
          v = SimdBackend::Or32(
              v, SimdBackend::Sll32(SimdBackend::Load32(w0 + 128U + boff),
                                    32U - off));
        }
        v = SimdBackend::And32(v, vmask);
      }
      SimdBackend::FilterAppend(v, ulo, uhi, row_base + g, out_rows, out_n);
    }
  }
  return out_n;
}

}  // namespace tinylamb::fastlanes
