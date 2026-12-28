/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/fastlanes_bitpack.hpp"

#include <array>
#include <bit>
#include <cstring>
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
#define TINYLAMB_FASTLANES_RUNTIME_AVX2 0
#define TINYLAMB_FASTLANES_SIMD_TARGET
#elif defined(__x86_64__) && (defined(__clang__) || defined(__GNUC__))
#include <immintrin.h>
#define TINYLAMB_FASTLANES_AVX512 0
#define TINYLAMB_FASTLANES_AVX2 0
#define TINYLAMB_FASTLANES_RUNTIME_AVX2 1
#define TINYLAMB_FASTLANES_SIMD_TARGET __attribute__((target("avx2")))
#else
#define TINYLAMB_FASTLANES_AVX512 0
#define TINYLAMB_FASTLANES_AVX2 0
#define TINYLAMB_FASTLANES_RUNTIME_AVX2 0
#define TINYLAMB_FASTLANES_SIMD_TARGET
#endif

#include "common/platform/endian.hpp"

namespace tinylamb::fastlanes {
namespace {

template <typename WordT>
inline WordT LoadLe(const uint8_t* p) noexcept {
  WordT v = 0;
  std::memcpy(&v, p, sizeof(v));
  if constexpr (sizeof(WordT) == 4U) {
    return le32toh(v);
  } else {
    static_assert(sizeof(WordT) == 8U);
    return le64toh(v);
  }
}

template <typename WordT>
inline void StoreLe(uint8_t* p, WordT v) noexcept {
  if constexpr (sizeof(WordT) == 4U) {
    v = htole32(v);
  } else {
    static_assert(sizeof(WordT) == 8U);
    v = htole64(v);
  }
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
};
#elif TINYLAMB_FASTLANES_AVX512 || TINYLAMB_FASTLANES_AVX2 || \
    TINYLAMB_FASTLANES_RUNTIME_AVX2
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
#else
#define TL_MM(fn) _mm256_##fn
#define TL_AND _mm256_and_si256
#define TL_OR _mm256_or_si256
  using Vec = __m256i;
  static constexpr uint32_t kLanes32 = 8U;
  static constexpr uint32_t kLanes64 = 4U;
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec LoadV(const uint8_t* p) noexcept {
    return _mm256_loadu_si256(reinterpret_cast<const Vec*>(p));
  }
  TINYLAMB_FASTLANES_SIMD_TARGET static void StoreV(void* p, Vec v) noexcept {
    _mm256_storeu_si256(reinterpret_cast<Vec*>(p), v);
  }
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec Set64(uint64_t x) noexcept {
    return _mm256_set1_epi64x(static_cast<long long>(x));
  }
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec CvtLo(Vec v) noexcept {
    return _mm256_cvtepu32_epi64(_mm256_castsi256_si128(v));
  }
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec CvtHi(Vec v) noexcept {
    return _mm256_cvtepu32_epi64(_mm256_extracti128_si256(v, 1));
  }
#endif
  using Vec32 = Vec;
  using Vec64 = Vec;
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec Set32(uint32_t x) noexcept {
    return TL_MM(set1_epi32)(static_cast<int>(x));
  }
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec Load32(const uint8_t* p) noexcept {
    return LoadV(p);
  }
  template <unsigned S>
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec Srli32(Vec v) noexcept {
    return TL_MM(srli_epi32)(v, S);
  }
  template <unsigned S>
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec Slli32(Vec v) noexcept {
    return TL_MM(slli_epi32)(v, S);
  }
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec And32(Vec a, Vec b) noexcept {
    return TL_AND(a, b);
  }
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec Or32(Vec a, Vec b) noexcept {
    return TL_OR(a, b);
  }
  TINYLAMB_FASTLANES_SIMD_TARGET static Vec Extract64(const uint8_t* w0,
                                                      const uint8_t* w1,
                                                      unsigned off, unsigned bw,
                                                      Vec vmask) noexcept {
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
  TINYLAMB_FASTLANES_SIMD_TARGET static void Emit32(
      Vec v, Vec vbase, uint64_t /*base_u*/, [[maybe_unused]] uint64_t stride,
      int64_t* out_p) noexcept {
    const Vec lo = CvtLo(v), hi = CvtHi(v);
    if constexpr (kUnit) {
      StoreV(out_p, TL_MM(add_epi64)(vbase, lo));
      StoreV(out_p + (kLanes32 / 2U), TL_MM(add_epi64)(vbase, hi));
    } else {
      const Vec slo = Set64(stride & 0xFFFFFFFFULL), shi = Set64(stride >> 32U);
      const Vec lo_prod =
          TL_MM(add_epi64)(TL_MM(mul_epu32)(lo, slo),
                           TL_MM(slli_epi64)(TL_MM(mul_epu32)(lo, shi), 32));
      const Vec hi_prod =
          TL_MM(add_epi64)(TL_MM(mul_epu32)(hi, slo),
                           TL_MM(slli_epi64)(TL_MM(mul_epu32)(hi, shi), 32));
      StoreV(out_p, TL_MM(add_epi64)(vbase, lo_prod));
      StoreV(out_p + (kLanes32 / 2U), TL_MM(add_epi64)(vbase, hi_prod));
    }
  }
  TINYLAMB_FASTLANES_SIMD_TARGET static void Emit64(
      Vec v, Vec vbase, [[maybe_unused]] uint64_t base_u, uint64_t stride,
      bool unit, int64_t* out_p) noexcept {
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
#endif

#if TINYLAMB_FASTLANES_NEON || TINYLAMB_FASTLANES_AVX512 || \
    TINYLAMB_FASTLANES_AVX2 || TINYLAMB_FASTLANES_RUNTIME_AVX2
template <unsigned BW, bool kUnitStride, uint32_t Step>
TINYLAMB_FASTLANES_SIMD_TARGET inline void UnpackTile1024U32Step(
    const uint8_t* __restrict src, SimdBackend::Vec32 vmask,
    SimdBackend::Vec64 vbase, uint64_t base_u, uint64_t stride,
    int64_t* __restrict dst) noexcept {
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
      const auto hi =
          SimdBackend::Slli32<32U - off>(SimdBackend::Load32(w0 + 128U + boff));
      v = SimdBackend::And32(SimdBackend::Or32(v, hi), vmask);
    }
    SimdBackend::Emit32<kUnitStride>(v, vbase, base_u, stride, out_row + g);
  }
}

template <unsigned BW, bool kUnitStride, size_t... Steps>
TINYLAMB_FASTLANES_SIMD_TARGET inline void UnpackTile1024U32Steps(
    const uint8_t* __restrict src, uint64_t base_u, uint64_t stride,
    int64_t* __restrict dst, std::index_sequence<Steps...> /*seq*/) noexcept {
  const auto vmask = SimdBackend::Set32(BitMask<uint32_t>(BW));
  const auto vbase = SimdBackend::Set64(base_u);
  (UnpackTile1024U32Step<BW, kUnitStride, static_cast<uint32_t>(Steps)>(
       src, vmask, vbase, base_u, stride, dst),
   ...);
}

template <unsigned BW, bool kUnitStride>
TINYLAMB_FASTLANES_SIMD_TARGET void UnpackTile1024U32Simd(
    const uint8_t* __restrict src, uint64_t base_u, uint64_t stride,
    int64_t* __restrict dst) noexcept {
  UnpackTile1024U32Steps<BW, kUnitStride>(src, base_u, stride, dst,
                                          std::make_index_sequence<32>{});
}

template <bool kUnitStride, size_t... BWs>
TINYLAMB_FASTLANES_SIMD_TARGET void DispatchUnpackU32Table(
    const uint8_t* src, unsigned bw, uint64_t base_u, uint64_t stride,
    int64_t* dst, std::index_sequence<BWs...> /*seq*/) noexcept {
  using Fn = void (*)(const uint8_t*, uint64_t, uint64_t, int64_t*) noexcept;
  static constexpr std::array<Fn, sizeof...(BWs)> kTable = {
      &UnpackTile1024U32Simd<static_cast<unsigned>(BWs + 1U), kUnitStride>...};
  kTable[bw - 1U](src, base_u, stride, dst);
}

TINYLAMB_FASTLANES_SIMD_TARGET void UnpackTile1024U64Simd(
    const uint8_t* __restrict src, unsigned bw, uint64_t base_u,
    uint64_t stride, int64_t* __restrict dst) noexcept {
  const auto vmask = SimdBackend::Set64(BitMask<uint64_t>(bw));
  const auto vbase = SimdBackend::Set64(base_u);
  const bool unit = (stride == 1ULL);
  for (uint32_t step = 0; step < 64U; ++step) {
    const uint32_t bit_pos = step * bw;
    const unsigned off = bit_pos & 63U;
    const uint8_t* w0 = src + (static_cast<size_t>(bit_pos >> 6U) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(step) * 16U);
    const bool split = (off + bw > 64U);
    for (uint32_t g = 0; g < 16U; g += SimdBackend::kLanes64) {
      const size_t boff = size_t{g} * 8U;
      const uint8_t* w1 = split ? (w0 + 128U + boff) : nullptr;
      SimdBackend::Emit64(SimdBackend::Extract64(w0 + boff, w1, off, bw, vmask),
                          vbase, base_u, stride, unit, out_row + g);
    }
  }
}

TINYLAMB_FASTLANES_SIMD_TARGET void UnpackTile1024ForI64Simd(
    const uint8_t* src, unsigned bw, uint64_t base_u, uint64_t stride,
    int64_t* dst) noexcept {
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
}

#if TINYLAMB_FASTLANES_RUNTIME_AVX2
[[nodiscard]] inline bool HasRuntimeAvx2() noexcept {
  static const bool kAvx2 = __builtin_cpu_supports("avx2") != 0;
  return kAvx2;
}
#endif
#endif

}  // namespace

void PackTile1024U64(const uint64_t* src, unsigned bw, uint8_t* dst) noexcept {
  if (bw == 0U || bw > 64U) {
    return;
  }
  if (bw == 64U) {
    if constexpr (std::endian::native == std::endian::little) {
      std::memcpy(dst, src, kTileSize * sizeof(uint64_t));
    } else {
      for (uint32_t i = 0; i < kTileSize; ++i) {
        StoreLe<uint64_t>(dst + (static_cast<size_t>(i) * 8U), src[i]);
      }
    }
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
  if (bw == 0U || bw > 64U) {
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
  if (bw == 0U || bw > 64U) {
    return;
  }
#if TINYLAMB_FASTLANES_NEON || TINYLAMB_FASTLANES_AVX512 || \
    TINYLAMB_FASTLANES_AVX2 || TINYLAMB_FASTLANES_RUNTIME_AVX2
  if constexpr (std::endian::native == std::endian::little) {
#if TINYLAMB_FASTLANES_RUNTIME_AVX2
    if (HasRuntimeAvx2()) {
      UnpackTile1024ForI64Simd(src, bw, base_u, stride, dst);
      return;
    }
#else
    UnpackTile1024ForI64Simd(src, bw, base_u, stride, dst);
    return;
#endif
  }
#endif
  UnpackTile1024ForI64Scalar(src, bw, base_u, stride, dst);
}

uint64_t UnpackOneFromTile1024(const uint8_t* tile_src, unsigned bw,
                               uint32_t local_idx) noexcept {
  if (tile_src == nullptr || bw == 0U || bw > 64U || local_idx >= kTileSize) {
    return 0;
  }
  return bw <= 32U ? UnpackOneImpl<uint32_t, 32U>(tile_src, bw, local_idx)
                   : UnpackOneImpl<uint64_t, 16U>(tile_src, bw, local_idx);
}

void PackLeBitsU64(const uint64_t* src, size_t count, unsigned bw,
                   uint8_t* dst) noexcept {
  if (count == 0U || bw == 0U || bw > 64U) {
    return;
  }
  if (bw == 64U) {
    if constexpr (std::endian::native == std::endian::little) {
      std::memcpy(dst, src, count * sizeof(uint64_t));
    } else {
      for (size_t i = 0; i < count; ++i) {
        StoreLe<uint64_t>(dst + (i * 8U), src[i]);
      }
    }
    return;
  }
  const uint64_t mask = BitMask<uint64_t>(bw);
  uint64_t acc = 0;
  unsigned fill = 0;
  uint8_t* wp = dst;
  for (size_t i = 0; i < count; ++i) {
    const uint64_t v = src[i] & mask;
    acc |= (v << fill);
    if (fill + bw >= 64U) {
      StoreLe<uint64_t>(wp, acc);
      wp += sizeof(uint64_t);
      const unsigned used = 64U - fill;
      acc = (used == 64U) ? 0ULL : (v >> used);
      fill = bw - used;
    } else {
      fill += bw;
    }
  }
  while (fill > 0U) {
    *wp++ = static_cast<uint8_t>(acc & 0xFFU);
    acc >>= 8U;
    fill = (fill > 8U) ? (fill - 8U) : 0U;
  }
}

void UnpackLeBitsForI64(const uint8_t* src, uint32_t count, unsigned bw,
                        uint64_t base_u, uint64_t stride,
                        int64_t* dst) noexcept {
  if (count == 0U || bw == 0U || bw > 64U) {
    return;
  }
  const bool unit = (stride == 1ULL);
  if (bw == 64U) {
    if constexpr (std::endian::native == std::endian::little) {
      if (base_u == 0ULL && unit) {
        std::memcpy(dst, src, static_cast<size_t>(count) * sizeof(uint64_t));
        return;
      }
    }
    for (uint32_t i = 0; i < count; ++i) {
      const uint64_t q = LoadLe<uint64_t>(src + (static_cast<size_t>(i) * 8U));
      dst[i] = static_cast<int64_t>(base_u + (unit ? q : (q * stride)));
    }
    return;
  }
  const size_t total_bytes = PackedByteSize(count, bw);
  const uint64_t mask = BitMask<uint64_t>(bw);
  uint32_t i = 0;
  if (bw <= 57U && total_bytes >= sizeof(uint64_t)) {
    const uint64_t max_safe_byte = total_bytes - sizeof(uint64_t);
    for (; i < count; ++i) {
      const uint64_t bit_pos = static_cast<uint64_t>(i) * bw;
      const uint64_t byte_off = bit_pos >> 3U;
      if (byte_off > max_safe_byte) {
        break;
      }
      const uint64_t q =
          (LoadLe<uint64_t>(src + static_cast<size_t>(byte_off)) >>
           (bit_pos & 7U)) &
          mask;
      dst[i] = static_cast<int64_t>(base_u + (unit ? q : (q * stride)));
    }
  }
  for (; i < count; ++i) {
    const uint64_t q = UnpackOneLeBits(src, total_bytes, bw, i);
    dst[i] = static_cast<int64_t>(base_u + (unit ? q : (q * stride)));
  }
}

}  // namespace tinylamb::fastlanes
