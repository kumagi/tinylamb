/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/fastlanes_bitpack.hpp"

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

inline uint32_t LoadU32Le(const uint8_t* p) noexcept {
  uint32_t v = 0;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

inline void StoreU32Le(uint8_t* p, uint32_t v) noexcept {
  std::memcpy(p, &v, sizeof(v));
}

inline uint64_t LoadU64Le(const uint8_t* p) noexcept {
  uint64_t v = 0;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

inline void StoreU64Le(uint8_t* p, uint64_t v) noexcept {
  std::memcpy(p, &v, sizeof(v));
}

// ============================================================================
// Portable Scalar Packing & Unpacking (bw 1..32 -> 32 lanes x 32 steps,
//                                      bw 33..63 -> 16 lanes x 64 steps)
// ============================================================================

void PackTile1024U32(const uint64_t* src, unsigned bw, uint8_t* dst) noexcept {
  const size_t total_bytes = TileByteSize(bw);
  std::memset(dst, 0, total_bytes);
  const uint32_t mask = (bw == 32U) ? 0xFFFFFFFFU : ((1U << bw) - 1U);
  for (uint32_t step = 0; step < 32U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 5U;
    const unsigned off = bit_pos & 31U;
    uint8_t* w0_ptr = dst + (static_cast<size_t>(w) * 128U);
    const uint64_t* srow = src + (static_cast<size_t>(step) * 32U);
    if (off + bw <= 32U) {
      for (uint32_t lane = 0; lane < 32U; ++lane) {
        const uint32_t v = static_cast<uint32_t>(srow[lane]) & mask;
        const uint32_t cur = LoadU32Le(w0_ptr + (size_t{lane} * 4U));
        StoreU32Le(w0_ptr + (size_t{lane} * 4U), cur | (v << off));
      }
    } else {
      uint8_t* w1_ptr = w0_ptr + 128U;
      const unsigned lo_bits = 32U - off;
      for (uint32_t lane = 0; lane < 32U; ++lane) {
        const uint32_t v = static_cast<uint32_t>(srow[lane]) & mask;
        const uint32_t cur0 = LoadU32Le(w0_ptr + (size_t{lane} * 4U));
        const uint32_t cur1 = LoadU32Le(w1_ptr + (size_t{lane} * 4U));
        StoreU32Le(w0_ptr + (size_t{lane} * 4U), cur0 | (v << off));
        StoreU32Le(w1_ptr + (size_t{lane} * 4U), cur1 | (v >> lo_bits));
      }
    }
  }
}

void PackTile1024U64Wide(const uint64_t* src, unsigned bw,
                         uint8_t* dst) noexcept {
  const size_t total_bytes = TileByteSize(bw);
  std::memset(dst, 0, total_bytes);
  const uint64_t mask = (uint64_t{1} << bw) - 1ULL;
  for (uint32_t step = 0; step < 64U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 6U;
    const unsigned off = bit_pos & 63U;
    uint8_t* w0_ptr = dst + (static_cast<size_t>(w) * 128U);
    const uint64_t* srow = src + (static_cast<size_t>(step) * 16U);
    if (off + bw <= 64U) {
      for (uint32_t lane = 0; lane < 16U; ++lane) {
        const uint64_t v = srow[lane] & mask;
        const uint64_t cur = LoadU64Le(w0_ptr + (size_t{lane} * 8U));
        StoreU64Le(w0_ptr + (size_t{lane} * 8U), cur | (v << off));
      }
    } else {
      uint8_t* w1_ptr = w0_ptr + 128U;
      const unsigned lo_bits = 64U - off;
      for (uint32_t lane = 0; lane < 16U; ++lane) {
        const uint64_t v = srow[lane] & mask;
        const uint64_t cur0 = LoadU64Le(w0_ptr + (size_t{lane} * 8U));
        const uint64_t cur1 = LoadU64Le(w1_ptr + (size_t{lane} * 8U));
        StoreU64Le(w0_ptr + (size_t{lane} * 8U), cur0 | (v << off));
        StoreU64Le(w1_ptr + (size_t{lane} * 8U), cur1 | (v >> lo_bits));
      }
    }
  }
}

#if TINYLAMB_FASTLANES_NEON

// Strict-aliasing and alignment-safe NEON unaligned loads (lowered to a single
// `ldr q` / `ld1` instruction on AArch64 without misaligned-pointer UB).
inline uint32x4_t LoadU32x4Neon(const uint8_t* p) noexcept {
  alignas(16) uint32_t tmp[4];
  std::memcpy(tmp, p, sizeof(tmp));
  return vld1q_u32(tmp);
}

inline uint64x2_t LoadU64x2Neon(const uint8_t* p) noexcept {
  alignas(16) uint64_t tmp[2];
  std::memcpy(tmp, p, sizeof(tmp));
  return vld1q_u64(tmp);
}

// Compile-time specialized ARM64 NEON unpack for 32-lane x 32-step tiles
// (bw in 1..32). Every shift count is an immediate constant so Clang emits
// straight-line `ushr` / `shl` / `and` / `orr` / `add` NEON instructions with
// zero loop-carried bit-buffer dependencies.
template <unsigned BW, bool kUnitStride>
void UnpackTile1024U32Neon(const uint8_t* __restrict src, uint64_t base_u,
                           uint64_t stride, int64_t* __restrict dst) noexcept {
  const uint32_t mask_s = (BW == 32U) ? 0xFFFFFFFFU : ((1U << BW) - 1U);
  const uint32x4_t vmask = vdupq_n_u32(mask_s);
  const uint64x2_t vbase = vdupq_n_u64(base_u);

  auto emit_vec4 = [&](uint32x4_t v, int64_t* out_p) noexcept {
    if constexpr (kUnitStride) {
      const uint64x2_t lo = vaddq_u64(vbase, vmovl_u32(vget_low_u32(v)));
      const uint64x2_t hi = vaddq_u64(vbase, vmovl_u32(vget_high_u32(v)));
      vst1q_s64(out_p, vreinterpretq_s64_u64(lo));
      vst1q_s64(out_p + 2, vreinterpretq_s64_u64(hi));
    } else {
      alignas(16) uint32_t tmp[4];
      vst1q_u32(tmp, v);
      out_p[0] = static_cast<int64_t>(base_u +
                                      (static_cast<uint64_t>(tmp[0]) * stride));
      out_p[1] = static_cast<int64_t>(base_u +
                                      (static_cast<uint64_t>(tmp[1]) * stride));
      out_p[2] = static_cast<int64_t>(base_u +
                                      (static_cast<uint64_t>(tmp[2]) * stride));
      out_p[3] = static_cast<int64_t>(base_u +
                                      (static_cast<uint64_t>(tmp[3]) * stride));
    }
  };

  auto run_step = [&]<uint32_t Step>() noexcept {
    constexpr uint32_t bit_pos = Step * BW;
    constexpr uint32_t w = bit_pos >> 5U;
    constexpr unsigned off = bit_pos & 31U;
    const uint8_t* w0 = src + (static_cast<size_t>(w) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(Step) * 32U);

    if constexpr (BW == 32U) {
      for (uint32_t g = 0; g < 32U; g += 4U) {
        emit_vec4(LoadU32x4Neon(w0 + (size_t{g} * 4U)), out_row + g);
      }
    } else if constexpr (off + BW <= 32U) {
      for (uint32_t g = 0; g < 32U; g += 4U) {
        uint32x4_t v = LoadU32x4Neon(w0 + (size_t{g} * 4U));
        if constexpr (off > 0U) {
          v = vshrq_n_u32(v, off);
        }
        if constexpr (off + BW < 32U) {
          v = vandq_u32(v, vmask);
        }
        emit_vec4(v, out_row + g);
      }
    } else {
      constexpr unsigned lo_bits = 32U - off;
      const uint8_t* w1 = w0 + 128U;
      for (uint32_t g = 0; g < 32U; g += 4U) {
        const uint32x4_t lo =
            vshrq_n_u32(LoadU32x4Neon(w0 + (size_t{g} * 4U)), off);
        const uint32x4_t hi =
            vshlq_n_u32(LoadU32x4Neon(w1 + (size_t{g} * 4U)), lo_bits);
        const uint32x4_t v = vandq_u32(vorrq_u32(lo, hi), vmask);
        emit_vec4(v, out_row + g);
      }
    }
  };

  [&]<size_t... Steps>(std::index_sequence<Steps...>) noexcept {
    (run_step.template operator()<static_cast<uint32_t>(Steps)>(), ...);
  }(std::make_index_sequence<32>{});
}

// ARM64 NEON unpack for 16-lane x 64-step wide tiles (bw in 33..63).
void UnpackTile1024U64Neon(const uint8_t* __restrict src, unsigned bw,
                           uint64_t base_u, uint64_t stride,
                           int64_t* __restrict dst) noexcept {
  const uint64_t mask_s = (uint64_t{1} << bw) - 1ULL;
  const uint64x2_t vmask = vdupq_n_u64(mask_s);
  const uint64x2_t vbase = vdupq_n_u64(base_u);
  const bool unit = (stride == 1ULL);

  for (uint32_t step = 0; step < 64U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 6U;
    const unsigned off = bit_pos & 63U;
    const uint8_t* w0 = src + (static_cast<size_t>(w) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(step) * 16U);
    const int64x2_t vneg_off = vdupq_n_s64(-static_cast<int64_t>(off));
    if (off + bw <= 64U) {
      for (uint32_t g = 0; g < 16U; g += 2U) {
        const uint64x2_t v = vandq_u64(
            vshlq_u64(LoadU64x2Neon(w0 + (size_t{g} * 8U)), vneg_off), vmask);
        if (unit) {
          vst1q_s64(out_row + g, vreinterpretq_s64_u64(vaddq_u64(vbase, v)));
        } else {
          alignas(16) uint64_t tmp[2];
          vst1q_u64(tmp, v);
          out_row[g] = static_cast<int64_t>(base_u + (tmp[0] * stride));
          out_row[g + 1] = static_cast<int64_t>(base_u + (tmp[1] * stride));
        }
      }
    } else {
      const uint8_t* w1 = w0 + 128U;
      const int64x2_t vlo_bits = vdupq_n_s64(static_cast<int64_t>(64U - off));
      for (uint32_t g = 0; g < 16U; g += 2U) {
        const uint64x2_t lo =
            vshlq_u64(LoadU64x2Neon(w0 + (size_t{g} * 8U)), vneg_off);
        const uint64x2_t hi =
            vshlq_u64(LoadU64x2Neon(w1 + (size_t{g} * 8U)), vlo_bits);
        const uint64x2_t v = vandq_u64(vorrq_u64(lo, hi), vmask);
        if (unit) {
          vst1q_s64(out_row + g, vreinterpretq_s64_u64(vaddq_u64(vbase, v)));
        } else {
          alignas(16) uint64_t tmp[2];
          vst1q_u64(tmp, v);
          out_row[g] = static_cast<int64_t>(base_u + (tmp[0] * stride));
          out_row[g + 1] = static_cast<int64_t>(base_u + (tmp[1] * stride));
        }
      }
    }
  }
}

#endif  // TINYLAMB_FASTLANES_NEON

#if TINYLAMB_FASTLANES_AVX512

// Compile-time specialized x86-64 AVX-512F unpack for 32-lane x 32-step tiles
// (bw in 1..32). Each 32-lane word is exactly 2 x __m512i (128 bytes), loaded
// unaligned-safely via `_mm512_loadu_si512` with immediate shifts and fused
// 64-bit FOR reconstruction straight into `dst`.
template <unsigned BW, bool kUnitStride>
void UnpackTile1024U32Avx512(const uint8_t* __restrict src, uint64_t base_u,
                             uint64_t stride,
                             int64_t* __restrict dst) noexcept {
  const uint32_t mask_s = (BW == 32U) ? 0xFFFFFFFFU : ((1U << BW) - 1U);
  const __m512i vmask = _mm512_set1_epi32(static_cast<int>(mask_s));
  const __m512i vbase = _mm512_set1_epi64(static_cast<long long>(base_u));
  const __m512i vstride_lo =
      _mm512_set1_epi64(static_cast<long long>(stride & 0xFFFFFFFFULL));
  const __m512i vstride_hi =
      _mm512_set1_epi64(static_cast<long long>(stride >> 32U));

  auto emit_vec16 = [&](__m512i v, int64_t* out_p) noexcept {
    const __m512i lo64 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(v));
    const __m512i hi64 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64(v, 1));
    if constexpr (kUnitStride) {
      _mm512_storeu_si512(out_p, _mm512_add_epi64(vbase, lo64));
      _mm512_storeu_si512(out_p + 8, _mm512_add_epi64(vbase, hi64));
    } else {
      auto mul_stride = [&](__m512i q64) noexcept -> __m512i {
        const __m512i p_lo = _mm512_mul_epu32(q64, vstride_lo);
        const __m512i p_hi =
            _mm512_slli_epi64(_mm512_mul_epu32(q64, vstride_hi), 32);
        return _mm512_add_epi64(vbase, _mm512_add_epi64(p_lo, p_hi));
      };
      _mm512_storeu_si512(out_p, mul_stride(lo64));
      _mm512_storeu_si512(out_p + 8, mul_stride(hi64));
    }
  };

  auto run_step = [&]<uint32_t Step>() noexcept {
    constexpr uint32_t bit_pos = Step * BW;
    constexpr uint32_t w = bit_pos >> 5U;
    constexpr unsigned off = bit_pos & 31U;
    const uint8_t* w0 = src + (static_cast<size_t>(w) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(Step) * 32U);

    if constexpr (BW == 32U) {
      emit_vec16(_mm512_loadu_si512(w0), out_row);
      emit_vec16(_mm512_loadu_si512(w0 + 64U), out_row + 16U);
    } else if constexpr (off + BW <= 32U) {
      for (uint32_t g = 0; g < 32U; g += 16U) {
        __m512i v = _mm512_loadu_si512(w0 + (size_t{g} * 4U));
        if constexpr (off > 0U) {
          v = _mm512_srli_epi32(v, off);
        }
        if constexpr (off + BW < 32U) {
          v = _mm512_and_si512(v, vmask);
        }
        emit_vec16(v, out_row + g);
      }
    } else {
      constexpr unsigned lo_bits = 32U - off;
      const uint8_t* w1 = w0 + 128U;
      for (uint32_t g = 0; g < 32U; g += 16U) {
        const __m512i lo =
            _mm512_srli_epi32(_mm512_loadu_si512(w0 + (size_t{g} * 4U)), off);
        const __m512i hi = _mm512_slli_epi32(
            _mm512_loadu_si512(w1 + (size_t{g} * 4U)), lo_bits);
        const __m512i v = _mm512_and_si512(_mm512_or_si512(lo, hi), vmask);
        emit_vec16(v, out_row + g);
      }
    }
  };

  [&]<size_t... Steps>(std::index_sequence<Steps...>) noexcept {
    (run_step.template operator()<static_cast<uint32_t>(Steps)>(), ...);
  }(std::make_index_sequence<32>{});
}

void UnpackTile1024U64Avx512(const uint8_t* __restrict src, unsigned bw,
                             uint64_t base_u, uint64_t stride,
                             int64_t* __restrict dst) noexcept {
  const uint64_t mask_s = (uint64_t{1} << bw) - 1ULL;
  const __m512i vmask = _mm512_set1_epi64(static_cast<long long>(mask_s));
  const __m512i vbase = _mm512_set1_epi64(static_cast<long long>(base_u));
#if defined(__AVX512DQ__)
  const __m512i vstride = _mm512_set1_epi64(static_cast<long long>(stride));
#endif
  const bool unit = (stride == 1ULL);

  auto emit_vec8 = [&](__m512i v, int64_t* out_p) noexcept {
    if (unit) {
      _mm512_storeu_si512(out_p, _mm512_add_epi64(vbase, v));
    } else {
#if defined(__AVX512DQ__)
      _mm512_storeu_si512(
          out_p, _mm512_add_epi64(vbase, _mm512_mullo_epi64(v, vstride)));
#else
      alignas(64) uint64_t tmp[8];
      _mm512_store_si512(tmp, v);
      for (uint32_t k = 0; k < 8U; ++k) {
        out_p[k] = static_cast<int64_t>(base_u + (tmp[k] * stride));
      }
#endif
    }
  };

  for (uint32_t step = 0; step < 64U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 6U;
    const unsigned off = bit_pos & 63U;
    const uint8_t* w0 = src + (static_cast<size_t>(w) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(step) * 16U);
    const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(off));
    if (off + bw <= 64U) {
      for (uint32_t g = 0; g < 16U; g += 8U) {
        const __m512i raw = _mm512_loadu_si512(w0 + (size_t{g} * 8U));
        const __m512i v = _mm512_and_si512(_mm512_srl_epi64(raw, voff), vmask);
        emit_vec8(v, out_row + g);
      }
    } else {
      const uint8_t* w1 = w0 + 128U;
      const __m128i vlo_bits = _mm_cvtsi32_si128(static_cast<int>(64U - off));
      for (uint32_t g = 0; g < 16U; g += 8U) {
        const __m512i lo =
            _mm512_srl_epi64(_mm512_loadu_si512(w0 + (size_t{g} * 8U)), voff);
        const __m512i hi = _mm512_sll_epi64(
            _mm512_loadu_si512(w1 + (size_t{g} * 8U)), vlo_bits);
        const __m512i v = _mm512_and_si512(_mm512_or_si512(lo, hi), vmask);
        emit_vec8(v, out_row + g);
      }
    }
  }
}

#elif TINYLAMB_FASTLANES_AVX2

// Compile-time specialized x86-64 AVX2 unpack for 32-lane x 32-step tiles
// (bw in 1..32). Each 32-lane word is 4 x __m256i (128 bytes).
template <unsigned BW, bool kUnitStride>
void UnpackTile1024U32Avx2(const uint8_t* __restrict src, uint64_t base_u,
                           uint64_t stride, int64_t* __restrict dst) noexcept {
  const uint32_t mask_s = (BW == 32U) ? 0xFFFFFFFFU : ((1U << BW) - 1U);
  const __m256i vmask = _mm256_set1_epi32(static_cast<int>(mask_s));
  const __m256i vbase = _mm256_set1_epi64x(static_cast<long long>(base_u));
  const __m256i vstride_lo =
      _mm256_set1_epi64x(static_cast<long long>(stride & 0xFFFFFFFFULL));
  const __m256i vstride_hi =
      _mm256_set1_epi64x(static_cast<long long>(stride >> 32U));

  auto emit_vec8 = [&](__m256i v, int64_t* out_p) noexcept {
    const __m256i lo64 = _mm256_cvtepu32_epi64(_mm256_castsi256_si128(v));
    const __m256i hi64 = _mm256_cvtepu32_epi64(_mm256_extracti128_si256(v, 1));
    if constexpr (kUnitStride) {
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_p),
                          _mm256_add_epi64(vbase, lo64));
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_p + 4),
                          _mm256_add_epi64(vbase, hi64));
    } else {
      auto mul_stride = [&](__m256i q64) noexcept -> __m256i {
        const __m256i p_lo = _mm256_mul_epu32(q64, vstride_lo);
        const __m256i p_hi =
            _mm256_slli_epi64(_mm256_mul_epu32(q64, vstride_hi), 32);
        return _mm256_add_epi64(vbase, _mm256_add_epi64(p_lo, p_hi));
      };
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_p), mul_stride(lo64));
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_p + 4),
                          mul_stride(hi64));
    }
  };

  auto run_step = [&]<uint32_t Step>() noexcept {
    constexpr uint32_t bit_pos = Step * BW;
    constexpr uint32_t w = bit_pos >> 5U;
    constexpr unsigned off = bit_pos & 31U;
    const uint8_t* w0 = src + (static_cast<size_t>(w) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(Step) * 32U);

    if constexpr (BW == 32U) {
      for (uint32_t g = 0; g < 32U; g += 8U) {
        emit_vec8(_mm256_loadu_si256(
                      reinterpret_cast<const __m256i*>(w0 + (size_t{g} * 4U))),
                  out_row + g);
      }
    } else if constexpr (off + BW <= 32U) {
      for (uint32_t g = 0; g < 32U; g += 8U) {
        __m256i v = _mm256_loadu_si256(
            reinterpret_cast<const __m256i*>(w0 + (size_t{g} * 4U)));
        if constexpr (off > 0U) {
          v = _mm256_srli_epi32(v, off);
        }
        if constexpr (off + BW < 32U) {
          v = _mm256_and_si256(v, vmask);
        }
        emit_vec8(v, out_row + g);
      }
    } else {
      constexpr unsigned lo_bits = 32U - off;
      const uint8_t* w1 = w0 + 128U;
      for (uint32_t g = 0; g < 32U; g += 8U) {
        const __m256i lo = _mm256_srli_epi32(
            _mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(w0 + (size_t{g} * 4U))),
            off);
        const __m256i hi = _mm256_slli_epi32(
            _mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(w1 + (size_t{g} * 4U))),
            lo_bits);
        const __m256i v = _mm256_and_si256(_mm256_or_si256(lo, hi), vmask);
        emit_vec8(v, out_row + g);
      }
    }
  };

  [&]<size_t... Steps>(std::index_sequence<Steps...>) noexcept {
    (run_step.template operator()<static_cast<uint32_t>(Steps)>(), ...);
  }(std::make_index_sequence<32>{});
}

void UnpackTile1024U64Avx2(const uint8_t* __restrict src, unsigned bw,
                           uint64_t base_u, uint64_t stride,
                           int64_t* __restrict dst) noexcept {
  const uint64_t mask_s = (uint64_t{1} << bw) - 1ULL;
  const __m256i vmask = _mm256_set1_epi64x(static_cast<long long>(mask_s));
  const __m256i vbase = _mm256_set1_epi64x(static_cast<long long>(base_u));
  const bool unit = (stride == 1ULL);

  for (uint32_t step = 0; step < 64U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 6U;
    const unsigned off = bit_pos & 63U;
    const uint8_t* w0 = src + (static_cast<size_t>(w) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(step) * 16U);
    const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(off));
    if (off + bw <= 64U) {
      for (uint32_t g = 0; g < 16U; g += 4U) {
        const __m256i raw = _mm256_loadu_si256(
            reinterpret_cast<const __m256i*>(w0 + (size_t{g} * 8U)));
        const __m256i v = _mm256_and_si256(_mm256_srl_epi64(raw, voff), vmask);
        if (unit) {
          _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_row + g),
                              _mm256_add_epi64(vbase, v));
        } else {
          alignas(32) uint64_t tmp[4];
          _mm256_store_si256(reinterpret_cast<__m256i*>(tmp), v);
          for (uint32_t k = 0; k < 4U; ++k) {
            out_row[g + k] = static_cast<int64_t>(base_u + (tmp[k] * stride));
          }
        }
      }
    } else {
      const uint8_t* w1 = w0 + 128U;
      const __m128i vlo_bits = _mm_cvtsi32_si128(static_cast<int>(64U - off));
      for (uint32_t g = 0; g < 16U; g += 4U) {
        const __m256i lo = _mm256_srl_epi64(
            _mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(w0 + (size_t{g} * 8U))),
            voff);
        const __m256i hi = _mm256_sll_epi64(
            _mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(w1 + (size_t{g} * 8U))),
            vlo_bits);
        const __m256i v = _mm256_and_si256(_mm256_or_si256(lo, hi), vmask);
        if (unit) {
          _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_row + g),
                              _mm256_add_epi64(vbase, v));
        } else {
          alignas(32) uint64_t tmp[4];
          _mm256_store_si256(reinterpret_cast<__m256i*>(tmp), v);
          for (uint32_t k = 0; k < 4U; ++k) {
            out_row[g + k] = static_cast<int64_t>(base_u + (tmp[k] * stride));
          }
        }
      }
    }
  }
}

#endif  // TINYLAMB_FASTLANES_AVX512 / AVX2

#if TINYLAMB_FASTLANES_NEON || TINYLAMB_FASTLANES_AVX512 || \
    TINYLAMB_FASTLANES_AVX2

template <unsigned BW, bool kUnitStride>
void UnpackTile1024U32Simd(const uint8_t* __restrict src, uint64_t base_u,
                           uint64_t stride, int64_t* __restrict dst) noexcept {
#if TINYLAMB_FASTLANES_NEON
  UnpackTile1024U32Neon<BW, kUnitStride>(src, base_u, stride, dst);
#elif TINYLAMB_FASTLANES_AVX512
  UnpackTile1024U32Avx512<BW, kUnitStride>(src, base_u, stride, dst);
#elif TINYLAMB_FASTLANES_AVX2
  UnpackTile1024U32Avx2<BW, kUnitStride>(src, base_u, stride, dst);
#endif
}

template <bool kUnitStride>
void DispatchUnpackU32Simd(const uint8_t* src, unsigned bw, uint64_t base_u,
                           uint64_t stride, int64_t* dst) noexcept {
  switch (bw) {
    case 1:
      UnpackTile1024U32Simd<1, kUnitStride>(src, base_u, stride, dst);
      return;
    case 2:
      UnpackTile1024U32Simd<2, kUnitStride>(src, base_u, stride, dst);
      return;
    case 3:
      UnpackTile1024U32Simd<3, kUnitStride>(src, base_u, stride, dst);
      return;
    case 4:
      UnpackTile1024U32Simd<4, kUnitStride>(src, base_u, stride, dst);
      return;
    case 5:
      UnpackTile1024U32Simd<5, kUnitStride>(src, base_u, stride, dst);
      return;
    case 6:
      UnpackTile1024U32Simd<6, kUnitStride>(src, base_u, stride, dst);
      return;
    case 7:
      UnpackTile1024U32Simd<7, kUnitStride>(src, base_u, stride, dst);
      return;
    case 8:
      UnpackTile1024U32Simd<8, kUnitStride>(src, base_u, stride, dst);
      return;
    case 9:
      UnpackTile1024U32Simd<9, kUnitStride>(src, base_u, stride, dst);
      return;
    case 10:
      UnpackTile1024U32Simd<10, kUnitStride>(src, base_u, stride, dst);
      return;
    case 11:
      UnpackTile1024U32Simd<11, kUnitStride>(src, base_u, stride, dst);
      return;
    case 12:
      UnpackTile1024U32Simd<12, kUnitStride>(src, base_u, stride, dst);
      return;
    case 13:
      UnpackTile1024U32Simd<13, kUnitStride>(src, base_u, stride, dst);
      return;
    case 14:
      UnpackTile1024U32Simd<14, kUnitStride>(src, base_u, stride, dst);
      return;
    case 15:
      UnpackTile1024U32Simd<15, kUnitStride>(src, base_u, stride, dst);
      return;
    case 16:
      UnpackTile1024U32Simd<16, kUnitStride>(src, base_u, stride, dst);
      return;
    case 17:
      UnpackTile1024U32Simd<17, kUnitStride>(src, base_u, stride, dst);
      return;
    case 18:
      UnpackTile1024U32Simd<18, kUnitStride>(src, base_u, stride, dst);
      return;
    case 19:
      UnpackTile1024U32Simd<19, kUnitStride>(src, base_u, stride, dst);
      return;
    case 20:
      UnpackTile1024U32Simd<20, kUnitStride>(src, base_u, stride, dst);
      return;
    case 21:
      UnpackTile1024U32Simd<21, kUnitStride>(src, base_u, stride, dst);
      return;
    case 22:
      UnpackTile1024U32Simd<22, kUnitStride>(src, base_u, stride, dst);
      return;
    case 23:
      UnpackTile1024U32Simd<23, kUnitStride>(src, base_u, stride, dst);
      return;
    case 24:
      UnpackTile1024U32Simd<24, kUnitStride>(src, base_u, stride, dst);
      return;
    case 25:
      UnpackTile1024U32Simd<25, kUnitStride>(src, base_u, stride, dst);
      return;
    case 26:
      UnpackTile1024U32Simd<26, kUnitStride>(src, base_u, stride, dst);
      return;
    case 27:
      UnpackTile1024U32Simd<27, kUnitStride>(src, base_u, stride, dst);
      return;
    case 28:
      UnpackTile1024U32Simd<28, kUnitStride>(src, base_u, stride, dst);
      return;
    case 29:
      UnpackTile1024U32Simd<29, kUnitStride>(src, base_u, stride, dst);
      return;
    case 30:
      UnpackTile1024U32Simd<30, kUnitStride>(src, base_u, stride, dst);
      return;
    case 31:
      UnpackTile1024U32Simd<31, kUnitStride>(src, base_u, stride, dst);
      return;
    case 32:
      UnpackTile1024U32Simd<32, kUnitStride>(src, base_u, stride, dst);
      return;
    default:
      return;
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
    PackTile1024U32(src, bw, dst);
  } else {
    PackTile1024U64Wide(src, bw, dst);
  }
}

void UnpackTile1024ForI64Scalar(const uint8_t* src, unsigned bw,
                                uint64_t base_u, uint64_t stride,
                                int64_t* dst) noexcept {
  if (bw == 0 || bw >= 64U) {
    return;
  }
  const bool unit = (stride == 1ULL);
  if (bw <= 32U) {
    const uint32_t mask = (bw == 32U) ? 0xFFFFFFFFU : ((1U << bw) - 1U);
    for (uint32_t step = 0; step < 32U; ++step) {
      const uint32_t bit_pos = step * bw;
      const uint32_t w = bit_pos >> 5U;
      const unsigned off = bit_pos & 31U;
      const uint8_t* w0 = src + (static_cast<size_t>(w) * 128U);
      int64_t* out_row = dst + (static_cast<size_t>(step) * 32U);
      if (off + bw <= 32U) {
        if (unit) {
          for (uint32_t lane = 0; lane < 32U; ++lane) {
            const uint32_t q =
                (LoadU32Le(w0 + (size_t{lane} * 4U)) >> off) & mask;
            out_row[lane] = static_cast<int64_t>(base_u + q);
          }
        } else {
          for (uint32_t lane = 0; lane < 32U; ++lane) {
            const uint32_t q =
                (LoadU32Le(w0 + (size_t{lane} * 4U)) >> off) & mask;
            out_row[lane] = static_cast<int64_t>(
                base_u + (static_cast<uint64_t>(q) * stride));
          }
        }
      } else {
        const uint8_t* w1 = w0 + 128U;
        const unsigned lo_bits = 32U - off;
        if (unit) {
          for (uint32_t lane = 0; lane < 32U; ++lane) {
            const uint32_t lo = LoadU32Le(w0 + (size_t{lane} * 4U)) >> off;
            const uint32_t hi = LoadU32Le(w1 + (size_t{lane} * 4U)) << lo_bits;
            const uint32_t q = (lo | hi) & mask;
            out_row[lane] = static_cast<int64_t>(base_u + q);
          }
        } else {
          for (uint32_t lane = 0; lane < 32U; ++lane) {
            const uint32_t lo = LoadU32Le(w0 + (size_t{lane} * 4U)) >> off;
            const uint32_t hi = LoadU32Le(w1 + (size_t{lane} * 4U)) << lo_bits;
            const uint32_t q = (lo | hi) & mask;
            out_row[lane] = static_cast<int64_t>(
                base_u + (static_cast<uint64_t>(q) * stride));
          }
        }
      }
    }
    return;
  }

  const uint64_t mask = (uint64_t{1} << bw) - 1ULL;
  for (uint32_t step = 0; step < 64U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 6U;
    const unsigned off = bit_pos & 63U;
    const uint8_t* w0 = src + (static_cast<size_t>(w) * 128U);
    int64_t* out_row = dst + (static_cast<size_t>(step) * 16U);
    if (off + bw <= 64U) {
      for (uint32_t lane = 0; lane < 16U; ++lane) {
        const uint64_t q = (LoadU64Le(w0 + (size_t{lane} * 8U)) >> off) & mask;
        out_row[lane] =
            static_cast<int64_t>(base_u + (unit ? q : (q * stride)));
      }
    } else {
      const uint8_t* w1 = w0 + 128U;
      const unsigned lo_bits = 64U - off;
      for (uint32_t lane = 0; lane < 16U; ++lane) {
        const uint64_t lo = LoadU64Le(w0 + (size_t{lane} * 8U)) >> off;
        const uint64_t hi = LoadU64Le(w1 + (size_t{lane} * 8U)) << lo_bits;
        const uint64_t q = (lo | hi) & mask;
        out_row[lane] =
            static_cast<int64_t>(base_u + (unit ? q : (q * stride)));
      }
    }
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
      DispatchUnpackU32Simd<true>(src, bw, base_u, 1ULL, dst);
    } else {
      DispatchUnpackU32Simd<false>(src, bw, base_u, stride, dst);
    }
    return;
  }
#if TINYLAMB_FASTLANES_NEON
  UnpackTile1024U64Neon(src, bw, base_u, stride, dst);
#elif TINYLAMB_FASTLANES_AVX512
  UnpackTile1024U64Avx512(src, bw, base_u, stride, dst);
#elif TINYLAMB_FASTLANES_AVX2
  UnpackTile1024U64Avx2(src, bw, base_u, stride, dst);
#endif
#else
  UnpackTile1024ForI64Scalar(src, bw, base_u, stride, dst);
#endif
}

uint64_t UnpackOneFromTile1024(const uint8_t* tile_src, unsigned bw,
                               uint32_t local_idx) noexcept {
  if (bw == 0 || bw >= 64 || local_idx >= kTileSize) {
    return 0;
  }
  if (bw <= 32U) {
    const uint32_t mask = (bw == 32U) ? 0xFFFFFFFFU : ((1U << bw) - 1U);
    const uint32_t step = local_idx >> 5U;
    const uint32_t lane = local_idx & 31U;
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 5U;
    const unsigned off = bit_pos & 31U;
    const uint8_t* w0 =
        tile_src + (static_cast<size_t>(w) * 128U) + (size_t{lane} * 4U);
    if (off + bw <= 32U) {
      return (LoadU32Le(w0) >> off) & mask;
    }
    const uint32_t lo = LoadU32Le(w0) >> off;
    const uint32_t hi = LoadU32Le(w0 + 128U) << (32U - off);
    return (lo | hi) & mask;
  }
  const uint64_t mask = (uint64_t{1} << bw) - 1ULL;
  const uint32_t step = local_idx >> 4U;
  const uint32_t lane = local_idx & 15U;
  const uint32_t bit_pos = step * bw;
  const uint32_t w = bit_pos >> 6U;
  const unsigned off = bit_pos & 63U;
  const uint8_t* w0 =
      tile_src + (static_cast<size_t>(w) * 128U) + (size_t{lane} * 8U);
  if (off + bw <= 64U) {
    return (LoadU64Le(w0) >> off) & mask;
  }
  const uint64_t lo = LoadU64Le(w0) >> off;
  const uint64_t hi = LoadU64Le(w0 + 128U) << (64U - off);
  return (lo | hi) & mask;
}

size_t FilterRangeTile1024U32(const uint8_t* tile_src, unsigned bw,
                              uint32_t ulo, uint32_t uhi, uint32_t base_row,
                              uint32_t* out_rows) noexcept {
  if (bw == 0 || bw > 32U || ulo > uhi) {
    return 0;
  }
  const uint32_t mask_s = (bw == 32U) ? 0xFFFFFFFFU : ((1U << bw) - 1U);
  size_t out_n = 0;

#if TINYLAMB_FASTLANES_NEON
  const uint32x4_t vmask = vdupq_n_u32(mask_s);
  const uint32x4_t vlo = vdupq_n_u32(ulo);
  const uint32x4_t vhi = vdupq_n_u32(uhi);
  for (uint32_t step = 0; step < 32U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 5U;
    const unsigned off = bit_pos & 31U;
    const uint8_t* w0 = tile_src + (static_cast<size_t>(w) * 128U);
    const int32x4_t vneg_off = vdupq_n_s32(-static_cast<int32_t>(off));
    const int32x4_t vlo_bits = vdupq_n_s32(static_cast<int32_t>(32U - off));
    const uint32_t row_base = base_row + (step * 32U);
    for (uint32_t g = 0; g < 32U; g += 4U) {
      uint32x4_t v;
      if (off + bw <= 32U) {
        v = vandq_u32(vshlq_u32(LoadU32x4Neon(w0 + (size_t{g} * 4U)), vneg_off),
                      vmask);
      } else {
        const uint32x4_t lo =
            vshlq_u32(LoadU32x4Neon(w0 + (size_t{g} * 4U)), vneg_off);
        const uint32x4_t hi =
            vshlq_u32(LoadU32x4Neon(w0 + 128U + (size_t{g} * 4U)), vlo_bits);
        v = vandq_u32(vorrq_u32(lo, hi), vmask);
      }
      const uint32x4_t cmp = vandq_u32(vcgeq_u32(v, vlo), vcleq_u32(v, vhi));
      if (vmaxvq_u32(cmp) != 0U) {
        alignas(16) uint32_t m[4];
        vst1q_u32(m, cmp);
        for (uint32_t k = 0; k < 4U; ++k) {
          if (m[k] != 0U) {
            out_rows[out_n++] = row_base + g + k;
          }
        }
      }
    }
  }
#elif TINYLAMB_FASTLANES_AVX512
  const __m512i vmask = _mm512_set1_epi32(static_cast<int>(mask_s));
  const __m512i vlo = _mm512_set1_epi32(static_cast<int>(ulo));
  const __m512i vspan = _mm512_set1_epi32(static_cast<int>(uhi - ulo));
  const __m512i vlanes =
      _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
  for (uint32_t step = 0; step < 32U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 5U;
    const unsigned off = bit_pos & 31U;
    const uint8_t* w0 = tile_src + (static_cast<size_t>(w) * 128U);
    const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(off));
    const __m128i vlo_bits = _mm_cvtsi32_si128(static_cast<int>(32U - off));
    const uint32_t row_base = base_row + (step * 32U);
    for (uint32_t g = 0; g < 32U; g += 16U) {
      __m512i v;
      if (bw == 32U) {
        v = _mm512_loadu_si512(w0 + (size_t{g} * 4U));
      } else if (off + bw <= 32U) {
        v = _mm512_and_si512(
            _mm512_srl_epi32(_mm512_loadu_si512(w0 + (size_t{g} * 4U)), voff),
            vmask);
      } else {
        const __m512i lo =
            _mm512_srl_epi32(_mm512_loadu_si512(w0 + (size_t{g} * 4U)), voff);
        const __m512i hi = _mm512_sll_epi32(
            _mm512_loadu_si512(w0 + 128U + (size_t{g} * 4U)), vlo_bits);
        v = _mm512_and_si512(_mm512_or_si512(lo, hi), vmask);
      }
      const __mmask16 km =
          _mm512_cmp_epu32_mask(_mm512_sub_epi32(v, vlo), vspan, _MM_CMPINT_LE);
      if (km != 0U) {
        const __m512i ids = _mm512_add_epi32(
            _mm512_set1_epi32(static_cast<int>(row_base + g)), vlanes);
        _mm512_mask_compressstoreu_epi32(out_rows + out_n, km, ids);
        out_n += static_cast<size_t>(std::popcount(static_cast<uint32_t>(km)));
      }
    }
  }
#elif TINYLAMB_FASTLANES_AVX2
  const __m256i vmask = _mm256_set1_epi32(static_cast<int>(mask_s));
  const __m256i vlo = _mm256_set1_epi32(static_cast<int>(ulo));
  const __m256i vsign = _mm256_set1_epi32(static_cast<int>(0x80000000U));
  const __m256i vspan_signed =
      _mm256_set1_epi32(static_cast<int>((uhi - ulo) ^ 0x80000000U));
  for (uint32_t step = 0; step < 32U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 5U;
    const unsigned off = bit_pos & 31U;
    const uint8_t* w0 = tile_src + (static_cast<size_t>(w) * 128U);
    const __m128i voff = _mm_cvtsi32_si128(static_cast<int>(off));
    const __m128i vlo_bits = _mm_cvtsi32_si128(static_cast<int>(32U - off));
    const uint32_t row_base = base_row + (step * 32U);
    for (uint32_t g = 0; g < 32U; g += 8U) {
      __m256i v;
      if (bw == 32U) {
        v = _mm256_loadu_si256(
            reinterpret_cast<const __m256i*>(w0 + (size_t{g} * 4U)));
      } else if (off + bw <= 32U) {
        v = _mm256_and_si256(
            _mm256_srl_epi32(
                _mm256_loadu_si256(
                    reinterpret_cast<const __m256i*>(w0 + (size_t{g} * 4U))),
                voff),
            vmask);
      } else {
        const __m256i lo = _mm256_srl_epi32(
            _mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(w0 + (size_t{g} * 4U))),
            voff);
        const __m256i hi = _mm256_sll_epi32(
            _mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(w0 + 128U + (size_t{g} * 4U))),
            vlo_bits);
        v = _mm256_and_si256(_mm256_or_si256(lo, hi), vmask);
      }
      const __m256i diff_signed =
          _mm256_xor_si256(_mm256_sub_epi32(v, vlo), vsign);
      const __m256i gt = _mm256_cmpgt_epi32(diff_signed, vspan_signed);
      uint32_t m = (~static_cast<uint32_t>(
                       _mm256_movemask_ps(_mm256_castsi256_ps(gt)))) &
                   0xFFU;
      while (m != 0U) {
        const auto bit = static_cast<uint32_t>(std::countr_zero(m));
        m &= m - 1U;
        out_rows[out_n++] = row_base + g + bit;
      }
    }
  }
#else
  for (uint32_t step = 0; step < 32U; ++step) {
    const uint32_t bit_pos = step * bw;
    const uint32_t w = bit_pos >> 5U;
    const unsigned off = bit_pos & 31U;
    const uint8_t* w0 = tile_src + (static_cast<size_t>(w) * 128U);
    const uint32_t row_base = base_row + (step * 32U);
    for (uint32_t lane = 0; lane < 32U; ++lane) {
      uint32_t q = 0;
      if (off + bw <= 32U) {
        q = (LoadU32Le(w0 + (size_t{lane} * 4U)) >> off) & mask_s;
      } else {
        const uint32_t lo = LoadU32Le(w0 + (size_t{lane} * 4U)) >> off;
        const uint32_t hi = LoadU32Le(w0 + 128U + (size_t{lane} * 4U))
                            << (32U - off);
        q = (lo | hi) & mask_s;
      }
      if (q >= ulo && q <= uhi) {
        out_rows[out_n++] = row_base + lane;
      }
    }
  }
#endif
  return out_n;
}

}  // namespace tinylamb::fastlanes
