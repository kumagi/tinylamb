/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/fastlanes_bitpack.hpp"

#include <cstring>
#include <string_view>

#if defined(__aarch64__) || defined(_M_ARM64)
#include <arm_neon.h>
#define TINYLAMB_FASTLANES_NEON 1
#else
#define TINYLAMB_FASTLANES_NEON 0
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
      out_p[0] = static_cast<int64_t>(base_u + static_cast<uint64_t>(tmp[0]) * stride);
      out_p[1] = static_cast<int64_t>(base_u + static_cast<uint64_t>(tmp[1]) * stride);
      out_p[2] = static_cast<int64_t>(base_u + static_cast<uint64_t>(tmp[2]) * stride);
      out_p[3] = static_cast<int64_t>(base_u + static_cast<uint64_t>(tmp[3]) * stride);
    }
  };

  // Process all 32 steps; each step unpacks 32 lanes (8 x uint32x4_t).
  auto run_step = [&]<uint32_t Step>() noexcept {
    constexpr uint32_t bit_pos = Step * BW;
    constexpr uint32_t w = bit_pos >> 5U;
    constexpr unsigned off = bit_pos & 31U;
    const auto* w0 = reinterpret_cast<const uint32_t*>(src + static_cast<size_t>(w) * 128U);
    int64_t* out_row = dst + static_cast<size_t>(Step) * 32U;

    if constexpr (BW == 32U) {
      for (uint32_t g = 0; g < 32U; g += 4U) {
        emit_vec4(vld1q_u32(w0 + g), out_row + g);
      }
    } else if constexpr (off + BW <= 32U) {
      for (uint32_t g = 0; g < 32U; g += 4U) {
        uint32x4_t v = vld1q_u32(w0 + g);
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
      const auto* w1 = w0 + 32U;
      for (uint32_t g = 0; g < 32U; g += 4U) {
        const uint32x4_t lo = vshrq_n_u32(vld1q_u32(w0 + g), off);
        const uint32x4_t hi = vshlq_n_u32(vld1q_u32(w1 + g), lo_bits);
        const uint32x4_t v = vandq_u32(vorrq_u32(lo, hi), vmask);
        emit_vec4(v, out_row + g);
      }
    }
  };

  run_step.template operator()<0>();
  run_step.template operator()<1>();
  run_step.template operator()<2>();
  run_step.template operator()<3>();
  run_step.template operator()<4>();
  run_step.template operator()<5>();
  run_step.template operator()<6>();
  run_step.template operator()<7>();
  run_step.template operator()<8>();
  run_step.template operator()<9>();
  run_step.template operator()<10>();
  run_step.template operator()<11>();
  run_step.template operator()<12>();
  run_step.template operator()<13>();
  run_step.template operator()<14>();
  run_step.template operator()<15>();
  run_step.template operator()<16>();
  run_step.template operator()<17>();
  run_step.template operator()<18>();
  run_step.template operator()<19>();
  run_step.template operator()<20>();
  run_step.template operator()<21>();
  run_step.template operator()<22>();
  run_step.template operator()<23>();
  run_step.template operator()<24>();
  run_step.template operator()<25>();
  run_step.template operator()<26>();
  run_step.template operator()<27>();
  run_step.template operator()<28>();
  run_step.template operator()<29>();
  run_step.template operator()<30>();
  run_step.template operator()<31>();
}

template <bool kUnitStride>
void DispatchUnpackU32Neon(const uint8_t* src, unsigned bw, uint64_t base_u,
                           uint64_t stride, int64_t* dst) noexcept {
  switch (bw) {
    case 1: UnpackTile1024U32Neon<1, kUnitStride>(src, base_u, stride, dst); return;
    case 2: UnpackTile1024U32Neon<2, kUnitStride>(src, base_u, stride, dst); return;
    case 3: UnpackTile1024U32Neon<3, kUnitStride>(src, base_u, stride, dst); return;
    case 4: UnpackTile1024U32Neon<4, kUnitStride>(src, base_u, stride, dst); return;
    case 5: UnpackTile1024U32Neon<5, kUnitStride>(src, base_u, stride, dst); return;
    case 6: UnpackTile1024U32Neon<6, kUnitStride>(src, base_u, stride, dst); return;
    case 7: UnpackTile1024U32Neon<7, kUnitStride>(src, base_u, stride, dst); return;
    case 8: UnpackTile1024U32Neon<8, kUnitStride>(src, base_u, stride, dst); return;
    case 9: UnpackTile1024U32Neon<9, kUnitStride>(src, base_u, stride, dst); return;
    case 10: UnpackTile1024U32Neon<10, kUnitStride>(src, base_u, stride, dst); return;
    case 11: UnpackTile1024U32Neon<11, kUnitStride>(src, base_u, stride, dst); return;
    case 12: UnpackTile1024U32Neon<12, kUnitStride>(src, base_u, stride, dst); return;
    case 13: UnpackTile1024U32Neon<13, kUnitStride>(src, base_u, stride, dst); return;
    case 14: UnpackTile1024U32Neon<14, kUnitStride>(src, base_u, stride, dst); return;
    case 15: UnpackTile1024U32Neon<15, kUnitStride>(src, base_u, stride, dst); return;
    case 16: UnpackTile1024U32Neon<16, kUnitStride>(src, base_u, stride, dst); return;
    case 17: UnpackTile1024U32Neon<17, kUnitStride>(src, base_u, stride, dst); return;
    case 18: UnpackTile1024U32Neon<18, kUnitStride>(src, base_u, stride, dst); return;
    case 19: UnpackTile1024U32Neon<19, kUnitStride>(src, base_u, stride, dst); return;
    case 20: UnpackTile1024U32Neon<20, kUnitStride>(src, base_u, stride, dst); return;
    case 21: UnpackTile1024U32Neon<21, kUnitStride>(src, base_u, stride, dst); return;
    case 22: UnpackTile1024U32Neon<22, kUnitStride>(src, base_u, stride, dst); return;
    case 23: UnpackTile1024U32Neon<23, kUnitStride>(src, base_u, stride, dst); return;
    case 24: UnpackTile1024U32Neon<24, kUnitStride>(src, base_u, stride, dst); return;
    case 25: UnpackTile1024U32Neon<25, kUnitStride>(src, base_u, stride, dst); return;
    case 26: UnpackTile1024U32Neon<26, kUnitStride>(src, base_u, stride, dst); return;
    case 27: UnpackTile1024U32Neon<27, kUnitStride>(src, base_u, stride, dst); return;
    case 28: UnpackTile1024U32Neon<28, kUnitStride>(src, base_u, stride, dst); return;
    case 29: UnpackTile1024U32Neon<29, kUnitStride>(src, base_u, stride, dst); return;
    case 30: UnpackTile1024U32Neon<30, kUnitStride>(src, base_u, stride, dst); return;
    case 31: UnpackTile1024U32Neon<31, kUnitStride>(src, base_u, stride, dst); return;
    case 32: UnpackTile1024U32Neon<32, kUnitStride>(src, base_u, stride, dst); return;
    default: return;
  }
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
    const auto* w0 = reinterpret_cast<const uint64_t*>(src + static_cast<size_t>(w) * 128U);
    int64_t* out_row = dst + static_cast<size_t>(step) * 16U;
    const int64x2_t vneg_off = vdupq_n_s64(-static_cast<int64_t>(off));
    if (off + bw <= 64U) {
      for (uint32_t g = 0; g < 16U; g += 2U) {
        uint64x2_t v = vandq_u64(vshlq_u64(vld1q_u64(w0 + g), vneg_off), vmask);
        if (unit) {
          vst1q_s64(out_row + g, vreinterpretq_s64_u64(vaddq_u64(vbase, v)));
        } else {
          alignas(16) uint64_t tmp[2];
          vst1q_u64(tmp, v);
          out_row[g] = static_cast<int64_t>(base_u + tmp[0] * stride);
          out_row[g + 1] = static_cast<int64_t>(base_u + tmp[1] * stride);
        }
      }
    } else {
      const auto* w1 = w0 + 16U;
      const int64x2_t vlo_bits = vdupq_n_s64(static_cast<int64_t>(64U - off));
      for (uint32_t g = 0; g < 16U; g += 2U) {
        const uint64x2_t lo = vshlq_u64(vld1q_u64(w0 + g), vneg_off);
        const uint64x2_t hi = vshlq_u64(vld1q_u64(w1 + g), vlo_bits);
        const uint64x2_t v = vandq_u64(vorrq_u64(lo, hi), vmask);
        if (unit) {
          vst1q_s64(out_row + g, vreinterpretq_s64_u64(vaddq_u64(vbase, v)));
        } else {
          alignas(16) uint64_t tmp[2];
          vst1q_u64(tmp, v);
          out_row[g] = static_cast<int64_t>(base_u + tmp[0] * stride);
          out_row[g + 1] = static_cast<int64_t>(base_u + tmp[1] * stride);
        }
      }
    }
  }
}

#endif  // TINYLAMB_FASTLANES_NEON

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
  if (bw <= 32U) {
    const uint32_t mask = (bw == 32U) ? 0xFFFFFFFFU : ((1U << bw) - 1U);
    for (uint32_t step = 0; step < 32U; ++step) {
      const uint32_t bit_pos = step * bw;
      const uint32_t w = bit_pos >> 5U;
      const unsigned off = bit_pos & 31U;
      const uint8_t* w0 = src + (static_cast<size_t>(w) * 128U);
      int64_t* out_row = dst + (static_cast<size_t>(step) * 32U);
      if (off + bw <= 32U) {
        for (uint32_t lane = 0; lane < 32U; ++lane) {
          const uint32_t q =
              (LoadU32Le(w0 + (size_t{lane} * 4U)) >> off) & mask;
          out_row[lane] = static_cast<int64_t>(
              base_u + (static_cast<uint64_t>(q) * stride));
        }
      } else {
        const uint8_t* w1 = w0 + 128U;
        const unsigned lo_bits = 32U - off;
        for (uint32_t lane = 0; lane < 32U; ++lane) {
          const uint32_t lo = LoadU32Le(w0 + (size_t{lane} * 4U)) >> off;
          const uint32_t hi = LoadU32Le(w1 + (size_t{lane} * 4U)) << lo_bits;
          const uint32_t q = (lo | hi) & mask;
          out_row[lane] = static_cast<int64_t>(
              base_u + (static_cast<uint64_t>(q) * stride));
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
        out_row[lane] = static_cast<int64_t>(base_u + (q * stride));
      }
    } else {
      const uint8_t* w1 = w0 + 128U;
      const unsigned lo_bits = 64U - off;
      for (uint32_t lane = 0; lane < 16U; ++lane) {
        const uint64_t lo = LoadU64Le(w0 + (size_t{lane} * 8U)) >> off;
        const uint64_t hi = LoadU64Le(w1 + (size_t{lane} * 8U)) << lo_bits;
        const uint64_t q = (lo | hi) & mask;
        out_row[lane] = static_cast<int64_t>(base_u + (q * stride));
      }
    }
  }
}

void UnpackTile1024ForI64(const uint8_t* src, unsigned bw, uint64_t base_u,
                          uint64_t stride, int64_t* dst) noexcept {
  if (bw == 0 || bw >= 64U) {
    return;
  }
#if TINYLAMB_FASTLANES_NEON
  if (bw <= 32U) {
    if (stride == 1ULL) {
      DispatchUnpackU32Neon<true>(src, bw, base_u, 1ULL, dst);
    } else {
      DispatchUnpackU32Neon<false>(src, bw, base_u, stride, dst);
    }
    return;
  }
  UnpackTile1024U64Neon(src, bw, base_u, stride, dst);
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
    const auto* w0 = reinterpret_cast<const uint32_t*>(
        tile_src + static_cast<size_t>(w) * 128U);
    const int32x4_t vneg_off = vdupq_n_s32(-static_cast<int32_t>(off));
    const int32x4_t vlo_bits = vdupq_n_s32(static_cast<int32_t>(32U - off));
    const uint32_t row_base = base_row + step * 32U;
    for (uint32_t g = 0; g < 32U; g += 4U) {
      uint32x4_t v;
      if (off + bw <= 32U) {
        v = vandq_u32(vshlq_u32(vld1q_u32(w0 + g), vneg_off), vmask);
      } else {
        const uint32x4_t lo = vshlq_u32(vld1q_u32(w0 + g), vneg_off);
        const uint32x4_t hi = vshlq_u32(vld1q_u32(w0 + 32U + g), vlo_bits);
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
