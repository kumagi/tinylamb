/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_FASTLANES_BITPACK_HPP
#define TINYLAMB_TABLE_FASTLANES_BITPACK_HPP

#include <cstddef>
#include <cstdint>
#include <span>

namespace tinylamb::fastlanes {

// VLDB'25 FastLanes unified 1024-value transposed bit-packing layout.
// - For bit widths 1..32: 32 lanes x 32 steps (1024-bit virtual SIMD width,
//   8 x 128-bit NEON uint32x4_t vectors per word).
// - For bit widths 33..63: 16 lanes x 64 steps (1024-bit virtual SIMD width,
//   8 x 128-bit NEON uint64x2_t vectors per word).
// Total packed size per 1024-value tile is always exactly 128 * bw bytes.
inline constexpr uint32_t kTileSize = 1024U;
inline constexpr uint8_t kHeaderFastLanesFlag = 0x80U;

// Returns false when TINYLAMB_DISABLE_FASTLANES is set to a truthy value.
[[nodiscard]] bool IsFastLanesEnabled();

// Exact byte size of one packed 1024-value FastLanes tile at bit width `bw`.
[[nodiscard]] constexpr size_t TileByteSize(unsigned bw) noexcept {
  return static_cast<size_t>(bw) * 128U;
}

// Packs 1024 unsigned deltas (0 <= delta < 2^bw) into `dst` (size >= 128*bw).
// Works for all bw in [1, 63].
void PackTile1024U64(const uint64_t* src, unsigned bw, uint8_t* dst) noexcept;

// Unpacks 1024 values from `src` (size >= 128*bw) with fused Frame-of-Reference
// reconstruction `dst[i] = static_cast<int64_t>(base_u + delta * stride)`.
// Uses arm64 NEON SIMD specialization when compiled on aarch64.
void UnpackTile1024ForI64(const uint8_t* src, unsigned bw, uint64_t base_u,
                          uint64_t stride, int64_t* dst) noexcept;

// Portable scalar reference implementation of UnpackTile1024ForI64 (exposed
// for bit-exact SIMD vs scalar verification tests).
void UnpackTile1024ForI64Scalar(const uint8_t* src, unsigned bw,
                                uint64_t base_u, uint64_t stride,
                                int64_t* dst) noexcept;

// O(1) random-access unpack of a single element `local_idx` in [0, 1023] from
// a FastLanes 1024-value tile without unpacking the full tile.
[[nodiscard]] uint64_t UnpackOneFromTile1024(const uint8_t* tile_src,
                                             unsigned bw,
                                             uint32_t local_idx) noexcept;

// Fused SIMD range filter on a unit-stride 1024-value FastLanes tile (bw in
// 1..32): appends `base_row + i` to `out_rows` for every i in [0, 1023] where
// `ulo <= delta[i] <= uhi`. Returns the number of matching rows appended.
size_t FilterRangeTile1024U32(const uint8_t* tile_src, unsigned bw,
                              uint32_t ulo, uint32_t uhi, uint32_t base_row,
                              uint32_t* out_rows) noexcept;

}  // namespace tinylamb::fastlanes

#endif  // TINYLAMB_TABLE_FASTLANES_BITPACK_HPP
