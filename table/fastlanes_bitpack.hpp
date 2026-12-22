/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_FASTLANES_BITPACK_HPP
#define TINYLAMB_TABLE_FASTLANES_BITPACK_HPP

#include <cstddef>
#include <cstdint>
#include <cstring>

#include "common/platform/endian.hpp"

namespace tinylamb::fastlanes {

// VLDB'25 FastLanes unified 1024-value transposed little-endian bit-packing.
// - For bit widths 1..32: 32 lanes x 32 steps of LE uint32_t (1024-bit virtual
//   SIMD width, row-major `local_idx = step * 32 + lane`).
// - For bit widths 33..64: 16 lanes x 64 steps of LE uint64_t (1024-bit virtual
//   SIMD width, row-major `local_idx = step * 16 + lane`).
// For bw == 32 and bw == 64 this is byte-identical to sequential LE u32/u64.
// Total packed size per 1024-value tile is always exactly 128 * bw bytes.
inline constexpr uint32_t kTileSize = 1024U;
inline constexpr uint8_t kHeaderFastLanesFlag = 0x80U;

// Returns false when TINYLAMB_DISABLE_FASTLANES is set to a truthy value.
[[nodiscard]] bool IsFastLanesEnabled();

// Exact byte size of one packed 1024-value FastLanes tile at bit width `bw`.
[[nodiscard]] constexpr size_t TileByteSize(unsigned bw) noexcept {
  return static_cast<size_t>(bw) * 128U;
}

// Exact byte size of `count` tightly packed `bw`-bit values (ceil(count*bw/8)),
// avoiding intermediate multiplication overflow when the result fits in size_t.
[[nodiscard]] constexpr size_t PackedByteSize(size_t count,
                                              unsigned bw) noexcept {
  return ((count / 8U) * bw) + ((((count % 8U) * bw) + 7U) / 8U);
}

// Packs 1024 unsigned deltas (low `bw` bits) into `dst` (size >= 128*bw).
// Works for all bw in [1, 64].
void PackTile1024U64(const uint64_t* src, unsigned bw, uint8_t* dst) noexcept;

// Unpacks 1024 values from `src` (size >= 128*bw) with fused Frame-of-Reference
// reconstruction `dst[i] = static_cast<int64_t>(base_u + delta * stride)`.
// Works for all bw in [1, 64]; uses AVX-512/AVX2/NEON on little-endian hosts.
void UnpackTile1024ForI64(const uint8_t* src, unsigned bw, uint64_t base_u,
                          uint64_t stride, int64_t* dst) noexcept;

// Portable scalar reference implementation of UnpackTile1024ForI64 (exposed
// for bit-exact SIMD vs scalar verification tests).
void UnpackTile1024ForI64Scalar(const uint8_t* src, unsigned bw,
                                uint64_t base_u, uint64_t stride,
                                int64_t* dst) noexcept;

// O(1) random-access unpack of a single element `local_idx` in [0, 1023] from
// a FastLanes 1024-value tile (bw in [1, 64]) without unpacking the full tile.
[[nodiscard]] uint64_t UnpackOneFromTile1024(const uint8_t* tile_src,
                                             unsigned bw,
                                             uint32_t local_idx) noexcept;

// Packs `count` unsigned values (low `bw` bits each) sequentially in LSB-first
// little-endian order into `dst` (size >= PackedByteSize(count, bw)), zeroing
// any unused trailing bits in the final byte. No-op if count == 0, bw == 0, or
// bw > 64.
void PackLeBitsU64(const uint64_t* src, size_t count, unsigned bw,
                   uint8_t* dst) noexcept;

// Unpacks `count` sequential LSB-first little-endian `bw`-bit values (bw in
// [1, 64]) from `src` (size >= PackedByteSize(count, bw)) with fused
// Frame-of-Reference reconstruction `base_u + delta * stride` (mod 2^64).
// Never reads past `src + PackedByteSize(count, bw)`.
void UnpackLeBitsForI64(const uint8_t* src, uint32_t count, unsigned bw,
                        uint64_t base_u, uint64_t stride,
                        int64_t* dst) noexcept;

// O(1) bounds-checked unpack of element `idx` from a sequential LSB-first
// little-endian bitstream `src[0..src_bytes)` at bit width `bw` in [0, 64].
// Never reads past `src + src_bytes`; returns 0 if `bw == 0`, `bw > 64`,
// `src == nullptr`, or the element extends past `src_bytes`.
[[nodiscard]] inline uint64_t UnpackOneLeBits(const uint8_t* src,
                                              size_t src_bytes, unsigned bw,
                                              uint32_t idx) noexcept {
  if (bw == 0U || bw > 64U || src == nullptr) {
    return 0ULL;
  }
  const uint64_t bit_pos = static_cast<uint64_t>(idx) * bw;
  const uint64_t byte_off = bit_pos >> 3U;
  const auto bit_off = static_cast<unsigned>(bit_pos & 7U);
  const size_t need = (bit_off + bw + 7U) >> 3U;
  if (byte_off > src_bytes ||
      src_bytes - static_cast<size_t>(byte_off) < need) {
    return 0ULL;
  }
  const uint8_t* p = src + static_cast<size_t>(byte_off);
  const uint64_t mask =
      (bw == 64U) ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1ULL);
  if (src_bytes - static_cast<size_t>(byte_off) >= sizeof(uint64_t)) {
    uint64_t raw = 0;
    std::memcpy(&raw, p, sizeof(raw));
    uint64_t v = le64toh(raw) >> bit_off;
    if (bit_off + bw > 64U) {
      v |= static_cast<uint64_t>(p[8]) << (64U - bit_off);
    }
    return v & mask;
  }
  uint64_t raw = 0;
  for (size_t b = 0; b < need; ++b) {
    raw |= static_cast<uint64_t>(p[b]) << (b * 8U);
  }
  return (raw >> bit_off) & mask;
}

}  // namespace tinylamb::fastlanes

#endif  // TINYLAMB_TABLE_FASTLANES_BITPACK_HPP
