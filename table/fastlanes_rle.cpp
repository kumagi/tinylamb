/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "table/fastlanes_rle.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdlib>
#include <cstring>
#include <limits>

namespace tinylamb {
namespace {

constexpr uint8_t kMagic[4] = {'F', 'L', 'R', '1'};

std::atomic<uint64_t> g_fastlanes_rle_encoded_blocks{0};
std::atomic<uint64_t> g_fastlanes_rle_decoded_blocks{0};

inline void AppendU8(std::vector<uint8_t>* out, uint8_t v) {
  out->push_back(v);
}

inline void AppendU16(std::vector<uint8_t>* out, uint16_t v) {
  const size_t pos = out->size();
  out->resize(pos + 2);
  std::memcpy(out->data() + pos, &v, 2);
}

inline void AppendU32(std::vector<uint8_t>* out, uint32_t v) {
  const size_t pos = out->size();
  out->resize(pos + 4);
  std::memcpy(out->data() + pos, &v, 4);
}

inline void AppendI64(std::vector<uint8_t>* out, int64_t v) {
  const size_t pos = out->size();
  out->resize(pos + 8);
  std::memcpy(out->data() + pos, &v, 8);
}

inline uint16_t ReadU16(const uint8_t* p) noexcept {
  uint16_t v = 0;
  std::memcpy(&v, p, 2);
  return v;
}

inline uint32_t ReadU32(const uint8_t* p) noexcept {
  uint32_t v = 0;
  std::memcpy(&v, p, 4);
  return v;
}

inline int64_t ReadI64(const uint8_t* p) noexcept {
  int64_t v = 0;
  std::memcpy(&v, p, 8);
  return v;
}

inline uint64_t ReadU64Unaligned(const uint8_t* p) noexcept {
  uint64_t v = 0;
  std::memcpy(&v, p, 8);
  return v;
}

inline uint8_t BitWidthU64(uint64_t max_delta) noexcept {
  if (max_delta == 0) {
    return 0;
  }
  return static_cast<uint8_t>(64 - std::countl_zero(max_delta));
}

// Packs `count` unsigned 64-bit deltas of width `bw` bits (0..64) tightly
// into `out`, padded with 8 zero trailing bytes (or exact byte count + caller
// bounds check; we use exact byte count and handle tail safely).
void BitPackU64(const uint64_t* src, size_t count, uint8_t bw,
                std::vector<uint8_t>* out) {
  if (bw == 0 || count == 0) {
    return;
  }
  const size_t total_bytes = (count * bw + 7) / 8;
  const size_t start = out->size();
  out->resize(start + total_bytes, 0);
  uint8_t* dst = out->data() + start;

  if (bw == 64) {
    std::memcpy(dst, src, count * 8);
    return;
  }

  size_t bit_pos = 0;
  for (size_t i = 0; i < count; ++i) {
    uint64_t v = src[i];
    size_t byte_idx = bit_pos >> 3;
    unsigned bit_off = static_cast<unsigned>(bit_pos & 7U);
    unsigned rem = bw;
    while (rem > 0) {
      const unsigned take = std::min(rem, 8U - bit_off);
      const uint8_t mask = static_cast<uint8_t>((1U << take) - 1U);
      dst[byte_idx] |= static_cast<uint8_t>((v & mask) << bit_off);
      v >>= take;
      rem -= take;
      ++byte_idx;
      bit_off = 0;
    }
    bit_pos += bw;
  }
}

// Packs `count` 16-bit run indices of width `bw` bits (0..10).
void BitPackU16(const uint16_t* src, size_t count, uint8_t bw,
                std::vector<uint8_t>* out) {
  if (bw == 0 || count == 0) {
    return;
  }
  const size_t total_bytes = (count * bw + 7) / 8;
  const size_t start = out->size();
  out->resize(start + total_bytes, 0);
  uint8_t* dst = out->data() + start;

  if (bw == 8) {
    for (size_t i = 0; i < count; ++i) {
      dst[i] = static_cast<uint8_t>(src[i]);
    }
    return;
  }
  if (bw == 4) {
    size_t i = 0;
    for (; i + 1 < count; i += 2) {
      dst[i >> 1] = static_cast<uint8_t>((src[i] & 0xFU) |
                                         ((src[i + 1] & 0xFU) << 4));
    }
    if (i < count) {
      dst[i >> 1] = static_cast<uint8_t>(src[i] & 0xFU);
    }
    return;
  }
  if (bw == 2) {
    size_t i = 0;
    for (; i + 3 < count; i += 4) {
      dst[i >> 2] = static_cast<uint8_t>(
          (src[i] & 3U) | ((src[i + 1] & 3U) << 2) |
          ((src[i + 2] & 3U) << 4) | ((src[i + 3] & 3U) << 6));
    }
    for (; i < count; ++i) {
      dst[i >> 2] |= static_cast<uint8_t>((src[i] & 3U) << ((i & 3U) * 2U));
    }
    return;
  }
  if (bw == 1) {
    for (size_t i = 0; i < count; ++i) {
      dst[i >> 3] |= static_cast<uint8_t>((src[i] & 1U) << (i & 7U));
    }
    return;
  }

  size_t bit_pos = 0;
  for (size_t i = 0; i < count; ++i) {
    uint32_t v = src[i];
    size_t byte_idx = bit_pos >> 3;
    unsigned bit_off = static_cast<unsigned>(bit_pos & 7U);
    unsigned rem = bw;
    while (rem > 0) {
      const unsigned take = std::min(rem, 8U - bit_off);
      const uint8_t mask = static_cast<uint8_t>((1U << take) - 1U);
      dst[byte_idx] |= static_cast<uint8_t>((v & mask) << bit_off);
      v >>= take;
      rem -= take;
      ++byte_idx;
      bit_off = 0;
    }
    bit_pos += bw;
  }
}

// Reads a single `bw`-bit unsigned value at element index `idx` in O(1).
inline uint64_t ReadPackedBitsU64(const uint8_t* src, size_t byte_len,
                                  size_t idx, uint8_t bw) noexcept {
  if (bw == 0) {
    return 0;
  }
  if (bw == 64) {
    return ReadU64Unaligned(src + idx * 8);
  }
  const size_t bit_pos = idx * bw;
  const size_t byte_idx = bit_pos >> 3;
  const unsigned bit_off = static_cast<unsigned>(bit_pos & 7U);
  const uint64_t mask = (uint64_t{1} << bw) - 1U;
  if (byte_idx + 8 <= byte_len) {
    const uint64_t word = ReadU64Unaligned(src + byte_idx);
    if (bit_off + bw <= 64) {
      return (word >> bit_off) & mask;
    }
    const uint64_t lo = word >> bit_off;
    const uint64_t hi = static_cast<uint64_t>(src[byte_idx + 8])
                        << (64 - bit_off);
    return (lo | hi) & mask;
  }
  uint64_t acc = 0;
  unsigned shift = 0;
  unsigned rem = bw;
  size_t bi = byte_idx;
  unsigned bo = bit_off;
  while (rem > 0 && bi < byte_len) {
    const unsigned take = std::min(rem, 8U - bo);
    const uint64_t part = (static_cast<uint64_t>(src[bi]) >> bo) &
                          ((uint64_t{1} << take) - 1U);
    acc |= (part << shift);
    shift += take;
    rem -= take;
    ++bi;
    bo = 0;
  }
  return acc;
}

// Fast branchless unpacker for `rle_vals` (FOR bit-packed int64_t).
void UnpackForValues(const uint8_t* src, size_t byte_len, size_t count,
                     uint8_t bw, int64_t base, int64_t* dst) noexcept {
  const uint64_t ubase = static_cast<uint64_t>(base);
  if (bw == 0) {
    for (size_t i = 0; i < count; ++i) {
      dst[i] = base;
    }
    return;
  }
  if (bw == 64) {
    for (size_t i = 0; i < count; ++i) {
      dst[i] = static_cast<int64_t>(ubase + ReadU64Unaligned(src + i * 8));
    }
    return;
  }
  if (bw == 8) {
    for (size_t i = 0; i < count; ++i) {
      dst[i] = static_cast<int64_t>(ubase + src[i]);
    }
    return;
  }
  if (bw == 16) {
    for (size_t i = 0; i < count; ++i) {
      dst[i] = static_cast<int64_t>(ubase + ReadU16(src + i * 2));
    }
    return;
  }
  if (bw == 32) {
    for (size_t i = 0; i < count; ++i) {
      dst[i] = static_cast<int64_t>(ubase + ReadU32(src + i * 4));
    }
    return;
  }
  for (size_t i = 0; i < count; ++i) {
    dst[i] = static_cast<int64_t>(ubase +
                                  ReadPackedBitsU64(src, byte_len, i, bw));
  }
}

// Unrolled branchless unpacker for `rle_idxs` (`bw` in 0..10) + fused gather
// `out[i] = vals[idx]` directly into output buffer!
void UnpackIdxsAndGather(const uint8_t* src, size_t byte_len, size_t count,
                         uint8_t idx_bw, const int64_t* vals, uint16_t num_runs,
                         int64_t* out) noexcept {
  switch (idx_bw) {
    case 0: {
      const int64_t v = vals[0];
      for (size_t i = 0; i < count; ++i) {
        out[i] = v;
      }
      return;
    }
    case 1: {
      const int64_t v0 = vals[0];
      const int64_t v1 = (num_runs > 1) ? vals[1] : vals[0];
      size_t i = 0;
      const size_t full = count & ~size_t{7};
      for (; i < full; i += 8) {
        const uint8_t b = src[i >> 3];
        out[i + 0] = (b & 0x01U) ? v1 : v0;
        out[i + 1] = (b & 0x02U) ? v1 : v0;
        out[i + 2] = (b & 0x04U) ? v1 : v0;
        out[i + 3] = (b & 0x08U) ? v1 : v0;
        out[i + 4] = (b & 0x10U) ? v1 : v0;
        out[i + 5] = (b & 0x20U) ? v1 : v0;
        out[i + 6] = (b & 0x40U) ? v1 : v0;
        out[i + 7] = (b & 0x80U) ? v1 : v0;
      }
      for (; i < count; ++i) {
        const uint8_t bit = (src[i >> 3] >> (i & 7U)) & 1U;
        out[i] = bit ? v1 : v0;
      }
      return;
    }
    case 2: {
      size_t i = 0;
      const size_t full = count & ~size_t{3};
      for (; i < full; i += 4) {
        const uint8_t b = src[i >> 2];
        out[i + 0] = vals[b & 3U];
        out[i + 1] = vals[(b >> 2) & 3U];
        out[i + 2] = vals[(b >> 4) & 3U];
        out[i + 3] = vals[(b >> 6) & 3U];
      }
      for (; i < count; ++i) {
        const uint8_t idx = (src[i >> 2] >> ((i & 3U) * 2U)) & 3U;
        out[i] = vals[idx];
      }
      return;
    }
    case 3: {
      // 8 values = 24 bits = 3 bytes!
      size_t i = 0;
      const size_t full = count & ~size_t{7};
      const uint8_t* p = src;
      for (; i < full; i += 8, p += 3) {
        const uint32_t w = static_cast<uint32_t>(p[0]) |
                           (static_cast<uint32_t>(p[1]) << 8) |
                           (static_cast<uint32_t>(p[2]) << 16);
        out[i + 0] = vals[w & 7U];
        out[i + 1] = vals[(w >> 3) & 7U];
        out[i + 2] = vals[(w >> 6) & 7U];
        out[i + 3] = vals[(w >> 9) & 7U];
        out[i + 4] = vals[(w >> 12) & 7U];
        out[i + 5] = vals[(w >> 15) & 7U];
        out[i + 6] = vals[(w >> 18) & 7U];
        out[i + 7] = vals[(w >> 21) & 7U];
      }
      for (; i < count; ++i) {
        out[i] = vals[ReadPackedBitsU64(src, byte_len, i, 3)];
      }
      return;
    }
    case 4: {
      size_t i = 0;
      const size_t full = count & ~size_t{7};
      const uint8_t* p = src;
      for (; i < full; i += 8, p += 4) {
        const uint8_t b0 = p[0];
        const uint8_t b1 = p[1];
        const uint8_t b2 = p[2];
        const uint8_t b3 = p[3];
        out[i + 0] = vals[b0 & 0xFU];
        out[i + 1] = vals[b0 >> 4];
        out[i + 2] = vals[b1 & 0xFU];
        out[i + 3] = vals[b1 >> 4];
        out[i + 4] = vals[b2 & 0xFU];
        out[i + 5] = vals[b2 >> 4];
        out[i + 6] = vals[b3 & 0xFU];
        out[i + 7] = vals[b3 >> 4];
      }
      for (; i < count; ++i) {
        const uint8_t b = src[i >> 1];
        out[i] = vals[(i & 1U) ? (b >> 4) : (b & 0xFU)];
      }
      return;
    }
    case 5: {
      // 8 values = 40 bits = 5 bytes!
      size_t i = 0;
      const size_t full = count & ~size_t{7};
      const uint8_t* p = src;
      for (; i < full; i += 8, p += 5) {
        const uint64_t w = static_cast<uint64_t>(p[0]) |
                           (static_cast<uint64_t>(p[1]) << 8) |
                           (static_cast<uint64_t>(p[2]) << 16) |
                           (static_cast<uint64_t>(p[3]) << 24) |
                           (static_cast<uint64_t>(p[4]) << 32);
        out[i + 0] = vals[w & 31U];
        out[i + 1] = vals[(w >> 5) & 31U];
        out[i + 2] = vals[(w >> 10) & 31U];
        out[i + 3] = vals[(w >> 15) & 31U];
        out[i + 4] = vals[(w >> 20) & 31U];
        out[i + 5] = vals[(w >> 25) & 31U];
        out[i + 6] = vals[(w >> 30) & 31U];
        out[i + 7] = vals[(w >> 35) & 31U];
      }
      for (; i < count; ++i) {
        out[i] = vals[ReadPackedBitsU64(src, byte_len, i, 5)];
      }
      return;
    }
    case 6: {
      // 4 values = 24 bits = 3 bytes!
      size_t i = 0;
      const size_t full = count & ~size_t{3};
      const uint8_t* p = src;
      for (; i < full; i += 4, p += 3) {
        const uint32_t w = static_cast<uint32_t>(p[0]) |
                           (static_cast<uint32_t>(p[1]) << 8) |
                           (static_cast<uint32_t>(p[2]) << 16);
        out[i + 0] = vals[w & 63U];
        out[i + 1] = vals[(w >> 6) & 63U];
        out[i + 2] = vals[(w >> 12) & 63U];
        out[i + 3] = vals[(w >> 18) & 63U];
      }
      for (; i < count; ++i) {
        out[i] = vals[ReadPackedBitsU64(src, byte_len, i, 6)];
      }
      return;
    }
    case 7: {
      // 8 values = 56 bits = 7 bytes!
      size_t i = 0;
      const size_t full = count & ~size_t{7};
      const uint8_t* p = src;
      for (; i < full; i += 8, p += 7) {
        const uint64_t w = static_cast<uint64_t>(p[0]) |
                           (static_cast<uint64_t>(p[1]) << 8) |
                           (static_cast<uint64_t>(p[2]) << 16) |
                           (static_cast<uint64_t>(p[3]) << 24) |
                           (static_cast<uint64_t>(p[4]) << 32) |
                           (static_cast<uint64_t>(p[5]) << 40) |
                           (static_cast<uint64_t>(p[6]) << 48);
        out[i + 0] = vals[w & 127U];
        out[i + 1] = vals[(w >> 7) & 127U];
        out[i + 2] = vals[(w >> 14) & 127U];
        out[i + 3] = vals[(w >> 21) & 127U];
        out[i + 4] = vals[(w >> 28) & 127U];
        out[i + 5] = vals[(w >> 35) & 127U];
        out[i + 6] = vals[(w >> 42) & 127U];
        out[i + 7] = vals[(w >> 49) & 127U];
      }
      for (; i < count; ++i) {
        out[i] = vals[ReadPackedBitsU64(src, byte_len, i, 7)];
      }
      return;
    }
    case 8: {
      size_t i = 0;
      const size_t full = count & ~size_t{3};
      for (; i < full; i += 4) {
        out[i + 0] = vals[src[i + 0]];
        out[i + 1] = vals[src[i + 1]];
        out[i + 2] = vals[src[i + 2]];
        out[i + 3] = vals[src[i + 3]];
      }
      for (; i < count; ++i) {
        out[i] = vals[src[i]];
      }
      return;
    }
    case 9: {
      // 8 values = 72 bits = 9 bytes (load 64-bit word + 1 byte).
      size_t i = 0;
      const size_t full = count & ~size_t{7};
      const uint8_t* p = src;
      for (; i < full; i += 8, p += 9) {
        const uint64_t lo = ReadU64Unaligned(p);
        const uint64_t hi = p[8];
        out[i + 0] = vals[lo & 511U];
        out[i + 1] = vals[(lo >> 9) & 511U];
        out[i + 2] = vals[(lo >> 18) & 511U];
        out[i + 3] = vals[(lo >> 27) & 511U];
        out[i + 4] = vals[(lo >> 36) & 511U];
        out[i + 5] = vals[(lo >> 45) & 511U];
        out[i + 6] = vals[(lo >> 54) & 511U];
        out[i + 7] = vals[((lo >> 63) | (hi << 1)) & 511U];
      }
      for (; i < count; ++i) {
        out[i] = vals[ReadPackedBitsU64(src, byte_len, i, 9) & 1023U];
      }
      return;
    }
    case 10: {
      // 4 values = 40 bits = 5 bytes.
      size_t i = 0;
      const size_t full = count & ~size_t{3};
      const uint8_t* p = src;
      for (; i < full; i += 4, p += 5) {
        const uint64_t w = static_cast<uint64_t>(p[0]) |
                           (static_cast<uint64_t>(p[1]) << 8) |
                           (static_cast<uint64_t>(p[2]) << 16) |
                           (static_cast<uint64_t>(p[3]) << 24) |
                           (static_cast<uint64_t>(p[4]) << 32);
        out[i + 0] = vals[w & 1023U];
        out[i + 1] = vals[(w >> 10) & 1023U];
        out[i + 2] = vals[(w >> 20) & 1023U];
        out[i + 3] = vals[(w >> 30) & 1023U];
      }
      for (; i < count; ++i) {
        out[i] = vals[ReadPackedBitsU64(src, byte_len, i, 10) & 1023U];
      }
      return;
    }
    default: {
      for (size_t i = 0; i < count; ++i) {
        const size_t idx =
            static_cast<size_t>(ReadPackedBitsU64(src, byte_len, i, idx_bw));
        out[i] = vals[idx < num_runs ? idx : 0];
      }
      return;
    }
  }
}

struct ParsedHeader {
  uint32_t row_count{0};
  bool has_nulls{false};
  const uint8_t* null_bitmap{nullptr};
  uint32_t num_tiles{0};
  const uint8_t* tile_offsets_ptr{nullptr};
  size_t tile_data_base{0};
};

bool ParseHeader(std::span<const uint8_t> encoded, size_t expected_count,
                 ParsedHeader* h) noexcept {
  if (encoded.size() < 13) {
    return false;
  }
  if (std::memcmp(encoded.data(), kMagic, 4) != 0) {
    return false;
  }
  const uint32_t row_count = ReadU32(encoded.data() + 4);
  if (row_count != expected_count || row_count == 0) {
    return false;
  }
  const uint8_t has_nulls = encoded[8];
  if (has_nulls > 1) {
    return false;
  }
  size_t pos = 9;
  const uint8_t* null_bitmap = nullptr;
  if (has_nulls != 0) {
    const size_t bitmap_bytes = (row_count + 7U) / 8U;
    if (pos + bitmap_bytes > encoded.size()) {
      return false;
    }
    null_bitmap = encoded.data() + pos;
    pos += bitmap_bytes;
  }
  if (pos + 4 > encoded.size()) {
    return false;
  }
  const uint32_t num_tiles = ReadU32(encoded.data() + pos);
  pos += 4;
  const uint32_t expected_tiles =
      static_cast<uint32_t>((row_count + kFastLanesRleTileSize - 1) /
                            kFastLanesRleTileSize);
  if (num_tiles != expected_tiles) {
    return false;
  }
  const size_t offsets_bytes = static_cast<size_t>(num_tiles) * 4U;
  if (pos + offsets_bytes > encoded.size()) {
    return false;
  }
  h->row_count = row_count;
  h->has_nulls = (has_nulls != 0);
  h->null_bitmap = null_bitmap;
  h->num_tiles = num_tiles;
  h->tile_offsets_ptr = encoded.data() + pos;
  h->tile_data_base = pos + offsets_bytes;
  return true;
}

}  // namespace

bool FastLanesRleEnabled() noexcept {
  const char* env = std::getenv("TINYLAMB_DISABLE_FASTLANES_RLE");
  if (env == nullptr || env[0] == '\0') {
    return true;
  }
  return !(env[0] == '1' || env[0] == 't' || env[0] == 'T');
}

uint64_t FastLanesRleEncodedBlocks() noexcept {
  return g_fastlanes_rle_encoded_blocks.load(std::memory_order_relaxed);
}

uint64_t FastLanesRleDecodedBlocks() noexcept {
  return g_fastlanes_rle_decoded_blocks.load(std::memory_order_relaxed);
}

void ResetFastLanesRleStats() noexcept {
  g_fastlanes_rle_encoded_blocks.store(0, std::memory_order_relaxed);
  g_fastlanes_rle_decoded_blocks.store(0, std::memory_order_relaxed);
}

bool TryEncodeFastLanesRleInt64(const int64_t* values, const uint8_t* nulls,
                                size_t count, std::vector<uint8_t>* out,
                                bool force) {
  if (values == nullptr || out == nullptr || count == 0 ||
      count > std::numeric_limits<uint32_t>::max()) {
    return false;
  }

  // Quick run-count check on the first tile to avoid wasted work on
  // high-cardinality / unsorted columns unless `force` is true.
  if (!force) {
    const size_t probe_len = std::min(count, kFastLanesRleTileSize);
    size_t probe_runs = 1;
    for (size_t i = 1; i < probe_len; ++i) {
      if (values[i] != values[i - 1]) {
        ++probe_runs;
      }
    }
    // Require average run length >= 2 (at most 50% runs) to justify RLE.
    if (probe_runs * 2 > probe_len) {
      return false;
    }
  }

  bool any_null = false;
  if (nulls != nullptr) {
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] != 0) {
        any_null = true;
        break;
      }
    }
  }

  const uint32_t num_tiles = static_cast<uint32_t>(
      (count + kFastLanesRleTileSize - 1) / kFastLanesRleTileSize);

  out->clear();
  out->insert(out->end(), kMagic, kMagic + 4);
  AppendU32(out, static_cast<uint32_t>(count));
  AppendU8(out, any_null ? 1 : 0);
  if (any_null) {
    const size_t bitmap_bytes = (count + 7U) / 8U;
    const size_t bstart = out->size();
    out->resize(bstart + bitmap_bytes, 0);
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] != 0) {
        (*out)[bstart + (i >> 3)] |= static_cast<uint8_t>(1U << (i & 7U));
      }
    }
  }
  AppendU32(out, num_tiles);
  const size_t offsets_pos = out->size();
  out->resize(offsets_pos + static_cast<size_t>(num_tiles) * 4U, 0);
  const size_t tile_data_base = out->size();

  std::array<int64_t, kFastLanesRleTileSize> run_vals{};
  std::array<uint64_t, kFastLanesRleTileSize> run_deltas{};
  std::array<uint16_t, kFastLanesRleTileSize> run_idxs{};

  for (uint32_t t = 0; t < num_tiles; ++t) {
    const size_t row_begin = static_cast<size_t>(t) * kFastLanesRleTileSize;
    const size_t tile_len = std::min(kFastLanesRleTileSize, count - row_begin);
    const int64_t* tv = values + row_begin;

    // Build two-vector RLE representation for this tile.
    uint16_t num_runs = 1;
    run_vals[0] = tv[0];
    run_idxs[0] = 0;
    int64_t min_v = tv[0];
    int64_t max_v = tv[0];
    for (size_t i = 1; i < tile_len; ++i) {
      if (tv[i] != run_vals[num_runs - 1]) {
        run_vals[num_runs] = tv[i];
        min_v = std::min(min_v, tv[i]);
        max_v = std::max(max_v, tv[i]);
        ++num_runs;
      }
      run_idxs[i] = static_cast<uint16_t>(num_runs - 1);
    }

    const uint64_t span =
        static_cast<uint64_t>(max_v) - static_cast<uint64_t>(min_v);
    const uint8_t val_bw = BitWidthU64(span);
    const uint8_t idx_bw =
        (num_runs <= 1) ? 0 : BitWidthU64(static_cast<uint64_t>(num_runs - 1));

    const uint32_t rel_off =
        static_cast<uint32_t>(out->size() - tile_data_base);
    std::memcpy(out->data() + offsets_pos + static_cast<size_t>(t) * 4U,
                &rel_off, 4);

    AppendU16(out, num_runs);
    AppendU8(out, idx_bw);
    AppendU8(out, val_bw);
    AppendI64(out, min_v);

    if (val_bw > 0) {
      const uint64_t ubase = static_cast<uint64_t>(min_v);
      for (uint16_t r = 0; r < num_runs; ++r) {
        run_deltas[r] = static_cast<uint64_t>(run_vals[r]) - ubase;
      }
      BitPackU64(run_deltas.data(), num_runs, val_bw, out);
    }
    if (idx_bw > 0) {
      BitPackU16(run_idxs.data(), tile_len, idx_bw, out);
    }
  }

  g_fastlanes_rle_encoded_blocks.fetch_add(1, std::memory_order_relaxed);
  return true;
}

bool DecodeFastLanesRleInt64Direct(std::span<const uint8_t> encoded,
                                   size_t expected_count, int64_t* out_values,
                                   std::vector<uint8_t>* out_nulls) {
  if (out_values == nullptr) {
    return false;
  }
  ParsedHeader h;
  if (!ParseHeader(encoded, expected_count, &h)) {
    return false;
  }

  if (out_nulls != nullptr) {
    out_nulls->assign(expected_count, 0);
    if (h.has_nulls) {
      for (size_t i = 0; i < expected_count; ++i) {
        (*out_nulls)[i] =
            (h.null_bitmap[i >> 3] >> (i & 7U)) & 1U;
      }
    }
  }

  std::array<int64_t, kFastLanesRleTileSize> vals_buf{};
  for (uint32_t t = 0; t < h.num_tiles; ++t) {
    const size_t row_begin = static_cast<size_t>(t) * kFastLanesRleTileSize;
    const size_t tile_len =
        std::min(kFastLanesRleTileSize, expected_count - row_begin);
    const uint32_t rel_off = ReadU32(h.tile_offsets_ptr + static_cast<size_t>(t) * 4U);
    const size_t tile_pos = h.tile_data_base + rel_off;
    if (tile_pos + 12 > encoded.size()) {
      return false;
    }
    const uint16_t num_runs = ReadU16(encoded.data() + tile_pos);
    const uint8_t idx_bw = encoded[tile_pos + 2];
    const uint8_t val_bw = encoded[tile_pos + 3];
    const int64_t val_base = ReadI64(encoded.data() + tile_pos + 4);
    if (num_runs == 0 || num_runs > tile_len || idx_bw > 10 || val_bw > 64) {
      return false;
    }
    const size_t vals_bytes = (static_cast<size_t>(num_runs) * val_bw + 7U) / 8U;
    const size_t idxs_bytes = (tile_len * idx_bw + 7U) / 8U;
    const size_t vals_pos = tile_pos + 12;
    const size_t idxs_pos = vals_pos + vals_bytes;
    if (idxs_pos + idxs_bytes > encoded.size()) {
      return false;
    }

    UnpackForValues(encoded.data() + vals_pos, vals_bytes, num_runs, val_bw,
                    val_base, vals_buf.data());
    UnpackIdxsAndGather(encoded.data() + idxs_pos, idxs_bytes, tile_len, idx_bw,
                        vals_buf.data(), num_runs, out_values + row_begin);
  }

  g_fastlanes_rle_decoded_blocks.fetch_add(1, std::memory_order_relaxed);
  return true;
}

bool DecodeFastLanesRleInt64(std::span<const uint8_t> encoded,
                             size_t expected_count,
                             std::vector<int64_t>* out_values,
                             std::vector<uint8_t>* out_nulls,
                             std::span<const uint32_t> gather_rows) {
  if (out_values == nullptr) {
    return false;
  }
  if (gather_rows.empty()) {
    out_values->resize(expected_count);
    return DecodeFastLanesRleInt64Direct(encoded, expected_count,
                                         out_values->data(), out_nulls);
  }

  ParsedHeader h;
  if (!ParseHeader(encoded, expected_count, &h)) {
    return false;
  }
  out_values->resize(gather_rows.size());
  if (out_nulls != nullptr) {
    out_nulls->assign(gather_rows.size(), 0);
  }

  // O(1) random access per requested row: seek directly to tile via offset
  // table, read the single `idx_bw`-bit run index, then read the single
  // `val_bw`-bit FOR delta at that run index!
  for (size_t gi = 0; gi < gather_rows.size(); ++gi) {
    const uint32_t row = gather_rows[gi];
    if (row >= expected_count) {
      return false;
    }
    if (out_nulls != nullptr && h.has_nulls) {
      (*out_nulls)[gi] = (h.null_bitmap[row >> 3] >> (row & 7U)) & 1U;
    }
    const uint32_t tile_idx = row / static_cast<uint32_t>(kFastLanesRleTileSize);
    const size_t in_tile = row % kFastLanesRleTileSize;
    const size_t tile_len =
        std::min(kFastLanesRleTileSize,
                 expected_count -
                     static_cast<size_t>(tile_idx) * kFastLanesRleTileSize);

    const uint32_t rel_off =
        ReadU32(h.tile_offsets_ptr + static_cast<size_t>(tile_idx) * 4U);
    const size_t tile_pos = h.tile_data_base + rel_off;
    if (tile_pos + 12 > encoded.size()) {
      return false;
    }
    const uint16_t num_runs = ReadU16(encoded.data() + tile_pos);
    const uint8_t idx_bw = encoded[tile_pos + 2];
    const uint8_t val_bw = encoded[tile_pos + 3];
    const int64_t val_base = ReadI64(encoded.data() + tile_pos + 4);
    if (num_runs == 0 || num_runs > tile_len || idx_bw > 10 || val_bw > 64) {
      return false;
    }
    const size_t vals_bytes =
        (static_cast<size_t>(num_runs) * val_bw + 7U) / 8U;
    const size_t idxs_bytes = (tile_len * idx_bw + 7U) / 8U;
    const size_t vals_pos = tile_pos + 12;
    const size_t idxs_pos = vals_pos + vals_bytes;
    if (idxs_pos + idxs_bytes > encoded.size()) {
      return false;
    }

    const size_t run_id = static_cast<size_t>(ReadPackedBitsU64(
        encoded.data() + idxs_pos, idxs_bytes, in_tile, idx_bw));
    if (run_id >= num_runs) {
      return false;
    }
    const uint64_t delta = ReadPackedBitsU64(encoded.data() + vals_pos,
                                             vals_bytes, run_id, val_bw);
    (*out_values)[gi] =
        static_cast<int64_t>(static_cast<uint64_t>(val_base) + delta);
  }

  g_fastlanes_rle_decoded_blocks.fetch_add(1, std::memory_order_relaxed);
  return true;
}

}  // namespace tinylamb
