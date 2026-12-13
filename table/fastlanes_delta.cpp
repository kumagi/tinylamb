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

#include "table/fastlanes_delta.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string_view>

namespace tinylamb {
namespace {

constexpr uint32_t kFastLanesDeltaMagic = 0x444C4654U;  // "TFLD"
constexpr uint8_t kFastLanesDeltaVersion = 1;

std::atomic<uint64_t> g_fls_delta_encoded_blocks{0};
std::atomic<uint64_t> g_fls_delta_decoded_blocks{0};

uint8_t BitWidthU64(uint64_t max_val) noexcept {
  if (max_val == 0) {
    return 0;
  }
  return static_cast<uint8_t>(64 - std::countl_zero(max_val));
}

template <typename T>
void AppendPod(std::vector<uint8_t>* out, const T& v) {
  const auto* p = reinterpret_cast<const uint8_t*>(&v);
  out->insert(out->end(), p, p + sizeof(T));
}

template <typename T>
bool ReadPod(std::span<const uint8_t> buf, size_t* pos, T* out) noexcept {
  if (*pos + sizeof(T) > buf.size()) {
    return false;
  }
  std::memcpy(out, buf.data() + *pos, sizeof(T));
  *pos += sizeof(T);
  return true;
}

// Packs 64 steps x 16 lanes of `bw`-bit unsigned integers into `bw * 16`
// uint64_t words in word-major lane-interleaved order:
//   words[w * 16 + lane] holds the w-th 64-bit word of lane `lane`.
void Pack16Lanes64Steps(const uint64_t* deltas_step_major, uint8_t bw,
                        std::vector<uint8_t>* out) {
  if (bw == 0) {
    return;
  }
  const size_t num_words = static_cast<size_t>(bw) * kFastLanesDeltaLanes;
  const size_t base_offset = out->size();
  out->resize(base_offset + num_words * sizeof(uint64_t), 0);
  auto* words = reinterpret_cast<uint64_t*>(out->data() + base_offset);

  if (bw == 64) {
    std::memcpy(words, deltas_step_major,
                kFastLanesDeltaTileSize * sizeof(uint64_t));
    return;
  }

  for (size_t s = 0; s < kFastLanesDeltaLaneLen; ++s) {
    const size_t bit_pos = s * bw;
    const size_t w = bit_pos >> 6;
    const unsigned sh = static_cast<unsigned>(bit_pos & 63U);
    const uint64_t* src = deltas_step_major + s * kFastLanesDeltaLanes;
    uint64_t* dst_lo = words + w * kFastLanesDeltaLanes;
    if (sh + bw <= 64U) {
      for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
        dst_lo[l] |= (src[l] << sh);
      }
    } else {
      uint64_t* dst_hi = words + (w + 1) * kFastLanesDeltaLanes;
      const unsigned rsh = 64U - sh;
      for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
        dst_lo[l] |= (src[l] << sh);
        dst_hi[l] |= (src[l] >> rsh);
      }
    }
  }
}

// Decodes a full 1024-value tile in 16 parallel SIMD-friendly lanes.
void DecodeFullTile16Lanes(const uint64_t bases[kFastLanesDeltaLanes],
                           uint64_t min_delta, uint8_t bw,
                           const uint8_t* payload, int64_t* out_tile) noexcept {
  uint64_t acc[kFastLanesDeltaLanes];
  for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
    acc[l] = bases[l];
    out_tile[l * kFastLanesDeltaLaneLen] = static_cast<int64_t>(acc[l]);
  }

  if (bw == 0) {
    for (size_t s = 1; s < kFastLanesDeltaLaneLen; ++s) {
      for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
        acc[l] += min_delta;
        out_tile[l * kFastLanesDeltaLaneLen + s] =
            static_cast<int64_t>(acc[l]);
      }
    }
    return;
  }

  if (bw == 64) {
    for (size_t s = 1; s < kFastLanesDeltaLaneLen; ++s) {
      uint64_t row_words[kFastLanesDeltaLanes];
      std::memcpy(row_words,
                  payload + s * kFastLanesDeltaLanes * sizeof(uint64_t),
                  sizeof(row_words));
      for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
        acc[l] += min_delta + row_words[l];
        out_tile[l * kFastLanesDeltaLaneLen + s] =
            static_cast<int64_t>(acc[l]);
      }
    }
    return;
  }

  // Copy packed words into an aligned L1-resident buffer (<= 8 KiB) so every
  // 16-lane vector load is strictly aligned and alias-free.
  alignas(64) uint64_t words[64 * kFastLanesDeltaLanes];
  const size_t total_words = static_cast<size_t>(bw) * kFastLanesDeltaLanes;
  std::memcpy(words, payload, total_words * sizeof(uint64_t));

  const uint64_t mask = (uint64_t{1} << bw) - 1U;
  for (size_t s = 1; s < kFastLanesDeltaLaneLen; ++s) {
    const size_t bit_pos = s * bw;
    const size_t w = bit_pos >> 6;
    const unsigned sh = static_cast<unsigned>(bit_pos & 63U);
    const uint64_t* src_lo = words + w * kFastLanesDeltaLanes;
    if (sh + bw <= 64U) {
      for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
        const uint64_t d = (src_lo[l] >> sh) & mask;
        acc[l] += min_delta + d;
        out_tile[l * kFastLanesDeltaLaneLen + s] =
            static_cast<int64_t>(acc[l]);
      }
    } else {
      const uint64_t* src_hi = words + (w + 1) * kFastLanesDeltaLanes;
      const unsigned lsh = 64U - sh;
      for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
        const uint64_t d = ((src_lo[l] >> sh) | (src_hi[l] << lsh)) & mask;
        acc[l] += min_delta + d;
        out_tile[l * kFastLanesDeltaLaneLen + s] =
            static_cast<int64_t>(acc[l]);
      }
    }
  }
}

// Decodes a single row `local_row` (0..1023) from a full 1024-value tile by
// scanning only its single 64-element lane (at most 63 additions).
int64_t DecodeSingleFromFullTile(const uint64_t bases[kFastLanesDeltaLanes],
                                 uint64_t min_delta, uint8_t bw,
                                 const uint8_t* payload,
                                 size_t local_row) noexcept {
  const size_t lane = local_row / kFastLanesDeltaLaneLen;
  const size_t step = local_row % kFastLanesDeltaLaneLen;
  uint64_t acc = bases[lane];
  if (step == 0) {
    return static_cast<int64_t>(acc);
  }
  if (bw == 0) {
    return static_cast<int64_t>(acc + min_delta * static_cast<uint64_t>(step));
  }
  if (bw == 64) {
    for (size_t s = 1; s <= step; ++s) {
      uint64_t d = 0;
      std::memcpy(&d,
                  payload + (s * kFastLanesDeltaLanes + lane) * sizeof(uint64_t),
                  sizeof(uint64_t));
      acc += min_delta + d;
    }
    return static_cast<int64_t>(acc);
  }
  const uint64_t mask = (uint64_t{1} << bw) - 1U;
  for (size_t s = 1; s <= step; ++s) {
    const size_t bit_pos = s * bw;
    const size_t w = bit_pos >> 6;
    const unsigned sh = static_cast<unsigned>(bit_pos & 63U);
    uint64_t lo = 0;
    std::memcpy(&lo,
                payload + (w * kFastLanesDeltaLanes + lane) * sizeof(uint64_t),
                sizeof(uint64_t));
    uint64_t d = 0;
    if (sh + bw <= 64U) {
      d = (lo >> sh) & mask;
    } else {
      uint64_t hi = 0;
      std::memcpy(
          &hi,
          payload + ((w + 1) * kFastLanesDeltaLanes + lane) * sizeof(uint64_t),
          sizeof(uint64_t));
      d = ((lo >> sh) | (hi << (64U - sh))) & mask;
    }
    acc += min_delta + d;
  }
  return static_cast<int64_t>(acc);
}

// Tail tile (< 1024 values): simple single-lane bit-packed delta.
void PackScalarDeltas(const uint64_t* deltas, size_t n, uint8_t bw,
                      std::vector<uint8_t>* out) {
  if (bw == 0 || n == 0) {
    return;
  }
  const size_t num_words = (n * bw + 63U) / 64U;
  const size_t base_offset = out->size();
  out->resize(base_offset + num_words * sizeof(uint64_t), 0);
  auto* words = reinterpret_cast<uint64_t*>(out->data() + base_offset);
  if (bw == 64) {
    std::memcpy(words, deltas, n * sizeof(uint64_t));
    return;
  }
  for (size_t i = 0; i < n; ++i) {
    const size_t bit_pos = i * bw;
    const size_t w = bit_pos >> 6;
    const unsigned sh = static_cast<unsigned>(bit_pos & 63U);
    words[w] |= (deltas[i] << sh);
    if (sh + bw > 64U) {
      words[w + 1] |= (deltas[i] >> (64U - sh));
    }
  }
}

void DecodeTailTile(uint64_t base0, uint64_t min_delta, uint8_t bw,
                    size_t tile_len, const uint8_t* payload,
                    int64_t* out_tile) noexcept {
  uint64_t acc = base0;
  out_tile[0] = static_cast<int64_t>(acc);
  if (tile_len <= 1) {
    return;
  }
  if (bw == 0) {
    for (size_t i = 1; i < tile_len; ++i) {
      acc += min_delta;
      out_tile[i] = static_cast<int64_t>(acc);
    }
    return;
  }
  const size_t n = tile_len - 1;
  if (bw == 64) {
    for (size_t i = 0; i < n; ++i) {
      uint64_t d = 0;
      std::memcpy(&d, payload + i * sizeof(uint64_t), sizeof(uint64_t));
      acc += min_delta + d;
      out_tile[i + 1] = static_cast<int64_t>(acc);
    }
    return;
  }
  const size_t num_words = (n * bw + 63U) / 64U;
  std::array<uint64_t, 1024> words{};
  std::memcpy(words.data(), payload, num_words * sizeof(uint64_t));
  const uint64_t mask = (uint64_t{1} << bw) - 1U;
  for (size_t i = 0; i < n; ++i) {
    const size_t bit_pos = i * bw;
    const size_t w = bit_pos >> 6;
    const unsigned sh = static_cast<unsigned>(bit_pos & 63U);
    uint64_t d = (words[w] >> sh) & mask;
    if (sh + bw > 64U) {
      d |= (words[w + 1] << (64U - sh)) & mask;
    }
    acc += min_delta + d;
    out_tile[i + 1] = static_cast<int64_t>(acc);
  }
}

}  // namespace

bool FastLanesDeltaEnabled() noexcept {
  const char* env = std::getenv("TINYLAMB_DISABLE_FASTLANES_DELTA");
  return env == nullptr || std::string_view(env) != "1";
}

uint64_t FastLanesDeltaEncodedBlocks() noexcept {
  return g_fls_delta_encoded_blocks.load(std::memory_order_relaxed);
}

uint64_t FastLanesDeltaDecodedBlocks() noexcept {
  return g_fls_delta_decoded_blocks.load(std::memory_order_relaxed);
}

void ResetFastLanesDeltaStats() noexcept {
  g_fls_delta_encoded_blocks.store(0, std::memory_order_relaxed);
  g_fls_delta_decoded_blocks.store(0, std::memory_order_relaxed);
}

bool TryEncodeFastLanesDeltaInt64(const int64_t* values, const uint8_t* nulls,
                                  size_t count, std::vector<uint8_t>* out,
                                  bool force) {
  if (values == nullptr || out == nullptr || count == 0) {
    return false;
  }
  if (!force && !FastLanesDeltaEnabled()) {
    return false;
  }

  // Check if any NULLs exist and build a clean non-null-interpolated view so
  // NULL slots never inflate adjacent deltas.
  bool has_nulls = false;
  if (nulls != nullptr) {
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] != 0) {
        has_nulls = true;
        break;
      }
    }
  }

  std::vector<int64_t> filled;
  const int64_t* src = values;
  if (has_nulls) {
    filled.resize(count);
    int64_t last_valid = 0;
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] == 0) {
        last_valid = values[i];
        break;
      }
    }
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] == 0) {
        last_valid = values[i];
      }
      filled[i] = last_valid;
    }
    src = filled.data();
  }

  const uint32_t num_tiles = static_cast<uint32_t>(
      (count + kFastLanesDeltaTileSize - 1) / kFastLanesDeltaTileSize);
  const uint32_t null_bitmap_bytes =
      has_nulls ? static_cast<uint32_t>((count + 7) / 8) : 0;

  // Wire format:
  //   [0..3]   uint32_t magic ("TFLD")
  //   [4]      uint8_t  version (1)
  //   [5]      uint8_t  flags (bit 0: has_nulls)
  //   [6..7]   uint16_t reserved (0)
  //   [8..11]  uint32_t row_count
  //   [12..15] uint32_t num_tiles
  //   [16..]   uint32_t tile_offsets[num_tiles] (relative to tile_data_start)
  //   [...]    optional null_bitmap[null_bitmap_bytes]
  //   [...]    tile_data (each tile: full 1024-row 16-lane or tail scalar)
  std::vector<uint8_t> buf;
  buf.reserve(std::min<size_t>(count * 4 + 256, count * sizeof(int64_t)));

  AppendPod(&buf, kFastLanesDeltaMagic);
  AppendPod(&buf, kFastLanesDeltaVersion);
  const uint8_t flags = has_nulls ? 1U : 0U;
  AppendPod(&buf, flags);
  const uint16_t reserved = 0;
  AppendPod(&buf, reserved);
  AppendPod(&buf, static_cast<uint32_t>(count));
  AppendPod(&buf, num_tiles);

  const size_t offsets_pos = buf.size();
  buf.resize(offsets_pos + static_cast<size_t>(num_tiles) * sizeof(uint32_t),
             0);

  if (has_nulls) {
    const size_t nb_pos = buf.size();
    buf.resize(nb_pos + null_bitmap_bytes, 0);
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] != 0) {
        buf[nb_pos + (i >> 3)] |= static_cast<uint8_t>(1U << (i & 7U));
      }
    }
  }

  const size_t tile_data_start = buf.size();
  std::vector<uint32_t> tile_offsets(num_tiles, 0);

  std::array<uint64_t, kFastLanesDeltaTileSize> step_deltas{};
  for (uint32_t t = 0; t < num_tiles; ++t) {
    tile_offsets[t] = static_cast<uint32_t>(buf.size() - tile_data_start);
    const size_t start = static_cast<size_t>(t) * kFastLanesDeltaTileSize;
    const size_t tile_len =
        std::min<size_t>(kFastLanesDeltaTileSize, count - start);
    const int64_t* tile_src = src + start;

    if (tile_len == kFastLanesDeltaTileSize) {
      // Full 1024-element 16-lane transposed tile.
      uint64_t bases[kFastLanesDeltaLanes];
      int64_t min_signed = std::numeric_limits<int64_t>::max();
      int64_t max_signed = std::numeric_limits<int64_t>::min();
      bool overflow = false;

      for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
        bases[l] = static_cast<uint64_t>(tile_src[l * kFastLanesDeltaLaneLen]);
        for (size_t s = 1; s < kFastLanesDeltaLaneLen; ++s) {
          const int64_t prev = tile_src[l * kFastLanesDeltaLaneLen + s - 1];
          const int64_t cur = tile_src[l * kFastLanesDeltaLaneLen + s];
          int64_t diff = 0;
          if (__builtin_sub_overflow(cur, prev, &diff)) {
            overflow = true;
            break;
          }
          if (diff < min_signed) min_signed = diff;
          if (diff > max_signed) max_signed = diff;
        }
        if (overflow) break;
      }

      uint64_t min_delta_u = 0;
      uint8_t bw = 64;
      if (!overflow) {
        min_delta_u = static_cast<uint64_t>(min_signed);
        const uint64_t range =
            static_cast<uint64_t>(max_signed) - min_delta_u;
        bw = BitWidthU64(range);
      }

      // Tile header: uint8_t is_full (1), uint8_t bw, uint64_t min_delta_u,
      // uint64_t bases[16].
      const uint8_t is_full = 1;
      AppendPod(&buf, is_full);
      AppendPod(&buf, bw);
      AppendPod(&buf, min_delta_u);
      for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
        AppendPod(&buf, bases[l]);
      }

      if (bw > 0) {
        for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
          step_deltas[l] = 0;  // step 0 unused
        }
        for (size_t s = 1; s < kFastLanesDeltaLaneLen; ++s) {
          for (size_t l = 0; l < kFastLanesDeltaLanes; ++l) {
            const uint64_t prev =
                static_cast<uint64_t>(tile_src[l * kFastLanesDeltaLaneLen + s - 1]);
            const uint64_t cur =
                static_cast<uint64_t>(tile_src[l * kFastLanesDeltaLaneLen + s]);
            const uint64_t raw_diff = cur - prev;
            step_deltas[s * kFastLanesDeltaLanes + l] = raw_diff - min_delta_u;
          }
        }
        Pack16Lanes64Steps(step_deltas.data(), bw, &buf);
      }
    } else {
      // Tail tile (< 1024 values): scalar delta encoding.
      const uint64_t base0 = static_cast<uint64_t>(tile_src[0]);
      int64_t min_signed = std::numeric_limits<int64_t>::max();
      int64_t max_signed = std::numeric_limits<int64_t>::min();
      bool overflow = false;
      for (size_t i = 1; i < tile_len; ++i) {
        int64_t diff = 0;
        if (__builtin_sub_overflow(tile_src[i], tile_src[i - 1], &diff)) {
          overflow = true;
          break;
        }
        if (diff < min_signed) min_signed = diff;
        if (diff > max_signed) max_signed = diff;
      }
      uint64_t min_delta_u = 0;
      uint8_t bw = 0;
      if (tile_len > 1) {
        if (overflow) {
          bw = 64;
        } else {
          min_delta_u = static_cast<uint64_t>(min_signed);
          const uint64_t range =
              static_cast<uint64_t>(max_signed) - min_delta_u;
          bw = BitWidthU64(range);
        }
      }
      const uint8_t is_full = 0;
      AppendPod(&buf, is_full);
      AppendPod(&buf, bw);
      AppendPod(&buf, min_delta_u);
      AppendPod(&buf, base0);
      if (bw > 0 && tile_len > 1) {
        for (size_t i = 1; i < tile_len; ++i) {
          const uint64_t raw_diff = static_cast<uint64_t>(tile_src[i]) -
                                    static_cast<uint64_t>(tile_src[i - 1]);
          step_deltas[i - 1] = raw_diff - min_delta_u;
        }
        PackScalarDeltas(step_deltas.data(), tile_len - 1, bw, &buf);
      }
    }
  }

  std::memcpy(buf.data() + offsets_pos, tile_offsets.data(),
              tile_offsets.size() * sizeof(uint32_t));

  // If not forced, require actual space savings over raw int64 storage.
  if (!force && buf.size() >= count * sizeof(int64_t)) {
    return false;
  }

  *out = std::move(buf);
  g_fls_delta_encoded_blocks.fetch_add(1, std::memory_order_relaxed);
  return true;
}

bool DecodeFastLanesDeltaInt64Direct(std::span<const uint8_t> encoded,
                                     size_t expected_count,
                                     int64_t* out_values,
                                     std::vector<uint8_t>* out_nulls) {
  if (out_values == nullptr && expected_count > 0) {
    return false;
  }
  size_t pos = 0;
  uint32_t magic = 0;
  uint8_t version = 0;
  uint8_t flags = 0;
  uint16_t reserved = 0;
  uint32_t row_count = 0;
  uint32_t num_tiles = 0;
  if (!ReadPod(encoded, &pos, &magic) || !ReadPod(encoded, &pos, &version) ||
      !ReadPod(encoded, &pos, &flags) || !ReadPod(encoded, &pos, &reserved) ||
      !ReadPod(encoded, &pos, &row_count) ||
      !ReadPod(encoded, &pos, &num_tiles)) {
    return false;
  }
  if (magic != kFastLanesDeltaMagic || version != kFastLanesDeltaVersion ||
      row_count != expected_count) {
    return false;
  }
  const uint32_t expected_tiles = static_cast<uint32_t>(
      (expected_count + kFastLanesDeltaTileSize - 1) / kFastLanesDeltaTileSize);
  if (num_tiles != expected_tiles) {
    return false;
  }

  const size_t offsets_bytes = static_cast<size_t>(num_tiles) * sizeof(uint32_t);
  if (pos + offsets_bytes > encoded.size()) {
    return false;
  }
  const size_t offsets_pos = pos;
  pos += offsets_bytes;

  const bool has_nulls = (flags & 1U) != 0;
  if (has_nulls) {
    const size_t nb_bytes = (expected_count + 7) / 8;
    if (pos + nb_bytes > encoded.size()) {
      return false;
    }
    if (out_nulls != nullptr) {
      out_nulls->resize(expected_count);
      const uint8_t* nb = encoded.data() + pos;
      for (size_t i = 0; i < expected_count; ++i) {
        (*out_nulls)[i] = (nb[i >> 3] & (1U << (i & 7U))) != 0 ? 1 : 0;
      }
    }
    pos += nb_bytes;
  } else if (out_nulls != nullptr) {
    out_nulls->assign(expected_count, 0);
  }

  const size_t tile_data_start = pos;
  for (uint32_t t = 0; t < num_tiles; ++t) {
    uint32_t rel_off = 0;
    std::memcpy(&rel_off, encoded.data() + offsets_pos + t * sizeof(uint32_t),
                sizeof(uint32_t));
    size_t tpos = tile_data_start + rel_off;
    uint8_t is_full = 0;
    uint8_t bw = 0;
    uint64_t min_delta_u = 0;
    if (!ReadPod(encoded, &tpos, &is_full) || !ReadPod(encoded, &tpos, &bw) ||
        !ReadPod(encoded, &tpos, &min_delta_u) || bw > 64) {
      return false;
    }
    const size_t start = static_cast<size_t>(t) * kFastLanesDeltaTileSize;
    const size_t tile_len =
        std::min<size_t>(kFastLanesDeltaTileSize, expected_count - start);

    if (is_full != 0) {
      if (tile_len != kFastLanesDeltaTileSize) {
        return false;
      }
      uint64_t bases[kFastLanesDeltaLanes];
      const size_t bases_bytes = sizeof(bases);
      const size_t payload_bytes =
          static_cast<size_t>(bw) * kFastLanesDeltaLanes * sizeof(uint64_t);
      if (tpos + bases_bytes + payload_bytes > encoded.size()) {
        return false;
      }
      std::memcpy(bases, encoded.data() + tpos, bases_bytes);
      tpos += bases_bytes;
      DecodeFullTile16Lanes(bases, min_delta_u, bw, encoded.data() + tpos,
                            out_values + start);
    } else {
      uint64_t base0 = 0;
      if (!ReadPod(encoded, &tpos, &base0)) {
        return false;
      }
      const size_t n = tile_len > 0 ? tile_len - 1 : 0;
      const size_t payload_bytes =
          bw == 0 ? 0 : ((n * bw + 63U) / 64U) * sizeof(uint64_t);
      if (tpos + payload_bytes > encoded.size()) {
        return false;
      }
      DecodeTailTile(base0, min_delta_u, bw, tile_len, encoded.data() + tpos,
                     out_values + start);
    }
  }

  g_fls_delta_decoded_blocks.fetch_add(1, std::memory_order_relaxed);
  return true;
}

bool DecodeFastLanesDeltaInt64(std::span<const uint8_t> encoded,
                               size_t expected_count,
                               std::vector<int64_t>* out_values,
                               std::vector<uint8_t>* out_nulls,
                               std::span<const uint32_t> gather_rows) {
  if (out_values == nullptr) {
    return false;
  }
  if (gather_rows.empty()) {
    out_values->resize(expected_count);
    return DecodeFastLanesDeltaInt64Direct(encoded, expected_count,
                                           out_values->data(), out_nulls);
  }

  // O(1)-lane-bounded random-access gather!
  size_t pos = 0;
  uint32_t magic = 0;
  uint8_t version = 0;
  uint8_t flags = 0;
  uint16_t reserved = 0;
  uint32_t row_count = 0;
  uint32_t num_tiles = 0;
  if (!ReadPod(encoded, &pos, &magic) || !ReadPod(encoded, &pos, &version) ||
      !ReadPod(encoded, &pos, &flags) || !ReadPod(encoded, &pos, &reserved) ||
      !ReadPod(encoded, &pos, &row_count) ||
      !ReadPod(encoded, &pos, &num_tiles)) {
    return false;
  }
  if (magic != kFastLanesDeltaMagic || version != kFastLanesDeltaVersion ||
      row_count != expected_count) {
    return false;
  }
  const size_t offsets_pos = pos;
  const size_t offsets_bytes = static_cast<size_t>(num_tiles) * sizeof(uint32_t);
  if (pos + offsets_bytes > encoded.size()) {
    return false;
  }
  pos += offsets_bytes;

  const bool has_nulls = (flags & 1U) != 0;
  const uint8_t* nb = nullptr;
  if (has_nulls) {
    const size_t nb_bytes = (expected_count + 7) / 8;
    if (pos + nb_bytes > encoded.size()) {
      return false;
    }
    nb = encoded.data() + pos;
    pos += nb_bytes;
  }
  const size_t tile_data_start = pos;

  out_values->resize(gather_rows.size());
  if (out_nulls != nullptr) {
    out_nulls->resize(gather_rows.size());
  }

  // Cache decoded tail tile if any gather hits it.
  uint32_t cached_tail_tile = std::numeric_limits<uint32_t>::max();
  std::vector<int64_t> cached_tail_vals;

  for (size_t gi = 0; gi < gather_rows.size(); ++gi) {
    const uint32_t r = gather_rows[gi];
    if (r >= expected_count) {
      return false;
    }
    if (out_nulls != nullptr) {
      (*out_nulls)[gi] =
          (nb != nullptr && (nb[r >> 3] & (1U << (r & 7U))) != 0) ? 1 : 0;
    }
    const uint32_t t = r / static_cast<uint32_t>(kFastLanesDeltaTileSize);
    const size_t local_row = r % kFastLanesDeltaTileSize;
    uint32_t rel_off = 0;
    std::memcpy(&rel_off, encoded.data() + offsets_pos + t * sizeof(uint32_t),
                sizeof(uint32_t));
    size_t tpos = tile_data_start + rel_off;
    uint8_t is_full = 0;
    uint8_t bw = 0;
    uint64_t min_delta_u = 0;
    if (!ReadPod(encoded, &tpos, &is_full) || !ReadPod(encoded, &tpos, &bw) ||
        !ReadPod(encoded, &tpos, &min_delta_u) || bw > 64) {
      return false;
    }
    if (is_full != 0) {
      uint64_t bases[kFastLanesDeltaLanes];
      const size_t payload_bytes =
          static_cast<size_t>(bw) * kFastLanesDeltaLanes * sizeof(uint64_t);
      if (tpos + sizeof(bases) + payload_bytes > encoded.size()) {
        return false;
      }
      std::memcpy(bases, encoded.data() + tpos, sizeof(bases));
      tpos += sizeof(bases);
      (*out_values)[gi] = DecodeSingleFromFullTile(
          bases, min_delta_u, bw, encoded.data() + tpos, local_row);
    } else {
      if (cached_tail_tile != t) {
        uint64_t base0 = 0;
        if (!ReadPod(encoded, &tpos, &base0)) {
          return false;
        }
        const size_t start = static_cast<size_t>(t) * kFastLanesDeltaTileSize;
        const size_t tile_len =
            std::min<size_t>(kFastLanesDeltaTileSize, expected_count - start);
        const size_t n = tile_len > 0 ? tile_len - 1 : 0;
        const size_t payload_bytes =
            bw == 0 ? 0 : ((n * bw + 63U) / 64U) * sizeof(uint64_t);
        if (tpos + payload_bytes > encoded.size()) {
          return false;
        }
        cached_tail_vals.resize(tile_len);
        DecodeTailTile(base0, min_delta_u, bw, tile_len, encoded.data() + tpos,
                       cached_tail_vals.data());
        cached_tail_tile = t;
      }
      (*out_values)[gi] = cached_tail_vals[local_row];
    }
  }

  g_fls_delta_decoded_blocks.fetch_add(1, std::memory_order_relaxed);
  return true;
}

}  // namespace tinylamb
