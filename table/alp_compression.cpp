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

#include "table/alp_compression.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <vector>

#include "table/fastlanes_bitpack.hpp"

namespace tinylamb::alp {

namespace {

constexpr uint32_t kMagic = 0x31504C41U;  // "ALP1"
constexpr uint8_t kTileModeRaw = 0;
constexpr uint8_t kTileModeAlp = 1;
constexpr uint8_t kMaxExponent = 18;
// 2^51 + 2^52: adding and subtracting this rounds IEEE-754 double to nearest
// integer (ties to even) in 2 FP instructions (ALP paper Section 3.1).
constexpr double kSweet = 6755399441055744.0;
// Maximum safe magnitude for fast_round (must fit cleanly in 51-bit mantissa).
constexpr double kMaxFastRoundAbs = 4503599627370495.0;  // 2^52 - 1

// Exact IEEE-754 powers of 10 (exact up to 10^22).
constexpr std::array<double, 24> kExp10 = {
    1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,  1e10, 1e11,
    1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22, 1e23,
};

inline uint64_t DoubleToBits(double d) noexcept {
  return std::bit_cast<uint64_t>(d);
}

inline double BitsToDouble(uint64_t b) noexcept {
  return std::bit_cast<double>(b);
}

inline int64_t FastRound(double x) noexcept {
  return static_cast<int64_t>((x + kSweet) - kSweet);
}

inline bool TryEncodeOne(double val, uint8_t e, uint8_t f,
                         int64_t* out_int) noexcept {
  const double scaled =
      (f == 0) ? (val * kExp10[e]) : ((val * kExp10[e]) / kExp10[f]);
  if (!std::isfinite(scaled) || std::fabs(scaled) > kMaxFastRoundAbs) {
    return false;
  }
  const int64_t encoded = FastRound(scaled);
  const double decoded =
      (f == 0) ? (static_cast<double>(encoded) / kExp10[e])
               : ((static_cast<double>(encoded) * kExp10[f]) / kExp10[e]);
  if (DoubleToBits(decoded) != DoubleToBits(val)) {
    return false;
  }
  *out_int = encoded;
  return true;
}

struct AlpParams {
  uint8_t e{0};
  uint8_t f{0};
  size_t est_bytes{std::numeric_limits<size_t>::max()};
};

AlpParams FindBestParams(const double* tile, size_t count) noexcept {
  // Sample up to 32 values using an odd stride to avoid even/periodic aliasing.
  std::array<double, 32> sample{};
  size_t sample_n = 0;
  const size_t step = std::max<size_t>(1, count / 32) | 1U;
  for (size_t i = 0; i < count && sample_n < 32; i += step) {
    sample[sample_n++] = tile[i];
  }

  AlpParams best;
  for (uint8_t e = 0; e <= kMaxExponent; ++e) {
    for (uint8_t f = 0; f <= e; ++f) {
      size_t exc = 0;
      bool has_ok = false;
      int64_t mn = std::numeric_limits<int64_t>::max();
      int64_t mx = std::numeric_limits<int64_t>::min();
      for (size_t i = 0; i < sample_n; ++i) {
        int64_t iv = 0;
        if (TryEncodeOne(sample[i], e, f, &iv)) {
          has_ok = true;
          mn = std::min(mn, iv);
          mx = std::max(mx, iv);
        } else {
          ++exc;
        }
      }
      if (!has_ok || exc > sample_n / 2) {
        continue;
      }
      const uint64_t span =
          static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
      const unsigned bw =
          span == 0 ? 0U : static_cast<unsigned>(64 - std::countl_zero(span));
      if (bw > 63U) {
        continue;
      }
      const size_t est_exc = (exc * count + sample_n - 1) / sample_n;
      const size_t est_bytes =
          16 + fastlanes::TileByteSize(bw) + (est_exc * 10);
      if (est_bytes < best.est_bytes) {
        best = AlpParams{.e = e, .f = f, .est_bytes = est_bytes};
      }
    }
  }
  return best;
}

template <typename T>
void AppendPod(std::vector<uint8_t>* dst, T val) {
  const size_t off = dst->size();
  dst->resize(off + sizeof(T));
  std::memcpy(dst->data() + off, &val, sizeof(T));
}

template <typename T>
bool ReadPod(std::span<const uint8_t> src, size_t* pos, T* out) noexcept {
  if (*pos + sizeof(T) > src.size()) {
    return false;
  }
  std::memcpy(out, src.data() + *pos, sizeof(T));
  *pos += sizeof(T);
  return true;
}

}  // namespace

EncodeStats EncodeDoubles(std::span<const double> values,
                          std::vector<uint8_t>* dst) {
  EncodeStats stats;
  stats.raw_bytes = values.size() * sizeof(double);
  dst->clear();
  dst->reserve((stats.raw_bytes / 2) + 64);

  AppendPod(dst, kMagic);
  AppendPod(dst, static_cast<uint64_t>(values.size()));

  std::array<int64_t, fastlanes::kTileSize> encoded{};
  std::array<uint64_t, fastlanes::kTileSize> deltas{};
  std::array<uint16_t, fastlanes::kTileSize> exc_pos{};
  std::array<uint64_t, fastlanes::kTileSize> exc_bits{};

  for (size_t offset = 0; offset < values.size();
       offset += fastlanes::kTileSize) {
    const size_t count =
        std::min<size_t>(fastlanes::kTileSize, values.size() - offset);
    const double* tile = values.data() + offset;

    const AlpParams params = FindBestParams(tile, count);
    const size_t raw_tile_bytes = 1 + (count * sizeof(double));

    bool use_alp = false;
    uint16_t exc_count = 0;
    int64_t min_val = std::numeric_limits<int64_t>::max();
    int64_t max_val = std::numeric_limits<int64_t>::min();
    unsigned bw = 64;

    if (params.est_bytes < raw_tile_bytes) {
      bool has_ok = false;
      for (size_t i = 0; i < count; ++i) {
        int64_t iv = 0;
        if (TryEncodeOne(tile[i], params.e, params.f, &iv)) {
          encoded[i] = iv;
          has_ok = true;
          min_val = std::min(min_val, iv);
          max_val = std::max(max_val, iv);
        } else {
          exc_pos[exc_count] = static_cast<uint16_t>(i);
          exc_bits[exc_count] = DoubleToBits(tile[i]);
          ++exc_count;
        }
      }
      if (has_ok) {
        const uint64_t span =
            static_cast<uint64_t>(max_val) - static_cast<uint64_t>(min_val);
        bw = span == 0 ? 0U : static_cast<unsigned>(64 - std::countl_zero(span));
        const size_t alp_bytes =
            1 + 1 + 1 + 1 + sizeof(int64_t) + sizeof(uint16_t) +
            fastlanes::TileByteSize(bw) +
            (static_cast<size_t>(exc_count) *
             (sizeof(uint16_t) + sizeof(uint64_t)));
        if (bw <= 63U && alp_bytes < raw_tile_bytes) {
          use_alp = true;
        }
      }
    }

    if (!use_alp) {
      ++stats.raw_tiles;
      AppendPod(dst, kTileModeRaw);
      const size_t off = dst->size();
      dst->resize(off + (count * sizeof(double)));
      std::memcpy(dst->data() + off, tile, count * sizeof(double));
      continue;
    }

    ++stats.alp_tiles;
    stats.total_exceptions += exc_count;

    // Replace exception positions and tail padding with min_val (delta = 0).
    for (uint16_t k = 0; k < exc_count; ++k) {
      encoded[exc_pos[k]] = min_val;
    }
    for (size_t i = count; i < fastlanes::kTileSize; ++i) {
      encoded[i] = min_val;
    }

    AppendPod(dst, kTileModeAlp);
    AppendPod(dst, params.e);
    AppendPod(dst, params.f);
    AppendPod(dst, static_cast<uint8_t>(bw));
    AppendPod(dst, min_val);
    AppendPod(dst, exc_count);

    if (bw > 0) {
      const auto base_u = static_cast<uint64_t>(min_val);
      for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
        deltas[i] = static_cast<uint64_t>(encoded[i]) - base_u;
      }
      const size_t packed_bytes = fastlanes::TileByteSize(bw);
      const size_t off = dst->size();
      dst->resize(off + packed_bytes);
      fastlanes::PackTile1024U64(deltas.data(), bw, dst->data() + off);
    }

    if (exc_count > 0) {
      const size_t pos_bytes =
          static_cast<size_t>(exc_count) * sizeof(uint16_t);
      const size_t val_bytes =
          static_cast<size_t>(exc_count) * sizeof(uint64_t);
      const size_t off = dst->size();
      dst->resize(off + pos_bytes + val_bytes);
      std::memcpy(dst->data() + off, exc_pos.data(), pos_bytes);
      std::memcpy(dst->data() + off + pos_bytes, exc_bits.data(), val_bytes);
    }
  }

  stats.compressed_bytes = dst->size();
  return stats;
}

bool DecodeDoubles(std::span<const uint8_t> src, std::vector<double>* out) {
  size_t pos = 0;
  uint32_t magic = 0;
  uint64_t total_count = 0;
  if (!ReadPod(src, &pos, &magic) || magic != kMagic ||
      !ReadPod(src, &pos, &total_count)) {
    return false;
  }

  out->resize(static_cast<size_t>(total_count));
  std::array<int64_t, fastlanes::kTileSize> decoded_ints{};

  for (size_t offset = 0; offset < total_count;
       offset += fastlanes::kTileSize) {
    const size_t count =
        std::min<size_t>(fastlanes::kTileSize, total_count - offset);
    uint8_t mode = 0;
    if (!ReadPod(src, &pos, &mode)) {
      return false;
    }

    double* dst_tile = out->data() + offset;

    if (mode == kTileModeRaw) {
      const size_t bytes = count * sizeof(double);
      if (pos + bytes > src.size()) {
        return false;
      }
      std::memcpy(dst_tile, src.data() + pos, bytes);
      pos += bytes;
      continue;
    }

    if (mode != kTileModeAlp) {
      return false;
    }

    uint8_t e = 0;
    uint8_t f = 0;
    uint8_t bw = 0;
    int64_t min_val = 0;
    uint16_t exc_count = 0;
    if (!ReadPod(src, &pos, &e) || !ReadPod(src, &pos, &f) ||
        !ReadPod(src, &pos, &bw) || !ReadPod(src, &pos, &min_val) ||
        !ReadPod(src, &pos, &exc_count)) {
      return false;
    }
    if (e > kMaxExponent || f > e || bw > 63 || exc_count > count) {
      return false;
    }

    const double fac_mul = kExp10[f];
    const double exp_div = kExp10[e];

    if (bw == 0) {
      const double constant =
          (f == 0) ? (static_cast<double>(min_val) / exp_div)
                   : ((static_cast<double>(min_val) * fac_mul) / exp_div);
      std::fill_n(dst_tile, count, constant);
    } else {
      const size_t packed_bytes = fastlanes::TileByteSize(bw);
      if (pos + packed_bytes > src.size()) {
        return false;
      }
      fastlanes::UnpackTile1024ForI64(src.data() + pos, bw,
                                      static_cast<uint64_t>(min_val), 1ULL,
                                      decoded_ints.data());
      pos += packed_bytes;
      if (f == 0) {
        for (size_t i = 0; i < count; ++i) {
          dst_tile[i] = static_cast<double>(decoded_ints[i]) / exp_div;
        }
      } else {
        for (size_t i = 0; i < count; ++i) {
          dst_tile[i] =
              (static_cast<double>(decoded_ints[i]) * fac_mul) / exp_div;
        }
      }
    }

    if (exc_count > 0) {
      const size_t pos_bytes =
          static_cast<size_t>(exc_count) * sizeof(uint16_t);
      const size_t val_bytes =
          static_cast<size_t>(exc_count) * sizeof(uint64_t);
      if (pos + pos_bytes + val_bytes > src.size()) {
        return false;
      }
      const uint8_t* exc_pos_ptr = src.data() + pos;
      const uint8_t* exc_val_ptr = src.data() + pos + pos_bytes;
      pos += pos_bytes + val_bytes;
      for (uint16_t k = 0; k < exc_count; ++k) {
        uint16_t p = 0;
        uint64_t raw_b = 0;
        std::memcpy(
            &p, exc_pos_ptr + (static_cast<size_t>(k) * sizeof(uint16_t)),
            sizeof(uint16_t));
        std::memcpy(
            &raw_b, exc_val_ptr + (static_cast<size_t>(k) * sizeof(uint64_t)),
            sizeof(uint64_t));
        if (p >= count) {
          return false;
        }
        dst_tile[p] = BitsToDouble(raw_b);
      }
    }
  }

  return pos == src.size();
}

EncodeStats EncodeDoubleBits(std::span<const int64_t> bits,
                             std::vector<uint8_t>* dst) {
  std::vector<double> vals(bits.size());
  for (size_t i = 0; i < bits.size(); ++i) {
    vals[i] = std::bit_cast<double>(bits[i]);
  }
  return EncodeDoubles(vals, dst);
}

bool DecodeDoubleBits(std::span<const uint8_t> src, size_t expected_count,
                      int64_t* dst) {
  size_t pos = 0;
  uint32_t magic = 0;
  uint64_t total_count = 0;
  if (!ReadPod(src, &pos, &magic) || magic != kMagic ||
      !ReadPod(src, &pos, &total_count) || total_count != expected_count) {
    return false;
  }

  std::array<int64_t, fastlanes::kTileSize> decoded_ints{};

  for (size_t offset = 0; offset < total_count;
       offset += fastlanes::kTileSize) {
    const size_t count =
        std::min<size_t>(fastlanes::kTileSize, total_count - offset);
    uint8_t mode = 0;
    if (!ReadPod(src, &pos, &mode)) {
      return false;
    }

    int64_t* dst_tile = dst + offset;

    if (mode == kTileModeRaw) {
      const size_t bytes = count * sizeof(int64_t);
      if (pos + bytes > src.size()) {
        return false;
      }
      std::memcpy(dst_tile, src.data() + pos, bytes);
      pos += bytes;
      continue;
    }

    if (mode != kTileModeAlp) {
      return false;
    }

    uint8_t e = 0;
    uint8_t f = 0;
    uint8_t bw = 0;
    int64_t min_val = 0;
    uint16_t exc_count = 0;
    if (!ReadPod(src, &pos, &e) || !ReadPod(src, &pos, &f) ||
        !ReadPod(src, &pos, &bw) || !ReadPod(src, &pos, &min_val) ||
        !ReadPod(src, &pos, &exc_count)) {
      return false;
    }
    if (e > kMaxExponent || f > e || bw > 63 || exc_count > count) {
      return false;
    }

    const double fac_mul = kExp10[f];
    const double exp_div = kExp10[e];

    if (bw == 0) {
      const double constant =
          (f == 0) ? (static_cast<double>(min_val) / exp_div)
                   : ((static_cast<double>(min_val) * fac_mul) / exp_div);
      const auto constant_bits = std::bit_cast<int64_t>(constant);
      std::fill_n(dst_tile, count, constant_bits);
    } else {
      const size_t packed_bytes = fastlanes::TileByteSize(bw);
      if (pos + packed_bytes > src.size()) {
        return false;
      }
      fastlanes::UnpackTile1024ForI64(src.data() + pos, bw,
                                      static_cast<uint64_t>(min_val), 1ULL,
                                      decoded_ints.data());
      pos += packed_bytes;
      if (f == 0) {
        for (size_t i = 0; i < count; ++i) {
          dst_tile[i] = std::bit_cast<int64_t>(
              static_cast<double>(decoded_ints[i]) / exp_div);
        }
      } else {
        for (size_t i = 0; i < count; ++i) {
          dst_tile[i] = std::bit_cast<int64_t>(
              (static_cast<double>(decoded_ints[i]) * fac_mul) / exp_div);
        }
      }
    }

    if (exc_count > 0) {
      const size_t pos_bytes =
          static_cast<size_t>(exc_count) * sizeof(uint16_t);
      const size_t val_bytes =
          static_cast<size_t>(exc_count) * sizeof(uint64_t);
      if (pos + pos_bytes + val_bytes > src.size()) {
        return false;
      }
      const uint8_t* exc_pos_ptr = src.data() + pos;
      const uint8_t* exc_val_ptr = src.data() + pos + pos_bytes;
      pos += pos_bytes + val_bytes;
      for (uint16_t k = 0; k < exc_count; ++k) {
        uint16_t p = 0;
        int64_t raw_b = 0;
        std::memcpy(
            &p, exc_pos_ptr + (static_cast<size_t>(k) * sizeof(uint16_t)),
            sizeof(uint16_t));
        std::memcpy(
            &raw_b, exc_val_ptr + (static_cast<size_t>(k) * sizeof(int64_t)),
            sizeof(int64_t));
        if (p >= count) {
          return false;
        }
        dst_tile[p] = raw_b;
      }
    }
  }

  return pos == src.size();
}

}  // namespace tinylamb::alp
