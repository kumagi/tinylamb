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

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <utility>

#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb::pax_detail {

uint64_t EncodeZigZag64(uint64_t value) {
  return (value << 1) ^ (0ULL - (value >> 63));
}

uint64_t DecodeZigZag64(uint64_t value) {
  return (value >> 1) ^ (0ULL - (value & 1ULL));
}

uint8_t ReverseByte(uint8_t value) {
  value =
      static_cast<uint8_t>(((value & 0x55U) << 1U) | ((value & 0xAAU) >> 1U));
  value =
      static_cast<uint8_t>(((value & 0x33U) << 2U) | ((value & 0xCCU) >> 2U));
  return static_cast<uint8_t>((value << 4U) | (value >> 4U));
}

// Number of maximal equal-value runs in a value array. Used to price the RLE
// family (12 B/run) before building the run table, so a run-saturated column
// is rejected without materialising it.
size_t CountRuns(const std::vector<int64_t>& vals) {
  if (vals.empty()) {
    return 0;
  }
  size_t runs = 1;
  for (size_t i = 1; i < vals.size(); ++i) {
    runs += static_cast<size_t>(vals[i] != vals[i - 1]);
  }
  return runs;
}

// Equi-width histogram bin index. Safe across the full i64 range: uses u64
// for the span (avoids signed overflow UB when mn/mx straddle INT64_MIN/MAX)
// and __uint128 for the bin multiply (avoids wrapping when diff*B > 2^64).
uint64_t HistogramBin(int64_t v, int64_t mn, int64_t mx, uint64_t B) {
  const auto mn_u = static_cast<uint64_t>(mn);
  const auto mx_u = static_cast<uint64_t>(mx);
  const auto v_u = static_cast<uint64_t>(v);
  const uint64_t span = mx_u - mn_u;
  if (span == 0) {
    return 0;
  }
  // Denominator widened to 128-bit: a column spanning the full i64 domain
  // ([INT64_MIN, INT64_MAX]) yields span == UINT64_MAX, so span + 1 would
  // wrap to 0 and divide by zero.
  const platform::UInt128 num = static_cast<platform::UInt128>(v_u - mn_u) * B;
  auto idx =
      static_cast<uint64_t>(num / (static_cast<platform::UInt128>(span) + 1));
  if (idx >= B) {
    idx = B - 1;
  }
  return idx;
}

double Chimp128Double(uint64_t bits) {
  double value = NAN;
  std::memcpy(&value, &bits, sizeof(value));
  return value;
}

uint64_t Chimp128Bits(double value) {
  uint64_t bits = 0;
  std::memcpy(&bits, &value, sizeof(bits));
  return bits;
}

uint64_t Chimp128CanonicalBits(double value) {
  if (std::isnan(value)) {
    return UINT64_C(0x7ff8000000000000);
  }
  return Chimp128Bits(value);
}

bool ParseChimp128Region(const char* region, uint32_t n, uint32_t param,
                         const char* end, Chimp128Region* out) {
  if (region == nullptr || end == nullptr || end < region || out == nullptr ||
      n == 0 || n > PaxChunk::kRowGroupSize ||
      static_cast<size_t>(end - region) < 4) {
    return false;
  }
  const uint32_t blocks = (n + kChimp128BlockRows - 1) / kChimp128BlockRows;
  if (static_cast<uint8_t>(region[0]) != 1 || region[1] != 0 ||
      ReadBE16(region + 2) != blocks || param != blocks ||
      blocks > kChimp128MaxBlocks) {
    return false;
  }
  const char* cursor = region + 4;
  Chimp128Region parsed;
  parsed.n = n;
  parsed.block_count = blocks;
  for (uint32_t block_index = 0; block_index < blocks; ++block_index) {
    if (std::cmp_less(end - cursor, kChimp128BlockMetadataBytes)) {
      return false;
    }
    Chimp128Block& block = parsed.blocks[block_index];
    const uint32_t expected_rows =
        std::min(kChimp128BlockRows, n - (block_index * kChimp128BlockRows));
    const auto flags = static_cast<uint8_t>(cursor[1]);
    block.rows = static_cast<uint8_t>(cursor[0]);
    block.code_bits = ReadBE32(cursor + 2);
    block.first = ReadBE64(cursor + 6);
    block.minimum = ReadBE64(cursor + 14);
    block.maximum = ReadBE64(cursor + 22);
    block.sum = ReadBE64(cursor + 30);
    block.numeric_metadata = (flags & 1U) != 0;
    if (block.rows != expected_rows || (flags & ~1U) != 0 ||
        (block.code_bits < expected_rows - 1) ||
        block.code_bits > static_cast<uint64_t>(expected_rows - 1) * 78) {
      return false;
    }
    const size_t stream_bytes = (static_cast<size_t>(block.code_bits) + 7) / 8;
    if (stream_bytes >
        static_cast<size_t>(end - cursor) - kChimp128BlockMetadataBytes) {
      return false;
    }
    block.stream = cursor + kChimp128BlockMetadataBytes;
    cursor = block.stream + stream_bytes;
  }
  if (cursor != end) {
    return false;
  }
  parsed.encoded_size = static_cast<size_t>(cursor - region);
  *out = parsed;
  return true;
}

bool DecodeChimp128Block(const Chimp128Block& block, uint64_t* output) {
  if (output == nullptr || block.stream == nullptr || block.rows == 0 ||
      block.rows > kChimp128BlockRows ||
      block.code_bits > static_cast<uint64_t>(block.rows - 1) * 78) {
    return false;
  }
  const size_t stream_bytes = (static_cast<size_t>(block.code_bits) + 7) / 8;
  std::array<uint64_t, kChimp128BlockRows> history{};
  CachedBitReader reader(block.stream, block.code_bits);
  uint64_t previous = block.first;
  history[0] = previous;
  output[0] = previous;
  uint32_t head = 1;
  int previous_lz = 0;
  int previous_tz = 64;
  bool window_valid = false;
  for (uint32_t local = 1; local < block.rows; ++local) {
    if (reader.pos >= block.code_bits) {
      return false;
    }
    uint64_t current = previous;
    if (reader.get1() != 0) {
      if (reader.pos >= block.code_bits) {
        return false;
      }
      if (reader.get1() == 0) {
        if (!window_valid) {
          return false;
        }
        const int width = 64 - previous_lz - previous_tz;
        if (width <= 0 || width > 64 ||
            static_cast<uint64_t>(width) > block.code_bits - reader.pos) {
          return false;
        }
        const uint64_t center = reader.get(width);
        current ^= width == 64 ? center : center << previous_tz;
      } else {
        if (reader.pos >= block.code_bits) {
          return false;
        }
        bool history_reference = reader.get1() != 0;
        uint64_t reference = previous;
        if (history_reference) {
          if (7 > block.code_bits - reader.pos) {
            return false;
          }
          const auto age = static_cast<uint32_t>(reader.get(7));
          if (age >= local) {
            return false;
          }
          reference = history[(head - 1 - age) & 127U];
        }
        if (11 > block.code_bits - reader.pos) {
          return false;
        }
        const int lz = static_cast<int>(reader.get(5));
        const int tz = static_cast<int>(reader.get(6));
        if (lz > 31 || tz > 63 || lz + tz >= 64) {
          return false;
        }
        const int width = 64 - lz - tz;
        if (static_cast<uint64_t>(width) > block.code_bits - reader.pos) {
          return false;
        }
        const uint64_t center = reader.get(width);
        current = reference ^ (width == 64 ? center : center << tz);
        if (!history_reference) {
          previous_lz = lz;
          previous_tz = tz;
          window_valid = true;
        }
      }
    }
    history[head & 127U] = current;
    ++head;
    output[local] = current;
    previous = current;
  }
  if (reader.pos != block.code_bits) {
    return false;
  }
  if (block.code_bits % 8 != 0) {
    const uint32_t padding = 8 - (block.code_bits % 8);
    const auto mask = static_cast<uint8_t>((1U << padding) - 1U);
    if ((static_cast<uint8_t>(block.stream[stream_bytes - 1]) & mask) != 0) {
      return false;
    }
  }
  return true;
}

bool Chimp128MetadataMatches(const Chimp128Region& region) {
  std::array<uint64_t, kChimp128BlockRows> decoded{};
  for (uint32_t block_index = 0; block_index < region.block_count;
       ++block_index) {
    const Chimp128Block& block = region.blocks[block_index];
    if (!DecodeChimp128Block(block, decoded.data())) {
      return false;
    }
    double sum = Chimp128Double(block.first);
    bool has_numeric = false;
    bool numeric_metadata = true;
    uint64_t minimum = 0;
    uint64_t maximum = 0;
    for (uint32_t row = 0; row < block.rows; ++row) {
      const double value = Chimp128Double(decoded[row]);
      sum += row == 0 ? 0.0 : value;
      if (std::isnan(value)) {
        numeric_metadata = false;
        continue;
      }
      if (!has_numeric) {
        minimum = decoded[row];
        maximum = decoded[row];
        has_numeric = true;
      } else {
        if (value < Chimp128Double(minimum)) {
          minimum = decoded[row];
        }
        if (value > Chimp128Double(maximum)) {
          maximum = decoded[row];
        }
      }
    }
    if (Chimp128CanonicalBits(sum) != block.sum ||
        numeric_metadata != block.numeric_metadata ||
        (numeric_metadata && (!has_numeric || minimum != block.minimum ||
                              maximum != block.maximum))) {
      return false;
    }
  }
  return true;
}

// ALP (scheme 8) decimal factors 10^0..10^18. Every value here is exactly
// representable as a double (5^e < 2^53 for e <= 22), so the encode-side
// verify and the decode-side reconstruct division are deterministic IEEE754
// ops that reproduce the original bits bit-for-bit.
double AlpFactorOf(int exp) {
  static constexpr std::array<double, 19> kFactor = {
      1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8, 1e9,
      1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18};
  return kFactor[static_cast<size_t>(exp)];
}

// Inner-scheme allowlist for ALP's mantissa region.
// Leaf schemes only: excludes ALP itself (and varchar/double-only encodings),
// so Int64RegionAt's recursive inner calls can never re-enter ALP.
bool InnerSchemeOk(uint8_t s) {
  switch (static_cast<Scheme>(s)) {
    case Scheme::kPlain:
    case Scheme::kConst:
    case Scheme::kRle:
    case Scheme::kForBp:
    case Scheme::kDict:
    case Scheme::kBitWeave:
      return true;
    default:
      return false;
  }
}

}  // namespace tinylamb::pax_detail
