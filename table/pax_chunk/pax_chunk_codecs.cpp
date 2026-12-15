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
#include <bit>
#include <cmath>
#include <cstring>
#include <utility>

#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb::pax_detail {

uint64_t EncodeZigZag64(uint64_t v) { return (v << 1) ^ (0ULL - (v >> 63)); }
uint64_t DecodeZigZag64(uint64_t v) { return (v >> 1) ^ (0ULL - (v & 1ULL)); }

uint8_t ReverseByte(uint8_t v) {
  v = static_cast<uint8_t>(((v & 0x55U) << 1U) | ((v & 0xAAU) >> 1U));
  v = static_cast<uint8_t>(((v & 0x33U) << 2U) | ((v & 0xCCU) >> 2U));
  return static_cast<uint8_t>((v << 4U) | (v >> 4U));
}

size_t CountRuns(const std::vector<int64_t>& vals) {
  size_t runs = vals.empty() ? 0 : 1;
  for (size_t i = 1; i < vals.size(); ++i) {
    runs += static_cast<size_t>(vals[i] != vals[i - 1]);
  }
  return runs;
}

uint64_t HistogramBin(int64_t v, int64_t mn, int64_t mx, uint64_t B) {
  const uint64_t span = static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
  if (span == 0) {
    return 0;
  }
  using U128 = platform::UInt128;
  const U128 num =
      static_cast<U128>(static_cast<uint64_t>(v) - static_cast<uint64_t>(mn)) *
      B;
  return std::min(static_cast<uint64_t>(num / (static_cast<U128>(span) + 1)),
                  B - 1);
}

double Chimp128Double(uint64_t bits) { return std::bit_cast<double>(bits); }
uint64_t Chimp128Bits(double value) { return std::bit_cast<uint64_t>(value); }

uint64_t Chimp128CanonicalBits(double value) {
  return std::isnan(value) ? UINT64_C(0x7ff8000000000000) : Chimp128Bits(value);
}

void ComputeChimp128BlockMetadata(const uint64_t* rows, uint32_t count,
                                  uint64_t* min_out, uint64_t* max_out,
                                  uint64_t* sum_bits_out, bool* has_numeric_out,
                                  bool* numeric_meta_out) {
  double sum = Chimp128Double(rows[0]);
  bool has_num = false, num_meta = true;
  uint64_t mn = 0, mx = 0;
  for (uint32_t i = 0; i < count; ++i) {
    const double val = Chimp128Double(rows[i]);
    if (i != 0) {
      sum += val;
    }
    if (std::isnan(val)) {
      num_meta = false;
    } else if (!has_num) {
      mn = mx = rows[i];
      has_num = true;
    } else {
      mn = val < Chimp128Double(mn) ? rows[i] : mn;
      mx = val > Chimp128Double(mx) ? rows[i] : mx;
    }
  }
  *min_out = mn;
  *max_out = mx;
  *sum_bits_out = Chimp128CanonicalBits(sum);
  *has_numeric_out = has_num;
  *numeric_meta_out = num_meta;
}

bool ParseChimp128Region(const char* region, uint32_t n, uint32_t param,
                         const char* end, Chimp128Region* out) {
  const uint32_t blocks = (n + kChimp128BlockRows - 1) / kChimp128BlockRows;
  if (region == nullptr || end == nullptr || end < region || out == nullptr ||
      n == 0 || n > PaxChunk::kRowGroupSize ||
      static_cast<size_t>(end - region) < 4 ||
      static_cast<uint8_t>(region[0]) != 1 || region[1] != 0 ||
      ReadBE16(region + 2) != blocks || param != blocks ||
      blocks > kChimp128MaxBlocks) {
    return false;
  }
  const char* cur = region + 4;
  Chimp128Region parsed;
  parsed.n = n;
  parsed.block_count = blocks;
  for (uint32_t bi = 0; bi < blocks; ++bi) {
    if (std::cmp_less(end - cur, kChimp128BlockMetadataBytes)) {
      return false;
    }
    Chimp128Block& b = parsed.blocks[bi];
    const uint32_t exp_rows =
        std::min(kChimp128BlockRows, n - (bi * kChimp128BlockRows));
    const auto flags = static_cast<uint8_t>(cur[1]);
    b.rows = static_cast<uint8_t>(cur[0]);
    b.code_bits = ReadBE32(cur + 2);
    b.first = ReadBE64(cur + 6);
    b.minimum = ReadBE64(cur + 14);
    b.maximum = ReadBE64(cur + 22);
    b.sum = ReadBE64(cur + 30);
    b.numeric_metadata = (flags & 1U) != 0;
    const size_t sbytes = (static_cast<size_t>(b.code_bits) + 7) / 8;
    if (b.rows != exp_rows || (flags & ~1U) != 0 ||
        b.code_bits < exp_rows - 1 ||
        b.code_bits > static_cast<uint64_t>(exp_rows - 1) * 78 ||
        sbytes > static_cast<size_t>(end - cur) - kChimp128BlockMetadataBytes) {
      return false;
    }
    b.stream = cur + kChimp128BlockMetadataBytes;
    cur = b.stream + sbytes;
  }
  if (cur != end) {
    return false;
  }
  parsed.encoded_size = static_cast<size_t>(cur - region);
  *out = parsed;
  return true;
}

namespace {

struct CachedBitReader {
  const uint8_t* p = nullptr;
  uint64_t limit = 0, bytes = 0, pos = 0, cstart = 0, cend = 0, cache = 0;

  CachedBitReader(const char* base, uint64_t bits)
      : p(reinterpret_cast<const uint8_t*>(base)),
        limit(bits),
        bytes((bits + 7) / 8) {}

  bool Refill() {
    const uint64_t byte = pos >> 3;
    if (byte >= bytes) {
      return false;
    }
    const size_t load = std::min<uint64_t>(bytes - byte, 8);
    uint64_t word = 0;
    std::memcpy(&word, p + byte, load);
    cache = be64toh(word);
    cstart = pos & ~7ULL;
    cend = cstart + std::min<uint64_t>(load * 8, limit - cstart);
    return true;
  }

  bool Read(int w, uint64_t* out) {
    if (w <= 0 || static_cast<uint64_t>(w) > limit - pos) {
      return false;
    }
    if (pos + static_cast<uint64_t>(w) > cend) {
      if (!Refill()) {
        return false;
      }
      if (w > 64 - static_cast<int>(pos - cstart)) {
        *out = ReadBitsSlow(p, static_cast<size_t>(bytes), pos, w);
        return true;
      }
    }
    const uint64_t v = cache >> (64 - static_cast<int>(pos - cstart) - w);
    pos += static_cast<uint64_t>(w);
    *out = w >= 64 ? v : v & ((uint64_t{1} << w) - 1);
    return true;
  }
};

}  // namespace

bool DecodeChimp128Block(const Chimp128Block& block, uint64_t* output) {
  if (output == nullptr || block.stream == nullptr || block.rows == 0 ||
      block.rows > kChimp128BlockRows ||
      block.code_bits > static_cast<uint64_t>(block.rows - 1) * 78) {
    return false;
  }
  std::array<uint64_t, kChimp128BlockRows> hist{};
  CachedBitReader br(block.stream, block.code_bits);
  uint64_t prev = (hist[0] = output[0] = block.first);
  int prev_lz = 0, prev_tz = 64;
  bool win_valid = false;
  for (uint32_t loc = 1; loc < block.rows; ++loc) {
    uint64_t cur = prev, b0 = 0, b1 = 0, b2 = 0, center = 0;
    if (!br.Read(1, &b0)) {
      return false;
    }
    if (b0 != 0) {
      if (!br.Read(1, &b1)) {
        return false;
      }
      if (b1 == 0) {
        const int w = 64 - prev_lz - prev_tz;
        if (!win_valid || w <= 0 || w > 64 || !br.Read(w, &center)) {
          return false;
        }
        cur ^= w == 64 ? center : center << prev_tz;
      } else {
        if (!br.Read(1, &b2)) {
          return false;
        }
        uint64_t ref = prev, age = 0, lz = 0, tz = 0;
        if (b2 != 0) {
          if (!br.Read(7, &age) || age >= loc) {
            return false;
          }
          ref = hist[(loc - 1 - static_cast<uint32_t>(age)) & 127U];
        }
        if (!br.Read(5, &lz) || !br.Read(6, &tz) || lz > 31 || tz > 63 ||
            lz + tz >= 64) {
          return false;
        }
        const int w = 64 - static_cast<int>(lz + tz);
        if (!br.Read(w, &center)) {
          return false;
        }
        cur = ref ^ (w == 64 ? center : center << tz);
        if (b2 == 0) {
          prev_lz = static_cast<int>(lz);
          prev_tz = static_cast<int>(tz);
          win_valid = true;
        }
      }
    }
    hist[loc & 127U] = output[loc] = prev = cur;
  }
  const size_t sbytes = (static_cast<size_t>(block.code_bits) + 7) / 8;
  const uint8_t tail_mask =
      block.code_bits % 8 == 0
          ? 0U
          : static_cast<uint8_t>((1U << (8 - (block.code_bits % 8))) - 1U);
  return br.pos == block.code_bits &&
         (tail_mask == 0 ||
          (static_cast<uint8_t>(block.stream[sbytes - 1]) & tail_mask) == 0);
}

bool Chimp128MetadataMatches(const Chimp128Region& region) {
  std::array<uint64_t, kChimp128BlockRows> decoded{};
  for (uint32_t bi = 0; bi < region.block_count; ++bi) {
    const Chimp128Block& b = region.blocks[bi];
    uint64_t mn = 0, mx = 0, sum_bits = 0;
    bool has_num = false, num_meta = false;
    if (!DecodeChimp128Block(b, decoded.data())) {
      return false;
    }
    ComputeChimp128BlockMetadata(decoded.data(), b.rows, &mn, &mx, &sum_bits,
                                 &has_num, &num_meta);
    if (sum_bits != b.sum || num_meta != b.numeric_metadata ||
        (num_meta && (!has_num || mn != b.minimum || mx != b.maximum))) {
      return false;
    }
  }
  return true;
}

double AlpFactorOf(int exp) {
  static constexpr std::array<double, 19> kFactor = {
      1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8, 1e9,
      1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18};
  return kFactor[static_cast<size_t>(exp)];
}

bool InnerSchemeOk(uint8_t s) {
  using S = Scheme;
  const auto v = static_cast<S>(s);
  return v == S::kPlain || v == S::kConst || v == S::kRle || v == S::kForBp ||
         v == S::kDict || v == S::kBitWeave;
}

}  // namespace tinylamb::pax_detail
