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
#include <cmath>
#include <ranges>
#include <utility>

#include "common/platform/process.hpp"
#include "table/pax_chunk/codec_block_benchmark.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {

// Only cw in {1, 2, 4} may be byte-expanded, and the reason is a CORRECTNESS
// one, not a speed one: the expansion decodes a whole number of codes out of
// each byte, which requires cw to divide 8. cw == 3 does not -- two codes
// straddle a byte boundary (code 0 takes bits 7..5, code 1 bits 4..2, code 2
// bits 1..0 of the next byte's top bit) -- so a byte-indexed pass table would
// both mis-decode and desynchronize every following code. cw > 4 leaves fewer
// than two codes per byte, where the table buys nothing anyway. Callers keep
// their plain bit-at-a-time loop for every other width.

// Predicated dictionary fold: for every SELECTED row, hand `emit` its code,
// clamped into [0, ncodes]. Codes past the dictionary decode to raw 0, so
// ncodes is both the clamp bucket and a real dictionary index -- `emit` sees
// exactly those two cases apart. `sel_bits` is the row-major selection mask
// with ceil(n/64) words, already trimmed to n bits by the caller.
//
// Same two savings as DictPassMaskByteExpanded, which this mirrors: the
// selection test reads one register-resident word per 64 rows instead of
// re-loading sel_bits[i>>6] for every row, and the code comes from a byte
// split so one byte load feeds 8/cw codes. Widths that do not divide 8 keep
// the bit reader (see DictPassByteExpandable).
// Selection-aware code HISTOGRAM, specialised on kPerByte (8/cw, so {2,4,8}).
// The kDict SUM's per-row work is exactly two things -- test the selection bit,
// bump a counter -- so the divisions a runtime per_byte forces
// (`base / per_byte + j / per_byte`, two `divl` per row and ~10% of all samples
// in the predicated DICT SUM profile) dominate it, and specialising is worth
// the code. Templating on kPerByte turns them into shifts and lets the loop
// unroll 8/16/32 ways.
//
// Deliberately ONLY the SUM. kMin/kMax reach the same codes through
// DictSelectedCodeFold with a lambda that does real per-row work (the
// zero-value-vs-NULL test), and giving that three inlined copies measured ~2%
// slower on bench_tpch's reduce_min / reduce_max -- a worse trade than the
// specialization won there -- so MIN/MAX keep the generic fold.
bool DictCodeHistogram(const char* region, uint32_t n, uint32_t param,
                       const char* region_end,
                       std::vector<uint64_t>* freq_out) {
  if (region == nullptr || region_end == nullptr || freq_out == nullptr ||
      region_end <= region || static_cast<size_t>(region_end - region) < 2) {
    // A sub-2-byte cell has no [ncodes u16] header to read: fail closed
    // instead of assembling ncodes from the next region's / footer's bytes.
    return false;
  }
  const uint16_t ncodes = ReadBE16(region);
  if (ncodes == 0 || ncodes > 1024 || param != ncodes) {
    return false;
  }
  const int cw = BitsNeeded(ncodes - 1);
  const size_t dict_base =
      2 + ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8);
  const char* dict = region + dict_base;
  // int64 dicts need 8B/entry (the validator floors at 4B/entry for the
  // varchar case); refuse rather than read into the footer.
  if (dict + (static_cast<size_t>(ncodes) * sizeof(int64_t)) > region_end) {
    return false;
  }
  freq_out->assign(static_cast<size_t>(ncodes) + 1, 0);
  const auto cw32 = static_cast<uint32_t>(cw);
  if (DictPassByteExpandable(cw32)) {
    // Byte-split extraction: one byte load feeds per_byte codes, so the fold
    // costs ~1 op per row instead of an 8-byte load + bswap + shift + mask
    // per row, and the clamp is a table-sized compare against a value the
    // split already produced. Only widths that divide 8 qualify (a straddling
    // cw would desynchronize), so every other width keeps the reader loop.
    const uint32_t per_byte = 8U / cw32;
    const uint32_t code_mask = (1U << cw32) - 1U;
    const uint8_t* src = reinterpret_cast<const uint8_t*>(region) + 2;
    const uint32_t whole = n / per_byte * per_byte;
    for (uint32_t i = 0; i < whole; i += per_byte) {
      const uint32_t byte = src[i / per_byte];
      for (uint32_t k = 0; k < per_byte; ++k) {
        const uint32_t code = (byte >> (8U - cw32 * (k + 1U))) & code_mask;
        ++(*freq_out)[code < ncodes ? code : ncodes];
      }
    }
    // Tail codes (n % per_byte) share the final byte; the last one may be a
    // partial slice, which the same shift expression yields correctly.
    if (whole < n) {
      const uint32_t byte = src[whole / per_byte];
      const uint32_t tail = std::min(n - whole, per_byte);
      for (uint32_t k = 0; k < tail; ++k) {
        const uint32_t code = (byte >> (8U - cw32 * (k + 1U))) & code_mask;
        ++(*freq_out)[code < ncodes ? code : ncodes];
      }
    }
    return true;
  }
  WordBitReader br(region + 2, region + dict_base);
  for (uint32_t i = 0; i < n; ++i) {
    const uint64_t code = br.get(cw);
    ++(*freq_out)[code < ncodes ? code : ncodes];
  }
  return true;
}

bool DictColumnSum(const char* region, uint32_t n, uint32_t param,
                   const char* region_end, int64_t* sum_out) {
  if (sum_out == nullptr) {
    return false;
  }
  std::vector<uint64_t> freq;
  if (!DictCodeHistogram(region, n, param, region_end, &freq)) {
    return false;
  }
  const uint16_t ncodes = ReadBE16(region);
  const int cw = BitsNeeded(ncodes - 1);
  const char* dict =
      region + 2 + ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8);
  platform::Int128 sum = 0;
  for (uint16_t d = 0; d < ncodes; ++d) {
    if (freq[d] == 0) {
      continue;
    }
    sum += static_cast<platform::Int128>(static_cast<int64_t>(
               ReadBE64(dict + (static_cast<size_t>(d) * 8)))) *
           static_cast<platform::Int128>(freq[d]);
  }
  // Clamped codes decode to raw 0: no contribution.
  // A dictionary-sum that leaves int64 is refused rather than narrowed: the
  // caller falls back to the exact decode path, matching the row-level SUM
  // path's "integer overflow in SUM" contract instead of publishing a
  // wrapped value.
  if (sum <
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::min()) ||
      sum >
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::max())) {
    return false;
  }
  *sum_out = static_cast<int64_t>(sum);
  return true;
}

// ---- Order-preserving dictionary (kOpDict) compressed-domain kernels ------
//
// kOpDict assigns each distinct value the rank of its position in the
// ascending dictionary, so `v OP lit` is equivalent to `code OP code_of(lit)`
// for every ordered comparison: the predicate collapses to a contiguous
// window [lo_code, hi_code) of the code space, computed ONCE per region with
// two binary searches over the dictionary (or one, for equality). The
// per-row work is then a bit-unpack plus a single branch-free window test
// `(uint64_t)(code - lo) < span` -- no dictionary evaluation, no pass table,
// and no value decode.

// Maps `lit op` to the rank window. `lo`/`span` use unsigned semantics:
// a code hits iff `(uint64_t)(code - lo) < span`. `clamp_pass` reports
// whether the clamp bucket (codes >= ncodes, decoded as raw 0) satisfies
// the predicate. `region` must be a structurally valid int64 OP-DICT cell
// (header + dict inside region_end): callers gate that before calling.
void OpDictWindowForValue(const char* region, uint32_t n, uint32_t param,
                          PaxChunk::CompareOp op, int64_t lit, uint64_t* lo,
                          uint64_t* span, bool* clamp_pass) {
  const int cw = BitsNeeded(param > 0 ? param - 1 : 0);
  const char* dict =
      region + 2 + ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8);
  auto dict_at = [&](uint16_t d) {
    return static_cast<int64_t>(
        ReadBE64(dict + (static_cast<size_t>(d) * sizeof(int64_t))));
  };
  // lower_bound(lit): first entry >= lit; upper_bound(lit): first entry >
  // lit. Binary searches (<= 11 steps at the 1024-code cap) replace the
  // per-query linear dictionary evaluation a pass table needs.
  auto lower_bound = [&](int64_t key) {
    uint16_t a = 0, b = static_cast<uint16_t>(param);
    while (a < b) {
      const auto m = static_cast<uint16_t>(a + ((b - a) / 2));
      if (dict_at(m) < key) {
        a = static_cast<uint16_t>(m + 1);
      } else {
        b = m;
      }
    }
    return a;
  };
  auto upper_bound = [&](int64_t key) {
    uint16_t a = 0, b = static_cast<uint16_t>(param);
    while (a < b) {
      const auto m = static_cast<uint16_t>(a + ((b - a) / 2));
      if (dict_at(m) <= key) {
        a = static_cast<uint16_t>(m + 1);
      } else {
        b = m;
      }
    }
    return a;
  };
  uint64_t wlo = 0;
  uint64_t whi = param;
  switch (op) {
    case PaxChunk::CompareOp::kEq:
      wlo = lower_bound(lit);
      whi = (wlo < param && dict_at(static_cast<uint16_t>(wlo)) == lit)
                ? wlo + 1
                : wlo;
      break;
    case PaxChunk::CompareOp::kLe:
      whi = upper_bound(lit);
      break;
    case PaxChunk::CompareOp::kLt:
      whi = lower_bound(lit);
      break;
    case PaxChunk::CompareOp::kGe:
      wlo = lower_bound(lit);
      break;
    case PaxChunk::CompareOp::kGt:
      wlo = upper_bound(lit);
      break;
  }
  *lo = wlo;
  *span = whi - wlo;
  // Clamp codes (>= ncodes) decode as the raw value 0, so their verdict is
  // the predicate applied to 0 itself -- not the rank 0 would take in the
  // dictionary, which answers a different question whenever 0 is not an
  // entry (dict [5,10] with `kGt 3` must count no clamp row, dict [5,10]
  // with `kLt 1` must count every one of them).
  *clamp_pass = [&]() {
    switch (op) {
      case PaxChunk::CompareOp::kEq:
        return lit == 0;
      case PaxChunk::CompareOp::kLe:
        return 0 <= lit;
      case PaxChunk::CompareOp::kLt:
        return 0 < lit;
      case PaxChunk::CompareOp::kGe:
        return 0 >= lit;
      case PaxChunk::CompareOp::kGt:
        return 0 > lit;
    }
    return false;
  }();
}

bool OpDictRegionCountSum(const char* region, uint32_t n, uint32_t param,
                          const char* region_end, PaxChunk::CompareOp op,
                          int64_t lit, uint64_t* count_out, int64_t* sum_out) {
  if (count_out == nullptr || region == nullptr || region_end == nullptr ||
      region_end <= region || static_cast<size_t>(region_end - region) < 2) {
    return false;  // no [ncodes u16] header to read: fail closed
  }
  const uint16_t ncodes = ReadBE16(region);
  if (ncodes == 0 || ncodes > 1024 || param != ncodes) {
    return false;
  }
  const int cw = BitsNeeded(ncodes - 1);
  const size_t dict_base =
      2 + ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8);
  const char* dict = region + dict_base;
  // int64 dicts need 8B/entry; refuse rather than read into the footer
  // (mirrors DictCodeHistogram's extent gate).
  if (dict + (static_cast<size_t>(ncodes) * sizeof(int64_t)) > region_end) {
    return false;
  }
  uint64_t lo = 0, span = 0;
  bool clamp_pass = false;
  OpDictWindowForValue(region, n, param, op, lit, &lo, &span, &clamp_pass);
  WordBitReader br(region + 2, region + dict_base);
  uint64_t cnt = 0;
  uint64_t sum = 0;
  if ((1ULL << cw) == ncodes) {
    // Exact power-of-two code space: every cw-bit pattern is a valid code,
    // so the per-row fold is a single branch-free window test.
    for (uint32_t i = 0; i < n; ++i) {
      const uint64_t code = br.get(cw);
      const bool hit = code - lo < span;
      cnt += hit ? 1 : 0;
      if (hit && sum_out != nullptr) {
        sum += ReadBE64(dict + (code * sizeof(int64_t)));
      }
    }
  } else {
    // Non-exact widths can carry codes >= ncodes; they decode as raw 0 and
    // participate exactly when 0 satisfies the predicate.
    for (uint32_t i = 0; i < n; ++i) {
      const uint64_t code = br.get(cw);
      const bool hit = code < ncodes ? (code - lo < span) : clamp_pass;
      cnt += hit ? 1 : 0;
      if (hit && code < ncodes && sum_out != nullptr) {
        sum += ReadBE64(dict + (code * sizeof(int64_t)));
      }
    }
  }
  *count_out = cnt;
  if (sum_out != nullptr) {
    *sum_out = static_cast<int64_t>(sum);
  }
  return true;
}

namespace codec_benchmark {

bool OpDictRangeFold(const EncodedBlock& block, int64_t low, int64_t high,
                     uint32_t row_offset, std::span<uint64_t> output_mask,
                     uint64_t* count_out) {
  if (count_out == nullptr || block.kind != ValueKind::kInt64 ||
      block.scheme != Scheme::kOpDict || block.bytes.size() < 2 ||
      (!output_mask.empty() &&
       static_cast<uint64_t>(row_offset) + block.row_count >
           output_mask.size() * 64ULL)) {
    return false;
  }
  const char* region = block.bytes.data();
  const char* region_end = region + block.bytes.size();
  const uint16_t ncodes = ReadBE16(region);
  if (ncodes == 0 || ncodes > 1024 || block.param != ncodes) {
    return false;
  }
  const int code_width = BitsNeeded(ncodes - 1);
  const size_t dictionary_offset =
      2 +
      ((static_cast<size_t>(block.row_count) * static_cast<size_t>(code_width) +
        7) /
       8);
  const char* dictionary = region + dictionary_offset;
  if (dictionary + (static_cast<size_t>(ncodes) * sizeof(int64_t)) >
      region_end) {
    return false;
  }

  uint64_t lower_code = 0;
  uint64_t upper_code = 0;
  if (low < high) {
    uint64_t ignored_span = 0;
    bool ignored_clamp = false;
    OpDictWindowForValue(region, block.row_count, block.param,
                         PaxChunk::CompareOp::kGe, low, &lower_code,
                         &ignored_span, &ignored_clamp);
    uint64_t ignored_low = 0;
    OpDictWindowForValue(region, block.row_count, block.param,
                         PaxChunk::CompareOp::kLt, high, &ignored_low,
                         &upper_code, &ignored_clamp);
  }
  const uint64_t window = upper_code > lower_code ? upper_code - lower_code : 0;
  const bool clamp_pass = low <= 0 && 0 < high;
  WordBitReader reader(region + 2, dictionary);
  uint64_t count = 0;
  for (uint32_t row = 0; row < block.row_count; ++row) {
    const uint64_t code = reader.get(code_width);
    const bool hit = code < ncodes ? code - lower_code < window : clamp_pass;
    if (!hit) {
      continue;
    }
    ++count;
    if (!output_mask.empty()) {
      const uint64_t output_row = static_cast<uint64_t>(row_offset) + row;
      output_mask[output_row >> 6] |= 1ULL << (output_row & 63ULL);
    }
  }
  *count_out = count;
  return true;
}

}  // namespace codec_benchmark

StatusOr<uint32_t> PaxChunk::ByteSliceNullAwareCount(const char* region,
                                                     Scheme s, uint32_t param,
                                                     uint32_t n,
                                                     const uint8_t* null_bmp,
                                                     CompareOp op, int64_t lit,
                                                     const char* region_end) {
  if (n == 0) {
    return 0;
  }
  if (region == nullptr || (region_end != nullptr && region >= region_end)) {
    return StatusError(StatusCode::kCorrupt,
                       "ByteSliceNullAwareCount received null or empty region");
  }
  uint32_t count = 0;
  for (uint32_t i = 0; i < n; ++i) {
    if (null_bmp != nullptr && ((null_bmp[i >> 3] >> (7 - (i & 7)) & 1) != 0)) {
      continue;
    }
    const int64_t v = Int64RegionAt(region, s, param, n, i, region_end);
    bool hit = false;
    switch (op) {
      case CompareOp::kEq:
        hit = (v == lit);
        break;
      case CompareOp::kLe:
        hit = (v <= lit);
        break;
      case CompareOp::kLt:
        hit = (v < lit);
        break;
      case CompareOp::kGe:
        hit = (v >= lit);
        break;
      case CompareOp::kGt:
        hit = (v > lit);
        break;
    }
    count += static_cast<uint32_t>(hit);
  }
  return count;
}

// =============================================================================
// Block-compression layer (item 6): a tiny LZ77-style codec over a raw byte
// region. Correctness and decode speed matter more than ratio here.
// Token stream:
//   literal run : control byte (high bit 0) = (run_len - 1); then run_len
//   bytes. match       : control byte (high bit 1) = 0x80 | (len - 3);
//                 then 2 LE bytes offset (1..65535). len in [3,130].
// =============================================================================
namespace {
struct LzDict {
  static constexpr size_t kMaxOff = 65535;
  std::vector<int32_t> tbl;
  LzDict() : tbl(1 << 16, -1) {}
  uint32_t hash(const char* p) const {
    uint32_t h = 0;
    for (int i = 0; i < 4; ++i) {
      h = (h * 31U) + static_cast<uint8_t>(p[i]);
    }
    return h & static_cast<uint32_t>(tbl.size() - 1);
  }
};
}  // namespace

std::vector<char> PaxChunk::CompressRegion(std::string_view in) {
  std::vector<char> out;
  const size_t n = in.size();
  if (n == 0) {
    return out;
  }
  const char* p = in.data();
  LzDict dict;
  size_t i = 0;
  size_t lit_start = 0;
  auto flush_lit = [&](size_t lit_end) {
    while (lit_start < lit_end) {
      // Cap literal runs at 127 so the control byte (run-1) stays in [0,126]
      // with the high bit CLEAR; values >=128 would collide with the match
      // token marker (high bit set).
      size_t run = std::min<size_t>(lit_end - lit_start, 127);
      if (run == 0) {
        break;
      }
      out.push_back(static_cast<char>(run - 1));
      out.insert(out.end(), p + lit_start, p + lit_start + run);
      lit_start += run;
    }
  };
  while (i < n) {
    size_t best_len = 0;
    size_t best_off = 0;
    if (i + 4 <= n) {
      uint32_t h = dict.hash(p + i);
      int32_t cand = dict.tbl[h];
      if (cand >= 0) {
        const auto cu = static_cast<size_t>(cand);
        if (cu + LzDict::kMaxOff >= i) {
          size_t maxlen = std::min<size_t>(n - i, 130);
          size_t l = 0;
          while (l < maxlen && p[cu + l] == p[i + l]) {
            ++l;
          }
          if (l >= 4) {
            best_len = l;
            best_off = i - cu;
          }
        }
      }
      dict.tbl[h] = static_cast<int32_t>(i);
    }
    if (best_len >= 4) {
      flush_lit(i);
      out.push_back(static_cast<char>(0x80 | ((best_len - 3) & 0x7F)));
      out.push_back(static_cast<char>(best_off & 0xFF));
      out.push_back(static_cast<char>((best_off >> 8) & 0xFF));
      i += best_len;
      lit_start = i;
    } else {
      ++i;
    }
  }
  flush_lit(n);
  return out;
}

namespace {
bool DecompressRegionImpl(std::string_view in, size_t uncompressed_size,
                          bool strict, std::vector<char>* out) {
  out->clear();
  out->reserve(uncompressed_size);
  const char* p = in.data();
  const size_t n = in.size();
  size_t pos = 0;
  while (pos < n && out->size() < uncompressed_size) {
    const auto ctrl = static_cast<uint8_t>(p[pos++]);
    if ((ctrl & 0x80) == 0) {
      const size_t run = static_cast<size_t>(ctrl) + 1;
      if (strict && (run > n - pos || run > uncompressed_size - out->size())) {
        return false;
      }
      const size_t take =
          std::min({run, n - pos, uncompressed_size - out->size()});
      out->insert(out->end(), p + pos, p + pos + take);
      pos += take;
    } else {
      const size_t ml = (static_cast<size_t>(ctrl & 0x7F)) + 3;
      if (pos + 2 > n) {
        return !strict;
      }
      const size_t off =
          static_cast<uint8_t>(p[pos]) |
          (static_cast<size_t>(static_cast<uint8_t>(p[pos + 1])) << 8);
      pos += 2;
      if (off == 0 || off > out->size()) {
        return !strict;
      }
      if (strict && ml > uncompressed_size - out->size()) {
        return false;
      }
      const size_t take = std::min(ml, uncompressed_size - out->size());
      size_t src = out->size() - off;
      for (size_t k = 0; k < take; ++k) {
        out->push_back((*out)[src++]);
      }
    }
  }
  return !strict || (out->size() == uncompressed_size && pos == n);
}
}  // namespace

std::vector<char> PaxChunk::DecompressRegion(std::string_view in,
                                             size_t uncompressed_size) {
  std::vector<char> out;
  DecompressRegionImpl(in, uncompressed_size, false, &out);
  return out;
}

StatusOr<std::vector<char>> PaxChunk::DecompressRegionExact(
    std::string_view in, size_t uncompressed_size) {
  constexpr size_t kMaxExactOutput = 1ULL * 1024 * 1024 * 1024;
  if (uncompressed_size > kMaxExactOutput) {
    return Status::kCorruption;
  }
  std::vector<char> out;
  if (uncompressed_size == 0) {
    return in.empty() ? StatusOr<std::vector<char>>(std::move(out))
                      : Status::kCorruption;
  }
  if (!DecompressRegionImpl(in, uncompressed_size, true, &out)) {
    return Status::kCorruption;
  }
  return {std::move(out)};
}

// Xor8 peel scratch records. Same math and update order as the original
// cnt[]/xors[]/positions[]/hash[] formulation, so the emitted prefilter
// tables are unchanged. Positions fit u16 (table m <= 32 + 1.23*kRowGroupSize
// < 1300) and key indices fit u16 (n <= kRowGroupSize); the splitmix hash is
// recomputed only for the winning seed's table pass instead of being stored
// per seed -- keeping the whole working set inside L1 matters more than the
// 1024 extra hashes on ~8% of seed passes.
namespace {

struct XorKeyRef {
  uint16_t b0;
  uint16_t b1;
  uint16_t b2;
};

inline uint32_t HashIndexSlot(int64_t k, uint32_t mask) {
  auto h = static_cast<uint64_t>(k);
  h ^= h >> 33;
  h *= 0xFF51AFD7ED558CCDULL;
  h ^= h >> 33;
  return static_cast<uint32_t>(h & mask);
}

inline void InsertFirstHashSlot(std::vector<int64_t>& hash_keys,
                                std::vector<uint32_t>& hash_rows, uint32_t mask,
                                int64_t k, uint32_t row_idx) {
  uint32_t s = HashIndexSlot(k, mask);
  while (hash_rows[s] != UINT32_MAX && hash_keys[s] != k) {
    s = (s + 1) & mask;
  }
  if (hash_rows[s] == UINT32_MAX) {
    hash_keys[s] = k;
    hash_rows[s] = row_idx;
  }
}

}  // namespace

StatusOr<PaxChunk> PaxChunk::BuildFromSortedRun(const SortedRun& run,
                                                const Schema& sc,
                                                bool compress) try {
  if (sc.ColumnCount() == 0 || sc.KeyColumnIndex() >= sc.ColumnCount()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "PAX requires a key column");
  }
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    if (sc.GetColumn(i).IsInterval()) {
      return StatusError(StatusCode::kNotImplemented,
                         "PAX interval columns require tagged string kernels");
    }
    const ValueType vt = sc.GetColumn(i).Type();
    if (vt != ValueType::kInt64 && vt != ValueType::kDouble &&
        vt != ValueType::kVarChar && vt != ValueType::kNull) {
      return StatusError(
          StatusCode::kNotImplemented,
          "PAX supports only INT64, DOUBLE, VARCHAR, and NULL column types");
    }
  }
  // Verify the run contract before publishing binary-search zone maps.
  // Validate lengths here: Entry::BuildKey's compatibility clamp is not a
  // corruption check and must not turn a truncated key into a valid one.
  const auto& blob = run.Blob();
  std::string_view previous;
  bool have_previous = false;
  for (size_t i = 0; i < run.Size(); ++i) {
    const auto entry = run.GetEntry(i);
    const size_t offset = entry.key_offset_;
    if (offset > blob.size() || blob.size() - offset < sizeof(uint32_t)) {
      return StatusError(StatusCode::kCorrupt, "invalid sorted-run key offset");
    }
    uint32_t encoded_length = 0;
    std::memcpy(&encoded_length, blob.data() + offset, sizeof(encoded_length));
    const size_t length = be32toh(encoded_length);
    if (length > blob.size() - offset - sizeof(uint32_t)) {
      return StatusError(StatusCode::kCorrupt, "truncated sorted-run key");
    }
    const std::string_view key(blob.data() + offset + sizeof(uint32_t), length);
    if (have_previous && key < previous) {
      return StatusError(StatusCode::kCorrupt,
                         "sorted-run keys are out of order");
    }
    previous = key;
    have_previous = true;
    if (!entry.IsDeleted() && entry.row_offset_ >= blob.size()) {
      return StatusError(StatusCode::kCorrupt, "invalid sorted-run row offset");
    }
  }
  // Read all rows from the run in ascending order, collect into row groups of
  // kRowGroupSize. Skip deleted entries. For each row group, encode each
  // column contiguously. Record per-row-group per-column offsets in the
  // footer. Write footer inline at the end of data.
  std::vector<char> data;
  Footer footer;
  footer.schema_version = sc.SchemaVersion();
  footer.column_count = sc.ColumnCount();
  footer.key_column_index = sc.KeyColumnIndex();
  footer.key_column_type =
      static_cast<uint8_t>(sc.GetColumn(sc.KeyColumnIndex()).Type());
  // Secondary-index capacity opt-outs. Read once per build (getenv per call,
  // never cached in a function-local static, so setenv toggles in tests and
  // benchmarks take effect on the next build). Readers treat absent sections
  // as "answer by scan": native falls through to decode (VectorizedScanColumn
  // / XorRgMask pass-safe), WASM returns ~0ULL (inv) or a pass-all mask
  // (xor), so skipping these sections is never wrong, only slower on the
  // queries they accelerate. Documented in docs/environment_variables.md.
  const bool kNoInvIdx =
      ::tinylamb::platform::GetEnv("TINYLAMB_NO_INV_IDX") != nullptr;
  const bool kNoXor8 =
      ::tinylamb::platform::GetEnv("TINYLAMB_NO_XOR8") != nullptr;
  // Adaptive-encoder env knobs, read once per build (getenv per call, never
  // cached in a function-local static, so setenv toggles in tests and
  // benchmarks take effect on the next build) and threaded into every row
  // group's EncodeColumnAdaptive without re-probing the environment.
  const AdaptiveEnv env{
      .force_plain = ForcePlain(),
      .no_new_schemes =
          ::tinylamb::platform::GetEnv("TINYLAMB_NO_NEW_SCHEMES") != nullptr,
      .no_inv_idx = kNoInvIdx,
      .forced_scheme = ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_SCHEME")};

  // Front-load the big allocations: the column region's PLAIN bound and the
  // serialized hash-index table dominate the final chunk size, and letting
  // them double into place pays an mmap + full copy + munmap plus a page
  // fault per 4 KiB of every new block (~7k faults for a 30 MB block).
  // reserve() only fixes capacity, so over-estimating costs address space,
  // not resident pages; growth still works when the bound is beaten.
  {
    size_t reserve_bytes =
        (run.Size() * static_cast<size_t>(footer.column_count) * 8) +
        (64 << 10);
    if (footer.key_column_type == static_cast<uint8_t>(ValueType::kInt64) &&
        ::tinylamb::platform::GetEnv("TINYLAMB_NO_HASH_IDX") == nullptr) {
      const size_t slots_per_row =
          ::tinylamb::platform::GetEnv("TINYLAMB_SMALL_HASH_IDX") != nullptr
              ? 2
              : 4;
      size_t slots = 1;
      while (slots < run.Size() * slots_per_row) {
        slots <<= 1;
      }
      reserve_bytes += slots * 12;
    }
    data.reserve(reserve_bytes);
  }

  SortedRun::Iterator it = run.Begin(sc);
  // Column-major cell scratch: fixed-width-only schemas decode rows straight
  // into these arrays so the profiler's cell reads stay on sequential
  // streams (see RgCells). Schemas with varchar columns keep the Row pool,
  // whose cells carry owned string storage.
  const bool use_soa = [sc]() {
    for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
      const ValueType t = sc.GetColumn(c).Type();
      if (t != ValueType::kInt64 && t != ValueType::kDouble) {
        return false;
      }
    }
    return sc.ColumnCount() > 0;
  }();
  RgCells soa;
  std::vector<ValueType> soa_col_types;
  if (use_soa) {
    soa.payload.resize(static_cast<size_t>(sc.ColumnCount()));
    soa.types.resize(static_cast<size_t>(sc.ColumnCount()));
    soa_col_types.reserve(static_cast<size_t>(sc.ColumnCount()));
    for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
      soa.payload[c].resize(kRowGroupSize);
      soa.types[c].resize(kRowGroupSize);
      soa_col_types.push_back(sc.GetColumn(c).Type());
    }
  }
  // Row POOL, not a per-group vector: rows are decoded in place into
  // group_rows[0..group_fill) and the pool persists across row groups, so
  // after the first group every DeserializeBounded reuses an existing cell
  // buffer instead of allocating a fresh vector<Value> per row. group_fill
  // counts the live rows of the group being built; encoding below sees the
  // pool as a span of that length.
  std::vector<Row> group_rows;
  if (!use_soa) {
    group_rows.reserve(kRowGroupSize);
  }
  size_t group_fill = 0;
  size_t total_rows = 0;
  // PGM learned index (v15): raw key-column values in global row order.
  // Disabled on any non-int64 (incl. NULL) key cell; sortedness is verified
  // at finalize time.
  std::vector<int64_t> pgm_keys;
  bool pgm_usable =
      sc.KeyColumnIndex() < sc.ColumnCount() &&
      (sc.GetColumn(sc.KeyColumnIndex()).Type() == ValueType::kInt64);
  // Front-loaded to the full key count: without it the key stream's
  // doublings repeat the data region's mmap/copy/fault churn.
  pgm_keys.reserve(kRowGroupSize);
  if (pgm_usable && run.Size() > kRowGroupSize) {
    pgm_keys.reserve(run.Size());
  }
  // Extended column stats (v12): per-column MIN/MAX / null count / value
  // frequency (bounded) accumulated across every row group, finalized into a
  // mode + histogram just before serialization. The profiler feeds it inline
  // during the fused row-group pass (kMaxModeKeys lives beside the profiler).
  std::vector<FlatMapI64> col_freq;
  col_freq.reserve(static_cast<size_t>(footer.column_count));
  for (slot_t cf = 0; cf < footer.column_count; ++cf) {
    col_freq.emplace_back(kMaxModeKeys);
  }
  // Per-column direct-mapped front cache for the mode map (see
  // ModeFrontEntry): created and reset with col_freq, whose counts it
  // mirrors lazily.
  std::vector<std::vector<ModeFrontEntry>> mode_front(
      footer.column_count, std::vector<ModeFrontEntry>(kModeFrontSize));
  // Incremental per-column mode tracking (first key to reach the running
  // max count); finalized into the footer after the row-group loop.
  std::vector<int64_t> col_mode_val(footer.column_count, 0);
  std::vector<uint64_t> col_mode_cnt(footer.column_count, 0);
  footer.ext_stats_present = true;
  footer.col_mins.assign(footer.column_count, INT64_MAX);
  footer.col_maxs.assign(footer.column_count, INT64_MIN);
  footer.col_nulls.assign(footer.column_count, 0);
  // Scratch reused by every row group: the profiler's per-column value arrays
  // and flat hash tables are sized once for the whole chunk.
  std::vector<RgColumnProfile> prof;
  // Xor8 peel scratch, reused by every (row group, column) build: bucket
  // counts, a bucket->key adjacency built by counting sort per seed, and
  // per-key hash/position records. The peel is pure math over these arrays,
  // so reuse cannot change the emitted table bytes.
  std::vector<uint64_t> xor_keys;
  std::vector<uint16_t> xor_buckets;
  std::vector<uint32_t> xor_start;
  std::vector<uint32_t> xor_fill;
  std::vector<uint16_t> xor_keylist;
  std::vector<XorKeyRef> xor_keyrefs;
  std::vector<uint32_t> xor_stack;
  std::vector<size_t> xor_order;
  std::vector<uint32_t> xor_peel_bucket;
  std::vector<char> xor_done;
  // Per-key XorHash64 words of the CURRENT attempt: the final scatter below
  // replays the winning seed's hashes, which its own hash pass already
  // computed. Grow-only like the other scratch.
  std::vector<uint64_t> xor_hash;
  while (it.IsValid()) {
    if (!it.IsDeleted()) {
      if (!use_soa) {
        if (group_fill == group_rows.size()) {
          group_rows.emplace_back();
        }
        if (!it.GetEntry().BuildRowInto(run.Blob(), sc,
                                        &group_rows[group_fill])) {
          return StatusError(StatusCode::kCorrupt, "invalid sorted-run row");
        }
        ++group_fill;
        ++total_rows;
      } else {
        BuildCellsInto(it.GetEntry(), run.Blob(), sc, soa_col_types, group_fill,
                       &soa);
        ++group_fill;
        ++total_rows;
      }
    }
    ++it;
    if (group_fill == kRowGroupSize || !it.IsValid()) {
      if (group_fill > 0) {
        soa.n = group_fill;
        const std::span<const Row> live_rows(
            use_soa ? std::span<const Row>()
                    : std::span<const Row>(group_rows.data(), group_fill));
        // Encode this row group: for each column, append contiguous array.
        // Fused single-pass profile: every encoder input and footer-section
        // accumulator for this row group comes out of one row-major sweep
        // (no later stage re-walks Row objects).
        ProfileRowGroup(live_rows, sc, prof, col_freq, col_mode_val,
                        col_mode_cnt, pgm_keys, pgm_usable,
                        use_soa ? &soa : nullptr, mode_front);
        for (slot_t c = 0; c < footer.column_count; ++c) {
          // Footer offsets are uint32: check before every column offset so a
          // large earlier column in the same row group cannot wrap later ones.
          if (data.size() >
              static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
            return StatusError(StatusCode::kCorrupt,
                               "PAX chunk exceeds uint32 data offset limit");
          }
          auto col_off = static_cast<uint32_t>(data.size());
          footer.column_offsets.push_back(col_off);
          EncodedCol enc = EncodeColumnAdaptive(c, sc, live_rows, prof[c], env,
                                                use_soa ? &soa : nullptr);
          footer.encodings.push_back(static_cast<uint8_t>(enc.scheme));
          footer.params.push_back(enc.param);
          data.insert(data.end(), enc.buf.begin(), enc.buf.end());
        }
        footer.row_counts.push_back(static_cast<uint16_t>(group_fill));
        // Per-(RG,col) null bitmap (byte-slice / null-aware scan support).
        for (slot_t c = 0; c < footer.column_count; ++c) {
          if (prof[c].has_null) {
            footer.null_present = true;
          }
          footer.null_bitmaps.insert(footer.null_bitmaps.end(),
                                     prof[c].null_bmp.begin(),
                                     prof[c].null_bmp.end());
        }
        // Column statistics (v5): count/sum per int64 column, accumulated
        // across every row group. Non-int64 columns store zero placeholders.
        if (!footer.col_stats_present) {
          footer.col_stats_present = true;
          footer.col_sum_valid.assign(footer.column_count, 0);
          footer.col_counts.assign(footer.column_count, 0);
          footer.col_sums.assign(footer.column_count, 0);
        }
        footer.all_zm_present = true;
        footer.bloom_present = true;
        // Grow bloom array for this new group. The first group must allocate
        // exactly column_count entries (rg*cc total across all groups); do NOT
        // pre-fill here or the serialized section doubles in size and the
        // reader (which expects rg*cc) mis-parses every later footer section.
        const size_t prev_sz = footer.rg_blooms.size();
        footer.rg_blooms.resize(prev_sz +
                                static_cast<size_t>(footer.column_count));
        for (size_t i = prev_sz; i < footer.rg_blooms.size(); ++i) {
          footer.rg_blooms[i] = 0;
        }

        footer.rg_sums_present = true;
        // Current 0-based row-group index (row_counts is pushed per group).
        const size_t g_idx = footer.row_counts.size() - 1;
        for (slot_t c = 0; c < footer.column_count; ++c) {
          const RgColumnProfile& P = prof[c];
          const bool is_i64 = P.is_i64;
          footer.col_counts[c] += P.count;
          if (is_i64) {
            footer.col_nulls[c] += P.null_count;
          }
          if (is_i64) {
            int64_t folded = 0;
            const bool folded_wrapped =
                __builtin_add_overflow(footer.col_sums[c], P.sum, &folded);
            footer.col_sums[c] = folded;
            // The footer sums are only trustworthy while every row-group
            // contribution (P.sum_overflow) AND the cross-group fold stayed
            // inside int64; once either wraps, the column's stored sums are
            // wrapped values, so mark them invalid for good and let readers
            // fall back to exact accumulation.
            footer.col_sum_valid[c] = static_cast<uint8_t>(
                !P.sum_overflow && !folded_wrapped &&
                (g_idx == 0 || footer.col_sum_valid[c] != 0U));
          } else {
            footer.col_sum_valid[c] = 0;
          }
          if (is_i64) {
            footer.col_mins[c] = std::min(P.cmin, footer.col_mins[c]);
            footer.col_maxs[c] = std::max(P.cmax, footer.col_maxs[c]);
          }
          // The profile's integer bounds do not describe VARCHAR/DOUBLE
          // cells. Keep those domains unbounded so RGOverlapsCol cannot
          // discard their row groups using the placeholder [0, 0].
          footer.all_zone_mins.push_back(is_i64 ? P.mn : INT64_MIN);
          footer.all_zone_maxs.push_back(is_i64 ? P.mx : INT64_MAX);
          const size_t bi = (g_idx * footer.column_count) + c;
          if (bi < footer.rg_blooms.size()) {
            footer.rg_blooms[bi] = P.bloom;
          }
          // Per-RG sums fold the profile accumulator directly (NULL cells
          // contribute nothing, matching the historical computation).
          footer.rg_sums.push_back(P.sum);
        }
        // HLL sketch per (rg,col): registers arrive fused in the profile.
        if (!footer.hll_present) {
          footer.hll_present = true;
          footer.hll_sketches.assign(
              static_cast<size_t>(footer.column_count) * 64, 0);
        }
        // Current 0-based row-group index (row_counts already pushed for this
        // group).
        const size_t hll_base =
            g_idx * static_cast<size_t>(footer.column_count) * 64;
        if (footer.hll_sketches.size() <
            hll_base + (static_cast<size_t>(footer.column_count) * 64)) {
          footer.hll_sketches.resize(
              hll_base + (static_cast<size_t>(footer.column_count) * 64), 0);
        }
        for (slot_t c = 0; c < footer.column_count; ++c) {
          if (!prof[c].is_i64) {
            continue;
          }
          uint8_t* regs =
              &footer.hll_sketches[hll_base + (static_cast<size_t>(c) * 64)];
          for (size_t r = 0; r < 64; ++r) {
            regs[r] = std::max(prof[c].hll[r], regs[r]);
          }
        }
        // Inverted secondary index (v13): postings arrive fused in the
        // profile (same abort threshold); only the cell assembly (sort +
        // publish) remains here. TINYLAMB_NO_INV_IDX skips the whole section.
        {
          const auto rg_idx =
              static_cast<uint32_t>(footer.row_counts.size() - 1);
          for (slot_t c = 0; c < footer.column_count && !kNoInvIdx; ++c) {
            if (!prof[c].is_i64) {
              continue;
            }
            const auto& post = prof[c].postings;
            if (prof[c].postings_big || post.key_count < 2) {
              continue;
            }
            InvertedCell cell;
            cell.group = rg_idx;
            cell.column = c;
            cell.postings.reserve(post.key_count);
            for (size_t k = 0; k < post.key_count; ++k) {
              InvertedPosting p;
              p.value = post.keys[k];
              p.rows.assign(post.rows.begin() + post.offsets[k],
                            post.rows.begin() + post.offsets[k + 1]);
              cell.postings.push_back(std::move(p));
            }
            std::sort(cell.postings.begin(), cell.postings.end(),
                      [](const InvertedPosting& a, const InvertedPosting& b) {
                        return a.value < b.value;
                      });
            footer.inv_idx_present = true;
            footer.inv_index.push_back(std::move(cell));
          }
        }
        // Xor8 pre-filter (v14): fingerprint tables for int64 cells the
        // inverted index skips (fewer than 2 or more than 64 distinct raw
        // values). Standard peeling construction over splitmix positions;
        // retries with a new seed on cycles (the seed is stored per cell).
        // TINYLAMB_NO_XOR8 skips the whole section. Note the inv_covered scan
        // below sees an empty inv_index when TINYLAMB_NO_INV_IDX is set, so a
        // no-inv build routes low-cardinality cells into xor tables unless
        // both flags are set; the flags are orthogonal by design.
        {
          const auto rg_idx =
              static_cast<uint32_t>(footer.row_counts.size() - 1);
          // Scratch is chunk-scoped (declared beside `prof`): the peel
          // tables and the kidx map are reused by every (row group, column)
          // build below, so the hot ~70 KiB working set stays put instead
          // of being malloc'd, filled cold, and freed ~3 times per row
          // group.
          for (slot_t c = 0; c < footer.column_count && !kNoXor8; ++c) {
            if (!prof[c].is_i64) {
              continue;
            }
            // Skip cells the inverted index already covers exactly. Cells
            // are pushed in ascending (group, column) order, so this group's
            // cells sit at the tail: scanning backwards reaches them in a
            // handful of steps where the forward scan walked every cell of
            // every earlier row group first.
            bool inv_covered = false;
            for (auto& rit : std::ranges::reverse_view(footer.inv_index)) {
              if (rit.group < rg_idx) {
                break;
              }
              if (rit.group == rg_idx && rit.column == c) {
                inv_covered = true;
                break;
              }
            }
            if (inv_covered) {
              continue;
            }
            // Distinct keys arrive fused in the profile (row-order
            // insertion, same content as the historical dedup pass).
            std::vector<uint64_t>& keys = xor_keys;
            keys.clear();
            keys.reserve(prof[c].xorset.size());
            prof[c].xorset.ForEach(
                [&keys](uint64_t k, uint64_t) { keys.push_back(k); });
            if (keys.empty()) {
              continue;
            }
            const size_t n = keys.size();
            // Every attempt runs at the wide load (m/n = 1.6). The
            // historical base load (m/n ~ 1.23) sits right at the 3-XOR
            // 2-core percolation threshold: measured on the tpch builder
            // shapes, ~90% of cells failed their base-load attempts, so
            // keeping one base try cost a full build pass per cell for a
            // ~30%-narrower table on the ~10% of cells that peeled there.
            // Readers take m from cell.table.size(), so the wire stays
            // compatible; the peel and emitted bytes per (seed, m) are
            // unchanged, only the seed-0 load moved.
            size_t m = 32 + ((160 * n + 99) / 100);
            XorCell built;
            bool ok = false;
            auto& buckets = xor_buckets;
            auto& start = xor_start;
            auto& fill = xor_fill;
            auto& keylist = xor_keylist;
            auto& refs = xor_keyrefs;
            auto& stack = xor_stack;
            auto& order = xor_order;
            auto& peel_bucket = xor_peel_bucket;
            auto& done = xor_done;
            for (uint32_t seed = 0; seed < 32 && !ok; ++seed) {
              const FastMod64 mod(m);
              // Per-seed state: bucket counts, a bucket->key adjacency built
              // by counting sort (replaces the hash-map resolve the peel
              // used to run per popped bucket), and per-key hash/positions.
              buckets.assign(m, 0);
              refs.resize(n);
              if (xor_hash.size() < n) {
                xor_hash.resize(n);
              }
              for (size_t k = 0; k < n; ++k) {
                const uint64_t h =
                    XorHash64(static_cast<int64_t>(keys[k]), seed);
                xor_hash[k] = h;
                const uint32_t b0 = mod(h);
                const uint32_t b1 = mod(XorRotL(h, 21));
                const uint32_t b2 = mod(XorRotL(h, 42));
                refs[k] = {.b0 = static_cast<uint16_t>(b0),
                           .b1 = static_cast<uint16_t>(b1),
                           .b2 = static_cast<uint16_t>(b2)};
                ++buckets[b0];
                ++buckets[b1];
                ++buckets[b2];
              }
              // One pass fills the exclusive prefix (start); the per-bucket
              // placement cursor (fill) is a byte-identical memcpy of it,
              // which the vectorized copy runs ~3x cheaper than a second
              // scalar walk. resize() instead of assign(): the loop below
              // rewrites every slot, so the zero-fill would be pure waste
              // on the seeds that reuse a same-sized table.
              start.resize(m + 1);
              fill.resize(m);
              // The singleton-bucket stack seeds in the same pass that
              // computes the exclusive prefix: both walk buckets in
              // ascending order, and the peel only consumes the finished
              // stack after the scatter below, so fusing them is invisible.
              stack.resize(m);
              uint32_t* const stk = stack.data();
              uint32_t sp = 0;
              uint32_t cursor = 0;
              for (uint32_t b = 0; b < m; ++b) {
                start[b] = cursor;
                cursor += buckets[b];
                if (buckets[b] == 1) {
                  stk[sp++] = b;
                }
              }
              start[m] = cursor;
              std::memcpy(fill.data(), start.data(), m * sizeof(uint32_t));
              // Grow-only: the scatter below rewrites exactly the 3n slots
              // it uses, so once the scratch holds a prior cell's larger
              // size, keeping it skips resize's zero-fill of the tail.
              if (keylist.size() < n * 3) {
                keylist.resize(n * 3);
              }
              for (size_t k = 0; k < n; ++k) {
                const XorKeyRef& r = refs[k];
                keylist[fill[r.b0]++] = static_cast<uint16_t>(k);
                keylist[fill[r.b1]++] = static_cast<uint16_t>(k);
                keylist[fill[r.b2]++] = static_cast<uint16_t>(k);
              }
              // Raw-array stack and peel order: every peel step pushed 1-3
              // times through vector::push_back's capacity branch and finish
              // pointer, and the peel is pure array math over the reused
              // chunk-scoped scratch. Capacities are one reserve() compare
              // after the first cell; push order (and therefore the emitted
              // table bytes, which depend on peel order) is unchanged.
              // (The stack was already seeded by the fused prefix pass.)
              order.resize(keys.size());
              size_t* const ord = order.data();
              uint32_t osz = 0;
              // Grow-only, same convention as keylist: the peel stamps
              // peel_bucket for every key it orders before the size check
              // below reads it, and a failed attempt re-runs the whole
              // pass, so no slot is ever read before it is written.
              if (peel_bucket.size() < keys.size()) {
                peel_bucket.resize(keys.size());
              }
              // done[] stays a parallel bitmap: key ids are consumed once but
              // appear in THREE adjacency lists, so stamping only the found
              // keylist slot leaves the other two lists still offering the
              // consumed key (re-peel, wrapped bucket counts, hang). One
              // random load per scanned entry is the price of that safety.
              done.assign(keys.size(), 0);
              while (sp != 0) {
                const uint32_t b = stk[--sp];
                if (buckets[b] != 1) {
                  continue;
                }
                // The count says one live placement sits at b; find it in
                // the bucket's adjacency list.
                uint32_t k = UINT32_MAX;
                for (uint32_t idx = start[b]; idx < start[b + 1]; ++idx) {
                  const uint16_t cand = keylist[idx];
                  if (done[cand] == 0) {
                    k = cand;
                    break;
                  }
                }
                if (k == UINT32_MAX) {
                  continue;  // stale bucket
                }
                done[k] = 1;
                peel_bucket[k] = b;
                ord[osz++] = k;
                const XorKeyRef& ref = refs[k];
                if (--buckets[ref.b0] == 1) {
                  stk[sp++] = ref.b0;
                }
                if (--buckets[ref.b1] == 1) {
                  stk[sp++] = ref.b1;
                }
                if (--buckets[ref.b2] == 1) {
                  stk[sp++] = ref.b2;
                }
              }
              if (osz != keys.size()) {
                continue;  // cycle: new seed
              }
              built.group = rg_idx;
              built.column = c;
              built.seed = seed;
              built.table.assign(m, 0);
              for (uint32_t t = osz; t-- > 0;) {
                const size_t k = ord[t];
                const XorKeyRef& ref = refs[k];
                // This seed's splitmix output, stashed by the hash pass
                // above (the winning attempt IS the last attempt).
                const uint64_t h = xor_hash[k];
                const auto fp = static_cast<uint8_t>(h & 0xFF);
                const uint32_t b0 = peel_bucket[k];
                uint8_t v = fp;
                if (ref.b0 != b0) {
                  v ^= built.table[ref.b0];
                }
                if (ref.b1 != b0) {
                  v ^= built.table[ref.b1];
                }
                if (ref.b2 != b0) {
                  v ^= built.table[ref.b2];
                }
                built.table[b0] = v;
              }
              ok = true;
            }
            if (!ok) {
              continue;
            }
            footer.xor_present = true;
            footer.xor_cells.push_back(std::move(built));
          }
        }
        // Hash index: build from int64 key column (O(1) point lookups).
        // Opt-out for huge bulk chunks where 12B x 4xrows outweighs data:
        // set TINYLAMB_NO_HASH_IDX=1. Halve the table (load <= 0.5, ~24B/row)
        // with TINYLAMB_SMALL_HASH_IDX=1: same wire format (readers derive the
        // size from hash_idx_log2), only longer probe chains. With neither
        // flag the PGM learned index (v15, tens of bytes) plus zone-map
        // binary search serves point lookups instead (see PointLookup).
        // Read per call (see kNoNewSchemes): a function-local static would
        // latch the first build's env answer.
        const bool kNoHashIdx =
            ::tinylamb::platform::GetEnv("TINYLAMB_NO_HASH_IDX") != nullptr;
        const bool kSmallHashIdx =
            ::tinylamb::platform::GetEnv("TINYLAMB_SMALL_HASH_IDX") != nullptr;
        if (!kNoHashIdx && !footer.hash_idx_present &&
            sc.GetColumn(sc.KeyColumnIndex()).Type() == ValueType::kInt64) {
          footer.hash_idx_present = true;
          const size_t kHashSlotsPerRow = kSmallHashIdx ? 2 : 4;
          size_t sz = 1;
          while (sz < run.Size() * kHashSlotsPerRow) {
            sz <<= 1;
          }
          footer.hash_idx_log2 = 0;
          while ((1ULL << footer.hash_idx_log2) < sz) {
            ++footer.hash_idx_log2;
          }
          footer.hash_keys.assign(sz, INT64_MIN);
          footer.hash_rows.assign(sz, UINT32_MAX);
        }
        if (footer.hash_idx_present &&
            sc.GetColumn(sc.KeyColumnIndex()).Type() == ValueType::kInt64) {
          const auto mask =
              static_cast<uint32_t>((1ULL << footer.hash_idx_log2) - 1);
          const size_t base_row = total_rows - group_fill;
          const RgColumnProfile& KP = prof[sc.KeyColumnIndex()];
          // NULL key cells have no int64 value: skip them for the hash
          // index (point lookups on int64 keys never match NULL). A
          // mistyped non-null cell reproduces the historical throwing walk
          // instead of the fused array loop.
          if (KP.typed_clean) {
            const size_t nk = KP.vals.size();
            // The slot of key ri is computable from the key alone, so the
            // table lines for key ri+dist are prefetched while the current
            // insert's murmur chain runs: the inserts are ~1M random touches
            // into a table several times L2, and the probe loop is otherwise
            // a serial miss per row. Same keys, same order, same table.
            constexpr size_t kHashPfDist = 16;
            // Locals, not the KP members: the per-row stores into
            // hash_keys/hash_rows can alias the profile in the compiler's
            // view, which pinned the has_null load + branch inside the loop
            // (one reload per row on the hottest build path). Snapshotting
            // the flag and the bitmap pointer into locals lets both live in
            // registers; same rows enter the table either way.
            const bool kp_has_null = KP.has_null;
            const uint8_t* const kp_null_bmp = KP.null_bmp.data();
            for (size_t ri = 0; ri < nk; ++ri) {
              if (ri + kHashPfDist < nk) {
                const uint32_t spf =
                    HashIndexSlot(KP.vals[ri + kHashPfDist], mask);
                __builtin_prefetch(&footer.hash_rows[spf]);
                __builtin_prefetch(&footer.hash_keys[spf]);
              }
              if (kp_has_null &&
                  ((kp_null_bmp[ri >> 3] >> (7 - (ri & 7))) & 1) != 0) {
                continue;
              }
              InsertFirstHashSlot(footer.hash_keys, footer.hash_rows, mask,
                                  KP.vals[ri],
                                  static_cast<uint32_t>(base_row + ri));
            }
          } else {
            for (size_t ri = 0; ri < group_fill; ++ri) {
              if (group_rows[ri][sc.KeyColumnIndex()].IsNull()) {
                continue;
              }
              InsertFirstHashSlot(footer.hash_keys, footer.hash_rows, mask,
                                  group_rows[ri][sc.KeyColumnIndex()].AsInt64(),
                                  static_cast<uint32_t>(base_row + ri));
            }
          }
        }
        // Zone map: rows arrive ascending by key from the merge, so the
        // first/last key of the group are its min/max. Only for int64 keys.
        // NULL key cells cannot be ordered: compute min/max over non-null
        // keys, and leave this group's zone entry out (disabling the map
        // for the chunk) when no orderable key exists. Bounds arrive fused
        // in the key column profile (a mistyped cell already threw during
        // profiling, exactly like the historical walk).
        if (sc.GetColumn(footer.key_column_index).Type() == ValueType::kInt64) {
          const RgColumnProfile& KP = prof[footer.key_column_index];
          const bool has_key = KP.mn <= KP.mx;
          const int64_t mn = KP.mn, mx = KP.mx;
          if (has_key) {
            // Keep group_min/max arrays aligned with row_groups: once a
            // group without keys disables the map, it stays disabled (later
            // groups cannot re-enable with a shorter array).
            if (footer.row_counts.size() == 1 || footer.zone_map_present) {
              footer.zone_map_present = true;
              footer.group_min_keys.push_back(mn);
              footer.group_max_keys.push_back(mx);
            }
          } else {
            // No orderable key in this group: zone-map pruning would be
            // unsound, so disable it for the whole chunk.
            footer.zone_map_present = false;
            footer.group_min_keys.clear();
            footer.group_max_keys.clear();
          }
        }
        footer.row_group_count++;
        group_fill = 0;  // pool rows (and their buffers) survive for reuse
      }
    }
  }
  // Finalize the PGM learned index (v15): ShrinkingCone piecewise-linear fit
  // over the ascending key column (error eps rows). Partitioned segments;
  // each covers [start, i) with a slope inside the surviving cone.
  {
    constexpr uint32_t kPgmEps = 16;
    bool ascending = pgm_usable && !pgm_keys.empty();
    for (size_t i = 1; ascending && i < pgm_keys.size(); ++i) {
      if (pgm_keys[i] < pgm_keys[i - 1]) {
        ascending = false;
      }
    }
    if (ascending) {
      // Double, not long double: the cone arithmetic only feeds a slope
      // whose predicted-position error is bounded by (rows/2^53) -- for any
      // row count that fits a chunk this is orders of magnitude below the
      // kPgmEps=16-row search slack, so segment feasibility decisions are
      // unchanged except at rounding-tie boundaries, and the x87 long
      // double divide pair per point dominated this loop on large keys.
      std::vector<PgmSegment> segs;
      size_t start = 0;
      int64_t key0 = pgm_keys[0];
      double low = -std::numeric_limits<double>::infinity();
      double high = std::numeric_limits<double>::infinity();
      auto tighten = [&](size_t idx) {
        const auto dx = static_cast<double>(
            static_cast<uint64_t>(pgm_keys[idx]) - static_cast<uint64_t>(key0));
        const auto rel = static_cast<double>(idx - start);
        low = std::max((rel - static_cast<double>(kPgmEps)) / dx, low);
        high = std::min((rel + static_cast<double>(kPgmEps)) / dx, high);
      };
      auto emit_seg = [&](size_t next_start) {
        const double slope = (low + high) / 2;
        segs.push_back({key0, start, std::isfinite(slope) ? slope : 0.0});
        start = next_start;
        if (next_start < pgm_keys.size()) {
          key0 = pgm_keys[next_start];
        }
        low = -std::numeric_limits<double>::infinity();
        high = std::numeric_limits<double>::infinity();
      };
      const size_t n = pgm_keys.size();
      for (size_t i = 1; i < n; ++i) {
        if (pgm_keys[i] == key0) {
          if (i - start > kPgmEps) {
            emit_seg(i);
          }
          continue;
        }
        tighten(i);
        if (low > high) {
          // Recompute the cone bound without point i (it starts the next
          // segment); the emitted slope fits [start, i).
          low = -std::numeric_limits<double>::infinity();
          high = std::numeric_limits<double>::infinity();
          for (size_t j = start + 1; j < i; ++j) {
            if (pgm_keys[j] != key0) {
              tighten(j);
            }
          }
          emit_seg(i);
        }
      }
      emit_seg(n);
      footer.pgm_present = true;
      footer.pgm_eps = kPgmEps;
      footer.pgm_segments = std::move(segs);
    }
  }
  // Finalize extended column stats: mode + 16-bin equi-width histogram over
  // each column's [min,max], from the bounded frequency map.
  footer.col_modes.assign(footer.column_count, 0);
  footer.col_mode_counts.assign(footer.column_count, 0);
  footer.col_hists.assign(
      static_cast<size_t>(footer.column_count) * Footer::ColumnStats::HIST_BINS,
      0);
  // Fold every still-cached mode-front delta back into col_freq: the
  // histogram below reads the map contents, so the caches must be empty of
  // unsynced counts before it runs.
  for (slot_t c = 0; c < footer.column_count; ++c) {
    auto& fm = col_freq[c];
    for (const ModeFrontEntry& fe : mode_front[c]) {
      if (fe.count != fe.synced) {
        *fm.UpsertSlot(static_cast<uint64_t>(fe.key)) += fe.count - fe.synced;
      }
    }
  }
  for (slot_t c = 0; c < footer.column_count; ++c) {
    const bool is_i64 = sc.GetColumn(c).Type() == ValueType::kInt64;
    if (!is_i64) {
      continue;
    }
    const int64_t mn = footer.col_mins[c];
    const int64_t mx = footer.col_maxs[c];
    // mn > mx only for all-NULL columns (no values inserted); col_freq is
    // empty in that case and we skip to avoid the signed-overflow on
    // (mx - mn) and a meaningless binning.
    if (mx < mn) {
      continue;
    }
    // Mode arrived from the profiler's incremental tracking: the first key
    // to reach the max count wins, which is deterministic (the historical
    // extraction read it off hash-bucket iteration order).
    footer.col_modes[c] = col_mode_val[c];
    footer.col_mode_counts[c] = col_mode_cnt[c];
    constexpr int B = Footer::ColumnStats::HIST_BINS;
    col_freq[c].ForEach([&](uint64_t key, uint64_t cnt) {
      const uint64_t idx = HistogramBin(static_cast<int64_t>(key), mn, mx, B);
      footer.col_hists[(static_cast<size_t>(c) * B) + idx] += cnt;
    });
  }
  // Write the inline footer at the end of data. The serialized
  // format_version is 1 (original layout) or 2 (adds crc_data/crc_footer);
  // it is NOT the version tag of the optional sections appended below.
  // Base fields, all big-endian: schema_version(8) + format_version(4) +
  // row_group_count(4) + column_count(2) + key_column_index(2) +
  // key_column_type(1) + zone_map_present(1) + generation(8) +
  // row_counts (row_group_count * 2) + column_offsets (row_group_count *
  // column_count * 4) + [group_min_keys + group_max_keys (row_group_count *
  // 8 each, if zone map present)] + encodings (rg*col bytes) +
  // params (rg*col * 4). These are followed by the optional sections appended
  // below (column stats, all-column zone maps, bloom, per-RG sums, HLL, hash
  // index, null bitmaps, extended stats, inverted/xor8/PGM, ...), then the
  // format_version-2 CRC fields when present, and finally footer_size(4).
  size_t footer_start = data.size();
  // Read per call (see kNoNewSchemes): a function-local static would latch
  // the first build's answer, silently ignoring later setenv toggles.
  const bool kNoCrc =
      ::tinylamb::platform::GetEnv("TINYLAMB_NO_CRC") != nullptr;
  footer.format_version = kNoCrc ? 1U : 2U;
  AppendBE64(data, footer.schema_version);
  AppendBE32(data, footer.format_version);
  AppendBE32(data, footer.row_group_count);
  AppendBE16(data, footer.column_count);
  AppendBE16(data, footer.key_column_index);
  data.push_back(static_cast<char>(
      static_cast<uint8_t>(sc.GetColumn(footer.key_column_index).Type())));
  data.push_back(static_cast<char>(footer.zone_map_present ? 1 : 0));
  footer.generation = run.Generation();
  AppendBE64(data, footer.generation);
  for (uint16_t rc : footer.row_counts) {
    AppendBE16(data, rc);
  }
  for (uint32_t off : footer.column_offsets) {
    AppendBE32(data, off);
  }
  if (footer.zone_map_present) {
    for (int64_t mn : footer.group_min_keys) {
      AppendBE64(data, static_cast<uint64_t>(mn));
    }
    for (int64_t mx : footer.group_max_keys) {
      AppendBE64(data, static_cast<uint64_t>(mx));
    }
  }
  for (uint8_t enc : footer.encodings) {
    data.push_back(static_cast<char>(enc));
  }
  for (uint32_t prm : footer.params) {
    AppendBE32(data, prm);
  }
  data.push_back(static_cast<char>(footer.col_stats_present ? 1 : 0));
  if (footer.col_stats_present) {
    for (slot_t c = 0; c < footer.column_count; ++c) {
      data.push_back(static_cast<char>(footer.col_sum_valid[c]));
      AppendBE64(data, footer.col_counts[c]);
      AppendBE64(data, static_cast<uint64_t>(footer.col_sums[c]));
    }
  }
  // All-column zone maps (v6): [present u8][rg*col*(min 8B + max 8B)] BE.
  data.push_back(static_cast<char>(footer.all_zm_present ? 1 : 0));
  if (footer.all_zm_present) {
    for (size_t i = 0; i < footer.all_zone_mins.size(); ++i) {
      AppendBE64(data, static_cast<uint64_t>(footer.all_zone_mins[i]));
      AppendBE64(data, static_cast<uint64_t>(footer.all_zone_maxs[i]));
    }
  }
  // Bloom filters (v7): [present u8][rg*col × u64 BE].
  data.push_back(static_cast<char>(footer.bloom_present ? 1 : 0));
  if (footer.bloom_present) {
    for (uint64_t bloom_bits : footer.rg_blooms) {
      AppendBE64(data, bloom_bits);
    }
  }
  // Per-RG partial sums: [present u8][rg*col × i64 BE].
  data.push_back(static_cast<char>(footer.rg_sums_present ? 1 : 0));
  if (footer.rg_sums_present) {
    for (int64_t sv : footer.rg_sums) {
      AppendBE64(data, static_cast<uint64_t>(sv));
    }
  }
  // HLL sketches (v8): [present u8][rg*col*64B].
  data.push_back(static_cast<char>(footer.hll_present ? 1 : 0));
  if (footer.hll_present) {
    data.insert(data.end(), footer.hll_sketches.begin(),
                footer.hll_sketches.end());
  }
  // Hash index (v9): [present u8][log2 u8][keys i64 LE × size][rows u32 LE ×
  // size].
  data.push_back(static_cast<char>(footer.hash_idx_present ? 1 : 0));
  if (footer.hash_idx_present) {
    data.push_back(static_cast<char>(footer.hash_idx_log2));
    const size_t sz = 1ULL << footer.hash_idx_log2;
    // Explicit LE: the declared format is little-endian (the WASM reader
    // consumes it), but the raw arrays hold NATIVE bytes, so a big-endian
    // host must persist byte-swapped entries. On the LE hosts that run the
    // encoders the whole array is already in wire order and goes out as one
    // contiguous insert (values are byte-swapped identically per element).
    if constexpr (std::endian::native == std::endian::little) {
      const auto* k8 = reinterpret_cast<const char*>(footer.hash_keys.data());
      data.insert(data.end(), k8, k8 + (sz * sizeof(int64_t)));
      const auto* r4 = reinterpret_cast<const char*>(footer.hash_rows.data());
      data.insert(data.end(), r4, r4 + (sz * sizeof(uint32_t)));
    } else {
      for (size_t i = 0; i < sz; ++i) {
        const uint64_t kle =
            htole64(static_cast<uint64_t>(footer.hash_keys[i]));
        const auto* k8 = reinterpret_cast<const char*>(&kle);
        data.insert(data.end(), k8, k8 + 8);
      }
      for (size_t i = 0; i < sz; ++i) {
        const uint32_t rle = htole32(footer.hash_rows[i]);
        const auto* r4 = reinterpret_cast<const char*>(&rle);
        data.insert(data.end(), r4, r4 + 4);
      }
    }
  }
  // Null bitmaps (v11): [present u8][concatenated (RG,col) bitmaps, each
  // ceil(rc/8) bytes in RG-major, col-minor order].
  data.push_back(static_cast<char>(footer.null_present ? 1 : 0));
  if (footer.null_present) {
    data.insert(data.end(), footer.null_bitmaps.begin(),
                footer.null_bitmaps.end());
  }
  // Extended column stats (v12): [flag u8][per col: min i64 + max i64 +
  // null_count u64 + mode i64 + mode_count u64 + HIST_BINS u64] BE. Added
  // after all earlier sections so v11-era readers skip it as an unknown
  // trailing section.
  data.push_back(static_cast<char>(footer.ext_stats_present ? 1 : 0));
  if (footer.ext_stats_present) {
    constexpr int B = Footer::ColumnStats::HIST_BINS;
    for (slot_t c = 0; c < footer.column_count; ++c) {
      AppendBE64(data, static_cast<uint64_t>(footer.col_mins[c]));
      AppendBE64(data, static_cast<uint64_t>(footer.col_maxs[c]));
      AppendBE64(data, footer.col_nulls[c]);
      AppendBE64(data, static_cast<uint64_t>(footer.col_modes[c]));
      AppendBE64(data, footer.col_mode_counts[c]);
      for (int b = 0; b < B; ++b) {
        AppendBE64(
            data,
            footer.col_hists[(static_cast<size_t>(c) * static_cast<size_t>(B)) +
                             static_cast<size_t>(b)]);
      }
    }
  }
  // Inverted secondary index (v13): [present u8][ncell u32 BE] then per cell
  // [g u32 BE][c u32 BE][nval u32 BE] and per posting [value i64 BE][ctype u8]
  // with ctype 0 = array [k u16 BE][rowid u16 BE x k], 1 = bitmap
  // [16 x u64 BE], 2 = run [nr u16 BE][start u16 BE][len u16 BE x nr].
  // Appended after every earlier section so older readers ignore it as
  // trailing bytes. Container choice minimizes serialized bytes per posting.
  data.push_back(static_cast<char>(footer.inv_idx_present ? 1 : 0));
  if (footer.inv_idx_present) {
    AppendBE32(data, static_cast<uint32_t>(footer.inv_index.size()));
    for (const InvertedCell& cell : footer.inv_index) {
      AppendBE32(data, cell.group);
      AppendBE32(data, static_cast<uint32_t>(cell.column));
      AppendBE32(data, static_cast<uint32_t>(cell.postings.size()));
      for (const InvertedPosting& p : cell.postings) {
        AppendBE64(data, static_cast<uint64_t>(p.value));
        // Runs over the sorted row ids.
        uint16_t nruns = 0;
        for (size_t k = 0; k < p.rows.size();) {
          size_t e = k + 1;
          while (e < p.rows.size() && p.rows[e] == p.rows[e - 1] + 1) {
            ++e;
          }
          ++nruns;
          k = e;
        }
        const size_t run_bytes = 2 + (static_cast<size_t>(nruns) * 4);
        const size_t arr_bytes = 2 + (p.rows.size() * 2);
        uint8_t ctype = 1;  // bitmap default
        if (run_bytes <= arr_bytes && run_bytes <= 128) {
          ctype = 2;
        } else if (arr_bytes <= 128) {
          ctype = 0;
        }
        data.push_back(static_cast<char>(ctype));
        if (ctype == 0) {
          AppendBE16(data, static_cast<uint16_t>(p.rows.size()));
          for (uint16_t r : p.rows) {
            AppendBE16(data, r);
          }
        } else if (ctype == 2) {
          AppendBE16(data, nruns);
          for (size_t k = 0; k < p.rows.size();) {
            size_t e = k + 1;
            while (e < p.rows.size() && p.rows[e] == p.rows[e - 1] + 1) {
              ++e;
            }
            AppendBE16(data, p.rows[k]);
            AppendBE16(data, static_cast<uint16_t>(e - k));
            k = e;
          }
        } else {
          std::array<uint64_t, 16> words{};
          for (uint16_t r : p.rows) {
            words[r >> 6] |= (1ULL << (r & 63));
          }
          for (uint64_t w : words) {
            AppendBE64(data, w);
          }
        }
      }
    }
  }
  // Xor8 pre-filter (v14): [present u8][ncell u32 BE] then per cell
  // [g u32 BE][c u32 BE][m u32 BE][seed u32 BE][table m bytes]. Appended
  // after every earlier section so older readers ignore it as trailing bytes.
  data.push_back(static_cast<char>(footer.xor_present ? 1 : 0));
  if (footer.xor_present) {
    AppendBE32(data, static_cast<uint32_t>(footer.xor_cells.size()));
    for (const XorCell& cell : footer.xor_cells) {
      AppendBE32(data, cell.group);
      AppendBE32(data, static_cast<uint32_t>(cell.column));
      AppendBE32(data, static_cast<uint32_t>(cell.table.size()));
      AppendBE32(data, cell.seed);
      data.insert(data.end(), cell.table.begin(), cell.table.end());
    }
  }
  // PGM learned index (v15): [present u8][eps u32 BE][nseg u32 BE] then per
  // segment [key i64 BE][pos u64 BE][slope f64 bits BE]. Trailing section.
  data.push_back(static_cast<char>(footer.pgm_present ? 1 : 0));
  if (footer.pgm_present) {
    AppendBE32(data, footer.pgm_eps);
    AppendBE32(data, static_cast<uint32_t>(footer.pgm_segments.size()));
    for (const PgmSegment& s : footer.pgm_segments) {
      AppendBE64(data, static_cast<uint64_t>(s.key));
      AppendBE64(data, s.pos);
      uint64_t bits = 0;
      static_assert(sizeof(bits) == sizeof(s.slope));
      memcpy(&bits, &s.slope, sizeof(bits));
      AppendBE64(data, bits);
    }
  }
  if (footer.format_version >= 2) {
    footer.crc_data = Crc32cOf(data.data(), footer_start);
    AppendBE32(data, footer.crc_data);
    const size_t footer_len_no_crc = data.size() - footer_start;
    footer.crc_footer = Crc32cOf(data.data() + footer_start, footer_len_no_crc);
    AppendBE32(data, footer.crc_footer);
  }
  // Footer offsets are uint32: the per-row hash-index section alone can add
  // ~48 B/row, so a huge run can push the FOOTER (not the data region, which
  // the per-row-group guard above rejects) past 4 GiB. A wrapped footer_size
  // then misparses every reader's data_end. Return an error, exactly like
  // the data-region cap.
  if (data.size() - footer_start >
      static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
    return StatusError(StatusCode::kCorrupt,
                       "PAX chunk exceeds uint32 footer size limit");
  }
  (void)compress;
  footer.footer_size = static_cast<uint32_t>(data.size() - footer_start);
  AppendBE32(data, footer.footer_size);
  footer.schema_version = sc.SchemaVersion();
  PaxChunk chunk{std::move(data), std::move(footer)};
  chunk.chimp128_metadata_trusted_ = true;
  return chunk;
} catch (const std::exception& error) {
  return StatusError(StatusCode::kCorrupt,
                     std::string("PAX construction failed: ") + error.what());
}

void PaxChunk::BuildRowCountPrefix() {
  rg_prefix_.clear();
  if (footer_.row_counts.size() < footer_.row_group_count) {
    return;
  }
  rg_prefix_.reserve(static_cast<size_t>(footer_.row_group_count) + 1);
  rg_prefix_.push_back(0);
  uint64_t total = 0;
  for (uint32_t i = 0; i < footer_.row_group_count; ++i) {
    total += footer_.row_counts[i];
    rg_prefix_.push_back(total);
  }
}

void PaxChunk::BuildNullBitmapSummary() {
  footer_.null_summary_valid = false;
  footer_.null_any = false;
  footer_.null_uniform_groups = 0;
  footer_.null_uniform_stride = 0;
  null_rg_offsets_.clear();
  if (!footer_.null_present) {
    footer_.null_summary_valid = true;
    return;
  }
  if (footer_.row_counts.size() < footer_.row_group_count) {
    return;
  }
  uint64_t total = 0;
  uint64_t first_stride = 0;
  uint32_t uniform_groups = 0;
  bool still_uniform = true;
  for (uint32_t g = 0; g < footer_.row_group_count; ++g) {
    const uint64_t stride =
        static_cast<uint64_t>(footer_.column_count) *
        ((static_cast<uint64_t>(footer_.row_counts[g]) + 7U) / 8U);
    total += stride;
    if (g == 0) {
      first_stride = stride;
      uniform_groups = 1;
    } else if (still_uniform && stride == first_stride) {
      ++uniform_groups;
    } else {
      still_uniform = false;
    }
  }
  if (total != footer_.null_bitmaps.size()) {
    return;
  }
  footer_.null_uniform_groups = uniform_groups;
  footer_.null_uniform_stride = first_stride;
  // The per-group byte offsets into null_bitmaps, so CellNullBits resolves
  // a (group, column) cell in O(1). The uniform-stride fast path in
  // RgColNullBits only covers the leading run of equal-size groups; this
  // prefix covers every group once the layout is proven consistent.
  null_rg_offsets_.assign(footer_.row_group_count, 0);
  uint64_t bitmap_off = 0;
  for (uint32_t g = 0; g < footer_.row_group_count; ++g) {
    null_rg_offsets_[g] = bitmap_off;
    bitmap_off += static_cast<uint64_t>(footer_.column_count) *
                  ((static_cast<uint64_t>(footer_.row_counts[g]) + 7U) / 8U);
  }
  for (uint8_t byte : footer_.null_bitmaps) {
    if (byte != 0) {
      footer_.null_any = true;
      break;
    }
  }
  footer_.null_summary_valid = true;
}

void PaxChunk::BuildFsstDirs() {
  fsst_meta_index_.clear();
  fsst_meta_.clear();
  fsst_symbol_offsets_.clear();
  fsst_symbol_lengths_.clear();
  const size_t cells =
      static_cast<size_t>(footer_.row_group_count) * footer_.column_count;
  if (cells == 0 || footer_.column_count == 0 ||
      footer_.row_counts.size() < footer_.row_group_count ||
      footer_.column_offsets.size() < cells ||
      footer_.encodings.size() < cells || footer_.params.size() < cells ||
      cells >= std::numeric_limits<uint32_t>::max() ||
      cells > data_.size() + 1) {
    return;
  }
  size_t fsst_cells = 0;
  for (size_t i = 0; i < cells; ++i) {
    if (footer_.encodings[i] == static_cast<uint8_t>(Scheme::kFsst)) {
      ++fsst_cells;
    }
  }
  if (fsst_cells == 0) {
    return;
  }
  fsst_meta_index_.assign(cells + 1, 0);
  fsst_meta_.reserve(fsst_cells);
  const size_t data_end =
      data_.size() > static_cast<size_t>(footer_.footer_size) + 4
          ? data_.size() - footer_.footer_size - 4
          : 0;
  if (data_end == 0) {
    return;
  }
  for (size_t i = 0; i < cells; ++i) {
    fsst_meta_index_[i] = static_cast<uint32_t>(fsst_meta_.size());
    if (footer_.encodings[i] != static_cast<uint8_t>(Scheme::kFsst)) {
      continue;
    }
    const auto g = static_cast<uint32_t>(i / footer_.column_count);
    const auto c = static_cast<uint32_t>(i % footer_.column_count);
    const uint16_t n = footer_.row_counts[g];
    if (n == 0) {
      continue;
    }
    const size_t off = footer_.column_offsets[i];
    if (off > data_end) {
      continue;
    }
    const char* region = data_.data() + off;
    const char* region_end = RegionEndAt(footer_, g, c, data_);
    if (region_end == nullptr || region_end < region) {
      continue;
    }
    const auto region_len = static_cast<size_t>(region_end - region);
    if (region_len < 6) {
      continue;
    }
    const uint16_t nsym = ReadBE16(region);
    if (nsym > 256) {
      continue;
    }
    const uint32_t tsl = ReadBE32(region + 2);
    const size_t symbol_start = fsst_symbol_offsets_.size();
    size_t p = 6;
    bool valid = true;
    for (uint16_t s = 0; s < nsym; ++s) {
      if (p >= region_len) {
        valid = false;
        break;
      }
      const auto slen = static_cast<uint8_t>(region[p++]);
      if (slen > region_len - p) {
        valid = false;
        break;
      }
      fsst_symbol_offsets_.push_back(static_cast<uint32_t>(p));
      fsst_symbol_lengths_.push_back(slen);
      p += slen;
    }
    const size_t table_bytes = static_cast<size_t>(n) * 4;
    if (valid && table_bytes > region_len - p) {
      valid = false;
    }
    if (valid) {
      p += table_bytes;
    }
    if (valid && tsl > region_len - p) {
      valid = false;
    }
    if (valid) {
      uint32_t previous = 0;
      for (uint16_t row = 0; row < n; ++row) {
        const uint32_t current =
            ReadBE32(region + p - table_bytes + (static_cast<size_t>(row) * 4));
        if (current > tsl || (row != 0 && current < previous)) {
          valid = false;
          break;
        }
        previous = current;
      }
    }
    if (!valid || p > std::numeric_limits<uint32_t>::max() ||
        symbol_start > std::numeric_limits<uint32_t>::max()) {
      fsst_symbol_offsets_.resize(symbol_start);
      fsst_symbol_lengths_.resize(symbol_start);
      continue;
    }
    FsstDecodeMeta meta;
    meta.symbol_index = static_cast<uint32_t>(symbol_start);
    meta.offset_table = static_cast<uint32_t>(p - table_bytes);
    meta.stream = static_cast<uint32_t>(p);
    meta.stream_len = tsl;
    meta.symbol_count = nsym;
    meta.row_count = n;
    meta.valid = true;
    fsst_meta_.push_back(meta);
  }
  fsst_meta_index_[cells] = static_cast<uint32_t>(fsst_meta_.size());
}

// Is this scheme one whose values are worth PRE-DECODING for the row-at-a-time
// scan path?
//
// The cache exists so a sequential scan reads an array instead of re-entering
// Int64AtFast once per VALUE (a ~50-way switch dispatch per value, which
// profiled at ~35% of a full scan). Which schemes QUALIFY is a separate
// question from whether they decode, and the two exclusions are both about
// waste rather than correctness:
//
//   * kPlain and kConst are already a single load (or a single constant) in
//     Int64AtFast, so caching them would spend 8 B/value of RAM to replace a
//     load that is already free -- and these are the schemes a chunk falls
//     back to, so it is exactly the common case that would bloat.
//   * kFsst is a VARCHAR codec. Its region has no int64 interpretation,
//     and asking DecodeInt64ColumnRg to read one is at best wasted work and at
//     worst a throw -- and a throw here clears the WHOLE cache, so it would
//     silently disable the fast path for every other column in the chunk.
//
// Everything else is admitted, including the double codecs (kAlp, kChimp128):
// ReadRowIntoImpl consumes a cached cell by reinterpreting the int64 bits as a
// double, which is byte for byte what the uncached path does with Int64AtFast's
// result, so caching them is consistent, not a new semantic. The consumer
// additionally gates on the declared column type, so a cell cached for a
// column the caller never reads as int64 is simply unused.
namespace {

bool DecodableIntCacheScheme(Scheme scheme) {
  switch (scheme) {
    case Scheme::kPlain:
    case Scheme::kConst:
    case Scheme::kFsst:
      return false;
    default:
      return true;
  }
}

}  // namespace

std::span<const int64_t> PaxChunk::DecodedIntCell(slot_t col,
                                                  uint32_t group) const {
  const size_t index =
      (static_cast<size_t>(group) * footer_.column_count) + col;
  if (group >= footer_.row_counts.size() || index >= footer_.encodings.size() ||
      !DecodableIntCacheScheme(static_cast<Scheme>(footer_.encodings[index]))) {
    return {};
  }
  const size_t rows = footer_.row_counts[group];
  std::scoped_lock lock(decoded_cells_->mutex);
  auto& cells = decoded_cells_->cells;
  if (const auto it = cells.find(index); it != cells.end()) {
    return it->second;
  }
  constexpr size_t kBudget = size_t{1} << 20;
  const size_t remaining =
      decoded_cells_->values < kBudget ? kBudget - decoded_cells_->values : 0;
  if (rows == 0 || rows > remaining) {
    return {};
  }
  std::vector<int64_t> decoded(rows);
  try {
    DecodeInt64ColumnRg(col, group, decoded.data());
  } catch (const std::out_of_range&) {
    return {};
  }
  auto it = cells.emplace(index, std::move(decoded)).first;
  decoded_cells_->values += rows;
  return it->second;
}

int PaxChunk::ResolveRowGroup(size_t global_row_index, uint32_t* g_out,
                              uint32_t* local_out) const {
  if (rg_prefix_.empty()) {
    return 1;  // inconsistent footer: caller fails closed
  }
  if (global_row_index >= rg_prefix_.back()) {
    return 2;
  }
  // The row lives in the group whose [prefix[g], prefix[g+1]) contains it.
  // Small chunk counts walk linearly: this sits on the per-row read path,
  // where the linear scan beats binary search up to a few dozen groups.
  // Both variants skip zero-row groups (equal consecutive prefix entries).
  if (rg_prefix_.size() <= 32) {
    for (size_t i = 0; i + 1 < rg_prefix_.size(); ++i) {
      if (global_row_index < rg_prefix_[i + 1]) {
        *g_out = static_cast<uint32_t>(i);
        *local_out = static_cast<uint32_t>(global_row_index - rg_prefix_[i]);
        return 0;
      }
    }
    return 2;
  }
  const auto it =
      std::upper_bound(rg_prefix_.begin(), rg_prefix_.end(), global_row_index);
  const uint32_t g = static_cast<uint32_t>(it - rg_prefix_.begin()) - 1;
  *g_out = g;
  *local_out = static_cast<uint32_t>(global_row_index - rg_prefix_[g]);
  return 0;
}

namespace {

size_t ChunkDataEnd(const PaxChunk::Footer& f, const std::vector<char>& data) {
  return (data.size() > static_cast<size_t>(f.footer_size) + 4)
             ? data.size() - f.footer_size - 4
             : 0;
}

bool ComputeGroupNullLayout(const PaxChunk::Footer& f, uint32_t g,
                            size_t* null_base, size_t* null_bytes) {
  if (!f.null_present ||
      f.row_counts.size() < static_cast<size_t>(f.row_group_count) ||
      g >= f.row_counts.size()) {
    return false;
  }
  const uint32_t cc = f.column_count;
  size_t off = 0;
  for (uint32_t gg = 0; gg < g; ++gg) {
    off += static_cast<size_t>(cc) *
           static_cast<size_t>((f.row_counts[gg] + 7U) / 8U);
  }
  *null_base = off;
  *null_bytes = static_cast<size_t>((f.row_counts[g] + 7U) / 8U);
  return true;
}

bool ResolveCellRegionSpan(const PaxChunk::Footer& f, size_t off_idx,
                           size_t data_end, const std::vector<char>& data,
                           const char** region_out,
                           const char** region_end_out) {
  if (off_idx >= f.column_offsets.size() || off_idx >= f.encodings.size() ||
      off_idx >= f.params.size()) {
    return false;
  }
  const size_t off = f.column_offsets[off_idx];
  if (off > data_end) {
    return false;
  }
  const char* region = data.data() + off;
  const char* region_end = nullptr;
  if (off_idx + 1 < f.column_offsets.size() &&
      f.column_offsets[off_idx + 1] <= data_end) {
    const size_t succ = f.column_offsets[off_idx + 1];
    region_end = (succ > off) ? data.data() + succ : region;
  } else {
    region_end = (data_end > 0) ? data.data() + data_end : region;
  }
  *region_out = region;
  *region_end_out = region_end;
  return true;
}

inline void SetSlotIntOrDouble(ValueType vt, int64_t raw, Value* slot) {
  if (vt == ValueType::kDouble) {
    double d = NAN;
    const auto bits = static_cast<uint64_t>(raw);
    memcpy(&d, &bits, sizeof(d));
    slot->SetDouble(d);
  } else {
    slot->SetInt64(raw);
  }
}

Status DecodeAndAssignCell(ValueType vt, const char* region,
                           const char* region_end, Scheme s, uint32_t prm,
                           uint16_t rc, uint32_t loc,
                           const FsstDecodeView* fsst, Value* slot) {
  if (vt == ValueType::kInt64 || vt == ValueType::kDouble) {
    SetSlotIntOrDouble(vt, Int64AtFast(region, s, prm, rc, loc, region_end),
                       slot);
    return Status::kSuccess;
  }
  if (vt == ValueType::kVarChar) {
    Value tv = VarcharRegionAt(region, s, prm, rc, loc, region_end, fsst);
    if (tv.IsNull()) {
      return Status::kCorruption;
    }
    slot->SetString(tv.MoveString());
    return Status::kSuccess;
  }
  return Status::kCorruption;
}

// Bulk-decode one (row group, varchar column): fills `out` with rc strings in
// group-local row order (null cells stay empty strings to keep alignment).
// Shared by FillVarcharGroupCache; mirrors the per-row decoder's extent
// checks and fails closed on any anomaly.
bool DecodeVarcharColumnRgInto(const PaxChunk& chunk, uint32_t g, slot_t c,
                               std::vector<std::string>* out) {
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (g >= f.row_group_count || g >= f.row_counts.size()) {
    return false;
  }
  const size_t off_idx =
      (static_cast<size_t>(g) * static_cast<size_t>(f.column_count)) + c;
  if (off_idx >= f.column_offsets.size() || off_idx >= f.encodings.size() ||
      off_idx >= f.params.size()) {
    return false;
  }
  const char* region = RegionStartAt(f, g, c, chunk.Data(), 0);
  if (region == nullptr) {
    return false;
  }
  const char* region_end = nullptr;
  if (off_idx + 1 < f.column_offsets.size()) {
    region_end = RegionEndAt(f, g, c, chunk.Data());
    if (region_end == nullptr || region_end <= region) {
      region_end = region;
    }
  } else if (const size_t trailer = static_cast<size_t>(f.footer_size) + 4;
             chunk.Data().size() > trailer) {
    region_end = chunk.Data().data() + chunk.Data().size() - trailer;
  } else {
    region_end = region;
  }
  const auto s = static_cast<Scheme>(f.encodings[off_idx]);
  const uint32_t prm = f.params[off_idx];
  const uint16_t rc = f.row_counts[g];
  out->resize(rc);
  const FsstDecodeView fsst = chunk.FsstViewAt(off_idx);
  for (uint32_t i = 0; i < rc; ++i) {
    if (CellIsNull(f, g, c, i)) {
      continue;  // placeholder ""
    }
    Value tv = VarcharRegionAt(region, s, prm, rc, i, region_end, &fsst);
    if (tv.type != ValueType::kVarChar) {
      // Unknown/corrupt scheme: VarcharRegionAt returns a null Value on its
      // default arm, whereas legitimate NULLs were filtered by CellIsNull
      // above. Abort the bulk cache fill instead of throwing from MoveString.
      return false;
    }
    (*out)[i] = tv.MoveString();
  }
  return true;
}

// Refresh a sequential-scan varchar cache for row group `g`. Only full
// success marks the cache valid; partial state is never observable.
// Serve per-row decodes until the reader has walked this many rows of one
// group; only then pay the whole-group bulk fill. Short range seeks (a few
// rows per seek) must not trade a handful of restart replays for a full
// 1024-row column decode.
constexpr uint32_t kVarcharCacheMinRows = 256;

void FillVarcharGroupCache(uint32_t g, const Schema& sc,
                           PaxChunk::VarcharGroupCache* cache,
                           const PaxChunk& chunk) {
  cache->valid = false;
  cache->group = g;
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (f.row_counts.size() < static_cast<size_t>(f.row_group_count)) {
    return;
  }
  if (sc.ColumnCount() < f.column_count) {
    return;
  }
  cache->by_col.assign(f.column_count, {});
  for (slot_t c = 0; c < f.column_count; ++c) {
    if (!cache->IsColumnSelected(c)) {
      continue;
    }
    const ValueType vt = sc.GetColumn(c).Type();
    if (vt == ValueType::kInt64 || vt == ValueType::kDouble) {
      continue;
    }
    if (!DecodeVarcharColumnRgInto(chunk, g, c, &cache->by_col[c])) {
      return;
    }
  }
  cache->valid = true;
}

// Flip resolved kind-2 int/double cursors to kind 1 by bulk-decoding each
// whole group column once. Runs under the same rows_seen amortization gate
// as the varchar fill: short range seeks must not pay a full-column decode
// for a handful of rows. The decode goes through the validated public
// DecodeInt64ColumnRg (the one-bulk-decoder contract the random-access
// Int64RegionAt is tested to match cell for cell), so a flipped column
// serves values identical to the kind-2 branch it replaces; any anomaly
// leaves that column on kind 2 and it keeps decoding per row.
void FillIntSeqCursors(const PaxChunk& chunk,
                       PaxChunk::VarcharGroupCache* cache) {
  const PaxChunk::Footer& f = chunk.GetFooter();
  cache->int_by_col.resize(f.column_count);
  const uint16_t rc = cache->seq_rc;
  if (rc == 0) {
    return;
  }
  const size_t cols = std::min<size_t>(cache->seq_cols.size(), f.column_count);
  for (size_t c = 0; c < cols; ++c) {
    PaxChunk::VarcharGroupCache::SeqCol& cur = cache->seq_cols[c];
    if (cur.kind != 2) {
      continue;
    }
    std::vector<int64_t>& vals = cache->int_by_col[c];
    vals.resize(rc);
    bool decoded = true;
    try {
      chunk.DecodeInt64ColumnRg(static_cast<slot_t>(c), cache->seq_group,
                                vals.data());
    } catch (...) {
      decoded = false;  // hostile footer: keep the per-row decoder
    }
    if (!decoded) {
      continue;
    }
    cur.vals = vals.data();
    cur.span = rc;
    cur.kind = 1;
  }
}

}  // namespace

Status PaxChunk::ReadRowInto(size_t global_row_index, const Schema& sc,
                             Row* row_out) const {
  return ReadRowIntoImpl(global_row_index, sc, nullptr, row_out);
}

Status PaxChunk::ReadRowIntoCached(size_t global_row_index, const Schema& sc,
                                   VarcharGroupCache* cache,
                                   Row* row_out) const {
  return ReadRowIntoImpl(global_row_index, sc, cache, row_out);
}

Status PaxChunk::ReadRowIntoImpl(size_t global_row_index, const Schema& sc,
                                 VarcharGroupCache* cache, Row* row_out) const {
  if (row_out == nullptr) {
    return Status::kCorruption;
  }
  // The decode loop indexes sc.GetColumn(c) for every footer column; a
  // schema shorter than the chunk would read out of bounds (version-skew
  // between chunk and schema). ReadColumnValue carries the same guard.
  if (sc.ColumnCount() < footer_.column_count) {
    return Status::kCorruption;
  }
  // Sequential fast path: the group's per-column cursors are already
  // resolved, so the per-row work reduces to the null-bitmap test plus the
  // value store -- no per-row group resolution, data-area clamp, footer
  // bounds or offset arithmetic (all row-group-invariant). Semantics mirror
  // the legacy loop below branch for branch; the two paths must be kept in
  // lockstep. ResolveSeqCursors is fail-closed: on any anomaly the cursors
  // stay unresolved and every row keeps taking the legacy path.
  if (cache != nullptr && cache->seq_ready &&
      global_row_index >= cache->seq_lo && global_row_index < cache->seq_hi) {
    // Varchar fill timing must match the legacy path exactly, or short
    // sweeps that never reach kVarcharCacheMinRows would regress to per-row
    // restart-chain replays.
    ++cache->rows_seen;
    if (cache->seq_fill_pending && cache->rows_seen >= kVarcharCacheMinRows) {
      if (!cache->valid) {
        FillVarcharGroupCache(cache->seq_group, sc, cache, *this);
        if (!cache->valid) {
          cache->rows_seen = 0;
        }
      }
      if (!cache->seq_int_filled) {
        FillIntSeqCursors(*this, cache);
        cache->seq_int_filled = true;
      }
      if (cache->valid && cache->seq_int_filled) {
        cache->seq_fill_pending = false;
      }
    }
    const auto loc = static_cast<uint32_t>(global_row_index - cache->seq_lo);
    row_out->values_.resize(footer_.column_count);
    for (slot_t c = 0; c < footer_.column_count; ++c) {
      VarcharGroupCache::SeqCol& cur = cache->seq_cols[c];
      Value& slot = row_out->values_[c];
      if (cur.kind == 0) {
        if (!slot.IsNull()) {
          slot = Value();
        }
        continue;
      }
      if (cur.has_null_bits &&
          ((cur.null_bits[loc >> 3] >> (7U - (loc & 7U))) & 1U) != 0) {
        if (!slot.IsNull()) {
          slot = Value();
        }
        continue;
      }
      if (cur.kind == 1) {
        if (cur.is_double) {
          double d = NAN;
          const auto bits = static_cast<uint64_t>(cur.vals[loc]);
          memcpy(&d, &bits, sizeof(d));
          slot.SetDouble(d);
        } else {
          slot.SetInt64(cur.vals[loc]);
        }
        continue;
      }
      if (cur.kind == 2) {
        const auto bits = static_cast<uint64_t>(
            Int64AtFast(cur.region, cur.scheme, cur.prm, cache->seq_rc, loc,
                        cur.region_end));
        if (cur.is_double) {
          double d = NAN;
          memcpy(&d, &bits, sizeof(d));
          slot.SetDouble(d);
        } else {
          slot.SetInt64(static_cast<int64_t>(bits));
        }
        continue;
      }
      // kind == 3 (varchar): serve from the whole-group cache once the bulk
      // fill has landed, replay the per-row decoder otherwise.
      if (cache->valid && loc < cache->by_col[c].size()) {
        slot.CopyFromStringView(cache->by_col[c][loc]);
        continue;
      }
      Value tv = VarcharRegionAt(cur.region, cur.scheme, cur.prm, cache->seq_rc,
                                 loc, cur.region_end, &cur.fsst);
      if (tv.IsNull()) {
        // VarcharRegionAt's default arm returns a null Value only for an
        // unknown scheme (e.g. an int64-encoded cell declared varchar);
        // legitimate NULLs were already filtered by the null bitmap above.
        // Surface the corruption instead of emitting a silent NULL.
        return Status::kCorruption;
      }
      slot.SetString(tv.MoveString());
    }
    return Status::kSuccess;
  }
  // Find the row group and local row index. The prefix table turns the old
  // O(row_group_count) walk into an O(log n) search; it is unavailable only
  // for the hand-built short-row_counts footer, which keeps the old
  // kCorruption verdict.
  uint32_t g = 0;
  uint32_t local = 0;
  if (footer_.row_group_count == 1) {
    if (rg_prefix_.empty()) {
      return Status::kCorruption;
    }
    if (global_row_index >= rg_prefix_.back()) {
      return Status::kNotExists;
    }
    local = static_cast<uint32_t>(global_row_index);
  } else {
    const int res = ResolveRowGroup(global_row_index, &g, &local);
    if (res == 1) {
      return Status::kCorruption;
    }
    if (res == 2) {
      return Status::kNotExists;
    }
  }
  const uint16_t rc = footer_.row_counts[g];
  // Hoisted per-call state: the data-area end (the span clamp needs it for
  // every cell) and this row group's null-bitmap base (a per-cell null test
  // would otherwise walk all preceding groups every cell; the base depends
  // only on g).
  const size_t data_end = ChunkDataEnd(footer_, data_);
  size_t null_base = 0;
  size_t null_bytes = 0;
  const bool null_ok =
      ComputeGroupNullLayout(footer_, g, &null_base, &null_bytes);
  // Sequential-scan cache: decode this group's varchar columns once the
  // reader has walked enough rows for the bulk fill to amortize; on anomaly
  // the cache stays invalid and rows fall back to the per-row decoder below
  // (fail closed; the fill retries after another kVarcharCacheMinRows rows).
  if (cache != nullptr) {
    if (cache->group != g) {
      cache->group = g;
      cache->valid = false;
      cache->rows_seen = 0;
      cache->seq_ready = false;
    }
    ++cache->rows_seen;
    if (!cache->seq_ready) {
      const Status seq_status = ResolveSeqCursors(g, sc, cache);
      if (seq_status != Status::kSuccess) {
        return seq_status;
      }
    }
    if (cache->seq_fill_pending && cache->rows_seen >= kVarcharCacheMinRows) {
      if (!cache->valid) {
        FillVarcharGroupCache(g, sc, cache, *this);
        if (!cache->valid) {
          cache->rows_seen = 0;
        }
      }
      if (!cache->seq_int_filled) {
        FillIntSeqCursors(*this, cache);
        cache->seq_int_filled = true;
      }
      if (cache->valid && cache->seq_int_filled) {
        cache->seq_fill_pending = false;
      }
    }
  }
  // One exact-size allocation: the per-column decode writes slots in place
  // (Value::SetInt64/SetDouble/SetString) instead of growing the vector and
  // move-constructing every value past its final address.
  row_out->values_.resize(footer_.column_count);
  for (slot_t c = 0; c < footer_.column_count; ++c) {
    Value& slot = row_out->values_[c];
    if (cache != nullptr && !cache->IsColumnSelected(c)) {
      if (!slot.IsNull()) {
        slot = Value();
      }
      continue;
    }
    const size_t off_idx = (g * footer_.column_count) + c;
    const ValueType vt = sc.GetColumn(c).Type();
    const auto decoded = (vt == ValueType::kInt64 || vt == ValueType::kDouble)
                             ? DecodedIntCell(c, g)
                             : std::span<const int64_t>{};
    if (local < decoded.size()) {
      const size_t null_byte =
          null_base + (static_cast<size_t>(c) * null_bytes) + (local >> 3);
      const bool is_null =
          null_ok &&
          (null_byte >= footer_.null_bitmaps.size() ||
           ((static_cast<unsigned>(footer_.null_bitmaps[null_byte]) >>
             (7U - (local & 7U))) &
            1U) != 0);
      Value& cached_slot = row_out->values_[c];
      if (is_null) {
        cached_slot = Value();
      } else {
        SetSlotIntOrDouble(vt, decoded[local], &cached_slot);
      }
      continue;
    }
    const char* region = nullptr;
    const char* region_end = nullptr;
    if (!ResolveCellRegionSpan(footer_, off_idx, data_end, data_, &region,
                               &region_end)) {
      return Status::kCorruption;
    }
    const auto s = static_cast<Scheme>(footer_.encodings[off_idx]);
    const uint32_t prm = footer_.params[off_idx];
    bool is_null = false;
    if (null_ok) {
      const size_t byte_idx =
          null_base + (static_cast<size_t>(c) * null_bytes) + (local >> 3);
      is_null =
          byte_idx >= footer_.null_bitmaps.size() ||
          (((footer_.null_bitmaps[byte_idx] >> (7 - (local & 7))) & 1) != 0);
    }
    if (is_null) {
      slot = Value();
      continue;
    }
    if (vt == ValueType::kVarChar && cache != nullptr && cache->valid &&
        local < cache->by_col[c].size()) {
      slot.CopyFromStringView(cache->by_col[c][local]);
      continue;
    }
    const FsstDecodeView fsst_view =
        (vt == ValueType::kVarChar) ? FsstViewAt(off_idx) : FsstDecodeView{};
    RETURN_IF_FAIL(DecodeAndAssignCell(vt, region, region_end, s, prm, rc,
                                       local, &fsst_view, &slot));
  }
  return Status::kSuccess;
}

Status PaxChunk::ResolveSeqCursors(uint32_t g, const Schema& sc,
                                   VarcharGroupCache* cache) const {
  cache->seq_ready = false;
  // Cursor kinds reset to their resolve-time values here; a stale
  // seq_int_filled would keep the flipped kind-1 pointers of the previous
  // group alive past the re-resolve. The deferred fills re-arm with it.
  cache->seq_int_filled = false;
  cache->seq_fill_pending = true;
  const uint32_t cc = footer_.column_count;
  if (g >= footer_.row_counts.size() || rg_prefix_.size() <= g) {
    return Status::kCorruption;
  }
  const uint16_t rc = footer_.row_counts[g];
  const size_t data_end = ChunkDataEnd(footer_, data_);
  size_t null_base = 0;
  size_t null_bytes = 0;
  const bool null_ok =
      ComputeGroupNullLayout(footer_, g, &null_base, &null_bytes);
  if (null_ok && null_base + (static_cast<size_t>(cc) * null_bytes) >
                     footer_.null_bitmaps.size()) {
    return Status::kSuccess;  // unresolved: legacy path keeps the checks
  }
  if (cache->seq_cols.size() != static_cast<size_t>(cc)) {
    cache->seq_cols.resize(cc);
  }
  for (uint32_t c = 0; c < cc; ++c) {
    VarcharGroupCache::SeqCol& cur = cache->seq_cols[c];
    cur = VarcharGroupCache::SeqCol{};
    if (!cache->IsColumnSelected(static_cast<slot_t>(c))) {
      continue;  // kind 0: projection drop
    }
    // Null test per row only when this column's slice carries a set bit; an
    // all-zero slice is pre-collapsed (null-free column).
    if (null_ok) {
      const uint8_t* bits = footer_.null_bitmaps.data() + null_base +
                            (static_cast<size_t>(c) * null_bytes);
      uint8_t any = 0;
      for (size_t i = 0; i < null_bytes; ++i) {
        any |= bits[i];
      }
      if (any != 0) {
        cur.has_null_bits = true;
        cur.null_bits = bits;
      }
    }
    const ValueType vt = sc.GetColumn(c).Type();
    const bool is_num = (vt == ValueType::kInt64 || vt == ValueType::kDouble);
    cur.is_double = (vt == ValueType::kDouble);
    const auto decoded = is_num ? DecodedIntCell(static_cast<slot_t>(c), g)
                                : std::span<const int64_t>{};
    if (!decoded.empty()) {
      cur.kind = 1;
      cur.vals = decoded.data();
      cur.span = rc;
      continue;
    }
    const size_t off_idx = (static_cast<size_t>(g) * cc) + c;
    const char* region = nullptr;
    const char* region_end = nullptr;
    if (!ResolveCellRegionSpan(footer_, off_idx, data_end, data_, &region,
                               &region_end)) {
      return Status::kCorruption;
    }
    cur.kind = is_num ? uint8_t{2} : uint8_t{3};
    cur.region = region;
    cur.region_end = region_end;
    cur.scheme = static_cast<Scheme>(footer_.encodings[off_idx]);
    cur.prm = footer_.params[off_idx];
    cur.off_idx = off_idx;
    if (!is_num) {
      cur.fsst = FsstViewAt(off_idx);
    }
  }
  cache->seq_group = g;
  cache->seq_lo = rg_prefix_[g];
  cache->seq_hi = cache->seq_lo + rc;
  cache->seq_rc = rc;
  cache->seq_ready = true;
  return Status::kSuccess;
}

StatusOr<Row> PaxChunk::ReadRow(size_t global_row_index,
                                const Schema& sc) const {
  Row row;
  const Status status = ReadRowInto(global_row_index, sc, &row);
  if (status != Status::kSuccess) {
    return status;
  }
  return row;
}

namespace {
// Single-column decode for one resolved (row group, local row). Shared by
// ReadColumnValue's multi-group prefix path.
StatusOr<Value> ReadColumnValueIn(const PaxChunk& chunk, uint32_t g,
                                  uint32_t local, uint16_t rc, slot_t col_idx,
                                  const Schema& sc) {
  const PaxChunk::Footer& footer = chunk.GetFooter();
  const size_t off_idx = (g * footer.column_count) + col_idx;
  const char* region = nullptr;
  const char* region_end = nullptr;
  if (!ResolveCellRegionSpan(footer, off_idx,
                             ChunkDataEnd(footer, chunk.Data()), chunk.Data(),
                             &region, &region_end)) {
    return Status::kCorruption;
  }
  if (CellIsNull(footer, g, col_idx, local)) {
    return Value();
  }
  const ValueType vt = sc.GetColumn(col_idx).Type();
  const FsstDecodeView fsst_view = (vt == ValueType::kVarChar)
                                       ? chunk.FsstViewAt(off_idx)
                                       : FsstDecodeView{};
  Value out;
  RETURN_IF_FAIL(DecodeAndAssignCell(
      vt, region, region_end, static_cast<Scheme>(footer.encodings[off_idx]),
      footer.params[off_idx], rc, local, &fsst_view, &out));
  return out;
}
}  // namespace

StatusOr<Value> PaxChunk::ReadColumnValue(size_t global_row_index,
                                          slot_t col_idx,
                                          const Schema& sc) const {
  // Public API: a col_idx past the chunk's column array would index
  // column_offsets/encodings out of bounds before any row lookup happens.
  // Also guard the schema length: sc.GetColumn(col_idx) below reads the
  // column's declared type, and a schema shorter than the chunk (version
  // skew) would index out of bounds.
  if (col_idx >= footer_.column_count || col_idx >= sc.ColumnCount()) {
    return Status::kNotExists;
  }
  // Hand-built footers can declare more row groups than row_counts entries.
  if (footer_.row_counts.size() < footer_.row_group_count) {
    return Status::kCorruption;
  }
  // Decoded-int fast path for the single-group shape (the dominant stored
  // layout): a fully cached cell reads as one load plus the null test,
  // mirroring ReadRowIntoImpl's cached arm. Like the legacy paths, a NULL
  // cell reports null (callers such as the LSM reader's key refresh and the
  // merge join's null-key skip depend on that verdict); the cache itself stores
  // the raw-0 clamped value, so the bitmap gate decides which of the two is
  // served. Partial spans fall through to the region decoders below:
  // Each cached cell contains every local row of the group.
  if (footer_.row_group_count == 1 && !footer_.row_counts.empty()) {
    const ValueType vt = sc.GetColumn(col_idx).Type();
    if (vt == ValueType::kInt64 || vt == ValueType::kDouble) {
      const auto decoded = DecodedIntCell(col_idx, 0);
      const uint16_t rc = footer_.row_counts[0];
      if (global_row_index < decoded.size()) {
        if (footer_.null_present &&
            footer_.row_counts.size() >= footer_.row_group_count) {
          const size_t null_bytes = (static_cast<size_t>(rc) + 7) / 8;
          const size_t null_byte = (static_cast<size_t>(col_idx) * null_bytes) +
                                   (global_row_index >> 3);
          if (null_byte >= footer_.null_bitmaps.size() ||
              ((static_cast<unsigned>(footer_.null_bitmaps[null_byte]) >>
                (7U - (global_row_index & 7))) &
               1U) != 0) {
            return Value();
          }
        }
        const int64_t cached = decoded[global_row_index];
        if (vt == ValueType::kInt64) {
          return Value(cached);
        }
        double d = NAN;
        const auto bits = static_cast<uint64_t>(cached);
        memcpy(&d, &bits, sizeof(d));
        return Value(d);
      }
    }
  }
  // Multi-group chunks resolve via the prefix table (O(log rg) instead of
  // walking every group per row). The single-group shape — the dominant
  // stored layout and a per-row hot path for column scans — falls into the
  // loop below, whose first iteration resolves immediately.
  if (footer_.row_group_count > 1 && !rg_prefix_.empty()) {
    uint32_t g = 0;
    uint32_t local = 0;
    const int res = ResolveRowGroup(global_row_index, &g, &local);
    if (res == 2) {
      return Status::kNotExists;
    }
    if (res == 0) {
      return ReadColumnValueIn(*this, g, local, footer_.row_counts[g], col_idx,
                               sc);
    }
    // res == 1 cannot happen (the guard above keeps the prefix populated).
  }
  size_t cumulative = 0;
  for (uint32_t g = 0; g < footer_.row_group_count; ++g) {
    uint16_t rc = footer_.row_counts[g];
    if (global_row_index < cumulative + rc) {
      size_t local = global_row_index - cumulative;
      const size_t off_idx = (g * footer_.column_count) + col_idx;
      if (off_idx >= footer_.column_offsets.size() ||
          off_idx >= footer_.encodings.size() ||
          off_idx >= footer_.params.size()) {
        return Status::kCorruption;
      }
      // Inlined RegionStartAt/RegionEndAt: this runs once per row, and the
      // two helper calls (each recomputing the data-area end) were a
      // measurable per-row cost in the sanitizer build.
      if (data_.size() <= static_cast<size_t>(footer_.footer_size) + 4) {
        return Status::kCorruption;
      }
      const size_t data_end = data_.size() - footer_.footer_size - 4;
      const size_t off = footer_.column_offsets[off_idx];
      if (off > data_end) {
        return Status::kCorruption;
      }
      const char* region = data_.data() + off;
      const char* region_end = nullptr;
      if (off_idx + 1 < footer_.column_offsets.size()) {
        const size_t succ = footer_.column_offsets[off_idx + 1];
        region_end =
            (succ > off && succ <= data_end) ? data_.data() + succ : region;
      } else {
        region_end = data_.data() + data_end;
      }
      const auto s = static_cast<Scheme>(footer_.encodings[off_idx]);
      const uint32_t prm = footer_.params[off_idx];
      // Inline the null-present early-out: chunks without null bitmaps (the
      // common case) skip the helper call on every row.
      if (footer_.null_present &&
          CellIsNull(footer_, g, static_cast<uint32_t>(col_idx),
                     static_cast<uint32_t>(local))) {
        return Value();
      }
      const ValueType vt = sc.GetColumn(col_idx).Type();
      const FsstDecodeView fsst_view =
          (vt == ValueType::kVarChar) ? FsstViewAt(off_idx) : FsstDecodeView{};
      Value out;
      RETURN_IF_FAIL(DecodeAndAssignCell(vt, region, region_end, s, prm, rc,
                                         static_cast<uint32_t>(local),
                                         &fsst_view, &out));
      return out;
    }
    cumulative += rc;
  }
  return Status::kNotExists;
}

Value PaxChunk::ReadVarcharCellRg(slot_t col, uint32_t g,
                                  uint32_t local) const {
  if (g >= footer_.row_group_count || col >= footer_.column_count ||
      g >= footer_.row_counts.size() || local >= footer_.row_counts[g]) {
    return {};
  }
  const uint32_t rc = footer_.row_counts[g];
  const size_t off_idx = (static_cast<size_t>(g) * footer_.column_count) + col;
  if (off_idx >= footer_.column_offsets.size() ||
      off_idx >= footer_.encodings.size() || off_idx >= footer_.params.size() ||
      data_.size() <= static_cast<size_t>(footer_.footer_size) + 4) {
    return {};
  }
  if (footer_.null_present &&
      CellIsNull(footer_, g, static_cast<uint32_t>(col), local)) {
    return {};
  }
  const size_t data_end = data_.size() - footer_.footer_size - 4;
  const size_t off = footer_.column_offsets[off_idx];
  if (off > data_end) {
    return {};
  }
  const char* region = data_.data() + off;
  const char* region_end =
      (off_idx + 1 < footer_.column_offsets.size() &&
       footer_.column_offsets[off_idx + 1] > off &&
       footer_.column_offsets[off_idx + 1] <= data_end)
          ? data_.data() + footer_.column_offsets[off_idx + 1]
          : data_.data() + data_end;
  const auto s = static_cast<Scheme>(footer_.encodings[off_idx]);
  const uint32_t prm = footer_.params[off_idx];
  const FsstDecodeView fsst_view = FsstViewAt(off_idx);
  return VarcharRegionAt(region, s, prm, rc, local, region_end, &fsst_view);
}

namespace {
// Windowed lower-bound search over global rows [lo, hi] through the
// type-checked row reader. Sets *pos to the first row whose key column is >=
// target. Aborts (false) on null keys or read errors so callers fall back to
// the zone-map path instead of trusting a hostile model.
bool PgmWindowLowerBound(const PaxChunk& chunk, slot_t kci, const Schema& sc,
                         int64_t target, size_t lo, size_t hi, size_t* pos) {
  size_t a = lo, b = hi + 1;
  while (a < b) {
    const size_t mid = a + ((b - a) / 2);
    auto v = chunk.ReadColumnValue(mid, kci, sc);
    if (!v.HasValue() || v.Value().IsNull()) {
      return false;
    }
    if (v.Value().AsInt64() < target) {
      a = mid + 1;
    } else {
      b = mid;
    }
  }
  *pos = a;
  return true;
}
}  // namespace

Status PaxChunk::PointLookup(int64_t key_value, const Schema& sc,
                             size_t* row_index_out) const {
  slot_t kci = footer_.key_column_index;
  if (kci >= footer_.column_count || !IsSignedInt64PushdownColumn(sc, kci) ||
      footer_.key_column_type != static_cast<uint8_t>(ValueType::kInt64)) {
    return Status::kNotImplemented;
  }
  // Fast path: hash index first (O(1), zone-map independent). A hit answers
  // directly and a verified miss may fall through to the zone-map/PGM paths,
  // but kCorruption (e.g. a hash row number past the chunk end in a
  // hand-built footer) must reach the caller: falling back would hide the
  // broken index behind a kNotExists / re-verified kSuccess.
  {
    size_t hidx = 0;
    Status hash_status = HashLookup(key_value, &hidx);
    if (hash_status == Status::kCorruption) {
      return hash_status;
    }
    if (hash_status == Status::kSuccess) {
      *row_index_out = hidx;
      return Status::kSuccess;
    }
  }
  // Learned path: PGM prediction + windowed binary search (log eps probes
  // instead of log n region decodes). Only early-returns on hits; misses
  // fall through to the zone-map path (a lying model must never invent an
  // absence). Skipped when the hash index answered: HashLookup already
  // covers both hits and verified misses there.
  if (!footer_.hash_idx_present && footer_.pgm_present &&
      !footer_.pgm_segments.empty()) {
    const size_t total = TotalRowCount();
    if (total > 0) {
      const uint64_t pred = PgmPredict(footer_, key_value, total);
      const uint64_t slack = static_cast<uint64_t>(footer_.pgm_eps) + 1;
      const size_t lo = (pred > slack) ? pred - slack : 0;
      size_t hi = pred + slack;
      if (hi >= total) {
        hi = total - 1;
      }
      size_t found = 0;
      if (PgmWindowLowerBound(*this, kci, sc, key_value, lo, hi, &found) &&
          found <= hi) {
        auto vv = ReadColumnValue(found, kci, sc);
        if (vv.HasValue() && !vv.Value().IsNull() &&
            vv.Value().AsInt64() == key_value) {
          // Duplicates resolve to the FIRST row (contract shared with
          // LowerBoundIndex / HashLookup). The PGM window can land mid-run,
          // so walk back to the run's head before answering.
          while (found > 0) {
            auto pv = ReadColumnValue(found - 1, kci, sc);
            if (!pv.HasValue() || pv.Value().IsNull() ||
                pv.Value().AsInt64() != key_value) {
              break;
            }
            --found;
          }
          *row_index_out = found;
          return Status::kSuccess;
        }
      }
    }
  }
  // Select the candidate row group. Groups are ascending and disjoint.
  // When the zone map is absent (empty chunk, corrupt footer, or a chunk
  // built before zone maps existed), fall back to scanning every group
  // instead of reporting kNotExists for keys that exist.
  auto probe_group = [&](uint32_t g) -> Status {
    const uint32_t rc = footer_.row_counts[g];
    const size_t off_idx = (g * footer_.column_count) + kci;
    const char* region = RegionStartAt(footer_, g, kci, data_, 0);
    if (region == nullptr) {
      return Status::kCorruption;
    }
    const auto s = static_cast<Scheme>(footer_.encodings[off_idx]);
    const char* reg_end = RegionEndAt(footer_, g, kci, data_);
    uint32_t local = 0;
    if (!RegionLowerBound(region, s, footer_.params[off_idx], rc, key_value,
                          &local, reg_end)) {
      return Status::kNotExists;
    }
    bool hit = false;
    for (; local < rc; ++local) {
      if (CellIsNull(footer_, g, kci, local)) {
        continue;
      }
      hit = Int64RegionAt(region, s, footer_.params[off_idx], rc, local,
                          reg_end) == key_value;
      break;
    }
    if (!hit) {
      return Status::kNotExists;
    }
    size_t cumulative = 0;
    for (uint32_t i = 0; i < g; ++i) {
      cumulative += footer_.row_counts[i];
    }
    *row_index_out = cumulative + local;
    return Status::kSuccess;
  };
  const auto has_backing_arrays = [&]() {
    return footer_.row_counts.size() >= footer_.row_group_count &&
           footer_.column_offsets.size() >=
               static_cast<size_t>(footer_.row_group_count) *
                   footer_.column_count &&
           footer_.encodings.size() >= footer_.column_offsets.size() &&
           footer_.params.size() >= footer_.column_offsets.size();
  };
  bool use_zone_map =
      footer_.zone_map_present &&
      footer_.group_min_keys.size() == footer_.row_group_count &&
      footer_.group_max_keys.size() == footer_.row_group_count;
  if (!use_zone_map) {
    if (!has_backing_arrays()) {
      return Status::kCorruption;
    }
    for (uint32_t g = 0; g < footer_.row_group_count; ++g) {
      const Status st = probe_group(g);
      if (st != Status::kNotExists) {
        return st;
      }
    }
    return Status::kNotExists;
  }
  int64_t candidate = -1;
  {
    size_t lo = 0, hi = footer_.row_group_count;
    while (lo < hi) {
      size_t mid = lo + ((hi - lo) / 2);
      if (footer_.group_max_keys[mid] < key_value) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    if (lo < footer_.row_group_count &&
        footer_.group_min_keys[lo] <= key_value) {
      candidate = static_cast<int64_t>(lo);
    }
  }
  if (candidate < 0) {
    return Status::kNotExists;
  }
  if (!has_backing_arrays()) {
    return Status::kCorruption;
  }
  return probe_group(static_cast<uint32_t>(candidate));
}

StatusOr<Row> PaxChunk::ReadRowByKey(int64_t key_value,
                                     const Schema& sc) const {
  size_t row_index = 0;
  Status st = PointLookup(key_value, sc, &row_index);
  if (st != Status::kSuccess) {
    return st;
  }
  return ReadRow(row_index, sc);
}

bool PaxChunk::RGOverlapsCol(int32_t g, slot_t col, int64_t lo,
                             int64_t hi) const {
  const size_t zi = (static_cast<size_t>(g) * footer_.column_count) + col;
  if (!footer_.all_zm_present || zi >= footer_.all_zone_mins.size() ||
      zi >= footer_.all_zone_maxs.size()) {
    return true;  // safe default when no zone info
  }
  // Zone maps cover NON-NULL values only: an all-NULL cell stores
  // INT64_MAX/INT64_MIN sentinels and would report "no overlap" even though
  // NULL cells decode as raw 0 (the invariant every consumer of this class
  // relies on). A cell with nulls therefore overlaps any range containing 0.
  if (RgColHasNull(footer_, static_cast<uint32_t>(g),
                   static_cast<uint32_t>(col)) &&
      lo <= 0 && 0 <= hi) {
    return true;
  }
  return footer_.all_zone_mins[zi] <= hi && footer_.all_zone_maxs[zi] >= lo;
}

Status PaxChunk::ColumnStats(slot_t col_idx, const Schema& sc,
                             Footer::ColumnStats* out) const {
  // Every sibling array this function indexes must cover col_idx: a
  // hand-built footer can carry mismatched section lengths, and the former
  // col_counts-only gate left col_sum_valid / col_sums / the ext-stats
  // vectors unguarded.
  const auto ci = static_cast<size_t>(col_idx);
  if (!footer_.col_stats_present || col_idx >= footer_.column_count ||
      !IsSignedInt64PushdownColumn(sc, col_idx) ||
      ci >= footer_.col_counts.size() || ci >= footer_.col_sum_valid.size() ||
      ci >= footer_.col_sums.size() || (footer_.col_sum_valid[col_idx] == 0U)) {
    return Status::kNotImplemented;
  }
  out->count = footer_.col_counts[col_idx];
  out->sum = footer_.col_sums[col_idx];
  constexpr int B = Footer::ColumnStats::HIST_BINS;
  if (footer_.ext_stats_present && ci < footer_.col_mins.size() &&
      ci < footer_.col_maxs.size() && ci < footer_.col_nulls.size() &&
      ci < footer_.col_modes.size() && ci < footer_.col_mode_counts.size() &&
      footer_.col_hists.size() >= (ci + 1) * static_cast<size_t>(B)) {
    out->min = footer_.col_mins[col_idx];
    out->max = footer_.col_maxs[col_idx];
    out->null_count = footer_.col_nulls[col_idx];
    out->mode_value = footer_.col_modes[col_idx];
    out->mode_count = footer_.col_mode_counts[col_idx];
    for (int b = 0; b < B; ++b) {
      out->hist_counts[static_cast<size_t>(b)] =
          footer_.col_hists[(static_cast<size_t>(col_idx) *
                             static_cast<size_t>(B)) +
                            static_cast<size_t>(b)];
    }
  }
  return Status::kSuccess;
}

// Metadata-only aggregates for an int64 column (single chunk, no key
// composition needed). Exact unless stated otherwise.
//
// COUNT(col) non-null: count - null_count (requires v12 ext stats).
Status PaxChunk::CountNonNull(slot_t col_idx, const Schema& sc,
                              uint64_t* out) const {
  if (!footer_.col_stats_present || !footer_.ext_stats_present ||
      col_idx >= footer_.column_count ||
      !IsSignedInt64PushdownColumn(sc, col_idx) ||
      col_idx >= footer_.col_counts.size() ||
      col_idx >= footer_.col_nulls.size()) {
    return Status::kNotImplemented;
  }
  uint64_t nulls = footer_.col_nulls[col_idx];
  // A hostile ext-stats section can carry a null count above the observed
  // row total; the unsigned subtraction used to wrap to a huge count.
  nulls = std::min(nulls, footer_.col_counts[col_idx]);
  *out = footer_.col_counts[col_idx] - nulls;
  return Status::kSuccess;
}

// Equality COUNT(col = lit). Exact when lit is the column's mode (returns
// exact=true); otherwise an estimate from the containing histogram bin
// (exact=false).
Status PaxChunk::CountEqualFromStats(slot_t col_idx, const Schema& sc,
                                     int64_t lit, uint64_t* count_out,
                                     bool* exact_out) const {
  // Every array indexed below must cover col_idx (hand-built footers can
  // carry mismatched section lengths).
  const auto ci = static_cast<size_t>(col_idx);
  constexpr int B = Footer::ColumnStats::HIST_BINS;
  if (!footer_.ext_stats_present || col_idx >= footer_.column_count ||
      !IsSignedInt64PushdownColumn(sc, col_idx) ||
      ci >= footer_.col_modes.size() || ci >= footer_.col_mode_counts.size() ||
      ci >= footer_.col_mins.size() || ci >= footer_.col_maxs.size() ||
      footer_.col_hists.size() < (ci + 1) * static_cast<size_t>(B)) {
    return Status::kNotImplemented;
  }
  if (lit == footer_.col_modes[col_idx]) {
    *count_out = footer_.col_mode_counts[col_idx];
    *exact_out = true;
    return Status::kSuccess;
  }
  // Estimate: the equi-width bin containing lit, normalized to the observed
  // total (bounded frequency map may undercount rare values). Reject
  // literals outside [mn, mx] up-front: HistogramBin computes
  // `(v - mn) * B / (mx - mn + 1)`, and a below-minimum literal wraps the
  // unsigned subtraction to a huge value that lands in some arbitrary bin,
  // returning a nonzero count for a value the column does not contain.
  const int64_t mn = footer_.col_mins[col_idx];
  const int64_t mx = footer_.col_maxs[col_idx];
  if (mx < mn || lit < mn || lit > mx) {
    *count_out = 0;
    *exact_out = false;
    return Status::kSuccess;
  }
  const uint64_t idx = HistogramBin(lit, mn, mx, B);
  *count_out = footer_.col_hists[(static_cast<size_t>(col_idx) * B) + idx];
  *exact_out = false;
  return Status::kSuccess;
}

// Range COUNT(col) in [lo,hi] estimate: sum of every histogram bin touching
// the range (whole bins, so boundary bins are OVER-counted). A proportional
// split of the two boundary bins would be more accurate but is not
// implemented; this stays a coarse estimate by contract (exact only for
// ranges aligned to bin edges).
Status PaxChunk::CountRangeFromStats(slot_t col_idx, const Schema& sc,
                                     int64_t lo, int64_t hi,
                                     uint64_t* count_out) const {
  // Every array indexed below must cover col_idx (hand-built footers can
  // carry mismatched section lengths).
  const auto ci = static_cast<size_t>(col_idx);
  constexpr int B = Footer::ColumnStats::HIST_BINS;
  if (!footer_.ext_stats_present || col_idx >= footer_.column_count ||
      !IsSignedInt64PushdownColumn(sc, col_idx) ||
      ci >= footer_.col_mins.size() || ci >= footer_.col_maxs.size() ||
      footer_.col_hists.size() < (ci + 1) * static_cast<size_t>(B) || lo > hi) {
    return Status::kNotImplemented;
  }
  const int64_t mn = footer_.col_mins[col_idx];
  const int64_t mx = footer_.col_maxs[col_idx];
  if (mx < mn || hi < mn || lo > mx) {
    *count_out = 0;
    return Status::kSuccess;
  }
  // Clamp [lo,hi] into [mn,mx] before binning. Without this the unsigned
  // `v - mn` inside HistogramBin wraps for lo < mn, landing on an
  // arbitrary bin index (clamped to B-1), so the range loop returns 0 or
  // just the last bin -- silent undercounts for ranges that extend below
  // the observed min (or above the max, by symmetry).
  const int64_t clo = (lo < mn) ? mn : lo;
  const int64_t chi = (hi > mx) ? mx : hi;
  const auto bin_of = [&](int64_t v) -> uint64_t {
    return HistogramBin(v, mn, mx, static_cast<uint64_t>(B));
  };
  uint64_t bl = bin_of(clo), bh = bin_of(chi);
  uint64_t sum = 0;
  for (uint64_t b = bl; b <= bh && b < static_cast<uint64_t>(B); ++b) {
    sum += footer_.col_hists[(static_cast<size_t>(col_idx) * B) + b];
  }
  *count_out = sum;
  return Status::kSuccess;
}

// Metadata-only range aggregate across multiple chunks (composition step).
//
// The LSM read path merges several chunks whose key ranges may overlap (older
// generations shadowed by newer ones). When every chunk that intersects the
// query range [lo,hi] (1) is pairwise disjoint in key space and (2) sits fully
// inside [lo,hi], no key can be duplicated across chunks and no boundary row
// needs decoding: SUM(column) and COUNT(*) are answered exactly from per-chunk
// column sums and row counts. Any overlap or partial boundary invalidates the
// metadata answer and returns false (the caller falls back to a runtime merge
// scan). Chunks must use int64 keys with per-row-group zone maps.
bool MetadataRangeAggregate(const std::vector<const PaxChunk*>& chunks,
                            const Schema& sc, int64_t lo, int64_t hi,
                            slot_t col, int64_t* sum_out, uint64_t* count_out,
                            uint64_t max_gen) {
  if (lo > hi) {
    return false;
  }
  // Public API guard: col indexes sc.GetColumn below and the per-chunk
  // column sums; an out-of-range col read out of bounds.
  if (col >= sc.ColumnCount()) {
    return false;
  }
  const bool is_i64_col = sc.GetColumn(col).Type() == ValueType::kInt64;
  // (lo, hi) key range, per-chunk full range, per-chunk int64 column sum.
  struct Contrib {
    int64_t c_lo, c_hi;
    int64_t sum;
    uint64_t count;
  };
  std::vector<Contrib> contribs;
  for (const PaxChunk* c : chunks) {
    if (c == nullptr) {
      continue;
    }
    // MVCC: a chunk flushed after the read version is invisible. The
    // documented contract is that MetadataRangeAggregate answers exactly
    // for the *visible* chunk set; callers combine this result with their
    // own memtable / older-run reads at the same version. Treating a hidden
    // chunk as "no intersecting chunk exists" is intentional, not a bug.
    if (max_gen != UINT64_MAX && c->Generation() > max_gen) {
      continue;
    }
    const PaxChunk::Footer& f = c->GetFooter();
    // A hand-built footer can carry a key index past the schema; GetColumn
    // would throw std::out_of_range out of this bool API.
    if (f.key_column_index >= sc.ColumnCount()) {
      return false;
    }
    // Consistency gate every sibling read path has (FastColumnSum,
    // ReduceColumn, VectorizedScanColumn, ...): a row_counts array shorter
    // than the declared row_group_count is a hostile/incomplete footer.
    // Answering from it would pair a partial count against a full-column
    // sum and report the mismatched pair as "exact".
    if (f.row_counts.size() < f.row_group_count) {
      return false;
    }
    if (f.group_min_keys.size() < f.row_group_count ||
        f.group_max_keys.size() < f.row_group_count) {
      return false;
    }
    if (!f.zone_map_present || f.group_min_keys.empty() ||
        f.group_max_keys.size() != f.group_min_keys.size() ||
        sc.GetColumn(f.key_column_index).Type() != ValueType::kInt64) {
      return false;  // cannot determine the chunk's key range
    }
    const int64_t c_lo = f.group_min_keys.front();
    const int64_t c_hi = f.group_max_keys.back();
    if (c_hi < lo || c_lo > hi) {
      continue;  // no intersection with [lo,hi]
    }
    // Partial boundary: the chunk straddles lo or hi, so its column sum cannot
    // be restricted to the query range from metadata alone.
    if (c_lo < lo || c_hi > hi) {
      return false;
    }
    // Whole chunk in range: SUM and COUNT are exact from per-chunk stats.
    // Wide accumulate: per-group sums can each be near INT64_MAX on
    // adversarial data; their fold can leave int64 even when every stored
    // contribution is exact (col_sum_valid marks columns whose own serial
    // sum already wrapped while encoding).
    platform::Int128 s = 0;
    const bool col_in_range = static_cast<size_t>(col) < f.column_count &&
                              static_cast<size_t>(col) < f.col_sum_valid.size();
    if (is_i64_col && col_in_range && f.col_stats_present &&
        (f.col_sum_valid[col] != 0U) &&
        static_cast<size_t>(col) < f.col_sums.size()) {
      s = static_cast<platform::Int128>(f.col_sums[col]);
    } else if (is_i64_col && col_in_range && f.rg_sums_present &&
               (f.col_sum_valid[col] != 0U)) {
      for (size_t g = 0; g < f.row_group_count; ++g) {
        const size_t zi = (g * f.column_count) + col;
        if (zi >= f.rg_sums.size()) {
          return false;
        }
        s += static_cast<platform::Int128>(f.rg_sums[zi]);
      }
    } else {
      return false;  // no per-chunk sum available for this column
    }
    // NULL key cells are never key values (PointLookup/HashLookup skip
    // them), so a chunk holding one cannot answer "exact SUM/COUNT over a
    // key range" from metadata: its col_sums/rg_sums fold the NULL-key
    // row's values in and its row count includes it. Fail closed -- the
    // footer already carries everything needed to detect this.
    if (f.ext_stats_present && f.key_column_index < f.col_nulls.size() &&
        f.col_nulls[f.key_column_index] > 0) {
      return false;
    }
    if (f.null_present) {
      for (uint32_t g = 0; g < f.row_group_count; ++g) {
        if (RgColHasNull(f, g, f.key_column_index)) {
          return false;
        }
      }
    }
    uint64_t cnt = 0;
    for (uint32_t g = 0; g < f.row_group_count; ++g) {
      cnt += f.row_counts[g];
    }
    if (s < static_cast<platform::Int128>(
                std::numeric_limits<int64_t>::min()) ||
        s > static_cast<platform::Int128>(
                std::numeric_limits<int64_t>::max())) {
      return false;  // per-chunk SUM left int64: fall back to exact rows
    }
    contribs.push_back({c_lo, c_hi, static_cast<int64_t>(s), cnt});
  }
  if (contribs.empty()) {
    *sum_out = 0;
    *count_out = 0;
    return true;  // empty range over the visible chunk set, exact
  }
  // Pairwise disjointness: sort by low key and require strict separation.
  std::sort(contribs.begin(), contribs.end(),
            [](const Contrib& a, const Contrib& b) { return a.c_lo < b.c_lo; });
  for (size_t i = 1; i < contribs.size(); ++i) {
    if (contribs[i - 1].c_hi >= contribs[i].c_lo) {
      return false;  // overlap
    }
  }
  // Wide accumulate: per-chunk sums can each be near INT64_MAX; a folded
  // total outside int64 is refused so the caller falls back to exact
  // accumulation (the row path raises "integer overflow in SUM").
  platform::Int128 total_sum = 0;
  uint64_t total_cnt = 0;
  for (const Contrib& cc : contribs) {
    total_sum += static_cast<platform::Int128>(cc.sum);
    total_cnt += cc.count;
  }
  if (total_sum <
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::min()) ||
      total_sum >
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::max())) {
    return false;
  }
  *sum_out = static_cast<int64_t>(total_sum);
  *count_out = total_cnt;
  return true;
}

Status PaxChunk::HashLookup(int64_t key_value, size_t* row_index_out) const {
  if (!footer_.hash_idx_present || (footer_.hash_idx_log2 == 0U) ||
      footer_.hash_idx_log2 > 31 || footer_.hash_keys.empty()) {
    return Status::kNotImplemented;
  }
  // Reject a corrupt/hand-built footer whose table sizes disagree with the
  // declared log2 capacity (would make the probe below read out of bounds or
  // loop forever with no EMPTY slot reachable).
  const size_t cap = static_cast<size_t>(1U) << footer_.hash_idx_log2;
  if (footer_.hash_keys.size() != cap || footer_.hash_rows.size() != cap) {
    return Status::kNotImplemented;
  }

  auto h = static_cast<uint64_t>(key_value);
  h ^= h >> 33;
  h *= 0xFF51AFD7ED558CCDULL;
  h ^= h >> 33;
  const uint32_t mask = (1U << footer_.hash_idx_log2) - 1;
  auto slot = static_cast<uint32_t>(h & mask);

  constexpr uint32_t EMPTY = UINT32_MAX;
  const size_t total = TotalRowCount();
  for (size_t probe = 0; probe < cap; ++probe) {
    if (footer_.hash_rows[slot] == EMPTY) {
      return Status::kNotExists;
    }
    if (footer_.hash_keys[slot] == key_value) {
      // A hand-built footer can store a row number past the chunk end.
      // Report corruption instead of a successful out-of-range index.
      if (footer_.hash_rows[slot] >= total) {
        return Status::kCorruption;
      }
      *row_index_out = footer_.hash_rows[slot];
      return Status::kSuccess;
    }
    slot = (slot + 1) & mask;
  }
  return Status::kNotExists;  // table was full: key provably absent
}

Status PaxChunk::LowerBoundIndex(int64_t key_value, const Schema& sc,
                                 size_t* index_out) const {
  slot_t kci = footer_.key_column_index;
  if (kci >= footer_.column_count || !IsSignedInt64PushdownColumn(sc, kci) ||
      footer_.key_column_type != static_cast<uint8_t>(ValueType::kInt64)) {
    return Status::kNotImplemented;
  }
  // Learned path: the PGM window is airtight on well-formed chunks (true
  // lower bound inside [pred-eps-1, pred+eps+1]), so a completed window
  // search IS the global lower bound with log(eps) probes. Anything
  // inconclusive (out-of-window, nulls, hostile model) falls through.
  if (footer_.pgm_present && !footer_.pgm_segments.empty()) {
    const size_t total = TotalRowCount();
    if (total > 0) {
      const uint64_t pred = PgmPredict(footer_, key_value, total);
      const uint64_t slack = static_cast<uint64_t>(footer_.pgm_eps) + 1;
      const size_t lo = (pred > slack) ? pred - slack : 0;
      size_t hi = pred + slack;
      if (hi >= total) {
        hi = total - 1;
      }
      size_t found = 0;
      if (PgmWindowLowerBound(*this, kci, sc, key_value, lo, hi, &found) &&
          found <= hi) {
        // Soundness against a lying model: the row before the window must
        // be below the key, or the window is not a valid lower-bound frame.
        bool frame_ok = (lo == 0);
        if (!frame_ok) {
          auto pv = ReadColumnValue(lo - 1, kci, sc);
          frame_ok = pv.HasValue() && !pv.Value().IsNull() &&
                     pv.Value().AsInt64() < key_value;
        }
        if (frame_ok) {
          *index_out = found;
          return Status::kSuccess;
        }
      }
    }
  }
  // The lower bound lives in the first group whose max key >= key_value
  // (groups are ascending and disjoint). Without a zone map, scan groups
  // in order and return the first group-local lower bound.
  const auto search_group = [&](uint32_t g, uint32_t* local_out,
                                bool* found_out) -> Status {
    *found_out = false;
    const size_t off_idx = (g * footer_.column_count) + kci;
    const char* region = RegionStartAt(footer_, g, kci, data_, 0);
    if (region == nullptr) {
      return Status::kCorruption;
    }
    uint32_t local = 0;
    if (!RegionLowerBound(
            region, static_cast<Scheme>(footer_.encodings[off_idx]),
            footer_.params[off_idx], footer_.row_counts[g], key_value, &local,
            RegionEndAt(footer_, g, kci, data_))) {
      return Status::kSuccess;
    }
    while (local < footer_.row_counts[g] &&
           CellIsNull(footer_, g, kci, local)) {
      ++local;
    }
    if (local < footer_.row_counts[g]) {
      *local_out = local;
      *found_out = true;
    }
    return Status::kSuccess;
  };
  if (footer_.row_counts.size() < footer_.row_group_count ||
      footer_.column_offsets.size() <
          static_cast<size_t>(footer_.row_group_count) * footer_.column_count ||
      footer_.encodings.size() < footer_.column_offsets.size() ||
      footer_.params.size() < footer_.column_offsets.size()) {
    return Status::kCorruption;
  }
  const bool use_zone_map =
      footer_.zone_map_present &&
      footer_.group_min_keys.size() == footer_.row_group_count &&
      footer_.group_max_keys.size() == footer_.row_group_count;
  if (!use_zone_map) {
    size_t cumulative = 0;
    for (uint32_t g = 0; g < footer_.row_group_count; ++g) {
      uint32_t local = 0;
      bool found = false;
      if (const Status st = search_group(g, &local, &found); !st.ok()) {
        return st;
      }
      if (found) {
        *index_out = cumulative + local;
        return Status::kSuccess;
      }
      cumulative += footer_.row_counts[g];
    }
    return Status::kNotExists;
  }
  size_t lo = 0;
  size_t hi = footer_.row_group_count;
  while (lo < hi) {
    const size_t mid = lo + ((hi - lo) / 2);
    if (footer_.group_max_keys[mid] < key_value) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  const auto candidate = static_cast<uint32_t>(lo);
  if (candidate >= footer_.row_group_count) {
    return Status::kNotExists;
  }
  uint32_t local = 0;
  bool found = false;
  if (const Status st = search_group(candidate, &local, &found); !st.ok()) {
    return st;
  }
  if (!found) {
    return Status::kNotExists;
  }
  size_t cumulative = 0;
  for (uint32_t i = 0; i < candidate; ++i) {
    cumulative += footer_.row_counts[i];
  }
  *index_out = cumulative + local;
  return Status::kSuccess;
}

std::ostream& operator<<(std::ostream& o, const PaxChunk& c) {
  o << "PaxChunk{ data=" << c.data_.size()
    << " bytes, row_groups=" << c.footer_.row_group_count
    << " columns=" << c.footer_.column_count
    << " total_rows=" << c.TotalRowCount()
    << " schema_version=" << c.footer_.schema_version << " }";
  return o;
}

}  // namespace tinylamb

namespace tinylamb {
// ---------------------------------------------------------------------------
// Structural validation of serialized chunk bytes.
//
// Mirrors the WASM parse_footer walk: same order, same gates, same
// overflow-safe arithmetic -- the two implementations are kept deliberately
// redundant so a differential test can compare their verdicts.
// ---------------------------------------------------------------------------
namespace {

constexpr uint32_t kMaxSaneColumns = 1024;
constexpr uint32_t kMaxSaneRowGroups = 1U << 20;

struct WalkResult {
  bool ok{false};
  uint32_t format_version{0};
  size_t footer_start{0};
  size_t footer_len{0};
};

inline uint64_t ReadBeN(const char* p, int n) {
  uint64_t v = 0;
  for (int i = 0; i < n; ++i) {
    v = (v << 8) | static_cast<uint8_t>(p[i]);
  }
  return v;
}

bool ValidateCellPayload(const std::vector<char>& b, uint64_t off,
                         uint64_t have, uint64_t n, uint64_t scheme,
                         uint64_t prm) {
  if (n > 1024 || scheme >= kPaxSchemeCount) {
    return false;
  }
  const auto rd = [&](uint64_t at, int bytes) {
    return ReadBeN(b.data() + at, bytes);
  };
  uint64_t region_need = 0;
  switch (static_cast<PaxChunk::Scheme>(scheme)) {
    case PaxChunk::Scheme::kPlain:
      region_need = 4 * n;
      break;
    case PaxChunk::Scheme::kConst:
      region_need = 4;
      break;
    case PaxChunk::Scheme::kRle:
      if (prm == 0 || prm > n || (have >= 4 && rd(off, 4) != prm)) {
        return false;
      }
      region_need = 4 + (12 * prm);
      break;
    case PaxChunk::Scheme::kForBp:
      if (prm == 0 || prm > 8) {
        return false;
      }
      region_need = 8 + (n * prm);
      break;
    case PaxChunk::Scheme::kDict: {
      if (prm == 0 || prm > 65535 || (have >= 2 && rd(off, 2) != prm)) {
        return false;
      }
      const int cw = BitsNeeded(prm - 1);
      region_need = 2 + ((n * static_cast<uint64_t>(cw) + 7) / 8) + (4 * prm);
      break;
    }
    case PaxChunk::Scheme::kDeltaFp: {
      if (prm == 0 || prm > 64) {
        return false;
      }
      const uint64_t cks =
          (n + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery;
      region_need = 8 + (8 * cks) + (((n > 0 ? (n - 1) * prm : 0) + 7) / 8);
      if (region_need > have) {
        return false;
      }
      if (n > 0) {
        uint64_t v = rd(off, 8);
        if (rd(off + 8, 8) != v) {
          return false;
        }
        const char* packed = b.data() + off + 8 + (8 * cks);
        for (uint64_t j = 1; j < n; ++j) {
          v += UnpackBitAt(packed, (j - 1) * prm, static_cast<int>(prm));
          if (j % kDeltaCheckpointEvery == 0 &&
              rd(off + 8 + ((j / kDeltaCheckpointEvery) * 8), 8) != v) {
            return false;
          }
        }
      }
      break;
    }
    case PaxChunk::Scheme::kBitWeave:
      if (prm == 0 || prm > 64 || have < 9 || rd(off + 8, 1) != prm) {
        return false;
      }
      region_need = 9 + ((n * prm + 7) / 8);
      break;
    case PaxChunk::Scheme::kFsst: {
      if (prm == 0 || prm > 254 || have < 2 || rd(off, 2) != prm) {
        return false;
      }
      uint64_t sp = 6;
      for (uint64_t c = 0; c < prm; ++c) {
        if (sp + 1 > have) {
          return false;
        }
        sp += 1 + rd(off + sp, 1);
        if (sp > have) {
          return false;
        }
      }
      region_need = sp + (n * 4) + rd(off + 2, 4);
      break;
    }
    case PaxChunk::Scheme::kAlp: {
      if (have < 4) {
        return false;
      }
      const uint64_t expb = rd(off, 1);
      const uint64_t backend = rd(off + 1, 1);
      const auto backend_scheme = static_cast<PaxChunk::Scheme>(backend);
      const uint64_t nexc = rd(off + 2, 2);
      if (expb > 18 || backend >= kPaxSchemeCount ||
          (backend_scheme != PaxChunk::Scheme::kConst &&
           backend_scheme != PaxChunk::Scheme::kRle &&
           backend_scheme != PaxChunk::Scheme::kDict &&
           backend_scheme != PaxChunk::Scheme::kBitWeave) ||
          nexc > n || 4 + (nexc * 10) > have) {
        return false;
      }
      uint64_t prev_epos = 0;
      for (uint64_t k = 0; k < nexc; ++k) {
        const uint64_t epos = rd(off + 4 + (k * 10), 2);
        if (epos >= n || (k > 0 && epos <= prev_epos)) {
          return false;
        }
        prev_epos = epos;
      }
      const uint64_t inner_off = off + 4 + (nexc * 10);
      uint64_t inner_need = 0;
      if (backend_scheme == PaxChunk::Scheme::kBitWeave) {
        if (inner_off + 9 > off + have) {
          return false;
        }
        const uint64_t iw = rd(inner_off + 8, 1);
        if (iw == 0 || iw > 64) {
          return false;
        }
        inner_need = 9 + ((n * iw + 7) / 8);
      } else if (backend_scheme == PaxChunk::Scheme::kDict) {
        if (inner_off + 2 > off + have) {
          return false;
        }
        const uint64_t ncodes = rd(inner_off, 2);
        if (ncodes == 0) {
          return false;
        }
        const int cw = BitsNeeded(ncodes - 1);
        inner_need =
            2 + ((n * static_cast<uint64_t>(cw) + 7) / 8) + (8 * ncodes);
      } else if (backend_scheme == PaxChunk::Scheme::kRle) {
        if (inner_off + 4 > off + have) {
          return false;
        }
        const uint64_t runs = rd(inner_off, 4);
        if (runs == 0 || runs > n) {
          return false;
        }
        inner_need = 4 + (12 * runs);
      } else {
        inner_need = 8;
      }
      region_need = 4 + (nexc * 10) + inner_need;
      break;
    }
    case PaxChunk::Scheme::kOpDict: {
      if (prm == 0 || prm > 65535 || (have >= 2 && rd(off, 2) != prm)) {
        return false;
      }
      const int cw = BitsNeeded(prm - 1);
      const uint64_t codes_bytes = (n * static_cast<uint64_t>(cw) + 7) / 8;
      region_need = 2 + codes_bytes + (4 * prm);
      if (region_need > have) {
        return false;
      }
      const uint64_t dict_off = off + 2 + codes_bytes;
      const uint64_t dict_end = off + have;
      const bool i64_tiles = (dict_end - dict_off == prm * 8);
      bool i64_sorted = i64_tiles;
      if (i64_tiles) {
        int64_t prev_v = 0;
        for (uint64_t e = 0; e < prm; ++e) {
          const auto v = static_cast<int64_t>(rd(dict_off + (e * 8), 8));
          if (e > 0 && v <= prev_v) {
            i64_sorted = false;
            break;
          }
          prev_v = v;
        }
      }
      bool str_tiles = true;
      bool str_sorted = true;
      uint64_t p = dict_off;
      std::string_view prev_s;
      for (uint64_t e = 0; e < prm; ++e) {
        if (p + 4 > dict_end) {
          str_tiles = str_sorted = false;
          break;
        }
        const uint64_t slen = rd(p, 4);
        p += 4;
        if (slen > dict_end - p) {
          str_tiles = str_sorted = false;
          break;
        }
        const std::string_view cur(b.data() + p, static_cast<size_t>(slen));
        if (e > 0 && cur <= prev_s) {
          str_sorted = false;
        }
        prev_s = cur;
        p += slen;
      }
      if (str_tiles && p != dict_end) {
        str_tiles = str_sorted = false;
      }
      if (!(i64_tiles && i64_sorted) && !(str_tiles && str_sorted)) {
        return false;
      }
      break;
    }
    case PaxChunk::Scheme::kChimp128: {
      Chimp128Region parsed;
      if (!ParseChimp128Region(b.data() + off, static_cast<uint32_t>(n),
                               static_cast<uint32_t>(prm),
                               b.data() + off + have, &parsed) ||
          !Chimp128MetadataMatches(parsed)) {
        return false;
      }
      region_need = parsed.encoded_size;
      break;
    }
    default:
      return false;
  }
  return region_need <= have;
}

WalkResult ValidateWalk(const std::vector<char>& b) {
  const bool dbg = ::tinylamb::platform::GetEnv("TINYLAMB_VALDBG") != nullptr;
  WalkResult w;
  auto fail = [&](int stage, uint64_t v) {
    if (dbg) {
      std::cerr << "validate trace stage=" << stage << " val=" << v << "\n";
    }
    return w;
  };
  const size_t len = b.size();
  if (len < 4) {
    return fail(999, 344);
  }
  const uint64_t footer_size = ReadBE32(b.data() + len - 4);
  if (footer_size < 34 || footer_size > len || len - footer_size < 4) {
    return fail(1, footer_size);
  }
  const size_t footer_off = len - footer_size - 4;
  const auto rd = [&](size_t off, int n) -> uint64_t {
    return ReadBeN(b.data() + off, n);
  };
  const uint64_t fmtver = rd(footer_off + 8, 4);
  if ((fmtver != 1 && fmtver != 2) || (fmtver >= 2 && footer_size < 38)) {
    return fail(999, 1376);
  }
  const uint64_t sections_end = (fmtver >= 2) ? (footer_size - 8) : footer_size;
  const uint64_t rg = rd(footer_off + 12, 4);
  const uint64_t cc = rd(footer_off + 16, 2);
  const uint64_t kci = rd(footer_off + 18, 2);
  if (cc == 0 || cc > kMaxSaneColumns || kci >= cc || rg > kMaxSaneRowGroups) {
    return fail(999, 1607);
  }
  const uint64_t co_end = 30 + (rg * 2) + (rg * cc * 4);
  if (30 + (rg * 2) > sections_end || co_end > sections_end) {
    return fail(999, 1882);
  }
  const uint64_t zm_flag = rd(footer_off + 21, 1);
  if (zm_flag > 1) {
    return fail(999, 1962);
  }
  uint64_t pos = co_end + (zm_flag != 0 ? (rg * 16) : 0);
  if (pos > sections_end) {
    return fail(999, 2089);
  }
  const uint64_t enc_pos = pos;
  pos += rg * cc;
  if (pos > sections_end) {
    return fail(999, 2205);
  }
  pos += rg * cc * 4;
  if (pos > sections_end) {
    return fail(999, 2285);
  }
  {
    const uint64_t data_end = static_cast<uint64_t>(len) - footer_size - 4;
    const uint64_t co_base = footer_off + 30 + (rg * 2);
    uint64_t prev_off = 0;
    for (uint64_t cell = 0; cell < rg * cc; ++cell) {
      const uint64_t g = cell / cc;
      const uint64_t scheme = rd(footer_off + enc_pos + cell, 1);
      const uint64_t prm = rd(footer_off + enc_pos + (rg * cc) + (cell * 4), 4);
      const uint64_t off = rd(co_base + (cell * 4), 4);
      const uint64_t succ =
          (cell + 1 < rg * cc) ? rd(co_base + ((cell + 1) * 4), 4) : data_end;
      if (off < prev_off || off > succ || succ > data_end) {
        return fail(80, off);
      }
      prev_off = off;
      const uint64_t n = rd(footer_off + 30 + (g * 2), 2);
      if (!ValidateCellPayload(b, off, succ - off, n, scheme, prm)) {
        return fail(95, off);
      }
    }
  }
  const auto section = [&](uint64_t payload_per_unit, uint64_t units,
                           const char* what) -> bool {
    if (pos >= sections_end) {
      return false;
    }
    const uint64_t flag = rd(footer_off + static_cast<size_t>(pos), 1);
    if (flag > 1) {
      return false;
    }
    ++pos;
    if (flag != 0) {
      pos += units * payload_per_unit;
      if (pos > sections_end) {
        if (dbg) {
          std::cerr << "validate: overflow in " << what << "\n";
        }
        return false;
      }
    }
    return true;
  };
  if (!section(17, cc, "stats") || !section(16, rg * cc, "azm") ||
      !section(8, rg * cc, "blooms") || !section(8, rg * cc, "rgsums") ||
      !section(64, rg * cc, "hll")) {
    return fail(72, pos);
  }
  // Hash index (v9) + Null bitmaps (v11) + Extended stats (v12).
  if (pos >= sections_end) {
    return fail(999, 3453);
  }
  {
    const uint64_t hi_flag = rd(footer_off + static_cast<size_t>(pos++), 1);
    if (hi_flag > 1) {
      return fail(999, 3563);
    }
    if (hi_flag != 0) {
      if (pos >= sections_end) {
        return fail(999, 3638);
      }
      const uint64_t log2v = rd(footer_off + static_cast<size_t>(pos++), 1);
      if (log2v > 31) {
        return fail(999, 3758);
      }
      pos += (1ULL << log2v) * 12;
      if (pos > sections_end) {
        return fail(999, 3860);
      }
    }
  }
  if (pos >= sections_end) {
    return fail(999, 4810);
  }
  {
    const uint64_t nb_flag = rd(footer_off + static_cast<size_t>(pos++), 1);
    if (nb_flag > 1) {
      return fail(999, 4820);
    }
    if (nb_flag != 0) {
      uint64_t total = 0;
      for (uint64_t g = 0; g < rg; ++g) {
        const uint64_t rc = rd(footer_off + 30 + (g * 2), 2);
        const uint64_t cell = (rc + 7) / 8;
        if (cell > (sections_end - pos) / cc) {
          return fail(99, cell);
        }
        total += cell * cc;
      }
      pos += total;
      if (pos > sections_end) {
        return fail(999, 4830);
      }
    }
  }
  if (!section((5 * 8) + (PaxChunk::Footer::ColumnStats::HIST_BINS * 8), cc,
               "extstats")) {
    return fail(999, 4860);
  }
  // Inverted secondary index (v13)
  if (pos < sections_end) {
    const uint64_t iv_flag = rd(footer_off + static_cast<size_t>(pos++), 1);
    if (iv_flag > 1) {
      return fail(999, 4870);
    }
    if (iv_flag != 0) {
      if (pos + 4 > sections_end) {
        return fail(999, 4871);
      }
      const uint64_t ncell = rd(footer_off + static_cast<size_t>(pos), 4);
      pos += 4;
      if (ncell > rg * cc) {
        return fail(999, 4872);
      }
      for (uint64_t ci = 0; ci < ncell; ++ci) {
        if (pos + 12 > sections_end) {
          return fail(999, 4873);
        }
        const uint64_t gg = rd(footer_off + static_cast<size_t>(pos), 4);
        const uint64_t ccol = rd(footer_off + static_cast<size_t>(pos) + 4, 4);
        const uint64_t nval = rd(footer_off + static_cast<size_t>(pos) + 8, 4);
        pos += 12;
        if (gg >= rg || ccol >= cc || nval > 1024) {
          return fail(999, 4874);
        }
        const uint64_t rc = rd(footer_off + 30 + (gg * 2), 2);
        for (uint64_t vi = 0; vi < nval; ++vi) {
          if (pos + 9 > sections_end) {
            return fail(999, 4875);
          }
          const uint64_t ctype =
              rd(footer_off + static_cast<size_t>(pos) + 8, 1);
          pos += 9;
          if (ctype > 2) {
            return fail(999, 4876);
          }
          if (ctype == 0 || ctype == 2) {
            if (pos + 2 > sections_end) {
              return fail(999, 4877);
            }
            const uint64_t count = rd(footer_off + static_cast<size_t>(pos), 2);
            pos += 2;
            const uint64_t elem_sz = (ctype == 0) ? 2ULL : 4ULL;
            if (count > 1024 || pos + (elem_sz * count) > sections_end) {
              return fail(999, 4878);
            }
            for (uint64_t t = 0; t < count; ++t) {
              if (ctype == 0) {
                if (rd(footer_off + static_cast<size_t>(pos) + (t * 2), 2) >=
                    rc) {
                  return fail(999, 4879);
                }
              } else {
                const uint64_t st =
                    rd(footer_off + static_cast<size_t>(pos) + (t * 4), 2);
                const uint64_t ln =
                    rd(footer_off + static_cast<size_t>(pos) + (t * 4) + 2, 2);
                if (ln == 0 || st >= rc || st + ln > rc) {
                  return fail(999, 4882);
                }
              }
            }
            pos += elem_sz * count;
          } else {
            if (pos + 128 > sections_end) {
              return fail(999, 4883);
            }
            uint64_t set_bits = 0;
            for (int bw = 0; bw < 16; ++bw) {
              set_bits += static_cast<uint64_t>(__builtin_popcountll(
                  rd(footer_off + static_cast<size_t>(pos) + (bw * 8), 8)));
            }
            if (set_bits > rc) {
              return fail(999, 4884);
            }
            pos += 128;
          }
        }
      }
    }
  }
  // Xor8 pre-filter (v14)
  if (pos < sections_end) {
    const uint64_t xf_flag = rd(footer_off + static_cast<size_t>(pos++), 1);
    if (xf_flag > 1) {
      return fail(999, 4890);
    }
    if (xf_flag != 0) {
      if (pos + 4 > sections_end) {
        return fail(999, 4891);
      }
      const uint64_t ncell = rd(footer_off + static_cast<size_t>(pos), 4);
      pos += 4;
      if (ncell > rg * cc) {
        return fail(999, 4892);
      }
      for (uint64_t ci = 0; ci < ncell; ++ci) {
        if (pos + 16 > sections_end) {
          return fail(999, 4893);
        }
        const uint64_t gg = rd(footer_off + static_cast<size_t>(pos), 4);
        const uint64_t ccol = rd(footer_off + static_cast<size_t>(pos) + 4, 4);
        const uint64_t m = rd(footer_off + static_cast<size_t>(pos) + 8, 4);
        pos += 16;
        if (gg >= rg || ccol >= cc || m == 0 || m > 2048 ||
            pos + m > sections_end) {
          return fail(999, 4894);
        }
        pos += m;
      }
    }
  }
  // PGM learned index (v15)
  if (pos < sections_end) {
    const uint64_t pg_flag = rd(footer_off + static_cast<size_t>(pos++), 1);
    if (pg_flag > 1) {
      return fail(999, 4900);
    }
    if (pg_flag != 0) {
      if (pos + 8 > sections_end) {
        return fail(999, 4901);
      }
      const uint64_t eps = rd(footer_off + static_cast<size_t>(pos), 4);
      const uint64_t nseg = rd(footer_off + static_cast<size_t>(pos) + 4, 4);
      pos += 8;
      if (eps > 65536 || nseg == 0 || nseg > rg * 1024 ||
          pos + (nseg * 24) > sections_end) {
        return fail(999, 4902);
      }
      uint64_t total = 0;
      for (uint64_t g = 0; g < rg; ++g) {
        total += rd(footer_off + 30 + (g * 2), 2);
      }
      int64_t prev_key = 0;
      uint64_t prev_pos = 0;
      for (uint64_t si = 0; si < nseg; ++si) {
        const auto sk = static_cast<int64_t>(
            rd(footer_off + static_cast<size_t>(pos) + (si * 24), 8));
        const uint64_t sp =
            rd(footer_off + static_cast<size_t>(pos) + (si * 24) + 8, 8);
        if ((si > 0 && sk < prev_key) || sp < prev_pos ||
            (total > 0 && sp >= total)) {
          return fail(999, 4904);
        }
        prev_key = sk;
        prev_pos = sp;
      }
      pos += nseg * 24;
    }
  }

  w.footer_start = footer_off;
  w.footer_len = footer_size;
  w.format_version = static_cast<uint32_t>(fmtver);
  if (fmtver >= 2) {
    if (Crc32cOf(b.data(), footer_off) !=
        static_cast<uint32_t>(rd(footer_off + footer_size - 8, 4))) {
      return fail(90, 4527);
    }
    if (Crc32cOf(b.data() + footer_off, footer_size - 4) !=
        static_cast<uint32_t>(rd(footer_off + footer_size - 4, 4))) {
      return fail(91, 4697);
    }
  }
  w.ok = true;
  return w;
}

}  // namespace

Status PaxChunk::ValidateChunkBytes(const std::vector<char>& bytes) {
  return PaxChunk::Deserialize(bytes).GetStatus();
}

namespace {

bool IsVarcharOnlySchemeByte(uint8_t enc) {
  return static_cast<PaxChunk::Scheme>(enc) == PaxChunk::Scheme::kFsst;
}

bool VerifyXorCellContains(const XorCell& cell, int64_t value) {
  const size_t m = cell.table.size();
  if (m == 0) {
    return false;
  }
  const uint64_t h = XorHash64(value, cell.seed);
  const uint64_t h0 = h % m;
  const uint64_t h1 = XorRotL(h, 21) % m;
  const uint64_t h2 = XorRotL(h, 42) % m;
  const auto fp = static_cast<uint8_t>(h & 0xFFU);
  return static_cast<uint8_t>(cell.table[h0] ^ cell.table[h1] ^
                              cell.table[h2]) == fp;
}

// Verifies that footer metadata sections trusted by exact-answer kernels
// (zone maps, all-column zone maps, col_sums/rg_sums, hash index, inverted
// index, and Xor8 pre-filters) match the decoded column data.
bool ValidateDeserializedFooterMetadata(const PaxChunk& chunk) {
  const PaxChunk::Footer& f = chunk.GetFooter();
  const uint32_t rg = f.row_group_count;
  const slot_t cc = f.column_count;
  const size_t cell_count = static_cast<size_t>(rg) * cc;

  uint64_t total_rows = 0;
  for (uint32_t g = 0; g < rg; ++g) {
    total_rows += f.row_counts[g];
  }

  std::vector<int64_t> buf;

  // 1. Key-column zone maps and hash index.
  if (f.zone_map_present || f.hash_idx_present) {
    if (f.key_column_type != static_cast<uint8_t>(ValueType::kInt64) ||
        f.key_column_index >= cc) {
      return false;
    }
    const slot_t key_col = f.key_column_index;
    for (uint32_t g = 0; g < rg; ++g) {
      const size_t zi = (static_cast<size_t>(g) * cc) + key_col;
      if (zi >= f.encodings.size() ||
          IsVarcharOnlySchemeByte(f.encodings[zi])) {
        return false;
      }
    }
    if (f.zone_map_present &&
        (f.group_min_keys.size() != rg || f.group_max_keys.size() != rg)) {
      return false;
    }
    std::vector<int64_t> exp_hash_keys;
    std::vector<uint32_t> exp_hash_rows;
    uint32_t hash_mask = 0;
    if (f.hash_idx_present) {
      if (f.hash_idx_log2 > 31) {
        return false;
      }
      const size_t sz = size_t{1} << f.hash_idx_log2;
      if (f.hash_keys.size() != sz || f.hash_rows.size() != sz) {
        return false;
      }
      exp_hash_keys.assign(sz, INT64_MIN);
      exp_hash_rows.assign(sz, UINT32_MAX);
      hash_mask = static_cast<uint32_t>(sz - 1);
    }
    uint64_t base_row = 0;
    for (uint32_t g = 0; g < rg; ++g) {
      const uint32_t rc = f.row_counts[g];
      buf.resize(rc);
      if (rc > 0) {
        chunk.DecodeInt64ColumnRg(key_col, g, buf.data());
      }
      bool has_non_null = false;
      int64_t mn = INT64_MAX;
      int64_t mx = INT64_MIN;
      for (uint32_t r = 0; r < rc; ++r) {
        if (chunk.IsCellNull(g, key_col, r)) {
          continue;
        }
        const int64_t k = buf[r];
        has_non_null = true;
        mn = std::min(mn, k);
        mx = std::max(mx, k);
        if (f.hash_idx_present) {
          uint32_t s = HashIndexSlot(k, hash_mask);
          size_t probes = 0;
          while (exp_hash_rows[s] != UINT32_MAX && exp_hash_keys[s] != k) {
            s = (s + 1) & hash_mask;
            if (++probes >= exp_hash_rows.size()) {
              return false;
            }
          }
          if (exp_hash_rows[s] == UINT32_MAX) {
            exp_hash_keys[s] = k;
            exp_hash_rows[s] = static_cast<uint32_t>(base_row + r);
          }
        }
      }
      if (f.zone_map_present) {
        if (!has_non_null || f.group_min_keys[g] != mn ||
            f.group_max_keys[g] != mx ||
            f.group_min_keys[g] > f.group_max_keys[g] ||
            (g > 0 && f.group_max_keys[g - 1] > f.group_min_keys[g])) {
          return false;
        }
      }
      base_row += rc;
    }
    if (f.hash_idx_present &&
        (f.hash_keys != exp_hash_keys || f.hash_rows != exp_hash_rows)) {
      return false;
    }
  }

  // 2. All-column zone maps, col_sums, and rg_sums.
  if (f.col_stats_present || f.all_zm_present || f.rg_sums_present) {
    if (f.all_zm_present && (f.all_zone_mins.size() != cell_count ||
                             f.all_zone_maxs.size() != cell_count)) {
      return false;
    }
    if (f.rg_sums_present && f.rg_sums.size() != cell_count) {
      return false;
    }
    if (f.col_stats_present &&
        (f.col_sum_valid.size() != cc || f.col_counts.size() != cc ||
         f.col_sums.size() != cc)) {
      return false;
    }
    for (slot_t c = 0; c < cc; ++c) {
      bool is_varchar_col = false;
      bool check_azm = false;
      for (uint32_t g = 0; g < rg; ++g) {
        const size_t zi = (static_cast<size_t>(g) * cc) + c;
        if (IsVarcharOnlySchemeByte(f.encodings[zi])) {
          is_varchar_col = true;
          break;
        }
        if (f.all_zm_present && (f.all_zone_mins[zi] != INT64_MIN ||
                                 f.all_zone_maxs[zi] != INT64_MAX)) {
          check_azm = true;
        }
      }
      const bool check_sum = f.col_stats_present && (f.col_sum_valid[c] != 0U);
      if (is_varchar_col) {
        if (check_sum || check_azm) {
          return false;
        }
        continue;
      }
      if (!check_sum && !check_azm) {
        continue;
      }
      int64_t col_sum = 0;
      uint64_t col_nulls = 0;
      for (uint32_t g = 0; g < rg; ++g) {
        const uint32_t rc = f.row_counts[g];
        const size_t zi = (static_cast<size_t>(g) * cc) + c;
        buf.resize(rc);
        if (rc > 0) {
          chunk.DecodeInt64ColumnRg(c, g, buf.data());
        }
        bool has_non_null = false;
        int64_t mn = INT64_MAX;
        int64_t mx = INT64_MIN;
        int64_t rg_sum = 0;
        bool rg_overflow = false;
        for (uint32_t r = 0; r < rc; ++r) {
          if (chunk.IsCellNull(g, c, r)) {
            ++col_nulls;
            continue;
          }
          const int64_t v = buf[r];
          has_non_null = true;
          mn = std::min(mn, v);
          mx = std::max(mx, v);
          if (check_sum && !rg_overflow) {
            int64_t next_s = 0;
            if (__builtin_add_overflow(rg_sum, v, &next_s)) {
              rg_overflow = true;
            } else {
              rg_sum = next_s;
            }
          }
        }
        if (check_azm) {
          const int64_t stored_mn = f.all_zone_mins[zi];
          const int64_t stored_mx = f.all_zone_maxs[zi];
          if (has_non_null) {
            if (stored_mn > stored_mx || stored_mn > mn || stored_mx < mx) {
              return false;
            }
          } else {
            // All-null group: writer stores [0, 0], [INT64_MAX, INT64_MIN], or
            // unbounded [INT64_MIN, INT64_MAX].
            if ((stored_mn != 0 || stored_mx != 0) &&
                (stored_mn != INT64_MAX || stored_mx != INT64_MIN) &&
                (stored_mn != INT64_MIN || stored_mx != INT64_MAX)) {
              return false;
            }
          }
        }
        if (check_sum) {
          if (rg_overflow) {
            return false;
          }
          if (f.rg_sums_present && f.rg_sums[zi] != rg_sum) {
            return false;
          }
          int64_t next_col_sum = 0;
          if (__builtin_add_overflow(col_sum, rg_sum, &next_col_sum)) {
            return false;
          }
          col_sum = next_col_sum;
        }
      }
      if (check_sum) {
        if (f.col_sums[c] != col_sum || f.col_counts[c] != total_rows) {
          return false;
        }
        if (f.ext_stats_present && c < f.col_nulls.size() &&
            f.col_nulls[c] != col_nulls) {
          return false;
        }
      }
    }
  }

  // 3. Inverted secondary index.
  if (f.inv_idx_present) {
    for (size_t ci = 0; ci < f.inv_index.size(); ++ci) {
      const InvertedCell& cell = f.inv_index[ci];
      if (cell.group >= rg || cell.column >= cc) {
        return false;
      }
      if (ci > 0) {
        const InvertedCell& prev = f.inv_index[ci - 1];
        if (cell.group < prev.group ||
            (cell.group == prev.group && cell.column <= prev.column)) {
          return false;
        }
      }
      const size_t zi = (static_cast<size_t>(cell.group) * cc) + cell.column;
      if (IsVarcharOnlySchemeByte(f.encodings[zi])) {
        return false;
      }
      const uint32_t rc = f.row_counts[cell.group];
      buf.resize(rc);
      if (rc > 0) {
        chunk.DecodeInt64ColumnRg(cell.column, cell.group, buf.data());
      }
      uint64_t listed_rows = 0;
      for (size_t vi = 0; vi < cell.postings.size(); ++vi) {
        const InvertedPosting& posting = cell.postings[vi];
        if (vi > 0 && posting.value <= cell.postings[vi - 1].value) {
          return false;
        }
        for (size_t ri = 0; ri < posting.rows.size(); ++ri) {
          const uint16_t row = posting.rows[ri];
          if (row >= rc || (ri > 0 && row <= posting.rows[ri - 1]) ||
              buf[row] != posting.value) {
            return false;
          }
        }
        listed_rows += posting.rows.size();
      }
      if (listed_rows != rc) {
        return false;
      }
    }
  }

  // 4. Xor8 pre-filter cells.
  if (f.xor_present) {
    for (size_t ci = 0; ci < f.xor_cells.size(); ++ci) {
      const XorCell& cell = f.xor_cells[ci];
      if (cell.group >= rg || cell.column >= cc || cell.table.empty()) {
        return false;
      }
      if (ci > 0) {
        const XorCell& prev = f.xor_cells[ci - 1];
        if (cell.group < prev.group ||
            (cell.group == prev.group && cell.column <= prev.column)) {
          return false;
        }
      }
      const size_t zi = (static_cast<size_t>(cell.group) * cc) + cell.column;
      if (IsVarcharOnlySchemeByte(f.encodings[zi])) {
        return false;
      }
      const uint32_t rc = f.row_counts[cell.group];
      buf.resize(rc);
      if (rc > 0) {
        chunk.DecodeInt64ColumnRg(cell.column, cell.group, buf.data());
      }
      for (uint32_t r = 0; r < rc; ++r) {
        if (!VerifyXorCellContains(cell, buf[r])) {
          return false;
        }
      }
    }
  }

  return true;
}

}  // namespace

StatusOr<PaxChunk> PaxChunk::Deserialize(std::vector<char> bytes) {
  const WalkResult walk = ValidateWalk(bytes);
  if (!walk.ok) {
    return Status::kCorruption;
  }

  Footer f;
  const size_t footer_begin = walk.footer_start;
  const size_t footer_end = footer_begin + walk.footer_len;
  const char* const base = bytes.data();
  size_t p = footer_begin;
  auto u8 = [&]() -> uint8_t { return static_cast<unsigned char>(base[p++]); };
  auto u16 = [&]() -> uint16_t {
    const uint16_t v = ReadBE16(base + p);
    p += 2;
    return v;
  };
  auto u32 = [&]() -> uint32_t {
    const uint32_t v = ReadBE32(base + p);
    p += 4;
    return v;
  };
  auto u64 = [&]() -> uint64_t {
    const uint64_t v = ReadBE64(base + p);
    p += 8;
    return v;
  };
  auto i64 = [&]() -> int64_t { return static_cast<int64_t>(u64()); };
  auto read_vec = [&]<typename T, typename Fn>(std::vector<T>& out,
                                               size_t count, Fn&& fn) {
    out.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      out.push_back(fn());
    }
  };

  f.schema_version = u64();
  f.format_version = u32();
  f.row_group_count = u32();
  f.column_count = u16();
  f.key_column_index = u16();
  f.key_column_type = u8();
  f.zone_map_present = u8() != 0;
  f.generation = u64();

  read_vec(f.row_counts, f.row_group_count, u16);
  const size_t cell_count =
      static_cast<size_t>(f.row_group_count) * f.column_count;
  read_vec(f.column_offsets, cell_count, u32);
  if (f.zone_map_present) {
    read_vec(f.group_min_keys, f.row_group_count, i64);
    read_vec(f.group_max_keys, f.row_group_count, i64);
  }
  read_vec(f.encodings, cell_count, u8);
  read_vec(f.params, cell_count, u32);

  f.col_stats_present = u8() != 0;
  if (f.col_stats_present) {
    f.col_sum_valid.reserve(f.column_count);
    f.col_counts.reserve(f.column_count);
    f.col_sums.reserve(f.column_count);
    for (slot_t c = 0; c < f.column_count; ++c) {
      f.col_sum_valid.push_back(u8());
      f.col_counts.push_back(u64());
      f.col_sums.push_back(i64());
    }
  }
  f.all_zm_present = u8() != 0;
  if (f.all_zm_present) {
    f.all_zone_mins.reserve(cell_count);
    f.all_zone_maxs.reserve(cell_count);
    for (size_t i = 0; i < cell_count; ++i) {
      f.all_zone_mins.push_back(i64());
      f.all_zone_maxs.push_back(i64());
    }
  }
  f.bloom_present = u8() != 0;
  if (f.bloom_present) {
    read_vec(f.rg_blooms, cell_count, u64);
  }
  f.rg_sums_present = u8() != 0;
  if (f.rg_sums_present) {
    read_vec(f.rg_sums, cell_count, i64);
  }
  f.hll_present = u8() != 0;
  if (f.hll_present) {
    read_vec(f.hll_sketches, cell_count * 64, u8);
  }

  f.hash_idx_present = u8() != 0;
  if (f.hash_idx_present) {
    f.hash_idx_log2 = u8();
    const size_t hash_size = size_t{1} << f.hash_idx_log2;
    read_vec(f.hash_keys, hash_size, [&] {
      uint64_t raw = 0;
      memcpy(&raw, base + p, sizeof(raw));
      p += sizeof(raw);
      return static_cast<int64_t>(le64toh(raw));
    });
    read_vec(f.hash_rows, hash_size, [&] {
      uint32_t raw = 0;
      memcpy(&raw, base + p, sizeof(raw));
      p += sizeof(raw);
      return le32toh(raw);
    });
  }

  f.null_present = u8() != 0;
  if (f.null_present) {
    size_t bitmap_bytes = 0;
    for (uint16_t rc : f.row_counts) {
      bitmap_bytes += static_cast<size_t>(f.column_count) *
                      ((static_cast<size_t>(rc) + 7) / 8);
    }
    read_vec(f.null_bitmaps, bitmap_bytes, u8);
  }

  f.ext_stats_present = u8() != 0;
  if (f.ext_stats_present) {
    constexpr size_t kBins = Footer::ColumnStats::HIST_BINS;
    f.col_mins.reserve(f.column_count);
    f.col_maxs.reserve(f.column_count);
    f.col_nulls.reserve(f.column_count);
    f.col_modes.reserve(f.column_count);
    f.col_mode_counts.reserve(f.column_count);
    f.col_hists.reserve(static_cast<size_t>(f.column_count) * kBins);
    for (slot_t c = 0; c < f.column_count; ++c) {
      f.col_mins.push_back(i64());
      f.col_maxs.push_back(i64());
      f.col_nulls.push_back(u64());
      f.col_modes.push_back(i64());
      f.col_mode_counts.push_back(u64());
      for (size_t b = 0; b < kBins; ++b) {
        f.col_hists.push_back(u64());
      }
    }
  }

  const size_t sections_end =
      footer_end - (f.format_version >= 2 ? size_t{8} : size_t{0});
  if (p < sections_end) {
    f.inv_idx_present = u8() != 0;
    if (f.inv_idx_present) {
      const uint32_t ncell = u32();
      f.inv_index.reserve(ncell);
      for (uint32_t ci = 0; ci < ncell; ++ci) {
        InvertedCell cell;
        cell.group = u32();
        cell.column = static_cast<slot_t>(u32());
        const uint32_t nval = u32();
        cell.postings.reserve(nval);
        const uint16_t rc = f.row_counts[cell.group];
        for (uint32_t vi = 0; vi < nval; ++vi) {
          InvertedPosting posting;
          posting.value = i64();
          const uint8_t container = u8();
          if (container == 0) {
            read_vec(posting.rows, u16(), u16);
          } else if (container == 2) {
            const uint16_t nruns = u16();
            for (uint16_t ri = 0; ri < nruns; ++ri) {
              const uint16_t start = u16();
              const uint16_t length = u16();
              for (uint16_t j = 0; j < length; ++j) {
                posting.rows.push_back(static_cast<uint16_t>(start + j));
              }
            }
          } else {
            for (uint16_t word = 0; word < 16; ++word) {
              const uint64_t bits = u64();
              for (uint16_t bit = 0; bit < 64; ++bit) {
                const auto row = static_cast<uint16_t>((word * 64) + bit);
                if (row < rc && ((bits >> bit) & 1ULL) != 0) {
                  posting.rows.push_back(row);
                }
              }
            }
          }
          cell.postings.push_back(std::move(posting));
        }
        f.inv_index.push_back(std::move(cell));
      }
    }
  }
  if (p < sections_end) {
    f.xor_present = u8() != 0;
    if (f.xor_present) {
      const uint32_t ncell = u32();
      f.xor_cells.reserve(ncell);
      for (uint32_t ci = 0; ci < ncell; ++ci) {
        XorCell cell;
        cell.group = u32();
        cell.column = static_cast<slot_t>(u32());
        const uint32_t table_size = u32();
        cell.seed = u32();
        read_vec(cell.table, table_size, u8);
        f.xor_cells.push_back(std::move(cell));
      }
    }
  }
  if (p < sections_end) {
    f.pgm_present = u8() != 0;
    if (f.pgm_present) {
      f.pgm_eps = u32();
      const uint32_t nseg = u32();
      f.pgm_segments.reserve(nseg);
      for (uint32_t i = 0; i < nseg; ++i) {
        PgmSegment seg;
        seg.key = i64();
        seg.pos = u64();
        const uint64_t bits = u64();
        memcpy(&seg.slope, &bits, sizeof(bits));
        f.pgm_segments.push_back(seg);
      }
    }
  }
  if (f.format_version >= 2) {
    f.crc_data = ReadBE32(base + footer_end - 8);
    f.crc_footer = ReadBE32(base + footer_end - 4);
  }
  f.footer_size = static_cast<uint32_t>(walk.footer_len);
  PaxChunk chunk(std::move(bytes), std::move(f));
  chunk.chimp128_metadata_trusted_ = true;
  if (!ValidateDeserializedFooterMetadata(chunk)) {
    return Status::kCorruption;
  }
  return chunk;
}

}  // namespace tinylamb
