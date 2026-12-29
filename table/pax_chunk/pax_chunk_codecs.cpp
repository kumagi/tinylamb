/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <unordered_map>
#include <utility>

#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"
#include "type/collation.hpp"

namespace tinylamb::pax_detail {

size_t CountRuns(const std::vector<int64_t>& vals) {
  size_t runs = vals.empty() ? 0 : 1;
  for (size_t i = 1; i < vals.size(); ++i) {
    runs += static_cast<size_t>(vals[i] != vals[i - 1]);
  }
  return runs;
}

double Chimp128Double(uint64_t bits) { return std::bit_cast<double>(bits); }
uint64_t Chimp128Bits(double value) { return std::bit_cast<uint64_t>(value); }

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
  *sum_bits_out =
      std::isnan(sum) ? UINT64_C(0x7ff8000000000000) : Chimp128Bits(sum);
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
  *out = parsed;
  return true;
}

bool DecodeChimp128Block(const Chimp128Block& block, uint64_t* output) {
  if (output == nullptr || block.stream == nullptr || block.rows == 0 ||
      block.rows > kChimp128BlockRows ||
      block.code_bits > static_cast<uint64_t>(block.rows - 1) * 78) {
    return false;
  }
  const size_t sbytes = (static_cast<size_t>(block.code_bits) + 7) / 8;
  std::array<uint64_t, kChimp128BlockRows> hist{};
  WordBitReader br(block.stream, block.stream + sbytes);
  auto read_bits = [&](int w, uint64_t* out) {
    if (w <= 0 || static_cast<uint64_t>(w) > block.code_bits - br.bitpos) {
      return false;
    }
    *out = br.get(w);
    return true;
  };
  uint64_t prev = (hist[0] = output[0] = block.first);
  int prev_lz = 0, prev_tz = 64;
  bool win_valid = false;
  for (uint32_t loc = 1; loc < block.rows; ++loc) {
    uint64_t cur = prev, b0 = 0, b1 = 0, b2 = 0, center = 0;
    if (!read_bits(1, &b0)) {
      return false;
    }
    if (b0 != 0) {
      if (!read_bits(1, &b1)) {
        return false;
      }
      if (b1 == 0) {
        const int w = 64 - prev_lz - prev_tz;
        if (!win_valid || w <= 0 || w > 64 || !read_bits(w, &center)) {
          return false;
        }
        cur ^= w == 64 ? center : center << prev_tz;
      } else {
        if (!read_bits(1, &b2)) {
          return false;
        }
        uint64_t ref = prev, age = 0, lz = 0, tz = 0;
        if (b2 != 0) {
          if (!read_bits(7, &age) || age >= loc) {
            return false;
          }
          ref = hist[(loc - 1 - static_cast<uint32_t>(age)) & 127U];
        }
        if (!read_bits(5, &lz) || !read_bits(6, &tz) || lz > 31 || tz > 63 ||
            lz + tz >= 64) {
          return false;
        }
        const int w = 64 - static_cast<int>(lz + tz);
        if (!read_bits(w, &center)) {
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
  const uint8_t tail_mask =
      block.code_bits % 8 == 0
          ? 0U
          : static_cast<uint8_t>((1U << (8 - (block.code_bits % 8))) - 1U);
  return br.bitpos == block.code_bits &&
         (tail_mask == 0 ||
          (static_cast<uint8_t>(block.stream[sbytes - 1]) & tail_mask) == 0);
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

namespace tinylamb {
using namespace pax_detail;

namespace {

[[nodiscard]] bool EvalIntCmp(int64_t lhs, bool is_unsigned, PaxPredOp op,
                              int64_t rhs) noexcept {
  if (is_unsigned) {
    const auto a = static_cast<uint64_t>(lhs);
    const auto b = static_cast<uint64_t>(rhs);
    switch (op) {
      case PaxPredOp::kEq:
        return a == b;
      case PaxPredOp::kNe:
        return a != b;
      case PaxPredOp::kLt:
        return a < b;
      case PaxPredOp::kLe:
        return a <= b;
      case PaxPredOp::kGt:
        return a > b;
      case PaxPredOp::kGe:
        return a >= b;
    }
    return false;
  }
  switch (op) {
    case PaxPredOp::kEq:
      return lhs == rhs;
    case PaxPredOp::kNe:
      return lhs != rhs;
    case PaxPredOp::kLt:
      return lhs < rhs;
    case PaxPredOp::kLe:
      return lhs <= rhs;
    case PaxPredOp::kGt:
      return lhs > rhs;
    case PaxPredOp::kGe:
      return lhs >= rhs;
  }
  return false;
}

[[nodiscard]] bool EvalIntBetween(int64_t value, bool is_unsigned, int64_t lo,
                                  int64_t hi) noexcept {
  if (is_unsigned) {
    const auto x = static_cast<uint64_t>(value);
    return x >= static_cast<uint64_t>(lo) && x <= static_cast<uint64_t>(hi);
  }
  return value >= lo && value <= hi;
}

[[nodiscard]] bool EvalDblCmp(double lhs, PaxPredOp op, double rhs) noexcept {
  // IEEE-754: NaN compares false for all predicates except kNe (true);
  // -0.0 == +0.0 holds natively.
  switch (op) {
    case PaxPredOp::kEq:
      return lhs == rhs;
    case PaxPredOp::kNe:
      return lhs != rhs;
    case PaxPredOp::kLt:
      return lhs < rhs;
    case PaxPredOp::kLe:
      return lhs <= rhs;
    case PaxPredOp::kGt:
      return lhs > rhs;
    case PaxPredOp::kGe:
      return lhs >= rhs;
  }
  return false;
}

[[nodiscard]] bool EvalIntRangeShortCircuit(platform::Int128 lo,
                                            platform::Int128 hi, PaxPredOp op,
                                            platform::Int128 target,
                                            bool* all_match) noexcept {
  switch (op) {
    case PaxPredOp::kEq:
      if (lo == hi && lo == target) {
        *all_match = true;
        return true;
      }
      if (target < lo || target > hi) {
        *all_match = false;
        return true;
      }
      return false;
    case PaxPredOp::kNe:
      if (target < lo || target > hi) {
        *all_match = true;
        return true;
      }
      if (lo == hi && lo == target) {
        *all_match = false;
        return true;
      }
      return false;
    case PaxPredOp::kLt:
      if (hi < target) {
        *all_match = true;
        return true;
      }
      if (lo >= target) {
        *all_match = false;
        return true;
      }
      return false;
    case PaxPredOp::kLe:
      if (hi <= target) {
        *all_match = true;
        return true;
      }
      if (lo > target) {
        *all_match = false;
        return true;
      }
      return false;
    case PaxPredOp::kGt:
      if (lo > target) {
        *all_match = true;
        return true;
      }
      if (hi <= target) {
        *all_match = false;
        return true;
      }
      return false;
    case PaxPredOp::kGe:
      if (lo >= target) {
        *all_match = true;
        return true;
      }
      if (hi < target) {
        *all_match = false;
        return true;
      }
      return false;
  }
  return false;
}

}  // namespace

bool EvalPaxSubRegionEmptyVarchar(const char* region, size_t region_len,
                                  PaxChunk::Scheme scheme, uint32_t n,
                                  std::vector<uint8_t>* is_empty_out) {
  if (scheme != PaxChunk::Scheme::kFsst || is_empty_out == nullptr) {
    return false;
  }
  if (n == 0) {
    is_empty_out->clear();
    return true;
  }
  if (region == nullptr) return false;
  ParsedFsstRegion fsst;
  if (!ParseFsstRegionHeader(region, region + region_len, n, 256, &fsst)) {
    return false;
  }
  is_empty_out->assign(n, 0);
  for (uint32_t i = 0; i < n; ++i) {
    uint32_t begin = 0;
    uint32_t end = 0;
    if (!ReadFsstRowSpan(fsst.offsets, fsst.stream_len, n, i, &begin, &end)) {
      return false;
    }
    (*is_empty_out)[i] = (begin == end) ? 1U : 0U;
  }
  return true;
}

bool EvalPaxSubRegionIntPred(const char* region, size_t region_len,
                             PaxChunk::Scheme scheme, uint32_t param,
                             uint32_t n, bool is_unsigned, PaxPredOp op,
                             int64_t target, std::vector<uint8_t>* match_out,
                             uint64_t* eval_units_out) {
  if (match_out == nullptr) return false;
  if (n == 0) {
    match_out->clear();
    if (eval_units_out != nullptr) *eval_units_out = 0;
    return true;
  }
  if (region == nullptr) return false;
  const char* const end = region + region_len;
  match_out->assign(n, 0);
  uint64_t eval_units = 0;

  if (scheme == PaxChunk::Scheme::kConst) {
    if (region_len < 8) return false;
    const auto v = static_cast<int64_t>(ReadBE64(region));
    const bool hit = EvalIntCmp(v, is_unsigned, op, target);
    std::fill(match_out->begin(), match_out->end(), hit ? 1U : 0U);
    if (eval_units_out != nullptr) *eval_units_out = 1;
    return true;
  }
  if (scheme == PaxChunk::Scheme::kRle) {
    uint32_t pos = 0;
    if (!WalkRleRuns(
            region, end, param, n,
            [&](int64_t v, uint32_t p0, uint32_t p1) {
              const uint8_t hit =
                  EvalIntCmp(v, is_unsigned, op, target) ? 1U : 0U;
              std::fill(match_out->begin() + p0, match_out->begin() + p1, hit);
              ++eval_units;
            },
            &pos) ||
        pos != n) {
      return false;
    }
    if (eval_units_out != nullptr) *eval_units_out = eval_units;
    return true;
  }
  if (scheme == PaxChunk::Scheme::kForBp) {
    if (param < 1U || param > 64U || region_len < 8U ||
        region_len - 8U < fastlanes::PackedByteSize(n, param)) {
      return false;
    }
    const uint64_t base_u = ReadLE64(region);
    const auto base = static_cast<int64_t>(base_u);
    const uint64_t max_delta =
        param == 64U ? ~uint64_t{0} : ((uint64_t{1} << param) - 1U);
    const platform::Int128 lo = is_unsigned
                                    ? static_cast<platform::Int128>(base_u)
                                    : static_cast<platform::Int128>(base);
    const platform::Int128 hi = lo + static_cast<platform::Int128>(max_delta);
    const platform::Int128 t =
        is_unsigned
            ? static_cast<platform::Int128>(static_cast<uint64_t>(target))
            : static_cast<platform::Int128>(target);
    const platform::Int128 domain_max =
        is_unsigned ? static_cast<platform::Int128>(
                          std::numeric_limits<uint64_t>::max())
                    : static_cast<platform::Int128>(
                          std::numeric_limits<int64_t>::max());
    bool all_match = false;
    if (hi <= domain_max &&
        EvalIntRangeShortCircuit(lo, hi, op, t, &all_match)) {
      std::fill(match_out->begin(), match_out->end(), all_match ? 1U : 0U);
      if (eval_units_out != nullptr) *eval_units_out = 1;
      return true;
    }
    const auto* p = reinterpret_cast<const uint8_t*>(region + 8);
    const uint32_t ft = n / fastlanes::kTileSize;
    const size_t tb = fastlanes::TileByteSize(param);
    std::array<int64_t, fastlanes::kTileSize> decoded{};
    for (uint32_t tile = 0; tile < ft; ++tile) {
      fastlanes::UnpackTile1024ForI64(p + (static_cast<size_t>(tile) * tb),
                                      param, base_u, 1ULL, decoded.data());
      const uint32_t base_row = tile * fastlanes::kTileSize;
      for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
        (*match_out)[base_row + i] =
            EvalIntCmp(decoded[i], is_unsigned, op, target) ? 1U : 0U;
      }
    }
    const uint32_t tr = ft * fastlanes::kTileSize;
    const uint32_t rem = n - tr;
    if (rem > 0U) {
      fastlanes::UnpackLeBitsForI64(p + (static_cast<size_t>(ft) * tb), rem,
                                    param, base_u, 1ULL, decoded.data());
      for (uint32_t i = 0; i < rem; ++i) {
        (*match_out)[tr + i] =
            EvalIntCmp(decoded[i], is_unsigned, op, target) ? 1U : 0U;
      }
    }
    if (eval_units_out != nullptr) *eval_units_out = n;
    return true;
  }
  if (scheme == PaxChunk::Scheme::kDict ||
      scheme == PaxChunk::Scheme::kOpDict) {
    ParsedDictHeader d;
    if (!ParseDictHeader(region, end, n, 8, &d)) return false;
    std::vector<uint8_t> dict_match(d.ncodes, 0);
    for (uint16_t c = 0; c < d.ncodes; ++c) {
      int64_t v = 0;
      if (!d.ReadInt64(c, &v)) return false;
      dict_match[c] = EvalIntCmp(v, is_unsigned, op, target) ? 1U : 0U;
    }
    for (uint32_t i = 0; i < n; ++i) {
      const uint64_t code = d.ReadCode(i);
      if (code >= d.ncodes) return false;
      (*match_out)[i] = dict_match[static_cast<size_t>(code)];
    }
    if (eval_units_out != nullptr) *eval_units_out = d.ncodes;
    return true;
  }
  return false;
}

bool EvalPaxSubRegionIntBetween(const char* region, size_t region_len,
                                PaxChunk::Scheme scheme, uint32_t param,
                                uint32_t n, bool is_unsigned, int64_t lo,
                                int64_t hi, std::vector<uint8_t>* match_out,
                                uint64_t* eval_units_out) {
  if (match_out == nullptr) return false;
  if (n == 0) {
    match_out->clear();
    if (eval_units_out != nullptr) *eval_units_out = 0;
    return true;
  }
  if (region == nullptr) return false;
  const char* const end = region + region_len;
  const platform::Int128 q_lo =
      is_unsigned ? static_cast<platform::Int128>(static_cast<uint64_t>(lo))
                  : static_cast<platform::Int128>(lo);
  const platform::Int128 q_hi =
      is_unsigned ? static_cast<platform::Int128>(static_cast<uint64_t>(hi))
                  : static_cast<platform::Int128>(hi);
  const bool empty_range = q_lo > q_hi;
  match_out->assign(n, 0);
  uint64_t eval_units = 0;

  if (scheme == PaxChunk::Scheme::kConst) {
    if (region_len < 8) return false;
    if (!empty_range) {
      const auto v = static_cast<int64_t>(ReadBE64(region));
      if (EvalIntBetween(v, is_unsigned, lo, hi)) {
        std::fill(match_out->begin(), match_out->end(), uint8_t{1});
      }
    }
    if (eval_units_out != nullptr) *eval_units_out = 1;
    return true;
  }
  if (scheme == PaxChunk::Scheme::kRle) {
    uint32_t pos = 0;
    if (!WalkRleRuns(
            region, end, param, n,
            [&](int64_t v, uint32_t p0, uint32_t p1) {
              if (empty_range) return;
              if (EvalIntBetween(v, is_unsigned, lo, hi)) {
                std::fill(match_out->begin() + p0, match_out->begin() + p1,
                          uint8_t{1});
              }
              ++eval_units;
            },
            &pos) ||
        pos != n) {
      return false;
    }
    if (eval_units_out != nullptr) {
      *eval_units_out = empty_range ? 1 : eval_units;
    }
    return true;
  }
  if (scheme == PaxChunk::Scheme::kForBp) {
    if (param < 1U || param > 64U || region_len < 8U ||
        region_len - 8U < fastlanes::PackedByteSize(n, param)) {
      return false;
    }
    if (empty_range) {
      if (eval_units_out != nullptr) *eval_units_out = 1;
      return true;
    }
    const platform::Int128 domain_min =
        is_unsigned ? platform::Int128{0}
                    : static_cast<platform::Int128>(
                          std::numeric_limits<int64_t>::min());
    const platform::Int128 domain_max =
        is_unsigned ? static_cast<platform::Int128>(
                          std::numeric_limits<uint64_t>::max())
                    : static_cast<platform::Int128>(
                          std::numeric_limits<int64_t>::max());
    if (q_lo <= domain_min && q_hi >= domain_max) {
      std::fill(match_out->begin(), match_out->end(), uint8_t{1});
      if (eval_units_out != nullptr) *eval_units_out = 1;
      return true;
    }
    const uint64_t base_u = ReadLE64(region);
    const auto base = static_cast<int64_t>(base_u);
    const uint64_t max_delta =
        param == 64U ? ~uint64_t{0} : ((uint64_t{1} << param) - 1U);
    const platform::Int128 lo_blk = is_unsigned
                                        ? static_cast<platform::Int128>(base_u)
                                        : static_cast<platform::Int128>(base);
    const platform::Int128 hi_blk =
        lo_blk + static_cast<platform::Int128>(max_delta);
    const auto* p = reinterpret_cast<const uint8_t*>(region + 8);
    const uint32_t ft = n / fastlanes::kTileSize;
    const size_t tb = fastlanes::TileByteSize(param);
    std::array<int64_t, fastlanes::kTileSize> decoded{};
    auto scan_for_bp = [&](uint64_t add_base, uint64_t sub_lo, uint64_t span) {
      for (uint32_t tile = 0; tile < ft; ++tile) {
        fastlanes::UnpackTile1024ForI64(p + (static_cast<size_t>(tile) * tb),
                                        param, add_base, 1ULL, decoded.data());
        const uint32_t base_row = tile * fastlanes::kTileSize;
        for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
          const auto v_u = static_cast<uint64_t>(decoded[i]);
          (*match_out)[base_row + i] =
              static_cast<uint64_t>(v_u - sub_lo) <= span ? 1U : 0U;
        }
      }
      const uint32_t tr = ft * fastlanes::kTileSize;
      const uint32_t rem = n - tr;
      if (rem > 0U) {
        fastlanes::UnpackLeBitsForI64(p + (static_cast<size_t>(ft) * tb), rem,
                                      param, add_base, 1ULL, decoded.data());
        for (uint32_t i = 0; i < rem; ++i) {
          const auto v_u = static_cast<uint64_t>(decoded[i]);
          (*match_out)[tr + i] =
              static_cast<uint64_t>(v_u - sub_lo) <= span ? 1U : 0U;
        }
      }
    };
    if (hi_blk <= domain_max) {
      if (q_hi < lo_blk || q_lo > hi_blk) {
        if (eval_units_out != nullptr) *eval_units_out = 1;
        return true;
      }
      if (q_lo <= lo_blk && q_hi >= hi_blk) {
        std::fill(match_out->begin(), match_out->end(), uint8_t{1});
        if (eval_units_out != nullptr) *eval_units_out = 1;
        return true;
      }
      const platform::Int128 clamped_lo = q_lo > lo_blk ? q_lo : lo_blk;
      const platform::Int128 clamped_hi = q_hi < hi_blk ? q_hi : hi_blk;
      const auto d_lo = static_cast<uint64_t>(clamped_lo - lo_blk);
      const auto d_hi = static_cast<uint64_t>(clamped_hi - lo_blk);
      scan_for_bp(0ULL, d_lo, d_hi - d_lo);
      if (eval_units_out != nullptr) *eval_units_out = n;
      return true;
    }
    // Wrapping block (hi_blk > domain_max): modular base addition plus
    // order-preserving unsigned range check (exact for signed and unsigned
    // whenever q_lo <= q_hi).
    const auto lo_u = static_cast<uint64_t>(lo);
    const auto hi_u = static_cast<uint64_t>(hi);
    scan_for_bp(base_u, lo_u, hi_u - lo_u);
    if (eval_units_out != nullptr) *eval_units_out = n;
    return true;
  }
  if (scheme == PaxChunk::Scheme::kDict ||
      scheme == PaxChunk::Scheme::kOpDict) {
    ParsedDictHeader d;
    if (!ParseDictHeader(region, end, n, 8, &d)) return false;
    if (d.ncodes <= 16U && n <= PaxChunk::kRowGroupSize) {
      std::array<uint8_t, 16> entry_values{};
      std::array<uint8_t, 16> entry_errors{};
      if (!empty_range) {
        for (uint16_t c = 0; c < d.ncodes; ++c) {
          int64_t v = 0;
          if (!d.ReadInt64(c, &v)) return false;
          entry_values[c] = EvalIntBetween(v, is_unsigned, lo, hi) ? 1U : 0U;
        }
      }
      std::array<uint8_t, PaxChunk::kRowGroupSize> errs{};
      if (!ApplyPaxDictFunctor16(
              region, region_len, n,
              std::span<const uint8_t>(entry_values.data(), d.ncodes),
              std::span<const uint8_t>(entry_errors.data(), d.ncodes),
              match_out->data(), errs.data())) {
        return false;
      }
      if (eval_units_out != nullptr) {
        *eval_units_out = empty_range ? 1 : d.ncodes;
      }
      return true;
    }
    std::vector<uint8_t> dict_match(d.ncodes, 0);
    uint16_t matched_entries = 0;
    if (!empty_range) {
      for (uint16_t c = 0; c < d.ncodes; ++c) {
        int64_t v = 0;
        if (!d.ReadInt64(c, &v)) return false;
        const bool hit = EvalIntBetween(v, is_unsigned, lo, hi);
        dict_match[c] = hit ? 1U : 0U;
        matched_entries += hit ? 1U : 0U;
      }
    }
    if (matched_entries == 0U || matched_entries == d.ncodes) {
      for (uint32_t i = 0; i < n; ++i) {
        if (d.ReadCode(i) >= d.ncodes) return false;
      }
      if (matched_entries == d.ncodes) {
        std::fill(match_out->begin(), match_out->end(), uint8_t{1});
      }
      if (eval_units_out != nullptr) {
        *eval_units_out = empty_range ? 1 : d.ncodes;
      }
      return true;
    }
    for (uint32_t i = 0; i < n; ++i) {
      const uint64_t code = d.ReadCode(i);
      if (code >= d.ncodes) return false;
      (*match_out)[i] = dict_match[static_cast<size_t>(code)];
    }
    if (eval_units_out != nullptr) *eval_units_out = d.ncodes;
    return true;
  }
  return false;
}

bool EvalPaxSubRegionAlpDoublePred(const char* region, size_t region_len,
                                   uint32_t n, PaxPredOp op, double target,
                                   std::vector<uint8_t>* match_out,
                                   uint32_t* exc_checked_out) {
  if (match_out == nullptr) return false;
  if (n == 0) {
    match_out->clear();
    if (exc_checked_out != nullptr) *exc_checked_out = 0;
    return true;
  }
  if (region == nullptr) return false;
  ParsedAlpHeader alp;
  uint32_t iprm = 0;
  ParsedDictHeader dict;
  if (!ParseAlpHeader(region, region_len, n, &alp) ||
      !ValidateAlpInner(alp, n, &iprm, &dict)) {
    return false;
  }
  const double factor = AlpFactorOf(alp.exp);
  match_out->assign(n, 0);
  const char* const end = region + region_len;

  if (alp.backend == PaxChunk::Scheme::kConst) {
    const auto m = static_cast<int64_t>(ReadBE64(alp.inner));
    const double v =
        Chimp128Double(static_cast<uint64_t>(AlpDecodeMantissa(m, factor)));
    const uint8_t hit = EvalDblCmp(v, op, target) ? 1U : 0U;
    std::fill(match_out->begin(), match_out->end(), hit);
  } else if (alp.backend == PaxChunk::Scheme::kRle) {
    uint32_t pos = 0;
    if (!WalkRleRuns(
            alp.inner, end, iprm, n,
            [&](int64_t m, uint32_t p0, uint32_t p1) {
              const double v = Chimp128Double(
                  static_cast<uint64_t>(AlpDecodeMantissa(m, factor)));
              const uint8_t hit = EvalDblCmp(v, op, target) ? 1U : 0U;
              std::fill(match_out->begin() + p0, match_out->begin() + p1, hit);
            },
            &pos) ||
        pos != n) {
      return false;
    }
  } else if (alp.backend == PaxChunk::Scheme::kDict) {
    std::vector<uint8_t> dict_match(dict.ncodes, 0);
    for (uint16_t c = 0; c < dict.ncodes; ++c) {
      int64_t m = 0;
      if (!dict.ReadInt64(c, &m)) return false;
      const double v =
          Chimp128Double(static_cast<uint64_t>(AlpDecodeMantissa(m, factor)));
      dict_match[c] = EvalDblCmp(v, op, target) ? 1U : 0U;
    }
    for (uint32_t i = 0; i < n; ++i) {
      const uint64_t code = dict.ReadCode(i);
      if (code >= dict.ncodes) return false;
      (*match_out)[i] = dict_match[static_cast<size_t>(code)];
    }
  } else if (alp.backend == PaxChunk::Scheme::kBitWeave) {
    for (uint32_t i = 0; i < n; ++i) {
      const int64_t m = Int64AtBitWeave(alp.inner, 0, 0, i, end);
      const double v =
          Chimp128Double(static_cast<uint64_t>(AlpDecodeMantissa(m, factor)));
      (*match_out)[i] = EvalDblCmp(v, op, target) ? 1U : 0U;
    }
  } else {
    return false;
  }

  // LN-15: individually re-evaluate every exception patch in binary64.
  for (uint32_t k = 0; k < alp.nexc; ++k) {
    const char* ep = alp.exc + (static_cast<size_t>(k) * 10U);
    const uint32_t pos = ReadBE16(ep);
    if (pos >= n) return false;
    const double exact_val = Chimp128Double(ReadBE64(ep + 2));
    (*match_out)[pos] = EvalDblCmp(exact_val, op, target) ? 1U : 0U;
  }
  if (exc_checked_out != nullptr) *exc_checked_out = alp.nexc;
  return true;
}

bool ApplyPaxDictFunctor16(const char* region, size_t region_len, uint32_t n,
                           std::span<const uint8_t> entry_values,
                           std::span<const uint8_t> entry_errors,
                           uint8_t* out_values, uint8_t* out_errors) {
  if (n == 0) return true;
  if (region == nullptr || out_values == nullptr || out_errors == nullptr) {
    return false;
  }
  ParsedDictHeader d;
  if (!ParseDictHeader(region, region + region_len, n, 8, &d) ||
      d.ncodes == 0 || d.ncodes > 16 || entry_values.size() < d.ncodes ||
      entry_errors.size() < d.ncodes) {
    return false;
  }
  std::array<uint8_t, 16> val_tbl{};
  std::array<uint8_t, 16> err_tbl{};
  for (uint16_t c = 0; c < d.ncodes; ++c) {
    val_tbl[c] = entry_values[c];
    err_tbl[c] = entry_errors[c] != 0 ? 1U : 0U;
  }
  std::array<uint8_t, 16> codes_buf{};
  uint32_t i = 0;
  while (i < n) {
    const uint32_t chunk = std::min<uint32_t>(16U, n - i);
    for (uint32_t k = 0; k < chunk; ++k) {
      const uint64_t code = d.ReadCode(i + k);
      if (code >= d.ncodes) return false;
      codes_buf[k] = static_cast<uint8_t>(code);
    }
    if (chunk == 16U) {
#if defined(__AVX2__)
      const __m128i vtbl =
          _mm_loadu_si128(reinterpret_cast<const __m128i*>(val_tbl.data()));
      const __m128i etbl =
          _mm_loadu_si128(reinterpret_cast<const __m128i*>(err_tbl.data()));
      const __m128i idx =
          _mm_loadu_si128(reinterpret_cast<const __m128i*>(codes_buf.data()));
      _mm_storeu_si128(reinterpret_cast<__m128i*>(out_values + i),
                       _mm_shuffle_epi8(vtbl, idx));
      _mm_storeu_si128(reinterpret_cast<__m128i*>(out_errors + i),
                       _mm_shuffle_epi8(etbl, idx));
      i += chunk;
      continue;
#elif defined(__ARM_NEON) && defined(__aarch64__)
      const uint8x16_t vtbl = vld1q_u8(val_tbl.data());
      const uint8x16_t etbl = vld1q_u8(err_tbl.data());
      const uint8x16_t idx = vld1q_u8(codes_buf.data());
      vst1q_u8(out_values + i, vqtbl1q_u8(vtbl, idx));
      vst1q_u8(out_errors + i, vqtbl1q_u8(etbl, idx));
      i += chunk;
      continue;
#endif
    }
    for (uint32_t k = 0; k < chunk; ++k) {
      const uint8_t c = codes_buf[k];
      out_values[i + k] = val_tbl[c];
      out_errors[i + k] = err_tbl[c];
    }
    i += chunk;
  }
  return true;
}

std::optional<PaxSubRegionSummary> SummarizePaxSubRegionAllVisible(
    const char* region, size_t region_len, PaxChunk::Scheme scheme,
    uint32_t param, uint32_t n, ValueType type, bool is_unsigned,
    bool all_visible, bool pred_holds_all) {
  if (!all_visible || !pred_holds_all || n == 0 || region == nullptr) {
    return std::nullopt;
  }
  const bool is_int = type == ValueType::kInt64 || type == ValueType::kDate ||
                      type == ValueType::kTime;
  const bool is_dbl = type == ValueType::kDouble;
  if (!is_int && !is_dbl) return std::nullopt;

  PaxSubRegionSummary out;
  out.row_count = n;
  const char* const end = region + region_len;

  auto note_int = [&](int64_t v, uint64_t count) {
    if (count == 0) return;
    if (!out.has_int_min_max) {
      out.int_min = out.int_max = v;
      out.has_int_min_max = true;
    } else if (is_unsigned) {
      if (static_cast<uint64_t>(v) < static_cast<uint64_t>(out.int_min))
        out.int_min = v;
      if (static_cast<uint64_t>(v) > static_cast<uint64_t>(out.int_max))
        out.int_max = v;
    } else {
      out.int_min = std::min(out.int_min, v);
      out.int_max = std::max(out.int_max, v);
    }
    if (!is_unsigned) {
      out.has_exact_int_sum = true;
      out.int_sum += static_cast<platform::Int128>(v) *
                     static_cast<platform::Int128>(count);
    }
  };
  auto note_dbl = [&](double v) {
    if (std::isnan(v)) {
      out.has_nan = true;
      out.has_dbl_min_max = false;
      return;
    }
    if (out.has_nan) return;
    if (!out.has_dbl_min_max) {
      out.dbl_min = out.dbl_max = v;
      out.has_dbl_min_max = true;
    } else {
      out.dbl_min = std::min(out.dbl_min, v);
      out.dbl_max = std::max(out.dbl_max, v);
    }
  };

  if (is_int) {
    if (scheme == PaxChunk::Scheme::kConst) {
      if (region_len < 8) return std::nullopt;
      note_int(static_cast<int64_t>(ReadBE64(region)), n);
      return out;
    }
    if (scheme == PaxChunk::Scheme::kRle) {
      uint32_t pos = 0;
      if (!WalkRleRuns(
              region, end, param, n,
              [&](int64_t v, uint32_t p0, uint32_t p1) {
                note_int(v, static_cast<uint64_t>(p1 - p0));
              },
              &pos) ||
          pos != n) {
        return std::nullopt;
      }
      return out;
    }
    if (scheme == PaxChunk::Scheme::kDict ||
        scheme == PaxChunk::Scheme::kOpDict) {
      ParsedDictHeader d;
      if (!ParseDictHeader(region, end, n, 8, &d)) return std::nullopt;
      std::vector<uint64_t> freq(d.ncodes, 0);
      for (uint32_t i = 0; i < n; ++i) {
        const uint64_t code = d.ReadCode(i);
        if (code >= d.ncodes) return std::nullopt;
        ++freq[static_cast<size_t>(code)];
      }
      for (uint16_t c = 0; c < d.ncodes; ++c) {
        if (freq[c] == 0) continue;
        int64_t v = 0;
        if (!d.ReadInt64(c, &v)) return std::nullopt;
        note_int(v, freq[c]);
      }
      return out;
    }
    return std::nullopt;
  }

  // DOUBLE / ALP: NEVER populate has_exact_int_sum (C5 ExactF64Sum rule).
  std::vector<int64_t> decoded(n);
  if (!DecodeInt64RegionFast(region, end, scheme, param, n, decoded.data())) {
    return std::nullopt;
  }
  for (uint32_t i = 0; i < n; ++i) {
    note_dbl(Chimp128Double(static_cast<uint64_t>(decoded[i])));
  }
  out.has_exact_int_sum = false;
  return out;
}

bool BuildPaxDictCodeRemap(std::span<const std::string_view> src_entries,
                           std::span<const std::string_view> dst_entries,
                           bool case_insensitive,
                           std::vector<uint32_t>* remap_out,
                           bool* injective_out) {
  if (remap_out == nullptr || injective_out == nullptr) return false;
  remap_out->assign(src_entries.size(), kPaxDictCodeMiss);
  *injective_out = true;
  auto fold_key = [&](std::string_view sv) -> std::string {
    return case_insensitive ? FoldCaseForCollation(sv) : std::string(sv);
  };
  std::unordered_map<std::string, uint32_t> dst_map;
  dst_map.reserve(dst_entries.size());
  for (size_t j = 0; j < dst_entries.size(); ++j) {
    if (!dst_map.emplace(fold_key(dst_entries[j]), static_cast<uint32_t>(j))
             .second) {
      // Duplicate/colliding dst_entries cannot be represented by a 1:1 remap.
      *injective_out = false;
      return false;
    }
  }
  std::unordered_map<uint32_t, uint8_t> seen_dst;
  seen_dst.reserve(src_entries.size());
  for (size_t i = 0; i < src_entries.size(); ++i) {
    const auto it = dst_map.find(fold_key(src_entries[i]));
    if (it == dst_map.end()) continue;
    (*remap_out)[i] = it->second;
    if (!seen_dst.emplace(it->second, 1U).second) {
      *injective_out = false;
    }
  }
  return true;
}

}  // namespace tinylamb
