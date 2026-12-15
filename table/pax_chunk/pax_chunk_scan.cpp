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
#include <bit>
#include <cmath>
#include <iostream>
#include <numeric>
#include <ranges>
#include <utility>

#include "common/platform/process.hpp"
#include "table/pax_chunk/codec_block_benchmark.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {

namespace {

bool ParseSmallDict8(const char* region, uint32_t n, uint32_t param,
                     const char* end, ParsedDictHeader* d) {
  return ParseDictHeader(region, end, n, 8, d) && d->ncodes <= 1024 &&
         param == d->ncodes;
}

bool DictCodeHistogramImpl(const char* region, uint32_t n, uint32_t param,
                           const char* end, std::vector<uint64_t>* freq,
                           ParsedDictHeader* dict_out) {
  ParsedDictHeader d;
  if (freq == nullptr || !ParseSmallDict8(region, n, param, end, &d)) {
    return false;
  }
  if (dict_out != nullptr) {
    *dict_out = d;
  }
  freq->assign(static_cast<size_t>(d.ncodes) + 1, 0);
  const auto cw32 = static_cast<uint32_t>(d.cw);
  const bool b_exp = DictPassByteExpandable(cw32);
  const uint32_t pb = b_exp ? (8U / cw32) : 1U, mask = (1U << cw32) - 1U;
  const auto* src = reinterpret_cast<const uint8_t*>(d.codes);
  WordBitReader br(d.codes, d.dict);
  for (uint32_t i = 0; i < n; ++i) {
    const uint64_t c =
        b_exp ? ((src[i / pb] >> (8U - cw32 * ((i % pb) + 1U))) & mask)
              : br.get(d.cw);
    ++(*freq)[c < d.ncodes ? c : d.ncodes];
  }
  return true;
}

template <typename Fn>
uint64_t ForEachOpDictMatch(const ParsedDictHeader& d, uint32_t n, uint64_t lo,
                            uint64_t span, bool clamp_pass, Fn&& on_hit) {
  WordBitReader br(d.codes, d.dict);
  const bool exact = (1ULL << d.cw) == d.ncodes;
  uint64_t cnt = 0;
  for (uint32_t i = 0; i < n; ++i) {
    const uint64_t c = br.get(d.cw);
    const bool in_dom = exact || c < d.ncodes;
    if (in_dom ? (c - lo < span) : clamp_pass) {
      ++cnt;
      on_hit(i, c, in_dom);
    }
  }
  return cnt;
}

}  // namespace

bool DictCodeHistogram(const char* region, uint32_t n, uint32_t param,
                       const char* region_end,
                       std::vector<uint64_t>* freq_out) {
  return DictCodeHistogramImpl(region, n, param, region_end, freq_out, nullptr);
}

bool DictColumnSum(const char* region, uint32_t n, uint32_t param,
                   const char* region_end, int64_t* sum_out) {
  std::vector<uint64_t> freq;
  ParsedDictHeader d;
  if (sum_out == nullptr ||
      !DictCodeHistogramImpl(region, n, param, region_end, &freq, &d)) {
    return false;
  }
  platform::Int128 sum = 0;
  for (uint16_t k = 0; k < d.ncodes; ++k) {
    sum += static_cast<platform::Int128>(d.ValueAt(k)) *
           static_cast<platform::Int128>(freq[k]);
  }
  if (!FitsInI64(sum)) {
    return false;
  }
  *sum_out = static_cast<int64_t>(sum);
  return true;
}

void OpDictWindowForValue(const char* region, uint32_t n, uint32_t param,
                          PaxChunk::CompareOp op, int64_t lit, uint64_t* lo,
                          uint64_t* span, bool* clamp_pass) {
  const int cw = BitsNeeded(param > 0 ? param - 1 : 0);
  const char* dict =
      region + 2 + ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8);
  auto at = [&](uint64_t d) {
    return static_cast<int64_t>(ReadBE64(dict + (d * 8)));
  };
  const auto bnd = [&](bool upper) {
    uint16_t a = 0, b = static_cast<uint16_t>(param);
    while (a < b) {
      const auto m = static_cast<uint16_t>(a + ((b - a) / 2));
      if (upper ? (at(m) <= lit) : (at(m) < lit)) {
        a = static_cast<uint16_t>(m + 1);
      } else {
        b = m;
      }
    }
    return uint64_t{a};
  };
  using Op = PaxChunk::CompareOp;
  const uint64_t wlo = (op == Op::kEq || op == Op::kGe) ? bnd(false)
                       : (op == Op::kGt)                ? bnd(true)
                                                        : 0;
  const uint64_t whi = (op == Op::kEq)
                           ? ((wlo < param && at(wlo) == lit) ? wlo + 1 : wlo)
                       : (op == Op::kLt || op == Op::kLe) ? bnd(op == Op::kLe)
                                                          : param;
  *lo = wlo;
  *span = whi - wlo;
  *clamp_pass = EvalCompareOp(op, int64_t{0}, lit);
}

bool OpDictRegionCountSum(const char* region, uint32_t n, uint32_t param,
                          const char* region_end, PaxChunk::CompareOp op,
                          int64_t lit, uint64_t* count_out, int64_t* sum_out) {
  ParsedDictHeader d;
  if (count_out == nullptr ||
      !ParseSmallDict8(region, n, param, region_end, &d)) {
    return false;
  }
  uint64_t lo = 0, span = 0, sum = 0;
  bool clamp_pass = false;
  OpDictWindowForValue(region, n, param, op, lit, &lo, &span, &clamp_pass);
  *count_out = ForEachOpDictMatch(d, n, lo, span, clamp_pass,
                                  [&](uint32_t, uint64_t c, bool in_dom) {
                                    if (in_dom && sum_out != nullptr) {
                                      sum += ReadBE64(d.dict + (c * 8));
                                    }
                                  });
  if (sum_out != nullptr) {
    *sum_out = static_cast<int64_t>(sum);
  }
  return true;
}

namespace codec_benchmark {

bool OpDictRangeFold(const EncodedBlock& block, int64_t low, int64_t high,
                     uint32_t row_offset, std::span<uint64_t> output_mask,
                     uint64_t* count_out) {
  ParsedDictHeader d;
  const char* reg = block.bytes.data();
  const uint32_t n = block.row_count;
  if (count_out == nullptr || block.kind != ValueKind::kInt64 ||
      block.scheme != Scheme::kOpDict ||
      !ParseSmallDict8(reg, n, block.param, reg + block.bytes.size(), &d) ||
      (!output_mask.empty() &&
       static_cast<uint64_t>(row_offset) + n > output_mask.size() * 64ULL)) {
    return false;
  }
  uint64_t lo_c = 0, hi_c = 0, ig = 0;
  bool ic = false;
  if (low < high) {
    OpDictWindowForValue(reg, n, block.param, PaxChunk::CompareOp::kGe, low,
                         &lo_c, &ig, &ic);
    OpDictWindowForValue(reg, n, block.param, PaxChunk::CompareOp::kLt, high,
                         &ig, &hi_c, &ic);
  }
  *count_out = ForEachOpDictMatch(
      d, n, lo_c, hi_c > lo_c ? hi_c - lo_c : 0, low <= 0 && 0 < high,
      [&](uint32_t row, uint64_t, bool) {
        if (!output_mask.empty()) {
          SetLsbBit(output_mask.data(), row_offset + row);
        }
      });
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
    if (null_bmp == nullptr || !TestMsbBit(null_bmp, i)) {
      count += static_cast<uint32_t>(EvalCompareOp(
          op, Int64RegionAt(region, s, param, n, i, region_end), lit));
    }
  }
  return count;
}

namespace {

bool EnvSet(const char* name) { return platform::GetEnv(name) != nullptr; }

size_t HashIndexSize(size_t run_size) {
  const size_t spr = EnvSet("TINYLAMB_SMALL_HASH_IDX") ? 2 : 4;
  return std::bit_ceil(std::max<size_t>(1, run_size * spr));
}

bool DecompressRegionImpl(std::string_view in, size_t out_sz, bool strict,
                          std::vector<char>* out) {
  out->clear();
  out->reserve(out_sz);
  const auto* p = reinterpret_cast<const uint8_t*>(in.data());
  const size_t n = in.size();
  size_t pos = 0;
  for (; pos < n && out->size() < out_sz;) {
    const uint8_t ctrl = p[pos++];
    const size_t rem = out_sz - out->size();
    if ((ctrl & 0x80U) == 0) {
      const size_t run = static_cast<size_t>(ctrl) + 1;
      if (strict && (run > n - pos || run > rem)) {
        return false;
      }
      const size_t take = std::min({run, n - pos, rem});
      out->insert(out->end(), in.data() + pos, in.data() + pos + take);
      pos += take;
    } else {
      if (pos + 2 > n) {
        return !strict;
      }
      const size_t ml = static_cast<size_t>(ctrl & 0x7FU) + 3;
      const size_t off = p[pos] | (static_cast<size_t>(p[pos + 1]) << 8U);
      pos += 2;
      if (off == 0 || off > out->size()) {
        return !strict;
      }
      if (strict && ml > rem) {
        return false;
      }
      for (size_t k = 0, take = std::min(ml, rem); k < take; ++k) {
        out->push_back((*out)[out->size() - off]);
      }
    }
  }
  return !strict || (out->size() == out_sz && pos == n);
}

struct XorBuildScratch {
  std::vector<uint64_t> keys, hash;
  std::vector<uint16_t> bk, kl, order;
  std::vector<uint32_t> start, fill, stk, peel;
  std::vector<std::array<uint16_t, 3>> refs;
  std::vector<uint8_t> done;

  void Prepare(size_t n, size_t m) {
    refs.resize(n);
    order.resize(n);
    start.resize(m + 1);
    fill.resize(m);
    stk.resize(m);
    hash.resize(std::max(hash.size(), n));
    peel.resize(std::max(peel.size(), n));
    kl.resize(std::max(kl.size(), n * 3));
  }
};

uint32_t HashIndexSlot(int64_t k, uint32_t mask) {
  auto h = static_cast<uint64_t>(k);
  h ^= h >> 33;
  h *= 0xFF51AFD7ED558CCDULL;
  return static_cast<uint32_t>((h ^ (h >> 33)) & mask);
}

bool InsertFirstHashSlot(std::vector<int64_t>& keys,
                         std::vector<uint32_t>& rows, uint32_t mask, int64_t k,
                         uint32_t row_idx) {
  uint32_t s = HashIndexSlot(k, mask);
  for (size_t probes = 0; rows[s] != UINT32_MAX && keys[s] != k;) {
    s = (s + 1) & mask;
    if (++probes > mask) {
      return false;
    }
  }
  if (rows[s] == UINT32_MAX) {
    keys[s] = k;
    rows[s] = row_idx;
  }
  return true;
}

Status ValidateSortedRunForPax(const SortedRun& run, const Schema& sc) {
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
  const auto& blob = run.Blob();
  const size_t bsz = blob.size();
  std::string_view prev;
  for (size_t i = 0; i < run.Size(); ++i) {
    const auto e = run.GetEntry(i);
    if (e.key_offset_ > bsz || bsz - e.key_offset_ < 4) {
      return StatusError(StatusCode::kCorrupt, "invalid sorted-run key offset");
    }
    const size_t len = ReadBE32(blob.data() + e.key_offset_);
    if (len > bsz - e.key_offset_ - 4) {
      return StatusError(StatusCode::kCorrupt, "truncated sorted-run key");
    }
    const std::string_view key(blob.data() + e.key_offset_ + 4, len);
    if ((i > 0 && key < prev) || (!e.IsDeleted() && e.row_offset_ >= bsz)) {
      return StatusError(StatusCode::kCorrupt,
                         (i > 0 && key < prev)
                             ? "sorted-run keys are out of order"
                             : "invalid sorted-run row offset");
    }
    prev = key;
  }
  return Status::kSuccess;
}

void BuildRgInvertedCells(const std::vector<RgColumnProfile>& prof,
                          uint32_t rg_idx, PaxChunk::Footer* f) {
  for (slot_t c = 0; c < f->column_count; ++c) {
    const auto& post = prof[c].postings;
    if (!prof[c].is_i64 || prof[c].postings_big || post.key_count < 2) {
      continue;
    }
    InvertedCell cell{.group = rg_idx, .column = c, .postings = {}};
    cell.postings.reserve(post.key_count);
    for (size_t k = 0; k < post.key_count; ++k) {
      cell.postings.push_back({post.keys[k],
                               {post.rows.begin() + post.offsets[k],
                                post.rows.begin() + post.offsets[k + 1]}});
    }
    std::ranges::sort(cell.postings, {}, &InvertedPosting::value);
    f->inv_idx_present = true;
    f->inv_index.push_back(std::move(cell));
  }
}

template <typename Dst, typename Src>
void AppendRange(Dst& dst, const Src& src) {
  dst.insert(dst.end(), std::begin(src), std::end(src));
}

void BuildRgXorCells(const std::vector<RgColumnProfile>& prof, uint32_t rg_idx,
                     XorBuildScratch* xs, PaxChunk::Footer* f) {
  auto& [keys, hash, bk, kl, order, start, fill, stk, peel, refs, done] = *xs;
  for (slot_t c = 0; c < f->column_count; ++c) {
    bool covered = !prof[c].is_i64;
    for (size_t i = f->inv_index.size(); !covered && i > 0;) {
      --i;
      if (f->inv_index[i].group < rg_idx) {
        break;
      }
      covered = f->inv_index[i].group == rg_idx && f->inv_index[i].column == c;
    }
    keys.clear();
    if (!covered) {
      prof[c].xorset.ForEach([&](uint64_t k, uint64_t) { keys.push_back(k); });
    }
    const size_t n = keys.size();
    if (n == 0) {
      continue;
    }
    const size_t m = 32 + ((160 * n + 99) / 100);
    xs->Prepare(n, m);
    const FastMod64 mod(m);
    for (uint32_t seed = 0; seed < 32; ++seed) {
      bk.assign(m, 0);
      for (size_t k = 0; k < n; ++k) {
        const uint64_t h =
            (hash[k] = XorHash64(static_cast<int64_t>(keys[k]), seed));
        refs[k] = {static_cast<uint16_t>(mod(h)),
                   static_cast<uint16_t>(mod(XorRotL(h, 21))),
                   static_cast<uint16_t>(mod(XorRotL(h, 42)))};
        for (uint16_t b : refs[k]) {
          ++bk[b];
        }
      }
      uint32_t sp = 0, cur = 0, osz = 0;
      for (uint32_t b = 0; b < m; cur += bk[b++]) {
        start[b] = cur;
        if (bk[b] == 1) {
          stk[sp++] = b;
        }
      }
      start[m] = cur;
      std::copy_n(start.data(), m, fill.data());
      for (size_t k = 0; k < n; ++k) {
        for (uint16_t b : refs[k]) {
          kl[fill[b]++] = static_cast<uint16_t>(k);
        }
      }
      done.assign(n, 0);
      while (sp != 0) {
        const uint32_t b = stk[--sp];
        const auto it = std::find_if(
            kl.begin() + start[b], kl.begin() + start[b + 1],
            [&](uint16_t cand) { return bk[b] == 1 && done[cand] == 0; });
        if (it == kl.begin() + start[b + 1]) {
          continue;
        }
        const uint16_t k = *it;
        done[k] = 1;
        peel[k] = b;
        order[osz++] = k;
        for (uint16_t rb : refs[k]) {
          if (--bk[rb] == 1) {
            stk[sp++] = rb;
          }
        }
      }
      if (osz != n) {
        continue;
      }
      XorCell built{.group = rg_idx,
                    .column = c,
                    .seed = seed,
                    .table = std::vector<uint8_t>(m, 0)};
      for (uint32_t t = osz; t-- > 0;) {
        const uint16_t k = order[t];
        const uint32_t b0 = peel[k];
        auto v = static_cast<uint8_t>(hash[k] & 0xFF);
        for (uint16_t rb : refs[k]) {
          v ^= (rb != b0) ? built.table[rb] : uint8_t{0};
        }
        built.table[b0] = v;
      }
      f->xor_present = true;
      f->xor_cells.push_back(std::move(built));
      break;
    }
  }
}

void UpdateRgHashAndZoneStats(const Schema& sc, size_t run_size,
                              const std::vector<RgColumnProfile>& prof,
                              const std::vector<Row>& group_rows,
                              size_t group_fill, size_t total_rows,
                              PaxChunk::Footer* f) {
  const slot_t kci = sc.KeyColumnIndex();
  if (sc.GetColumn(kci).Type() != ValueType::kInt64) {
    return;
  }
  const RgColumnProfile& kp = prof[kci];
  if (!EnvSet("TINYLAMB_NO_HASH_IDX") && !f->hash_idx_present) {
    f->hash_idx_present = true;
    const size_t sz = HashIndexSize(run_size);
    f->hash_idx_log2 = static_cast<uint8_t>(std::countr_zero(sz));
    f->hash_keys.assign(sz, INT64_MIN);
    f->hash_rows.assign(sz, UINT32_MAX);
  }
  if (f->hash_idx_present) {
    const auto mask = static_cast<uint32_t>(f->hash_keys.size() - 1);
    const size_t base = total_rows - group_fill,
                 lim = kp.typed_clean ? kp.vals.size() : group_fill;
    for (size_t ri = 0; ri < lim; ++ri) {
      if (kp.typed_clean && ri + 16 < lim) {
        const uint32_t spf = HashIndexSlot(kp.vals[ri + 16], mask);
        __builtin_prefetch(&f->hash_rows[spf]);
        __builtin_prefetch(&f->hash_keys[spf]);
      }
      if (kp.typed_clean
              ? (!kp.has_null ||
                 !TestMsbBit(kp.null_bmp.data(), static_cast<uint32_t>(ri)))
              : !group_rows[ri][kci].IsNull()) {
        InsertFirstHashSlot(
            f->hash_keys, f->hash_rows, mask,
            kp.typed_clean ? kp.vals[ri] : group_rows[ri][kci].AsInt64(),
            static_cast<uint32_t>(base + ri));
      }
    }
  }
  if (kp.mn <= kp.mx && (f->row_counts.size() == 1 || f->zone_map_present)) {
    f->zone_map_present = true;
    f->group_min_keys.push_back(kp.mn);
    f->group_max_keys.push_back(kp.mx);
  } else if (kp.mn > kp.mx) {
    f->zone_map_present = false;
    f->group_min_keys.clear();
    f->group_max_keys.clear();
  }
}

void FinalizePgmIndex(bool pgm_usable, const std::vector<int64_t>& keys,
                      PaxChunk::Footer* f) {
  constexpr uint32_t kEps = 16;
  constexpr double kInf = std::numeric_limits<double>::infinity();
  if (!pgm_usable || keys.empty() || !std::ranges::is_sorted(keys)) {
    return;
  }
  size_t start = 0;
  int64_t key0 = keys[0];
  double low = -kInf, high = kInf;
  auto emit = [&](size_t next, double lo_s, double hi_s) {
    const double slope = (lo_s + hi_s) / 2;
    f->pgm_segments.push_back(
        {key0, start, std::isfinite(slope) ? slope : 0.0});
    start = next;
    key0 = next < keys.size() ? keys[next] : 0;
    low = -kInf;
    high = kInf;
  };
  for (size_t i = 1; i < keys.size(); ++i) {
    if (keys[i] == key0) {
      if (i - start > kEps) {
        emit(i, low, high);
      }
      continue;
    }
    const double plo = low, phi = high,
                 dx = static_cast<double>(static_cast<uint64_t>(keys[i]) -
                                          static_cast<uint64_t>(key0)),
                 rel = static_cast<double>(i - start);
    low = std::max((rel - static_cast<double>(kEps)) / dx, low);
    high = std::min((rel + static_cast<double>(kEps)) / dx, high);
    if (low > high) {
      emit(i, plo, phi);
    }
  }
  emit(keys.size(), low, high);
  f->pgm_present = true;
  f->pgm_eps = kEps;
}

void WriteInvPosting(std::vector<char>& out, const InvertedPosting& p) {
  AppendBE64(out, static_cast<uint64_t>(p.value));
  std::vector<std::pair<uint16_t, uint16_t>> runs;
  for (size_t k = 0, e = 0; k < p.rows.size(); k = e) {
    for (e = k + 1; e < p.rows.size() && p.rows[e] == p.rows[e - 1] + 1; ++e) {
    }
    runs.emplace_back(p.rows[k], static_cast<uint16_t>(e - k));
  }
  const size_t rb = 2 + (runs.size() * 4), ab = 2 + (p.rows.size() * 2);
  const uint8_t ct = (rb <= ab && rb <= 128) ? 2 : (ab <= 128 ? 0 : 1);
  out.push_back(static_cast<char>(ct));
  if (ct != 1) {
    const size_t n = (ct == 0 ? p.rows.size() : runs.size());
    AppendBE16(out, static_cast<uint16_t>(n));
    for (size_t i = 0; i < n; ++i) {
      AppendBE16(out, ct == 0 ? p.rows[i] : runs[i].first);
      if (ct == 2) {
        AppendBE16(out, runs[i].second);
      }
    }
  } else {
    std::array<uint64_t, 16> words{};
    for (uint16_t r : p.rows) {
      SetLsbBit(words.data(), r);
    }
    for (uint64_t w : words) {
      AppendBE64(out, w);
    }
  }
}

void SerializeFooterAndStats(
    const Schema& sc, uint64_t generation, std::vector<FlatMapI64>& col_freq,
    const std::vector<std::vector<ModeFrontEntry>>& mode_front,
    const std::vector<int64_t>& col_mode_val,
    const std::vector<uint64_t>& col_mode_cnt, PaxChunk::Footer* f,
    std::vector<char>* data, size_t* footer_start_out) {
  constexpr int B = PaxChunk::Footer::ColumnStats::HIST_BINS;
  f->col_modes.assign(f->column_count, 0);
  f->col_mode_counts.assign(f->column_count, 0);
  f->col_hists.assign(static_cast<size_t>(f->column_count) * B, 0);
  for (slot_t c = 0; c < f->column_count; ++c) {
    for (const ModeFrontEntry& fe : mode_front[c]) {
      if (fe.count != fe.synced) {
        *col_freq[c].UpsertSlot(static_cast<uint64_t>(fe.key)) +=
            fe.count - fe.synced;
      }
    }
    if (sc.GetColumn(c).Type() == ValueType::kInt64 &&
        f->col_maxs[c] >= f->col_mins[c]) {
      f->col_modes[c] = col_mode_val[c];
      f->col_mode_counts[c] = col_mode_cnt[c];
      const int64_t mn = f->col_mins[c], mx = f->col_maxs[c];
      col_freq[c].ForEach([&](uint64_t key, uint64_t cnt) {
        f->col_hists[(static_cast<size_t>(c) * B) +
                     HistogramBin(static_cast<int64_t>(key), mn, mx, B)] += cnt;
      });
    }
  }
  auto& out = *data;
  auto wr = [&](auto... vs) {
    auto one = [&](auto v) {
      if constexpr (sizeof(v) == 1) {
        out.push_back(static_cast<char>(v));
      } else if constexpr (sizeof(v) == 2) {
        AppendBE16(out, static_cast<uint16_t>(v));
      } else if constexpr (sizeof(v) == 4) {
        AppendBE32(out, static_cast<uint32_t>(v));
      } else {
        AppendBE64(out, static_cast<uint64_t>(v));
      }
    };
    (one(vs), ...);
  };
  auto wr_vec = [&](const auto&... vecs) {
    auto one = [&](const auto& v) {
      if constexpr (sizeof(*v.begin()) == 1) {
        AppendRange(out, v);
      } else {
        for (const auto& x : v) {
          wr(x);
        }
      }
    };
    (one(vecs), ...);
  };
  auto opt = [&](bool flag) {
    wr(static_cast<uint8_t>(flag));
    return flag;
  };
  auto opt_rows = [&](bool flag, size_t n, const auto&... vs) {
    if (opt(flag)) {
      for (size_t i = 0; i < n; ++i) {
        wr(vs[i]...);
      }
    }
  };
  *footer_start_out = out.size();
  f->format_version = EnvSet("TINYLAMB_NO_CRC") ? 1U : 2U;
  f->generation = generation;
  wr(f->schema_version, f->format_version, f->row_group_count, f->column_count,
     f->key_column_index,
     static_cast<uint8_t>(sc.GetColumn(f->key_column_index).Type()),
     static_cast<uint8_t>(f->zone_map_present), f->generation);
  wr_vec(f->row_counts, f->column_offsets);
  if (f->zone_map_present) {
    wr_vec(f->group_min_keys, f->group_max_keys);
  }
  wr_vec(f->encodings, f->params);
  opt_rows(f->col_stats_present, f->column_count, f->col_sum_valid,
           f->col_counts, f->col_sums);
  opt_rows(f->all_zm_present, f->all_zone_mins.size(), f->all_zone_mins,
           f->all_zone_maxs);
  opt_rows(f->bloom_present, f->rg_blooms.size(), f->rg_blooms);
  opt_rows(f->rg_sums_present, f->rg_sums.size(), f->rg_sums);
  if (opt(f->hll_present)) {
    wr_vec(f->hll_sketches);
  }
  if (opt(f->hash_idx_present)) {
    wr(static_cast<uint8_t>(f->hash_idx_log2));
    const size_t sz = size_t{1} << f->hash_idx_log2;
    auto wr_le = [&](const auto& vec) {
      for (size_t i = 0; i < sz; ++i) {
        const auto le = sizeof(vec[i]) == 8
                            ? htole64(static_cast<uint64_t>(vec[i]))
                            : htole32(static_cast<uint32_t>(vec[i]));
        out.insert(out.end(), reinterpret_cast<const char*>(&le),
                   reinterpret_cast<const char*>(&le) + sizeof(vec[i]));
      }
    };
    wr_le(f->hash_keys);
    wr_le(f->hash_rows);
  }
  if (opt(f->null_present)) {
    wr_vec(f->null_bitmaps);
  }
  if (opt(f->ext_stats_present)) {
    for (slot_t c = 0; c < f->column_count; ++c) {
      wr(f->col_mins[c], f->col_maxs[c], f->col_nulls[c], f->col_modes[c],
         f->col_mode_counts[c]);
      for (int b = 0; b < B; ++b) {
        wr(f->col_hists[(static_cast<size_t>(c) * B) + b]);
      }
    }
  }
  if (opt(f->inv_idx_present)) {
    wr(static_cast<uint32_t>(f->inv_index.size()));
    for (const InvertedCell& cell : f->inv_index) {
      wr(cell.group, static_cast<uint32_t>(cell.column),
         static_cast<uint32_t>(cell.postings.size()));
      for (const InvertedPosting& p : cell.postings) {
        WriteInvPosting(out, p);
      }
    }
  }
  if (opt(f->xor_present)) {
    wr(static_cast<uint32_t>(f->xor_cells.size()));
    for (const XorCell& cell : f->xor_cells) {
      wr(cell.group, static_cast<uint32_t>(cell.column),
         static_cast<uint32_t>(cell.table.size()), cell.seed);
      AppendRange(out, cell.table);
    }
  }
  if (opt(f->pgm_present)) {
    wr(f->pgm_eps, static_cast<uint32_t>(f->pgm_segments.size()));
    for (const PgmSegment& s : f->pgm_segments) {
      wr(s.key, s.pos, std::bit_cast<uint64_t>(s.slope));
    }
  }
  if (f->format_version >= 2) {
    f->crc_data = Crc32cOf(out.data(), *footer_start_out);
    AppendBE32(out, f->crc_data);
    f->crc_footer = Crc32cOf(out.data() + *footer_start_out,
                             out.size() - *footer_start_out);
    AppendBE32(out, f->crc_footer);
  }
}

}  // namespace

std::vector<char> PaxChunk::CompressRegion(std::string_view in) {
  std::vector<char> out;
  const size_t n = in.size();
  const char* p = in.data();
  std::vector<int32_t> tbl(n == 0 ? 0 : (1U << 16), -1);
  size_t i = 0, lit = 0;
  auto flush = [&](size_t end) {
    while (lit < end) {
      const size_t run = std::min<size_t>(end - lit, 127);
      out.push_back(static_cast<char>(run - 1));
      out.insert(out.end(), p + lit, p + lit + run);
      lit += run;
    }
  };
  for (; i < n;) {
    size_t blen = 0, boff = 0;
    if (i + 4 <= n) {
      uint32_t h = 0;
      for (int k = 0; k < 4; ++k) {
        h = (h * 31U) + static_cast<uint8_t>(p[i + k]);
      }
      const int32_t cand = tbl[h &= 0xFFFFU];
      tbl[h] = static_cast<int32_t>(i);
      if (cand >= 0 && static_cast<size_t>(cand) + 65535 >= i) {
        const size_t cu = static_cast<size_t>(cand),
                     ml = std::min<size_t>(n - i, 130);
        size_t l = 0;
        while (l < ml && p[cu + l] == p[i + l]) {
          ++l;
        }
        if (l >= 4) {
          blen = l;
          boff = i - cu;
        }
      }
    }
    if (blen >= 4) {
      flush(i);
      out.push_back(static_cast<char>(0x80U | ((blen - 3) & 0x7FU)));
      out.push_back(static_cast<char>(boff & 0xFFU));
      out.push_back(static_cast<char>((boff >> 8) & 0xFFU));
      lit = (i += blen);
    } else {
      ++i;
    }
  }
  flush(n);
  return out;
}

std::vector<char> PaxChunk::DecompressRegion(std::string_view in,
                                             size_t uncompressed_size) {
  std::vector<char> out;
  DecompressRegionImpl(in, uncompressed_size, false, &out);
  return out;
}

StatusOr<std::vector<char>> PaxChunk::DecompressRegionExact(
    std::string_view in, size_t uncompressed_size) {
  std::vector<char> out;
  if (uncompressed_size > (size_t{1} << 30) ||
      (uncompressed_size == 0
           ? !in.empty()
           : !DecompressRegionImpl(in, uncompressed_size, true, &out))) {
    return Status::kCorruption;
  }
  return {std::move(out)};
}

StatusOr<PaxChunk> PaxChunk::BuildFromSortedRun(const SortedRun& run,
                                                const Schema& sc,
                                                bool /*compress*/) try {
  RETURN_IF_FAIL(ValidateSortedRunForPax(run, sc));
  const slot_t cc = sc.ColumnCount(), kci = sc.KeyColumnIndex();
  const ValueType kvt = sc.GetColumn(kci).Type();
  Footer f;
  f.schema_version = sc.SchemaVersion();
  f.column_count = cc;
  f.key_column_index = kci;
  f.key_column_type = static_cast<uint8_t>(kvt);
  f.ext_stats_present = true;
  f.col_mins.assign(cc, INT64_MAX);
  f.col_maxs.assign(cc, INT64_MIN);
  f.col_nulls.assign(cc, 0);
  const bool no_inv = EnvSet("TINYLAMB_NO_INV_IDX"),
             no_xor = EnvSet("TINYLAMB_NO_XOR8");
  const AdaptiveEnv env{
      .force_plain = ForcePlain(),
      .no_new_schemes = EnvSet("TINYLAMB_NO_NEW_SCHEMES"),
      .no_inv_idx = no_inv,
      .forced_scheme = platform::GetEnv("TINYLAMB_FORCE_SCHEME")};
  const size_t rsv =
      (run.Size() * static_cast<size_t>(cc) * 8) + (64 << 10) +
      ((kvt == ValueType::kInt64 && !EnvSet("TINYLAMB_NO_HASH_IDX"))
           ? HashIndexSize(run.Size()) * 12
           : 0);
  std::vector<char> data;
  data.reserve(rsv);
  bool use_soa = cc > 0;
  std::vector<ValueType> soa_types(cc);
  for (slot_t c = 0; c < cc; ++c) {
    soa_types[c] = sc.GetColumn(c).Type();
    use_soa &= (soa_types[c] == ValueType::kInt64 ||
                soa_types[c] == ValueType::kDouble);
  }
  RgCells soa;
  std::vector<Row> group_rows;
  if (use_soa) {
    soa.payload.assign(cc, std::vector<uint64_t>(kRowGroupSize));
    soa.types.assign(cc, std::vector<uint8_t>(kRowGroupSize));
  } else {
    group_rows.reserve(kRowGroupSize);
  }
  bool pgm_usable = (kvt == ValueType::kInt64);
  std::vector<int64_t> pgm_keys;
  pgm_keys.reserve(pgm_usable ? std::max<size_t>(run.Size(), kRowGroupSize)
                              : kRowGroupSize);
  std::vector<FlatMapI64> col_freq;
  col_freq.reserve(cc);
  for (slot_t c = 0; c < cc; ++c) {
    col_freq.emplace_back(kMaxModeKeys);
  }
  std::vector<std::vector<ModeFrontEntry>> mode_front(
      cc, std::vector<ModeFrontEntry>(kModeFrontSize));
  std::vector<int64_t> col_mode_val(cc, 0);
  std::vector<uint64_t> col_mode_cnt(cc, 0);
  std::vector<RgColumnProfile> prof;
  XorBuildScratch xor_scratch;
  size_t group_fill = 0, total_rows = 0;
  for (SortedRun::Iterator it = run.Begin(sc); it.IsValid();) {
    if (!it.IsDeleted()) {
      if (use_soa) {
        BuildCellsInto(it.GetEntry(), run.Blob(), sc, soa_types, group_fill,
                       &soa);
      } else {
        if (group_fill == group_rows.size()) {
          group_rows.emplace_back();
        }
        if (!it.GetEntry().BuildRowInto(run.Blob(), sc,
                                        &group_rows[group_fill])) {
          return StatusError(StatusCode::kCorrupt, "invalid sorted-run row");
        }
      }
      ++group_fill;
      ++total_rows;
    }
    ++it;
    if ((group_fill != kRowGroupSize && it.IsValid()) || group_fill == 0) {
      continue;
    }
    soa.n = group_fill;
    const std::span<const Row> live =
        use_soa ? std::span<const Row>{}
                : std::span<const Row>(group_rows.data(), group_fill);
    ProfileRowGroup(live, sc, prof, col_freq, col_mode_val, col_mode_cnt,
                    pgm_keys, pgm_usable, use_soa ? &soa : nullptr, mode_front);
    if (!f.col_stats_present) {
      f.col_stats_present = f.all_zm_present = f.bloom_present =
          f.rg_sums_present = f.hll_present = true;
      f.col_sum_valid.assign(cc, 0);
      f.col_counts.assign(cc, 0);
      f.col_sums.assign(cc, 0);
    }
    const auto rg_idx = static_cast<uint32_t>(f.row_counts.size());
    f.row_counts.push_back(static_cast<uint16_t>(group_fill));
    for (slot_t c = 0; c < cc; ++c) {
      if (data.size() > UINT32_MAX) {
        return StatusError(StatusCode::kCorrupt,
                           "PAX chunk exceeds uint32 data offset limit");
      }
      f.column_offsets.push_back(static_cast<uint32_t>(data.size()));
      EncodedCol enc = EncodeColumnAdaptive(c, sc, live, prof[c], env,
                                            use_soa ? &soa : nullptr);
      f.encodings.push_back(static_cast<uint8_t>(enc.scheme));
      f.params.push_back(enc.param);
      AppendRange(data, enc.buf);
      const RgColumnProfile& P = prof[c];
      f.null_present |= P.has_null;
      AppendRange(f.null_bitmaps, P.null_bmp);
      f.col_counts[c] += P.count;
      if (P.is_i64) {
        f.col_nulls[c] += P.null_count;
        int64_t folded = 0;
        const bool wrap = __builtin_add_overflow(f.col_sums[c], P.sum, &folded);
        f.col_sums[c] = folded;
        f.col_sum_valid[c] =
            static_cast<uint8_t>(!P.sum_overflow && !wrap &&
                                 (rg_idx == 0 || f.col_sum_valid[c] != 0));
        f.col_mins[c] = std::min(P.cmin, f.col_mins[c]);
        f.col_maxs[c] = std::max(P.cmax, f.col_maxs[c]);
        AppendRange(f.hll_sketches, P.hll);
      } else {
        f.col_sum_valid[c] = 0;
        f.hll_sketches.resize(f.hll_sketches.size() + 64, 0);
      }
      f.all_zone_mins.push_back(P.is_i64 ? P.mn : INT64_MIN);
      f.all_zone_maxs.push_back(P.is_i64 ? P.mx : INT64_MAX);
      f.rg_blooms.push_back(P.bloom);
      f.rg_sums.push_back(P.sum);
    }
    if (!no_inv) {
      BuildRgInvertedCells(prof, rg_idx, &f);
    }
    if (!no_xor) {
      BuildRgXorCells(prof, rg_idx, &xor_scratch, &f);
    }
    UpdateRgHashAndZoneStats(sc, run.Size(), prof, group_rows, group_fill,
                             total_rows, &f);
    ++f.row_group_count;
    group_fill = 0;
  }
  FinalizePgmIndex(pgm_usable, pgm_keys, &f);
  size_t footer_start = 0;
  SerializeFooterAndStats(sc, run.Generation(), col_freq, mode_front,
                          col_mode_val, col_mode_cnt, &f, &data, &footer_start);
  if (data.size() - footer_start > UINT32_MAX) {
    return StatusError(StatusCode::kCorrupt,
                       "PAX chunk exceeds uint32 footer size limit");
  }
  f.footer_size = static_cast<uint32_t>(data.size() - footer_start);
  AppendBE32(data, f.footer_size);
  PaxChunk chunk{std::move(data), std::move(f)};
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
    rg_prefix_.push_back(total += footer_.row_counts[i]);
  }
}

void PaxChunk::BuildNullBitmapSummary() {
  auto& f = footer_;
  f.null_summary_valid = f.null_any = false;
  f.null_uniform_groups = 0;
  f.null_uniform_stride = 0;
  null_rg_offsets_.clear();
  if (!f.null_present) {
    f.null_summary_valid = true;
    return;
  }
  if (f.row_counts.size() < f.row_group_count) {
    return;
  }
  uint64_t total = 0, first = 0;
  uint32_t uniform = 0;
  bool same = true;
  null_rg_offsets_.resize(f.row_group_count);
  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    null_rg_offsets_[g] = total;
    const uint64_t stride =
        static_cast<uint64_t>(f.column_count) * ((f.row_counts[g] + 7ULL) / 8);
    total += stride;
    same = (g == 0) ? ((first = stride), true) : (same && stride == first);
    uniform += static_cast<uint32_t>(same);
  }
  if (total != f.null_bitmaps.size()) {
    null_rg_offsets_.clear();
    return;
  }
  f.null_uniform_groups = uniform;
  f.null_uniform_stride = first;
  f.null_any =
      std::ranges::any_of(f.null_bitmaps, [](uint8_t b) { return b != 0; });
  f.null_summary_valid = true;
}

void PaxChunk::BuildFsstDirs() {
  fsst_meta_index_.clear();
  fsst_meta_.clear();
  fsst_symbol_offsets_.clear();
  fsst_symbol_lengths_.clear();
  const auto& f = footer_;
  const size_t cells = static_cast<size_t>(f.row_group_count) * f.column_count,
               data_end = ChunkDataEnd(f, data_);
  auto is_fsst = [](uint8_t e) {
    return e == static_cast<uint8_t>(Scheme::kFsst);
  };
  if (cells == 0 || f.column_count == 0 || !FooterArraysValid(f) ||
      cells >= UINT32_MAX || cells > data_.size() + 1 || data_end == 0 ||
      std::none_of(f.encodings.begin(),
                   f.encodings.begin() + static_cast<ptrdiff_t>(cells),
                   is_fsst)) {
    return;
  }
  fsst_meta_index_.assign(cells + 1, 0);
  for (size_t i = 0; i < cells; ++i) {
    fsst_meta_index_[i] = static_cast<uint32_t>(fsst_meta_.size());
    const uint16_t n = f.row_counts[i / f.column_count];
    const char *region = nullptr, *region_end = nullptr;
    ParsedFsstRegion fsst;
    if (!is_fsst(f.encodings[i]) || n == 0 ||
        !ResolveCellRegionSpan(f, i, data_end, data_, &region, &region_end) ||
        !ParseFsstRegionHeader(region, region_end, n, 256, &fsst)) {
      continue;
    }
    uint32_t prev = 0;
    bool valid = true;
    for (uint16_t r = 0; r < n && valid; ++r) {
      const uint32_t cur =
          ReadBE32(fsst.offsets + (static_cast<size_t>(r) * 4));
      valid = cur <= fsst.stream_len && (r == 0 || cur >= prev);
      prev = cur;
    }
    const size_t sym_start = fsst_symbol_offsets_.size();
    const ptrdiff_t soff = fsst.stream - region;
    if (!valid || soff > UINT32_MAX || sym_start > UINT32_MAX) {
      continue;
    }
    for (uint16_t s = 0; s < fsst.symbol_count; ++s) {
      fsst_symbol_offsets_.push_back(
          static_cast<uint32_t>(fsst.symbols[s].data() - region));
      fsst_symbol_lengths_.push_back(
          static_cast<uint8_t>(fsst.symbols[s].size()));
    }
    fsst_meta_.push_back({static_cast<uint32_t>(sym_start),
                          static_cast<uint32_t>(fsst.offsets - region),
                          static_cast<uint32_t>(soff), fsst.stream_len,
                          fsst.symbol_count, n, true});
  }
  fsst_meta_index_[cells] = static_cast<uint32_t>(fsst_meta_.size());
}

namespace {

bool IsNumericType(ValueType vt) {
  return vt == ValueType::kInt64 || vt == ValueType::kDouble;
}

bool ComputeGroupNullLayout(const PaxChunk::Footer& f, uint32_t g, size_t* base,
                            size_t* nbytes) {
  if (!f.null_present || f.row_counts.size() < f.row_group_count ||
      g >= f.row_counts.size()) {
    return false;
  }
  size_t off = 0;
  for (uint32_t gg = 0; gg < g; ++gg) {
    off += static_cast<size_t>(f.column_count) * ((f.row_counts[gg] + 7U) / 8U);
  }
  *base = off;
  *nbytes = (static_cast<size_t>(f.row_counts[g]) + 7U) / 8U;
  return true;
}

void SetSlotIntOrDouble(ValueType vt, int64_t raw, Value* slot) {
  if (vt == ValueType::kDouble) {
    slot->SetDouble(std::bit_cast<double>(raw));
  } else {
    slot->SetInt64(raw);
  }
}

Status ReadDirectRowCell(const PaxChunk& chunk, uint32_t g, slot_t c,
                         uint32_t local, ValueType vt, bool is_null,
                         std::span<const int64_t> decoded,
                         const PaxChunk::VarcharGroupCache* cache,
                         Value* slot) {
  if (!IsNumericType(vt) && vt != ValueType::kVarChar) {
    return Status::kCorruption;
  }
  if (is_null) {
    *slot = Value();
    return Status::kSuccess;
  }
  if (local < decoded.size()) {
    SetSlotIntOrDouble(vt, decoded[local], slot);
    return Status::kSuccess;
  }
  const PaxChunk::Footer& f = chunk.GetFooter();
  const size_t oi = (static_cast<size_t>(g) * f.column_count) + c;
  const char *reg = nullptr, *end = nullptr;
  if (!ResolveCellRegionSpan(f, oi, ChunkDataEnd(f, chunk.Data()), chunk.Data(),
                             &reg, &end)) {
    return Status::kCorruption;
  }
  if (vt == ValueType::kVarChar && cache != nullptr && cache->valid &&
      local < cache->by_col[c].size()) {
    slot->CopyFromStringView(cache->by_col[c][local]);
    return Status::kSuccess;
  }
  const auto s = static_cast<Scheme>(f.encodings[oi]);
  if (IsNumericType(vt)) {
    SetSlotIntOrDouble(
        vt, Int64AtFast(reg, s, f.params[oi], f.row_counts[g], local, end),
        slot);
    return Status::kSuccess;
  }
  const FsstDecodeView fsst =
      (vt == ValueType::kVarChar) ? chunk.FsstViewAt(oi) : FsstDecodeView{};
  Value tv =
      VarcharRegionAt(reg, s, f.params[oi], f.row_counts[g], local, end, &fsst);
  if (tv.IsNull()) {
    return Status::kCorruption;
  }
  slot->SetString(tv.MoveString());
  return Status::kSuccess;
}

void MaybeFillSeqCaches(const PaxChunk& chunk, uint32_t g, const Schema& sc,
                        PaxChunk::VarcharGroupCache* cache) {
  if (!cache->seq_fill_pending || cache->rows_seen < 256) {
    return;
  }
  const auto& f = chunk.GetFooter();
  const slot_t cc = f.column_count;
  if (!cache->valid && f.row_counts.size() >= f.row_group_count &&
      g < f.row_group_count && sc.ColumnCount() >= cc) {
    cache->group = g;
    cache->by_col.assign(cc, {});
    const size_t de = ChunkDataEnd(f, chunk.Data());
    const uint16_t rc = f.row_counts[g];
    bool ok = true;
    for (slot_t c = 0; c < cc && ok; ++c) {
      if (!cache->IsColumnSelected(c) ||
          IsNumericType(sc.GetColumn(c).Type())) {
        continue;
      }
      const size_t oi = (static_cast<size_t>(g) * cc) + c;
      const char *reg = nullptr, *end = nullptr;
      ok = ResolveCellRegionSpan(f, oi, de, chunk.Data(), &reg, &end);
      if (!ok) {
        break;
      }
      cache->by_col[c].resize(rc);
      const auto s = static_cast<Scheme>(f.encodings[oi]);
      const FsstDecodeView fsst = chunk.FsstViewAt(oi);
      for (uint32_t i = 0; i < rc && ok; ++i) {
        if (!CellIsNull(f, g, c, i)) {
          Value tv = VarcharRegionAt(reg, s, f.params[oi], rc, i, end, &fsst);
          ok = (tv.type == ValueType::kVarChar);
          if (ok) {
            cache->by_col[c][i] = tv.MoveString();
          }
        }
      }
    }
    cache->valid = ok;
    if (!ok) {
      cache->rows_seen = 0;
    }
  }
  if (!cache->seq_int_filled) {
    cache->int_by_col.resize(cc);
    const uint16_t rc = cache->seq_rc;
    for (size_t c = 0;
         rc != 0 && c < std::min<size_t>(cache->seq_cols.size(), cc); ++c) {
      auto& cur = cache->seq_cols[c];
      if (cur.kind == 2) {
        auto& vals = cache->int_by_col[c];
        vals.resize(rc);
        try {
          chunk.DecodeInt64ColumnRg(static_cast<slot_t>(c), cache->seq_group,
                                    vals.data());
          cur.vals = vals.data();
          cur.span = rc;
          cur.kind = 1;
        } catch (const std::exception&) {
          vals.clear();
        }
      }
    }
    cache->seq_int_filled = true;
  }
  cache->seq_fill_pending = !(cache->valid && cache->seq_int_filled);
}

Status ReadSeqRow(const PaxChunk::VarcharGroupCache& cache, uint16_t cc,
                  uint32_t loc, Row* row_out) {
  row_out->values_.resize(cc);
  for (slot_t c = 0; c < cc; ++c) {
    const auto& cur = cache.seq_cols[c];
    Value& slot = row_out->values_[c];
    if (cur.kind == 0 ||
        (cur.has_null_bits && TestMsbBit(cur.null_bits, loc))) {
      slot = Value();
    } else if (cur.kind <= 2) {
      SetSlotIntOrDouble(cur.is_double ? ValueType::kDouble : ValueType::kInt64,
                         cur.kind == 1
                             ? cur.vals[loc]
                             : Int64AtFast(cur.region, cur.scheme, cur.prm,
                                           cache.seq_rc, loc, cur.region_end),
                         &slot);
    } else if (cache.valid && loc < cache.by_col[c].size()) {
      slot.CopyFromStringView(cache.by_col[c][loc]);
    } else {
      Value tv = VarcharRegionAt(cur.region, cur.scheme, cur.prm, cache.seq_rc,
                                 loc, cur.region_end, &cur.fsst);
      if (tv.IsNull()) {
        return Status::kCorruption;
      }
      slot.SetString(tv.MoveString());
    }
  }
  return Status::kSuccess;
}

}  // namespace

std::span<const int64_t> PaxChunk::DecodedIntCell(slot_t col,
                                                  uint32_t group) const {
  const auto& f = footer_;
  const size_t idx = (static_cast<size_t>(group) * f.column_count) + col;
  if (group >= f.row_counts.size() || idx >= f.encodings.size()) {
    return {};
  }
  const auto s = static_cast<Scheme>(f.encodings[idx]);
  if (s == Scheme::kPlain || s == Scheme::kConst || s == Scheme::kFsst) {
    return {};
  }
  const size_t rows = f.row_counts[group];
  std::scoped_lock lock(decoded_cells_->mutex);
  auto& cells = decoded_cells_->cells;
  if (const auto it = cells.find(idx); it != cells.end()) {
    return it->second;
  }
  constexpr size_t kBudget = size_t{1} << 20;
  if (rows == 0 || decoded_cells_->values > kBudget ||
      rows > kBudget - decoded_cells_->values) {
    return {};
  }
  std::vector<int64_t> decoded(rows);
  try {
    DecodeInt64ColumnRg(col, group, decoded.data());
  } catch (const std::out_of_range&) {
    return {};
  }
  decoded_cells_->values += rows;
  return cells.emplace(idx, std::move(decoded)).first->second;
}

int PaxChunk::ResolveRowGroup(size_t global_row_index, uint32_t* g_out,
                              uint32_t* local_out) const {
  if (rg_prefix_.empty()) {
    return 1;
  }
  if (global_row_index >= rg_prefix_.back()) {
    return 2;
  }
  if (footer_.row_group_count == 1) {
    *g_out = 0;
    *local_out = static_cast<uint32_t>(global_row_index);
    return 0;
  }
  const auto it =
      std::upper_bound(rg_prefix_.begin(), rg_prefix_.end(), global_row_index);
  *g_out = static_cast<uint32_t>((it - rg_prefix_.begin()) - 1);
  *local_out = static_cast<uint32_t>(global_row_index - rg_prefix_[*g_out]);
  return 0;
}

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
  const auto& f = footer_;
  if (row_out == nullptr || sc.ColumnCount() < f.column_count) {
    return Status::kCorruption;
  }
  if (cache != nullptr && cache->seq_ready &&
      global_row_index >= cache->seq_lo && global_row_index < cache->seq_hi) {
    ++cache->rows_seen;
    MaybeFillSeqCaches(*this, cache->seq_group, sc, cache);
    return ReadSeqRow(*cache, f.column_count,
                      static_cast<uint32_t>(global_row_index - cache->seq_lo),
                      row_out);
  }
  uint32_t g = 0, local = 0;
  if (const int res = ResolveRowGroup(global_row_index, &g, &local); res != 0) {
    return res == 1 ? Status::kCorruption : Status::kNotExists;
  }
  if (cache != nullptr) {
    if (cache->group != g) {
      cache->group = g;
      cache->valid = cache->seq_ready = false;
      cache->rows_seen = 0;
    }
    ++cache->rows_seen;
    if (!cache->seq_ready) {
      RETURN_IF_FAIL(ResolveSeqCursors(g, sc, cache));
    }
    MaybeFillSeqCaches(*this, g, sc, cache);
    if (cache->seq_ready) {
      return ReadSeqRow(*cache, f.column_count, local, row_out);
    }
  }
  size_t null_base = 0, null_bytes = 0;
  const bool null_ok = ComputeGroupNullLayout(f, g, &null_base, &null_bytes);
  row_out->values_.resize(f.column_count);
  for (slot_t c = 0; c < f.column_count; ++c) {
    Value& slot = row_out->values_[c];
    if (cache != nullptr && !cache->IsColumnSelected(c)) {
      slot = Value();
      continue;
    }
    const ValueType vt = sc.GetColumn(c).Type();
    const size_t n_off = null_base + (static_cast<size_t>(c) * null_bytes);
    const bool is_null = null_ok &&
                         n_off + (local >> 3) < f.null_bitmaps.size() &&
                         TestMsbBit(f.null_bitmaps.data() + n_off, local);
    const auto decoded = (!is_null && IsNumericType(vt))
                             ? DecodedIntCell(c, g)
                             : std::span<const int64_t>{};
    RETURN_IF_FAIL(ReadDirectRowCell(*this, g, c, local, vt, is_null, decoded,
                                     cache, &slot));
  }
  return Status::kSuccess;
}

Status PaxChunk::ResolveSeqCursors(uint32_t g, const Schema& sc,
                                   VarcharGroupCache* cache) const {
  cache->seq_ready = cache->seq_int_filled = false;
  cache->seq_fill_pending = true;
  const auto& f = footer_;
  const uint32_t cc = f.column_count;
  if (g >= f.row_counts.size() || rg_prefix_.size() <= g) {
    return Status::kCorruption;
  }
  const uint16_t rc = f.row_counts[g];
  const size_t data_end = ChunkDataEnd(f, data_);
  size_t null_base = 0, null_bytes = 0;
  const bool null_ok = ComputeGroupNullLayout(f, g, &null_base, &null_bytes);
  if (null_ok && null_base + (static_cast<size_t>(cc) * null_bytes) >
                     f.null_bitmaps.size()) {
    return Status::kSuccess;
  }
  cache->seq_cols.assign(cc, {});
  for (uint32_t c = 0; c < cc; ++c) {
    if (!cache->IsColumnSelected(static_cast<slot_t>(c))) {
      continue;
    }
    auto& cur = cache->seq_cols[c];
    if (null_ok) {
      const uint8_t* bits = f.null_bitmaps.data() + null_base +
                            (static_cast<size_t>(c) * null_bytes);
      cur.has_null_bits = std::any_of(bits, bits + null_bytes,
                                      [](uint8_t b) { return b != 0; });
      cur.null_bits = cur.has_null_bits ? bits : nullptr;
    }
    const ValueType vt = sc.GetColumn(c).Type();
    const bool is_num = IsNumericType(vt);
    if (!is_num && vt != ValueType::kVarChar) {
      return Status::kCorruption;
    }
    cur.is_double = (vt == ValueType::kDouble);
    const auto decoded = is_num ? DecodedIntCell(static_cast<slot_t>(c), g)
                                : std::span<const int64_t>{};
    if (!decoded.empty()) {
      cur.kind = 1;
      cur.vals = decoded.data();
      cur.span = rc;
      continue;
    }
    const size_t oi = (static_cast<size_t>(g) * cc) + c;
    if (!ResolveCellRegionSpan(f, oi, data_end, data_, &cur.region,
                               &cur.region_end)) {
      return Status::kCorruption;
    }
    cur.kind = is_num ? uint8_t{2} : uint8_t{3};
    cur.scheme = static_cast<Scheme>(f.encodings[oi]);
    cur.prm = f.params[oi];
    cur.off_idx = oi;
    if (!is_num) {
      cur.fsst = FsstViewAt(oi);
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
  RETURN_IF_FAIL(ReadRowInto(global_row_index, sc, &row));
  return row;
}

StatusOr<Value> PaxChunk::ReadColumnValue(size_t global_row_index,
                                          slot_t col_idx,
                                          const Schema& sc) const {
  const auto& f = footer_;
  if (col_idx >= f.column_count || col_idx >= sc.ColumnCount()) {
    return Status::kNotExists;
  }
  if (f.row_counts.size() < f.row_group_count) {
    return Status::kCorruption;
  }
  uint32_t g = 0, local = 0;
  const int res = ResolveRowGroup(global_row_index, &g, &local);
  if (res == 2) {
    return Status::kNotExists;
  }
  if (res != 0) {
    size_t cum = 0;
    for (; g < f.row_group_count && global_row_index >= cum + f.row_counts[g];
         ++g) {
      cum += f.row_counts[g];
    }
    if (g >= f.row_group_count) {
      return Status::kNotExists;
    }
    local = static_cast<uint32_t>(global_row_index - cum);
  }
  const ValueType vt = sc.GetColumn(col_idx).Type();
  const bool is_null = f.null_present && CellIsNull(f, g, col_idx, local);
  Value out;
  RETURN_IF_FAIL(ReadDirectRowCell(*this, g, col_idx, local, vt, is_null,
                                   (!is_null && IsNumericType(vt))
                                       ? DecodedIntCell(col_idx, g)
                                       : std::span<const int64_t>{},
                                   nullptr, &out));
  return out;
}

Value PaxChunk::ReadVarcharCellRg(slot_t col, uint32_t g,
                                  uint32_t local) const {
  const auto& f = footer_;
  Value out;
  if (g >= f.row_group_count || col >= f.column_count ||
      g >= f.row_counts.size() || local >= f.row_counts[g] ||
      ReadDirectRowCell(*this, g, col, local, ValueType::kVarChar,
                        f.null_present && CellIsNull(f, g, col, local), {},
                        nullptr, &out) != Status::kSuccess) {
    return {};
  }
  return out;
}

namespace {

bool IsKeyLookupValid(const PaxChunk::Footer& f, const Schema& sc) {
  return f.key_column_index < f.column_count &&
         IsSignedInt64PushdownColumn(sc, f.key_column_index) &&
         f.key_column_type == static_cast<uint8_t>(ValueType::kInt64);
}

bool ReadIntKeyAt(const PaxChunk& chunk, size_t row, slot_t kci,
                  const Schema& sc, int64_t* out) {
  auto v = chunk.ReadColumnValue(row, kci, sc);
  if (!v.HasValue() || v.Value().IsNull()) {
    return false;
  }
  *out = v.Value().AsInt64();
  return true;
}

bool ComputePgmRange(const PaxChunk& chunk, slot_t kci, const Schema& sc,
                     int64_t key, size_t total, size_t* lo_out,
                     size_t* found_out) {
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (!f.pgm_present || f.pgm_segments.empty() || total == 0) {
    return false;
  }
  const uint64_t pred = PgmPredict(f, key, total),
                 slack = static_cast<uint64_t>(f.pgm_eps) + 1;
  const size_t lo = pred > slack ? pred - slack : 0,
               hi = std::min<size_t>(pred + slack, total - 1);
  *lo_out = lo;
  size_t a = lo, b = hi + 1;
  while (a < b) {
    const size_t mid = a + ((b - a) / 2);
    int64_t mv = 0;
    if (!ReadIntKeyAt(chunk, mid, kci, sc, &mv)) {
      return false;
    }
    if (mv < key) {
      a = mid + 1;
    } else {
      b = mid;
    }
  }
  *found_out = a;
  return a <= hi;
}

size_t SumGroupRows(const PaxChunk::Footer& f, uint32_t count) {
  return std::accumulate(f.row_counts.begin(), f.row_counts.begin() + count,
                         size_t{0});
}

Status LocateKeyViaZoneMapOrScan(const PaxChunk::Footer& f,
                                 const std::vector<char>& data, slot_t kci,
                                 int64_t key, bool exact, size_t* out) {
  if (!FooterArraysValid(f)) {
    return Status::kCorruption;
  }
  uint32_t g0 = 0, g1 = f.row_group_count;
  size_t cum = 0;
  if (f.zone_map_present && f.group_min_keys.size() == f.row_group_count &&
      f.group_max_keys.size() == f.row_group_count) {
    const auto cand = static_cast<size_t>(
        std::lower_bound(f.group_max_keys.begin(),
                         f.group_max_keys.begin() + f.row_group_count, key) -
        f.group_max_keys.begin());
    if (cand >= f.row_group_count || (exact && f.group_min_keys[cand] > key)) {
      return Status::kNotExists;
    }
    g0 = static_cast<uint32_t>(cand);
    g1 = g0 + 1;
    cum = SumGroupRows(f, g0);
  }
  for (uint32_t g = g0; g < g1; cum += f.row_counts[g++]) {
    const uint32_t rc = f.row_counts[g];
    const size_t oi = (static_cast<size_t>(g) * f.column_count) + kci;
    const char* reg = RegionStartAt(f, g, kci, data, 0);
    if (reg == nullptr) {
      return Status::kCorruption;
    }
    const auto s = static_cast<Scheme>(f.encodings[oi]);
    const char* end = RegionEndAt(f, g, kci, data);
    uint32_t local = 0;
    if (!RegionLowerBound(reg, s, f.params[oi], rc, key, &local, end)) {
      continue;
    }
    while (local < rc && CellIsNull(f, g, kci, local)) {
      ++local;
    }
    if (local < rc && (!exact || Int64RegionAt(reg, s, f.params[oi], rc, local,
                                               end) == key)) {
      *out = cum + local;
      return Status::kSuccess;
    }
  }
  return Status::kNotExists;
}

bool ExtStatsColOk(const PaxChunk::Footer& f, slot_t col, const Schema& sc) {
  constexpr size_t B = PaxChunk::Footer::ColumnStats::HIST_BINS;
  return f.ext_stats_present && col < f.column_count &&
         IsSignedInt64PushdownColumn(sc, col) && col < f.col_mins.size() &&
         col < f.col_maxs.size() &&
         f.col_hists.size() >= (static_cast<size_t>(col) + 1) * B;
}

}  // namespace

Status PaxChunk::PointLookup(int64_t key_value, const Schema& sc,
                             size_t* row_index_out) const {
  if (!IsKeyLookupValid(footer_, sc)) {
    return Status::kNotImplemented;
  }
  size_t hidx = 0;
  if (const Status hs = HashLookup(key_value, &hidx);
      hs == Status::kCorruption || hs == Status::kSuccess) {
    if (hs == Status::kSuccess) {
      *row_index_out = hidx;
    }
    return hs;
  }
  const slot_t kci = footer_.key_column_index;
  size_t lo = 0, found = 0;
  int64_t v = 0;
  if (!footer_.hash_idx_present &&
      ComputePgmRange(*this, kci, sc, key_value, TotalRowCount(), &lo,
                      &found) &&
      ReadIntKeyAt(*this, found, kci, sc, &v) && v == key_value) {
    while (found > 0 && ReadIntKeyAt(*this, found - 1, kci, sc, &v) &&
           v == key_value) {
      --found;
    }
    *row_index_out = found;
    return Status::kSuccess;
  }
  return LocateKeyViaZoneMapOrScan(footer_, data_, kci, key_value, true,
                                   row_index_out);
}

StatusOr<Row> PaxChunk::ReadRowByKey(int64_t key_value,
                                     const Schema& sc) const {
  size_t row_index = 0;
  RETURN_IF_FAIL(PointLookup(key_value, sc, &row_index));
  return ReadRow(row_index, sc);
}

bool PaxChunk::RGOverlapsCol(int32_t g, slot_t col, int64_t lo,
                             int64_t hi) const {
  const auto& f = footer_;
  const size_t zi = (static_cast<size_t>(g) * f.column_count) + col;
  return !f.all_zm_present || zi >= f.all_zone_mins.size() ||
         zi >= f.all_zone_maxs.size() ||
         (RgColHasNull(f, static_cast<uint32_t>(g), col) && lo <= 0 &&
          0 <= hi) ||
         (f.all_zone_mins[zi] <= hi && f.all_zone_maxs[zi] >= lo);
}

Status PaxChunk::ColumnStats(slot_t col_idx, const Schema& sc,
                             Footer::ColumnStats* out) const {
  const auto& f = footer_;
  if (!f.col_stats_present || col_idx >= f.column_count ||
      !IsSignedInt64PushdownColumn(sc, col_idx) ||
      col_idx >= f.col_counts.size() || col_idx >= f.col_sum_valid.size() ||
      col_idx >= f.col_sums.size() || f.col_sum_valid[col_idx] == 0U) {
    return Status::kNotImplemented;
  }
  out->count = f.col_counts[col_idx];
  out->sum = f.col_sums[col_idx];
  constexpr size_t B = Footer::ColumnStats::HIST_BINS;
  if (ExtStatsColOk(f, col_idx, sc) && col_idx < f.col_nulls.size() &&
      col_idx < f.col_modes.size() && col_idx < f.col_mode_counts.size()) {
    out->min = f.col_mins[col_idx];
    out->max = f.col_maxs[col_idx];
    out->null_count = f.col_nulls[col_idx];
    out->mode_value = f.col_modes[col_idx];
    out->mode_count = f.col_mode_counts[col_idx];
    std::copy_n(
        f.col_hists.begin() + static_cast<ptrdiff_t>(col_idx * size_t{B}), B,
        out->hist_counts.begin());
  }
  return Status::kSuccess;
}

Status PaxChunk::CountNonNull(slot_t col_idx, const Schema& sc,
                              uint64_t* out) const {
  const auto& f = footer_;
  if (!f.col_stats_present || !f.ext_stats_present ||
      col_idx >= f.column_count || !IsSignedInt64PushdownColumn(sc, col_idx) ||
      col_idx >= f.col_counts.size() || col_idx >= f.col_nulls.size()) {
    return Status::kNotImplemented;
  }
  *out = f.col_counts[col_idx] -
         std::min(f.col_nulls[col_idx], f.col_counts[col_idx]);
  return Status::kSuccess;
}

Status PaxChunk::CountEqualFromStats(slot_t col_idx, const Schema& sc,
                                     int64_t lit, uint64_t* count_out,
                                     bool* exact_out) const {
  const auto& f = footer_;
  constexpr size_t B = Footer::ColumnStats::HIST_BINS;
  if (!ExtStatsColOk(f, col_idx, sc) || col_idx >= f.col_modes.size() ||
      col_idx >= f.col_mode_counts.size()) {
    return Status::kNotImplemented;
  }
  *exact_out = (lit == f.col_modes[col_idx]);
  if (*exact_out) {
    *count_out = f.col_mode_counts[col_idx];
  } else {
    const int64_t mn = f.col_mins[col_idx], mx = f.col_maxs[col_idx];
    *count_out = (mx < mn || lit < mn || lit > mx)
                     ? 0
                     : f.col_hists[(static_cast<size_t>(col_idx) * B) +
                                   HistogramBin(lit, mn, mx, B)];
  }
  return Status::kSuccess;
}

Status PaxChunk::CountRangeFromStats(slot_t col_idx, const Schema& sc,
                                     int64_t lo, int64_t hi,
                                     uint64_t* count_out) const {
  const auto& f = footer_;
  constexpr uint64_t B = Footer::ColumnStats::HIST_BINS;
  if (!ExtStatsColOk(f, col_idx, sc) || lo > hi) {
    return Status::kNotImplemented;
  }
  const int64_t mn = f.col_mins[col_idx], mx = f.col_maxs[col_idx];
  if (mx < mn || hi < mn || lo > mx) {
    *count_out = 0;
    return Status::kSuccess;
  }
  const uint64_t bl = HistogramBin(std::max(lo, mn), mn, mx, B),
                 bh = std::min<uint64_t>(
                     HistogramBin(std::min(hi, mx), mn, mx, B), B - 1);
  const auto base = f.col_hists.begin() +
                    static_cast<ptrdiff_t>(static_cast<size_t>(col_idx) * B);
  *count_out =
      std::accumulate(base + static_cast<ptrdiff_t>(bl),
                      base + static_cast<ptrdiff_t>(bh + 1), uint64_t{0});
  return Status::kSuccess;
}

bool MetadataRangeAggregate(const std::vector<const PaxChunk*>& chunks,
                            const Schema& sc, int64_t lo, int64_t hi,
                            slot_t col, int64_t* sum_out, uint64_t* count_out,
                            uint64_t max_gen) {
  if (lo > hi || col >= sc.ColumnCount() ||
      sc.GetColumn(col).Type() != ValueType::kInt64) {
    return false;
  }
  using platform::Int128;
  struct Contrib {
    int64_t lo, hi, sum;
    uint64_t count;
  };
  std::vector<Contrib> contribs;
  for (const PaxChunk* c : chunks) {
    if (c == nullptr || (max_gen != UINT64_MAX && c->Generation() > max_gen)) {
      continue;
    }
    const auto& f = c->GetFooter();
    const slot_t kci = f.key_column_index;
    if (kci >= sc.ColumnCount() || f.row_counts.size() < f.row_group_count ||
        !f.zone_map_present || f.group_min_keys.size() < f.row_group_count ||
        f.group_min_keys.empty() ||
        f.group_max_keys.size() != f.group_min_keys.size() ||
        sc.GetColumn(kci).Type() != ValueType::kInt64) {
      return false;
    }
    const int64_t c_lo = f.group_min_keys.front(),
                  c_hi = f.group_max_keys.back();
    if (c_hi < lo || c_lo > hi) {
      continue;
    }
    if (c_lo < lo || c_hi > hi || col >= f.column_count ||
        col >= f.col_sum_valid.size() || f.col_sum_valid[col] == 0U ||
        (f.ext_stats_present && kci < f.col_nulls.size() &&
         f.col_nulls[kci] > 0)) {
      return false;
    }
    Int128 s = 0;
    if (f.col_stats_present && col < f.col_sums.size()) {
      s = f.col_sums[col];
    } else if (f.rg_sums_present) {
      for (size_t g = 0; g < f.row_group_count; ++g) {
        const size_t zi = (g * f.column_count) + col;
        if (zi >= f.rg_sums.size()) {
          return false;
        }
        s += f.rg_sums[zi];
      }
    } else {
      return false;
    }
    for (uint32_t g = 0; f.null_present && g < f.row_group_count; ++g) {
      if (RgColHasNull(f, g, kci)) {
        return false;
      }
    }
    if (!FitsInI64(s)) {
      return false;
    }
    contribs.push_back({c_lo, c_hi, static_cast<int64_t>(s),
                        SumGroupRows(f, f.row_group_count)});
  }
  std::ranges::sort(contribs, {}, &Contrib::lo);
  Int128 total_sum = 0;
  uint64_t total_cnt = 0;
  for (size_t i = 0; i < contribs.size(); ++i) {
    if (i > 0 && contribs[i - 1].hi >= contribs[i].lo) {
      return false;
    }
    total_sum += contribs[i].sum;
    total_cnt += contribs[i].count;
  }
  if (!FitsInI64(total_sum)) {
    return false;
  }
  *sum_out = static_cast<int64_t>(total_sum);
  *count_out = total_cnt;
  return true;
}

Status PaxChunk::HashLookup(int64_t key_value, size_t* row_index_out) const {
  const auto& f = footer_;
  const size_t cap =
      (f.hash_idx_present && f.hash_idx_log2 > 0 && f.hash_idx_log2 <= 31)
          ? (size_t{1} << f.hash_idx_log2)
          : 0;
  if (cap == 0 || f.hash_keys.size() != cap || f.hash_rows.size() != cap) {
    return Status::kNotImplemented;
  }
  const auto mask = static_cast<uint32_t>(cap - 1);
  uint32_t slot = HashIndexSlot(key_value, mask);
  for (size_t probe = 0, total = TotalRowCount();
       probe < cap && f.hash_rows[slot] != UINT32_MAX;
       ++probe, slot = (slot + 1) & mask) {
    if (f.hash_keys[slot] == key_value) {
      if (f.hash_rows[slot] >= total) {
        return Status::kCorruption;
      }
      *row_index_out = f.hash_rows[slot];
      return Status::kSuccess;
    }
  }
  return Status::kNotExists;
}

Status PaxChunk::LowerBoundIndex(int64_t key_value, const Schema& sc,
                                 size_t* index_out) const {
  if (!IsKeyLookupValid(footer_, sc)) {
    return Status::kNotImplemented;
  }
  const slot_t kci = footer_.key_column_index;
  size_t lo = 0, found = 0;
  int64_t pv = 0;
  if (ComputePgmRange(*this, kci, sc, key_value, TotalRowCount(), &lo,
                      &found) &&
      (lo == 0 ||
       (ReadIntKeyAt(*this, lo - 1, kci, sc, &pv) && pv < key_value))) {
    *index_out = found;
    return Status::kSuccess;
  }
  return LocateKeyViaZoneMapOrScan(footer_, data_, kci, key_value, false,
                                   index_out);
}

std::ostream& operator<<(std::ostream& o, const PaxChunk& c) {
  return o << "PaxChunk{ data=" << c.data_.size()
           << " bytes, row_groups=" << c.footer_.row_group_count
           << " columns=" << c.footer_.column_count
           << " total_rows=" << c.TotalRowCount()
           << " schema_version=" << c.footer_.schema_version << " }";
}

namespace {

constexpr uint32_t kMaxSaneColumns = 1024;
constexpr uint32_t kMaxSaneRowGroups = 1U << 20;

bool ValidateCellPayload(const std::vector<char>& b, uint64_t off,
                         uint64_t have, uint64_t n, uint64_t scheme,
                         uint64_t prm) {
  if (n > 1024 || scheme >= kPaxSchemeCount) {
    return false;
  }
  using S = PaxChunk::Scheme;
  const char* reg = b.data() + off;
  const auto n32 = static_cast<uint32_t>(n);
  switch (static_cast<S>(scheme)) {
    case S::kPlain:
      return 4 * n <= have;
    case S::kConst:
      return 4 <= have;
    case S::kRle:
      return prm > 0 && prm <= n && 4 + (12 * prm) <= have &&
             ReadBE32(reg) == prm;
    case S::kForBp:
      return prm > 0 && prm <= 8 && 8 + (n * prm) <= have;
    case S::kBitWeave:
      return prm > 0 && prm <= 64 && 9 + ((n * prm + 7) / 8) <= have &&
             static_cast<uint8_t>(reg[8]) == prm;
    case S::kDict:
    case S::kOpDict: {
      ParsedDictHeader d;
      if (prm == 0 || prm > 65535 || have < 2 || ReadBE16(reg) != prm ||
          !ParseDictHeader(reg, reg + have, n32, 4, &d)) {
        return false;
      }
      if (static_cast<S>(scheme) == S::kDict) {
        return true;
      }
      const char* dend = reg + have;
      if (static_cast<uint64_t>(dend - d.dict) == prm * 8) {
        bool sorted = true;
        for (uint64_t e = 1; sorted && e < prm; ++e) {
          sorted = d.ValueAt(e) > d.ValueAt(e - 1);
        }
        if (sorted) {
          return true;
        }
      }
      std::vector<std::string_view> svs;
      return ReadVarcharDictEntries(d.dict, dend, d.ncodes, &svs) &&
             std::ranges::adjacent_find(svs, std::greater_equal<>{}) ==
                 svs.end() &&
             svs.back().data() + svs.back().size() == dend;
    }
    case S::kDeltaFp: {
      const uint64_t cks =
          (n + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery;
      const uint64_t need =
          8 + (8 * cks) + (((n > 0 ? (n - 1) * prm : 0) + 7) / 8);
      if (prm == 0 || prm > 64 || need > have) {
        return false;
      }
      uint64_t v = ReadBE64(reg);
      if (n > 0 && ReadBE64(reg + 8) != v) {
        return false;
      }
      const char* packed = reg + 8 + (8 * cks);
      for (uint64_t j = 1; j < n; ++j) {
        v += UnpackBitAt(packed, (j - 1) * prm, static_cast<int>(prm));
        if (j % kDeltaCheckpointEvery == 0 &&
            ReadBE64(reg + 8 + ((j / kDeltaCheckpointEvery) * 8)) != v) {
          return false;
        }
      }
      return true;
    }
    case S::kFsst: {
      ParsedFsstRegion fsst;
      return prm > 0 && prm <= 254 && have >= 2 && ReadBE16(reg) == prm &&
             ParseFsstRegionHeader(reg, reg + have, n32,
                                   static_cast<uint16_t>(prm), &fsst);
    }
    case S::kAlp: {
      ParsedAlpHeader alp;
      if (!ParseAlpHeader(reg, static_cast<size_t>(have), n32, &alp)) {
        return false;
      }
      for (uint32_t k = 0; k < alp.nexc; ++k) {
        const uint16_t epos = ReadBE16(alp.exc + (static_cast<size_t>(k) * 10));
        if (epos >= n ||
            (k > 0 &&
             epos <= ReadBE16(alp.exc + (static_cast<size_t>(k - 1) * 10)))) {
          return false;
        }
      }
      return ValidateAlpInner(alp, n32);
    }
    case S::kChimp128: {
      Chimp128Region parsed;
      return ParseChimp128Region(reg, n32, static_cast<uint32_t>(prm),
                                 reg + have, &parsed) &&
             Chimp128MetadataMatches(parsed);
    }
    default:
      return false;
  }
}

bool ValidateDeserializedFooterMetadata(const PaxChunk& chunk) {
  const auto& f = chunk.GetFooter();
  const uint32_t rg = f.row_group_count;
  const slot_t cc = f.column_count;
  const uint64_t total_rows = SumGroupRows(f, rg);
  std::vector<int64_t> buf;
  auto is_fsst = [&](uint32_t g, slot_t c) {
    return f.encodings[(static_cast<size_t>(g) * cc) + c] ==
           static_cast<uint8_t>(PaxChunk::Scheme::kFsst);
  };
  struct RgScan {
    bool has_nn = false, ovf = false;
    int64_t mn = INT64_MAX, mx = INT64_MIN, sum = 0;
    uint32_t rc = 0;
    uint64_t nulls = 0;
  };
  auto scan_rg = [&](uint32_t g, slot_t c, bool need_sum) {
    RgScan s;
    s.rc = f.row_counts[g];
    buf.resize(s.rc);
    if (s.rc > 0) {
      chunk.DecodeInt64ColumnRg(c, g, buf.data());
    }
    for (uint32_t r = 0; r < s.rc; ++r) {
      if (chunk.IsCellNull(g, c, r)) {
        ++s.nulls;
        continue;
      }
      const int64_t v = buf[r];
      s.has_nn = true;
      s.mn = std::min(s.mn, v);
      s.mx = std::max(s.mx, v);
      if (need_sum && !s.ovf) {
        s.ovf = __builtin_add_overflow(s.sum, v, &s.sum);
      }
    }
    return s;
  };
  if (f.zone_map_present || f.hash_idx_present) {
    const slot_t kci = f.key_column_index;
    const size_t hsz = f.hash_keys.size();
    if (f.key_column_type != static_cast<uint8_t>(ValueType::kInt64) ||
        (f.hash_idx_present && hsz == 0)) {
      return false;
    }
    std::vector<int64_t> exp_k(hsz, INT64_MIN);
    std::vector<uint32_t> exp_r(hsz, UINT32_MAX);
    const auto mask = static_cast<uint32_t>(hsz - 1);
    for (uint32_t g = 0, base = 0; g < rg; base += f.row_counts[g++]) {
      if (is_fsst(g, kci)) {
        return false;
      }
      const RgScan s = scan_rg(g, kci, false);
      if (f.zone_map_present && (!s.has_nn || f.group_min_keys[g] != s.mn ||
                                 f.group_max_keys[g] != s.mx ||
                                 (g > 0 && f.group_max_keys[g - 1] > s.mn))) {
        return false;
      }
      for (uint32_t r = 0; f.hash_idx_present && r < s.rc; ++r) {
        if (!chunk.IsCellNull(g, kci, r) &&
            !InsertFirstHashSlot(exp_k, exp_r, mask, buf[r], base + r)) {
          return false;
        }
      }
    }
    if (f.hash_idx_present && (f.hash_keys != exp_k || f.hash_rows != exp_r)) {
      return false;
    }
  }
  const bool check_any =
      f.col_stats_present || f.all_zm_present || f.rg_sums_present;
  for (slot_t c = 0; check_any && c < cc; ++c) {
    bool vc = false, check_azm = false;
    for (uint32_t g = 0; g < rg && !vc; ++g) {
      const size_t zi = (static_cast<size_t>(g) * cc) + c;
      vc = is_fsst(g, c);
      check_azm |= f.all_zm_present && (f.all_zone_mins[zi] != INT64_MIN ||
                                        f.all_zone_maxs[zi] != INT64_MAX);
    }
    const bool check_sum = f.col_stats_present && f.col_sum_valid[c] != 0U;
    if (vc && (check_sum || check_azm)) {
      return false;
    }
    if (vc || (!check_sum && !check_azm)) {
      continue;
    }
    int64_t col_sum = 0;
    uint64_t col_nulls = 0;
    for (uint32_t g = 0; g < rg; ++g) {
      const size_t zi = (static_cast<size_t>(g) * cc) + c;
      const RgScan s = scan_rg(g, c, check_sum);
      col_nulls += s.nulls;
      const int64_t smn = check_azm ? f.all_zone_mins[zi] : 0,
                    smx = check_azm ? f.all_zone_maxs[zi] : 0;
      if (check_azm && !(s.has_nn ? (smn <= smx && smn <= s.mn && smx >= s.mx)
                                  : ((smn == 0 && smx == 0) ||
                                     (smn == INT64_MAX && smx == INT64_MIN) ||
                                     (smn == INT64_MIN && smx == INT64_MAX)))) {
        return false;
      }
      if (check_sum &&
          (s.ovf || (f.rg_sums_present && f.rg_sums[zi] != s.sum) ||
           __builtin_add_overflow(col_sum, s.sum, &col_sum))) {
        return false;
      }
    }
    if (check_sum &&
        (f.col_sums[c] != col_sum || f.col_counts[c] != total_rows ||
         (f.ext_stats_present && f.col_nulls[c] != col_nulls))) {
      return false;
    }
  }
  auto check_sec_hdr = [&](size_t ci, const auto& vec) -> int64_t {
    const auto& cur = vec[ci];
    if ((ci > 0 && std::pair(vec[ci - 1].group, vec[ci - 1].column) >=
                       std::pair(cur.group, cur.column)) ||
        is_fsst(cur.group, cur.column)) {
      return -1;
    }
    return scan_rg(cur.group, cur.column, false).rc;
  };
  for (size_t ci = 0; f.inv_idx_present && ci < f.inv_index.size(); ++ci) {
    const int64_t rc = check_sec_hdr(ci, f.inv_index);
    if (rc < 0) {
      return false;
    }
    const auto& posts = f.inv_index[ci].postings;
    uint64_t listed = 0;
    for (size_t vi = 0; vi < posts.size(); ++vi) {
      const InvertedPosting& p = posts[vi];
      if ((vi > 0 && p.value <= posts[vi - 1].value) ||
          std::ranges::adjacent_find(p.rows, std::greater_equal<>{}) !=
              p.rows.end() ||
          std::ranges::any_of(p.rows,
                              [&](uint16_t r) { return buf[r] != p.value; })) {
        return false;
      }
      listed += p.rows.size();
    }
    if (listed != static_cast<uint64_t>(rc)) {
      return false;
    }
  }
  for (size_t ci = 0; f.xor_present && ci < f.xor_cells.size(); ++ci) {
    const int64_t rc = check_sec_hdr(ci, f.xor_cells);
    if (rc < 0 ||
        std::any_of(
            buf.begin(), buf.begin() + rc,
            [&](int64_t v) { return !XorCellMatches(f.xor_cells[ci], v); })) {
      return false;
    }
  }
  return true;
}

struct FooterCursor {
  const char* base = nullptr;
  size_t p = 0, end = 0;
  bool dbg = false, ok = true;

  bool Fail(int st, uint64_t val = 0) {
    ok = false;
    if (dbg) {
      std::cerr << "validate trace stage=" << st << " val=" << val << "\n";
    }
    return false;
  }
  template <typename T>
  T Be() {
    p += sizeof(T);
    const char* q = base + p - sizeof(T);
    if constexpr (sizeof(T) == 1) {
      return static_cast<T>(static_cast<uint8_t>(*q));
    } else if constexpr (sizeof(T) == 2) {
      return static_cast<T>(ReadBE16(q));
    } else if constexpr (sizeof(T) == 4) {
      return static_cast<T>(ReadBE32(q));
    } else {
      return static_cast<T>(ReadBE64(q));
    }
  }
  uint8_t U8() { return Be<uint8_t>(); }
  uint16_t U16() { return Be<uint16_t>(); }
  uint32_t U32() { return Be<uint32_t>(); }
  uint64_t U64() { return Be<uint64_t>(); }
  int64_t I64() { return Be<int64_t>(); }
  template <typename T>
  T Le() {
    T raw = 0;
    std::memcpy(&raw, base + p, sizeof(raw));
    p += sizeof(raw);
    return raw;
  }
  [[nodiscard]] bool Need(uint64_t n) const { return n <= end - p; }
  template <typename T>
  void Vec(std::vector<T>& out, size_t n) {
    out.resize(n);
    for (T& v : out) {
      v = Be<T>();
    }
  }
  template <typename... Vs>
  void Push(Vs&... vs) {
    (vs.push_back(Be<typename Vs::value_type>()), ...);
  }
  bool OptHdr(bool* flag, uint64_t bytes, int st, bool trail = false) {
    if (!ok || (trail && p >= end)) {
      return ok;
    }
    if (p >= end || static_cast<uint8_t>(base[p]) > 1) {
      return Fail(st, p);
    }
    *flag = (U8() != 0);
    if (!*flag) {
      return true;
    }
    return Need(bytes) || Fail(st, p);
  }
  template <typename... Vs>
  bool OptRows(bool* flag, uint64_t n, int st, Vs&... vs) {
    if (!OptHdr(flag, n * (sizeof(typename Vs::value_type) + ...), st)) {
      return false;
    }
    if (*flag) {
      (vs.resize(static_cast<size_t>(n)), ...);
      for (size_t i = 0; i < n; ++i) {
        ((vs[i] = Be<typename Vs::value_type>()), ...);
      }
    }
    return true;
  }
};

bool ParseInvPosting(FooterCursor& c, uint16_t rc, InvertedPosting* out) {
  if (!c.Need(9)) {
    return c.Fail(999, 4875);
  }
  out->value = c.I64();
  const uint8_t ct = c.U8();
  if (ct > 2 || !c.Need(ct == 1 ? 128 : 2)) {
    return c.Fail(999, 4876);
  }
  if (ct == 1) {
    uint64_t set = 0;
    for (uint16_t w = 0; w < 16; ++w) {
      uint64_t bits = c.U64();
      set += static_cast<uint64_t>(std::popcount(bits));
      for (; bits != 0; bits &= bits - 1) {
        if (const auto r =
                static_cast<uint16_t>((w * 64) + std::countr_zero(bits));
            r < rc) {
          out->rows.push_back(r);
        }
      }
    }
    return set <= rc || c.Fail(999, 4884);
  }
  const uint16_t cnt = c.U16();
  if (cnt > 1024 || !c.Need(static_cast<uint64_t>(ct == 0 ? 2 : 4) * cnt)) {
    return c.Fail(999, 4878);
  }
  for (uint16_t t = 0; t < cnt; ++t) {
    const uint16_t st = c.U16(), ln = (ct == 0) ? uint16_t{1} : c.U16();
    if (ln == 0 || st >= rc || st + ln > rc) {
      return c.Fail(999, 4882);
    }
    for (uint16_t j = 0; j < ln; ++j) {
      out->rows.push_back(static_cast<uint16_t>(st + j));
    }
  }
  return true;
}

bool ParseFooterSections(FooterCursor& c, PaxChunk::Footer& f, uint64_t cells) {
  const uint64_t cc64 = f.column_count;
  constexpr size_t B = PaxChunk::Footer::ColumnStats::HIST_BINS;
  if (!c.OptRows(&f.col_stats_present, cc64, 72, f.col_sum_valid, f.col_counts,
                 f.col_sums) ||
      !c.OptRows(&f.all_zm_present, cells, 72, f.all_zone_mins,
                 f.all_zone_maxs) ||
      !c.OptRows(&f.bloom_present, cells, 72, f.rg_blooms) ||
      !c.OptRows(&f.rg_sums_present, cells, 72, f.rg_sums) ||
      !c.OptRows(&f.hll_present, cells * 64, 72, f.hll_sketches) ||
      !c.OptHdr(&f.hash_idx_present, 1, 999)) {
    return false;
  }
  if (f.hash_idx_present) {
    f.hash_idx_log2 = c.U8();
    const size_t hsz =
        f.hash_idx_log2 <= 31 ? (size_t{1} << f.hash_idx_log2) : 0;
    if (hsz == 0 || !c.Need(static_cast<uint64_t>(hsz) * 12)) {
      return c.Fail(999, 3860);
    }
    f.hash_keys.resize(hsz);
    f.hash_rows.resize(hsz);
    for (int64_t& k : f.hash_keys) {
      k = static_cast<int64_t>(le64toh(c.Le<uint64_t>()));
    }
    for (uint32_t& r : f.hash_rows) {
      r = le32toh(c.Le<uint32_t>());
    }
  }
  if (!c.OptHdr(&f.null_present, 0, 999)) {
    return false;
  }
  if (f.null_present) {
    uint64_t nbytes = 0;
    for (uint16_t rc : f.row_counts) {
      const uint64_t cb = (static_cast<uint64_t>(rc) + 7U) / 8U;
      if (cb > (c.end - c.p - nbytes) / cc64) {
        return c.Fail(99, cb);
      }
      nbytes += cb * cc64;
    }
    c.Vec(f.null_bitmaps, static_cast<size_t>(nbytes));
  }
  if (!c.OptHdr(&f.ext_stats_present, cc64 * ((5 + B) * 8), 999)) {
    return false;
  }
  if (f.ext_stats_present) {
    for (slot_t col = 0; col < f.column_count; ++col) {
      c.Push(f.col_mins, f.col_maxs, f.col_nulls, f.col_modes,
             f.col_mode_counts);
      for (size_t b = 0; b < B; ++b) {
        c.Push(f.col_hists);
      }
    }
  }
  auto cell_hdr = [&](auto& cell, uint64_t hdr_bytes, uint64_t err_base) {
    if (!c.Need(hdr_bytes)) {
      return c.Fail(999, err_base);
    }
    cell.group = c.U32();
    cell.column = static_cast<slot_t>(c.U32());
    return (cell.group < f.row_group_count && cell.column < f.column_count) ||
           c.Fail(999, err_base + 1);
  };
  if (!c.OptHdr(&f.inv_idx_present, 4, 999, true)) {
    return false;
  }
  if (f.inv_idx_present) {
    const uint32_t ncell = c.U32();
    if (ncell > cells) {
      return c.Fail(999, 4872);
    }
    f.inv_index.resize(ncell);
    for (InvertedCell& cell : f.inv_index) {
      const uint32_t nval = cell_hdr(cell, 12, 4873) ? c.U32() : UINT32_MAX;
      if (!c.ok || nval > 1024) {
        return c.Fail(999, 4874);
      }
      cell.postings.resize(nval);
      for (InvertedPosting& post : cell.postings) {
        if (!ParseInvPosting(c, f.row_counts[cell.group], &post)) {
          return false;
        }
      }
    }
  }
  if (!c.OptHdr(&f.xor_present, 4, 999, true)) {
    return false;
  }
  if (f.xor_present) {
    const uint32_t ncell = c.U32();
    if (ncell > cells) {
      return c.Fail(999, 4892);
    }
    f.xor_cells.resize(ncell);
    for (XorCell& cell : f.xor_cells) {
      if (!cell_hdr(cell, 16, 4893)) {
        return false;
      }
      const uint32_t m = c.U32();
      cell.seed = c.U32();
      if (m == 0 || m > 2048 || !c.Need(m)) {
        return c.Fail(999, 4894);
      }
      c.Vec(cell.table, m);
    }
  }
  if (!c.OptHdr(&f.pgm_present, 8, 999, true)) {
    return false;
  }
  if (f.pgm_present) {
    f.pgm_eps = c.U32();
    const uint32_t nseg = c.U32();
    if (f.pgm_eps > 65536 || nseg == 0 || nseg > f.row_group_count * 1024 ||
        !c.Need(static_cast<uint64_t>(nseg) * 24)) {
      return c.Fail(999, 4902);
    }
    const uint64_t total = SumGroupRows(f, f.row_group_count);
    f.pgm_segments.resize(nseg);
    for (uint32_t si = 0; si < nseg; ++si) {
      PgmSegment& seg = f.pgm_segments[si];
      seg = {.key = c.I64(),
             .pos = c.U64(),
             .slope = std::bit_cast<double>(c.U64())};
      if ((si > 0 && (seg.key < f.pgm_segments[si - 1].key ||
                      seg.pos < f.pgm_segments[si - 1].pos)) ||
          (total > 0 && seg.pos >= total)) {
        return c.Fail(999, 4904);
      }
    }
  }
  return true;
}

}  // namespace

Status PaxChunk::ValidateChunkBytes(const std::vector<char>& bytes) {
  return PaxChunk::Deserialize(bytes).GetStatus();
}

StatusOr<PaxChunk> PaxChunk::Deserialize(std::vector<char> bytes) {
  const size_t len = bytes.size();
  const uint32_t fsz = len >= 4 ? ReadBE32(bytes.data() + len - 4) : 0;
  FooterCursor c{.base = bytes.data(),
                 .p = 0,
                 .end = 0,
                 .dbg = EnvSet("TINYLAMB_VALDBG"),
                 .ok = true};
  if (len < 4 || fsz < 34 || fsz > len || len - fsz < 4) {
    c.Fail(len < 4 ? 999 : 1, len < 4 ? 344 : fsz);
    return Status::kCorruption;
  }
  const size_t footer_off = len - fsz - 4;
  c.base = bytes.data() + footer_off;
  Footer f;
  f.schema_version = c.U64();
  f.format_version = c.U32();
  f.row_group_count = c.U32();
  f.column_count = c.U16();
  f.key_column_index = c.U16();
  f.key_column_type = c.U8();
  const uint8_t zm_flag = c.U8();
  f.generation = c.U64();
  f.zone_map_present = (zm_flag != 0);
  f.footer_size = fsz;
  const uint32_t fmtver = f.format_version, rg = f.row_group_count;
  const slot_t cc = f.column_count;
  const uint64_t rg64 = rg, cc64 = cc, cells = rg64 * cc64;
  c.end = (fmtver >= 2) ? (fsz - 8) : fsz;
  const uint64_t core_end =
      30 + (rg64 * 2) + (cells * 9) + (zm_flag != 0 ? (rg64 * 16) : 0);
  if ((fmtver != 1 && fmtver != 2) || (fmtver >= 2 && fsz < 38) || cc == 0 ||
      cc > kMaxSaneColumns || f.key_column_index >= cc ||
      rg > kMaxSaneRowGroups || zm_flag > 1 || core_end > c.end) {
    c.Fail(999, zm_flag > 1 ? 1962 : 2285);
    return Status::kCorruption;
  }
  if (fmtver >= 2) {
    f.crc_data = ReadBE32(c.base + fsz - 8);
    f.crc_footer = ReadBE32(c.base + fsz - 4);
    if (Crc32cOf(bytes.data(), footer_off) != f.crc_data ||
        Crc32cOf(c.base, fsz - 4) != f.crc_footer) {
      c.Fail(90, 4527);
      return Status::kCorruption;
    }
  }
  c.Vec(f.row_counts, rg);
  c.Vec(f.column_offsets, static_cast<size_t>(cells));
  if (f.zone_map_present) {
    c.Vec(f.group_min_keys, rg);
    c.Vec(f.group_max_keys, rg);
  }
  c.Vec(f.encodings, static_cast<size_t>(cells));
  c.Vec(f.params, static_cast<size_t>(cells));
  for (size_t cell = 0, prev_off = 0; cell < cells; ++cell) {
    const uint32_t off = f.column_offsets[cell];
    const uint32_t succ = (cell + 1 < cells)
                              ? f.column_offsets[cell + 1]
                              : static_cast<uint32_t>(footer_off);
    if (off < prev_off || off > succ || succ > footer_off ||
        !ValidateCellPayload(bytes, off, succ - off, f.row_counts[cell / cc],
                             f.encodings[cell], f.params[cell])) {
      c.Fail(off < prev_off || off > succ || succ > footer_off ? 80 : 95, off);
      return Status::kCorruption;
    }
    prev_off = off;
  }
  if (!ParseFooterSections(c, f, cells)) {
    return Status::kCorruption;
  }
  PaxChunk chunk(std::move(bytes), std::move(f));
  chunk.chimp128_metadata_trusted_ = true;
  if (!ValidateDeserializedFooterMetadata(chunk)) {
    return Status::kCorruption;
  }
  return chunk;
}

}  // namespace tinylamb
