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
#include <utility>

#if defined(__ARM_NEON) && defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "common/container_util.hpp"
#include "common/platform/process.hpp"
#include "table/pax_chunk/codec_block_benchmark.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {
namespace pax_detail {

constexpr size_t kTlsScratchMaxRetainedBytes = size_t{256} << 10;

template <typename Vec>
void TrimTlsVectorIfLarge(
    Vec& v, size_t max_bytes = kTlsScratchMaxRetainedBytes) noexcept {
  if (v.capacity() * sizeof(typename Vec::value_type) > max_bytes) {
    Vec().swap(v);
  }
}

template <typename Vec>
struct ScopedTlsVectorTrim {
  Vec& vec;
  size_t max_bytes{kTlsScratchMaxRetainedBytes};
  ~ScopedTlsVectorTrim() noexcept { TrimTlsVectorIfLarge(vec, max_bytes); }
};

// Benchmark A/B hook: presence of TINYLAMB_FORCE_PLAIN bypasses the chooser
// entirely so the same dataset can be measured with and without lightweight
// encodings.
bool ForcePlain() {
  return ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_PLAIN") != nullptr;
}

EncodedCol EncConstI64(int64_t v) {
  EncodedCol e;
  e.scheme = Scheme::kConst;
  AppendI64(e.buf, v);
  return e;
}

EncodedCol EncRleI64(const std::vector<int64_t>& vals, size_t budget) {
  // NOTE: an all-distinct hint check was measured here and REJECTED: with
  // the early return in place before CountRuns, bench_tpch paid +40% total
  // instructions (the dictionary-family encoders downstream re-ran their
  // full attempts), despite identical chunk bytes -- leave the pricing
  // pass alone.
  // Price the region before materialising it: 4-byte run count + 12 B/run.
  const size_t predicted_runs = CountRuns(vals);
  if (4 + (12 * predicted_runs) > budget) {
    return {};
  }
  std::vector<std::pair<int64_t, uint32_t>> runs;
  runs.reserve(predicted_runs);
  for (int64_t v : vals) {
    if (!runs.empty() && runs.back().first == v) {
      ++runs.back().second;
    } else {
      runs.emplace_back(v, 1);
    }
  }
  EncodedCol e;
  e.scheme = Scheme::kRle;
  e.param = static_cast<uint32_t>(runs.size());
  AppendBE32(e.buf, static_cast<uint32_t>(runs.size()));
  for (const auto& [v, len] : runs) {
    AppendI64(e.buf, v);
    AppendBE32(e.buf, len);
  }
  return e;
}

// Byte-aligned Frame-of-Reference (FOR-BA): base + LE offsets.
// Each value stored as bpv whole bytes (LE), enabling direct memory loads
// during scan with zero bit manipulation.
//   Region layout: [base i64 BE][offset_0 bpv B LE][offset_1]...
//   param stores bytes-per-value (1..8).
EncodedCol EncForBA(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.empty()) {
    return {};
  }
  int64_t mn = vals.front(), mx = vals.front();
  for (int64_t v : vals) {
    mn = std::min(mn, v);
    mx = std::max(mx, v);
  }
  const uint64_t range = static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
  uint32_t bpv = 1;
  while (bpv < 8 && range >> (bpv * 8) != 0) {
    ++bpv;
  }
  // Exact region size: 8-byte base plus bpv whole bytes per value.
  if (8 + (static_cast<size_t>(bpv) * vals.size()) > budget) {
    return {};
  }

  EncodedCol e;
  e.scheme = Scheme::kForBp;  // reuse ID 3; semantics now byte-aligned
  e.param = bpv;
  AppendI64(e.buf, mn);  // base at bytes 0..7 (BE)
  // The offset loop used to push_back one byte at a time; the size is already
  // known, so write straight through a sized tail.
  const size_t off0 = e.buf.size();
  BufTail(e.buf, static_cast<size_t>(bpv) * vals.size());
  char* wp = e.buf.data() + off0;
  for (int64_t v : vals) {
    const uint64_t off = static_cast<uint64_t>(v) - static_cast<uint64_t>(mn);
    for (uint32_t b = 0; b < bpv; ++b) {
      *wp++ = static_cast<char>((off >> (b * 8)) & 0xFF);
    }
  }
  return e;
}

EncodedCol EncDictI64(const std::vector<int64_t>& vals, size_t budget,
                      int known_distinct) {
  if (vals.empty()) {
    return {};
  }
  // Exact region size once the distinct count is known: count + packed code
  // stream + 8 B per dictionary entry. The row-group profiler already counted
  // distinct, so the u16-dictionary candidate can be priced before the hash
  // pass that builds it.
  if (known_distinct > 0) {
    const int cw = BitsNeeded(static_cast<uint64_t>(known_distinct - 1));
    if (2 + ((vals.size() * static_cast<size_t>(cw) + 7) / 8) +
            (8 * static_cast<size_t>(known_distinct)) >
        budget) {
      return {};
    }
  }
  // Thread-local scratch: the dictionary path is re-run for every row group
  // and (via EncodeInnerI64) for composite substreams.
  thread_local std::vector<int64_t> dict;
  dict.clear();
  if (known_distinct > 0) {
    dict.reserve(static_cast<size_t>(known_distinct));
  }
  thread_local FlatMapI64 code(0);
  code.ResetFor(vals.size());
  thread_local std::vector<uint64_t> codes;
  codes.clear();
  codes.reserve(vals.size());
  for (int64_t v : vals) {
    if (const uint64_t* found = code.Find(v)) {
      codes.push_back(*found);
    } else {
      const size_t next_distinct = dict.size() + 1;
      const int next_width = BitsNeeded(next_distinct - 1);
      if (2 + ((vals.size() * static_cast<size_t>(next_width) + 7) / 8) +
              (8 * next_distinct) >
          budget) {
        return {};
      }
      code.InsertNew(v, dict.size());
      codes.push_back(dict.size());
      dict.push_back(v);
    }
  }
  const int cw = BitsNeeded(dict.size() - 1);
  EncodedCol e;
  e.scheme = Scheme::kDict;
  e.param = static_cast<uint32_t>(dict.size());
  AppendBE16(e.buf, static_cast<uint16_t>(dict.size()));
  AppendPackBits(e.buf, codes, cw);
  for (int64_t v : dict) {
    AppendI64(e.buf, v);
  }
  return e;
}

// Order-preserving dictionary (kOpDict): byte-identical size to EncDictI64
// (same header, code width, and dictionary payload) with the dictionary
// sorted ascending and each code = the rank of its value. Value order equals
// code order, so range predicates evaluate as a code window directly on the
// packed code stream (OpDictRegionCountSum / TryFastPredicateMask) without
// touching the dictionary or decoding rows.
EncodedCol EncOpDictI64(const std::vector<int64_t>& vals, size_t budget,
                        int known_distinct) {
  if (vals.empty()) {
    return {};
  }
  // u16 code space; EncodeColumnAdaptive gates candidates at 1024 distinct.
  // Same exact-size shortcut as EncDictI64 -- it retires the candidate before
  // the sort below, which is the dominant cost here.
  if (known_distinct > 0) {
    const int cw = BitsNeeded(static_cast<uint64_t>(known_distinct - 1));
    if (2 + ((vals.size() * static_cast<size_t>(cw) + 7) / 8) +
            (8 * static_cast<size_t>(known_distinct)) >
        budget) {
      return {};
    }
  }
  std::vector<int64_t> distinct(vals.begin(), vals.end());
  // Row-order sorted columns (clustered keys) skip the sort entirely; the
  // check walks off after the first descent on everything else.
  if (!std::is_sorted(distinct.begin(), distinct.end())) {
    std::sort(distinct.begin(), distinct.end());
  }
  distinct.erase(std::unique(distinct.begin(), distinct.end()), distinct.end());
  if (distinct.size() > UINT16_MAX) {
    return {};
  }
  std::vector<uint64_t> codes;
  codes.reserve(vals.size());
  for (int64_t v : vals) {
    codes.push_back(static_cast<uint64_t>(
        std::lower_bound(distinct.begin(), distinct.end(), v) -
        distinct.begin()));
  }
  const int cw = BitsNeeded(distinct.size() - 1);
  EncodedCol e;
  e.scheme = Scheme::kOpDict;
  e.param = static_cast<uint32_t>(distinct.size());
  AppendBE16(e.buf, static_cast<uint16_t>(distinct.size()));
  AppendPackBits(e.buf, codes, cw);
  for (int64_t v : distinct) {
    AppendI64(e.buf, v);  // ascending
  }
  return e;
}

EncodedCol EncDeltaFp(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.empty()) {
    return {};
  }
  std::vector<uint64_t> deltas;
  deltas.reserve(vals.size() - 1);
  uint64_t maxd = 0;
  for (size_t i = 1; i < vals.size(); ++i) {
    if (vals[i] < vals[i - 1]) {
      return {};  // not ascending
    }
    const uint64_t d =
        static_cast<uint64_t>(vals[i]) - static_cast<uint64_t>(vals[i - 1]);
    deltas.push_back(d);
    maxd = std::max(maxd, d);
  }
  int w = BitsNeeded(maxd);
  // A constant column has all-zero deltas => w == 0. The validator rejects
  // prm == 0 for DELTA-FP, so widen to a 1-bit zero stream (lossless).
  if (w == 0) {
    w = 1;
  }
  const uint32_t cks =
      (static_cast<uint32_t>(vals.size()) + kDeltaCheckpointEvery - 1) /
      kDeltaCheckpointEvery;
  // Exact region size: first value + checkpoint array + packed deltas.
  if (8 + (8 * static_cast<size_t>(cks)) +
          ((deltas.size() * static_cast<size_t>(w) + 7) / 8) >
      budget) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kDeltaFp;
  e.param = static_cast<uint32_t>(w);
  AppendI64(e.buf, vals.front());
  for (uint32_t j = 0; j < cks; ++j) {
    const size_t idx = static_cast<size_t>(j) * kDeltaCheckpointEvery;
    AppendI64(e.buf, vals[idx]);
  }
  AppendPackBits(e.buf, deltas, w);
  return e;
}

EncodedCol EncPlainStr(std::span<const std::string_view> sv,
                       size_t raw_bytes_hint = 0) {
  EncodedCol e;
  e.scheme = Scheme::kPlain;
  size_t total = raw_bytes_hint;
  if (total == 0) {
    for (const auto& s : sv) {
      total += 4 + s.size();
    }
  }
  e.buf.resize(total);
  char* wp = e.buf.data();
  for (const auto& s : sv) {
    const auto len = static_cast<uint32_t>(s.size());
    const uint32_t be = htobe32(len);
    std::memcpy(wp, &be, 4);
    wp += 4;
    // Skip zero-length copies so empty views with null data() stay UBSan-safe.
    if (len != 0) {
      std::memcpy(wp, s.data(), len);
    }
    wp += len;
  }
  return e;
}

EncodedCol EncConstStr(std::span<const std::string_view> sv) {
  if (sv.empty()) {
    return {};
  }
  for (size_t i = 1; i < sv.size(); ++i) {
    if (sv[i] != sv[0]) {
      return {};
    }
  }
  EncodedCol e;
  e.scheme = Scheme::kConst;
  AppendBE32(e.buf, static_cast<uint32_t>(sv[0].size()));
  e.buf.insert(e.buf.end(), sv[0].begin(), sv[0].end());
  return e;
}

EncodedCol EncDictStr(std::span<const std::string_view> sv) {
  if (sv.empty()) {
    return {};
  }
  std::vector<std::string_view> dict;
  dict.reserve(sv.size());
  std::unordered_map<std::string_view, uint16_t> code;
  std::vector<uint64_t> codes;
  codes.reserve(sv.size());
  for (const auto& s : sv) {
    auto it = code.find(s);
    if (it == code.end()) {
      if (dict.size() >= 256) {
        return {};
      }
      it = code.emplace(s, static_cast<uint16_t>(dict.size())).first;
      dict.push_back(s);
    }
    codes.push_back(it->second);
  }
  const int cw = BitsNeeded(dict.size() - 1);
  EncodedCol e;
  e.scheme = Scheme::kDict;
  e.param = static_cast<uint32_t>(dict.size());
  AppendBE16(e.buf, static_cast<uint16_t>(dict.size()));
  AppendPackBits(e.buf, codes, cw);
  for (const auto& s : dict) {
    AppendBE32(e.buf, static_cast<uint32_t>(s.size()));
    e.buf.insert(e.buf.end(), s.begin(), s.end());
  }
  return e;
}

// Order-preserving dictionary for strings: dictionary entries are sorted
// lexicographically and codes store rank so predicates collapse to code
// windows.
EncodedCol EncOpDictStr(const std::vector<std::string_view>& sv) {
  if (sv.empty()) {
    return {};
  }
  std::set<std::string_view> distinct(sv.begin(), sv.end());
  if (distinct.size() > 256) {
    return {};  // same code cap as kDict-varchar
  }
  std::unordered_map<std::string_view, uint64_t> rank;
  rank.reserve(distinct.size());
  uint64_t next = 0;
  for (std::string_view s : distinct) {
    rank.emplace(s, next++);
  }
  std::vector<uint64_t> codes;
  codes.reserve(sv.size());
  for (std::string_view s : sv) {
    codes.push_back(rank[s]);
  }
  const int cw = BitsNeeded(distinct.size() - 1);
  EncodedCol e;
  e.scheme = Scheme::kOpDict;
  e.param = static_cast<uint32_t>(distinct.size());
  AppendBE16(e.buf, static_cast<uint16_t>(distinct.size()));
  AppendPackBits(e.buf, codes, cw);
  for (std::string_view s : distinct) {  // ascending
    AppendBE32(e.buf, static_cast<uint32_t>(s.size()));
    e.buf.insert(e.buf.end(), s.begin(), s.end());
  }
  return e;
}

// --- DuckDB FSST (Fast Static Symbol Table) varchar codec (scheme 15) --------
// Build a static symbol table of frequent substrings (length 2..8), then encode
// each string as a sequence of 1-byte codes: code 0 is an escape for one
// literal byte; codes 1..nsym emit the corresponding symbol string. Layout:
//   [nsym u16 BE][symbols: [len u8][bytes]...]
//   [n u32 BE offsets into code stream][code stream (u8 per code)]
// Random access uses the per-string offset table. Symbols are decoded into an
// owned std::string (no aliasing), so callers may hold the Value safely.
// OptFSST (ADMS@VLDB 2026) decoder-compatible encoder:
// 1. Sample-guided iterative symbol table construction (count1 + count2 +
//    count3 over emitted tokens, supporting 1..8 byte symbols) with
//    conflict-aware gain scoring.
// 2. Right-to-left dynamic programming optimal parsing per string to emit the
//    minimum-byte code stream for the chosen symbol table.
// Wire format is 100% identical to baseline FSST. Set
// TINYLAMB_DISABLE_OPTFSST=1 to fall back to the legacy overlapping-substring
// greedy encoder.
EncodedCol EncFsstStr(const std::vector<std::string_view>& sv) {
  EncodedCol e;
  e.scheme = Scheme::kFsst;
  const auto n = static_cast<uint32_t>(sv.size());
  if (n == 0) {
    AppendBE16(e.buf, 0);
    return e;
  }

  struct Candidate {
    uint64_t key;
    uint64_t score;
    uint32_t len;
  };
  const auto cand_better = [](const Candidate& a, const Candidate& b) {
    if (a.score != b.score) {
      return a.score > b.score;
    }
    if (a.len != b.len) {
      return a.len > b.len;
    }
    return a.key > b.key;
  };
  constexpr size_t kMaxSymbols = 254;

  const bool use_optfsst =
      platform::GetEnv("TINYLAMB_DISABLE_OPTFSST") == nullptr;

  std::vector<Candidate> top;
  std::array<uint8_t, 256> code_len1{};
  std::array<FlatMapI64, 7> code_by_len{
      FlatMapI64(256), FlatMapI64(256), FlatMapI64(256), FlatMapI64(256),
      FlatMapI64(256), FlatMapI64(256), FlatMapI64(256)};
  uint8_t active_lens_mask = 0;

  auto rebuild_lookup = [&](const std::vector<Candidate>& syms) {
    code_len1.fill(0);
    for (auto& m : code_by_len) {
      m = FlatMapI64(256);
    }
    active_lens_mask = 0;
    for (uint32_t c = 0; c < syms.size(); ++c) {
      const Candidate& cand = syms[c];
      const auto code = static_cast<uint8_t>(c + 1);
      if (cand.len == 1) {
        code_len1[cand.key & 0xFFU] = code;
      } else if (cand.len >= 2 && cand.len <= 8) {
        code_by_len[cand.len - 2].InsertNew(cand.key, code);
        active_lens_mask |= static_cast<uint8_t>(1U << (cand.len - 2));
      }
    }
  };

  if (use_optfsst) {
    // Build a deterministic ~16 KiB stride sample of non-empty strings.
    constexpr size_t kSampleByteBudget = 16384;
    size_t total_bytes = 0;
    for (const std::string_view s : sv) {
      total_bytes += s.size();
    }
    if (total_bytes == 0) {
      return {};
    }
    std::vector<std::string_view> sample;
    if (total_bytes <= kSampleByteBudget) {
      sample.reserve(n);
      for (const std::string_view s : sv) {
        if (!s.empty()) {
          sample.push_back(s);
        }
      }
    } else {
      const size_t stride =
          std::max<size_t>(1, total_bytes / kSampleByteBudget);
      size_t sampled_bytes = 0;
      sample.reserve(std::min<size_t>(n, 1024));
      for (uint32_t i = 0; i < n && sampled_bytes < kSampleByteBudget;
           i += static_cast<uint32_t>(stride)) {
        if (!sv[i].empty()) {
          sample.push_back(sv[i]);
          sampled_bytes += sv[i].size();
        }
      }
      if (sample.empty()) {
        for (const std::string_view s : sv) {
          if (!s.empty()) {
            sample.push_back(s);
            sampled_bytes += s.size();
            if (sampled_bytes >= kSampleByteBudget) {
              break;
            }
          }
        }
      }
    }

    // OptFSST iterative symbol mining: 3 generations of tokenizing the sample
    // with the current symbol table, counting emitted singles (count1),
    // adjacent pairs (count2), and adjacent triples (count3) up to 8 bytes.
    struct Tok {
      uint64_t key;
      uint8_t len;
    };
    std::vector<Tok> toks;
    toks.reserve(256);

    constexpr int kGenerations = 3;
    for (int gen = 0; gen < kGenerations; ++gen) {
      std::array<uint64_t, 256> freq1{};
      std::array<FlatMapI64, 7> freq_by_len{
          FlatMapI64(64), FlatMapI64(64), FlatMapI64(64), FlatMapI64(64),
          FlatMapI64(64), FlatMapI64(64), FlatMapI64(64)};

      for (const std::string_view s : sample) {
        const char* p = s.data();
        const size_t L = s.size();
        toks.clear();
        size_t pos = 0;
        while (pos < L) {
          uint8_t matched_len = 0;
          uint64_t matched_key = 0;
          if (active_lens_mask != 0 && L - pos >= 2) {
            const size_t maxL = std::min<size_t>(8, L - pos);
            uint64_t raw = 0;
            std::memcpy(&raw, p + pos, maxL);
            for (int l = static_cast<int>(maxL); l >= 2; --l) {
              if ((active_lens_mask & static_cast<uint8_t>(1U << (l - 2))) ==
                  0) {
                continue;
              }
              const uint64_t key =
                  l == 8 ? raw : (raw & ((1ULL << (8 * l)) - 1ULL));
              if (code_by_len[static_cast<size_t>(l) - 2].Find(key) !=
                  nullptr) {
                matched_len = static_cast<uint8_t>(l);
                matched_key = key;
                break;
              }
            }
          }
          if (matched_len == 0) {
            matched_len = 1;
            matched_key = static_cast<uint8_t>(p[pos]);
          }
          toks.push_back(Tok{.key = matched_key, .len = matched_len});
          pos += matched_len;
        }

        const size_t nt = toks.size();
        for (size_t i = 0; i < nt; ++i) {
          const Tok& t0 = toks[i];
          if (t0.len == 1) {
            ++freq1[t0.key & 0xFFU];
          } else {
            ++*freq_by_len[t0.len - 2].UpsertSlot(t0.key);
          }
          if (i + 1 < nt) {
            const Tok& t1 = toks[i + 1];
            const uint32_t len12 = static_cast<uint32_t>(t0.len) + t1.len;
            if (len12 <= 8) {
              const uint64_t key12 =
                  t0.key | (t1.key << (static_cast<uint32_t>(t0.len) * 8U));
              ++*freq_by_len[len12 - 2].UpsertSlot(key12);
              if (i + 2 < nt) {
                const Tok& t2 = toks[i + 2];
                const uint32_t len123 = len12 + t2.len;
                if (len123 <= 8) {
                  const uint64_t key123 = key12 | (t2.key << (len12 * 8U));
                  ++*freq_by_len[len123 - 2].UpsertSlot(key123);
                }
              }
            }
          }
        }
      }

      // Select top-254 symbols by net byte gain: count * len (with header
      // cost deduction on final generation to avoid useless 1-hit symbols).
      top.clear();
      top.reserve(kMaxSymbols);
      auto consider = [&](uint64_t key, uint32_t len, uint64_t freq) {
        if (freq == 0) {
          return;
        }
        const uint64_t gross = freq * static_cast<uint64_t>(len);
        const uint64_t header_cost =
            (gen + 1 == kGenerations) ? static_cast<uint64_t>(len + 1) : 0ULL;
        if (gross <= header_cost) {
          return;
        }
        const Candidate cand{
            .key = key, .score = gross - header_cost, .len = len};
        if (top.size() < kMaxSymbols) {
          top.push_back(cand);
          std::push_heap(top.begin(), top.end(), cand_better);
          return;
        }
        if (cand_better(cand, top.front())) {
          std::pop_heap(top.begin(), top.end(), cand_better);
          top.back() = cand;
          std::push_heap(top.begin(), top.end(), cand_better);
        }
      };

      for (uint32_t b = 0; b < 256; ++b) {
        if (freq1[b] > 0) {
          consider(b, 1, freq1[b]);
        }
      }
      for (uint32_t l = 2; l <= 8; ++l) {
        freq_by_len[l - 2].ForEach(
            [&](uint64_t key, uint64_t freq) { consider(key, l, freq); });
      }
      if (top.empty()) {
        break;
      }
      std::sort_heap(top.begin(), top.end(), cand_better);
      rebuild_lookup(top);
    }
  } else {
    // Legacy baseline: single-pass overlapping substring frequency mining.
    std::array<FlatMapI64, 7> freq_by_len{
        FlatMapI64(16), FlatMapI64(16), FlatMapI64(16), FlatMapI64(16),
        FlatMapI64(16), FlatMapI64(16), FlatMapI64(16)};
    for (const std::string_view s : sv) {
      const char* p = s.data();
      const size_t L = s.size();
      for (size_t pos = 0; pos < L; ++pos) {
        const size_t maxL = std::min<size_t>(8, L - pos);
        uint64_t raw = 0;
        std::memcpy(&raw, p + pos, maxL);
        for (size_t l = 2; l <= maxL; ++l) {
          const uint64_t key =
              l == 8 ? raw : (raw & ((1ULL << (8 * l)) - 1ULL));
          ++*freq_by_len[l - 2].UpsertSlot(key);
        }
      }
    }
    top.reserve(kMaxSymbols);
    for (size_t l = 2; l <= 8; ++l) {
      freq_by_len[l - 2].ForEach([&](uint64_t key, uint64_t freq) {
        const Candidate cand{.key = key,
                             .score = freq * static_cast<uint64_t>(l - 1),
                             .len = static_cast<uint32_t>(l)};
        if (top.size() < kMaxSymbols) {
          top.push_back(cand);
          std::push_heap(top.begin(), top.end(), cand_better);
          return;
        }
        if (cand_better(cand, top.front())) {
          std::pop_heap(top.begin(), top.end(), cand_better);
          top.back() = cand;
          std::push_heap(top.begin(), top.end(), cand_better);
        }
      });
    }
    if (!top.empty()) {
      std::sort_heap(top.begin(), top.end(), cand_better);
      rebuild_lookup(top);
    }
  }

  const auto nsym = static_cast<uint32_t>(top.size());
  if (nsym == 0) {
    return {};
  }

  // Concatenated code stream plus a per-string offset table.
  std::vector<uint8_t> stream;
  stream.reserve(1024);
  std::vector<uint32_t> ends(n);

  if (use_optfsst) {
    // OptFSST right-to-left DP optimal parsing for each string.
    thread_local std::vector<uint32_t> dp_cost;
    thread_local std::vector<uint8_t> dp_len;
    thread_local std::vector<uint8_t> dp_code;
    const ScopedTlsVectorTrim trim_dp_cost{dp_cost};
    const ScopedTlsVectorTrim trim_dp_len{dp_len};
    const ScopedTlsVectorTrim trim_dp_code{dp_code};

    for (uint32_t i = 0; i < n; ++i) {
      const std::string_view s = sv[i];
      const char* p = s.data();
      const size_t L = s.size();
      if (L == 0) {
        ends[i] = static_cast<uint32_t>(stream.size());
        continue;
      }
      if (L == 1) {
        const auto b = static_cast<uint8_t>(p[0]);
        if (code_len1[b] != 0) {
          stream.push_back(code_len1[b]);
        } else {
          stream.push_back(0);
          stream.push_back(b);
        }
        ends[i] = static_cast<uint32_t>(stream.size());
        continue;
      }

      if (dp_cost.size() < L + 1) {
        dp_cost.resize(L + 1);
        dp_len.resize(L);
        dp_code.resize(L);
      }
      dp_cost[L] = 0;
      for (size_t pos = L; pos-- > 0;) {
        const auto b = static_cast<uint8_t>(p[pos]);
        const uint8_t c1 = code_len1[b];
        uint32_t best_cost = (c1 != 0 ? 1U : 2U) + dp_cost[pos + 1];
        uint8_t best_len = c1 != 0 ? 1U : 0U;  // 0 = escape
        uint8_t best_code = c1;

        if (active_lens_mask != 0 && L - pos >= 2) {
          const size_t maxL = std::min<size_t>(8, L - pos);
          uint64_t raw = 0;
          std::memcpy(&raw, p + pos, maxL);
          for (size_t l = 2; l <= maxL; ++l) {
            if ((active_lens_mask & static_cast<uint8_t>(1U << (l - 2))) == 0) {
              continue;
            }
            const uint64_t key =
                l == 8 ? raw : (raw & ((1ULL << (8 * l)) - 1ULL));
            if (const uint64_t* code = code_by_len[l - 2].Find(key)) {
              const uint32_t cand_cost = 1U + dp_cost[pos + l];
              if (cand_cost < best_cost ||
                  (cand_cost == best_cost && l > best_len)) {
                best_cost = cand_cost;
                best_len = static_cast<uint8_t>(l);
                best_code = static_cast<uint8_t>(*code);
              }
            }
          }
        }
        dp_cost[pos] = best_cost;
        dp_len[pos] = best_len;
        dp_code[pos] = best_code;
      }

      size_t pos = 0;
      while (pos < L) {
        const uint8_t step = dp_len[pos];
        if (step == 0) {
          stream.push_back(0);
          stream.push_back(static_cast<uint8_t>(p[pos]));
          pos += 1;
        } else {
          stream.push_back(dp_code[pos]);
          pos += step;
        }
      }
      ends[i] = static_cast<uint32_t>(stream.size());
    }
  } else {
    for (uint32_t i = 0; i < n; ++i) {
      const std::string_view s = sv[i];
      const char* p = s.data();
      const size_t L = s.size();
      size_t pos = 0;
      while (pos < L) {
        int bestL = 0;
        const size_t maxL = std::min<size_t>(8, L - pos);
        uint64_t raw = 0;
        std::memcpy(&raw, p + pos, maxL);
        for (int l = static_cast<int>(maxL); l >= 2; --l) {
          const uint64_t key =
              l == 8 ? raw : (raw & ((1ULL << (8 * l)) - 1ULL));
          if (const uint64_t* code =
                  code_by_len[static_cast<size_t>(l) - 2].Find(key)) {
            stream.push_back(static_cast<uint8_t>(*code));
            bestL = l;
            break;
          }
        }
        if (bestL == 0) {
          stream.push_back(0);  // escape
          stream.push_back(static_cast<uint8_t>(p[pos]));
          pos += 1;
        } else {
          pos += static_cast<size_t>(bestL);
        }
      }
      ends[i] = static_cast<uint32_t>(stream.size());
    }
  }
  // ends[] and the total-stream-length field are u32: an input whose code
  // stream exceeds 4 GiB would wrap both and emit a self-inconsistent
  // region. Fail the encode (empty EncodedCol) instead.
  if (stream.size() > UINT32_MAX) {
    return {};
  }

  size_t sym_bytes = 0;
  for (uint32_t c = 0; c < nsym; ++c) {
    sym_bytes += 1 + top[c].len;
  }
  e.buf.reserve(2 + 4 + sym_bytes + (static_cast<size_t>(n) * 4) +
                stream.size());
  AppendBE16(e.buf, static_cast<uint16_t>(nsym));
  const size_t tsl_off = e.buf.size();
  AppendBE32(e.buf, 0);  // total code-stream length, filled at end
  for (uint32_t c = 0; c < nsym; ++c) {
    e.buf.push_back(static_cast<char>(top[c].len));
    const char* sym = reinterpret_cast<const char*>(&top[c].key);
    e.buf.insert(e.buf.end(), sym, sym + top[c].len);
  }
  const size_t offset_table_off = e.buf.size();
  e.buf.resize(offset_table_off + (static_cast<size_t>(n) * 4));
  e.buf.insert(e.buf.end(), reinterpret_cast<const char*>(stream.data()),
               reinterpret_cast<const char*>(stream.data() + stream.size()));
  // Per-string stream offsets (bytes before this string's codes) written
  // straight into the reserved table.
  uint32_t cur = 0;
  for (uint32_t i = 0; i < n; ++i) {
    char* off = e.buf.data() + offset_table_off + (static_cast<size_t>(i) * 4);
    off[0] = static_cast<char>((cur >> 24) & 0xFF);
    off[1] = static_cast<char>((cur >> 16) & 0xFF);
    off[2] = static_cast<char>((cur >> 8) & 0xFF);
    off[3] = static_cast<char>(cur & 0xFF);
    cur = ends[i];
  }
  e.buf[tsl_off] = static_cast<char>((cur >> 24) & 0xFF);
  e.buf[tsl_off + 1] = static_cast<char>((cur >> 16) & 0xFF);
  e.buf[tsl_off + 2] = static_cast<char>((cur >> 8) & 0xFF);
  e.buf[tsl_off + 3] = static_cast<char>(cur & 0xFF);
  e.param = nsym;
  return e;
}

// True column bit-packing (BitWeaving): base + w-bit offsets, where w is the
// minimal bit width (not restricted to whole bytes like FOR-BA). Layout:
//   [base i64 BE][w u8][packed offsets: w*n bits, MSB-first]
//   param = w.
EncodedCol EncBitWeaveI64(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.empty()) {
    return {};
  }
  int64_t mn = vals.front(), mx = vals.front();
  for (int64_t v : vals) {
    mn = std::min(mn, v);
    mx = std::max(mx, v);
  }
  uint64_t range = static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
  int w = BitsNeeded(range);
  if (w == 0) {
    w = 1;  // all-equal degenerates to w=1
  }
  // Exact region size: 8-byte base + width byte + the w-bit packed stream.
  if (9 + ((vals.size() * static_cast<size_t>(w) + 7) / 8) > budget) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kBitWeave;
  e.param = static_cast<uint32_t>(w);
  AppendBE64(e.buf, static_cast<uint64_t>(mn));
  e.buf.push_back(static_cast<char>(w));
  std::vector<uint64_t> offs;
  offs.reserve(vals.size());
  for (int64_t v : vals) {
    offs.push_back(static_cast<uint64_t>(v) - static_cast<uint64_t>(mn));
  }
  AppendPackBits(e.buf, offs, w);
  return e;
}

EncodedCol EncChimp128F64(const std::vector<uint64_t>& bits) {
  if (bits.empty() || bits.size() > PaxChunk::kRowGroupSize) {
    return {};
  }
  const auto blocks = static_cast<uint32_t>(
      (bits.size() + kChimp128BlockRows - 1) / kChimp128BlockRows);
  EncodedCol encoded;
  encoded.scheme = Scheme::kChimp128;
  encoded.param = blocks;
  encoded.buf.push_back(static_cast<char>(1));
  encoded.buf.push_back(static_cast<char>(0));
  AppendBE16(encoded.buf, static_cast<uint16_t>(blocks));
  for (uint32_t block_index = 0; block_index < blocks; ++block_index) {
    const uint32_t start = block_index * kChimp128BlockRows;
    const uint32_t rows = static_cast<uint32_t>(
        std::min<size_t>(kChimp128BlockRows, bits.size() - start));
    bool numeric_metadata = true;
    bool has_numeric = false;
    uint64_t minimum = 0;
    uint64_t maximum = 0;
    double sum = Chimp128Double(bits[start]);
    for (uint32_t local = 0; local < rows; ++local) {
      const uint64_t raw = bits[start + local];
      const double value = Chimp128Double(raw);
      if (local != 0) {
        sum += value;
      }
      if (std::isnan(value)) {
        numeric_metadata = false;
        continue;
      }
      if (!has_numeric) {
        minimum = raw;
        maximum = raw;
        has_numeric = true;
      } else {
        if (value < Chimp128Double(minimum)) {
          minimum = raw;
        }
        if (value > Chimp128Double(maximum)) {
          maximum = raw;
        }
      }
    }
    encoded.buf.push_back(static_cast<char>(rows));
    encoded.buf.push_back(
        static_cast<char>(has_numeric && numeric_metadata ? 1 : 0));
    const size_t code_bits_offset = encoded.buf.size();
    AppendBE32(encoded.buf, 0);
    AppendBE64(encoded.buf, bits[start]);
    AppendBE64(encoded.buf, has_numeric ? minimum : 0);
    AppendBE64(encoded.buf, has_numeric ? maximum : 0);
    AppendBE64(encoded.buf, Chimp128CanonicalBits(sum));
    BitWriter writer;
    std::array<uint64_t, kChimp128BlockRows> history{};
    uint64_t previous = bits[start];
    history[0] = previous;
    uint32_t head = 1;
    int previous_lz = 0;
    int previous_tz = 64;
    bool window_valid = false;
    for (uint32_t local = 1; local < rows; ++local) {
      const uint64_t current = bits[start + local];
      if (current == previous) {
        writer.put1(0);
      } else {
        const uint64_t xor_previous = current ^ previous;
        int lz = __builtin_clzll(xor_previous);
        int tz = __builtin_ctzll(xor_previous);
        lz = std::min(lz, 31);
        if (window_valid && previous_lz + previous_tz < 64 &&
            lz >= previous_lz && tz >= previous_tz) {
          writer.put1(1);
          writer.put1(0);
          const int width = 64 - previous_lz - previous_tz;
          writer.put(xor_previous >> static_cast<unsigned>(previous_tz), width);
        } else {
          int best_width = 64 - lz - tz;
          int best_lz = lz;
          int best_tz = tz;
          uint32_t best_age = 0;
          for (uint32_t age = 1; age < local; ++age) {
            const uint64_t reference = history[(head - 1 - age) & 127U];
            const uint64_t candidate = current ^ reference;
            if (candidate == 0) {
              continue;
            }
            int candidate_lz = std::min(__builtin_clzll(candidate), 31);
            const int candidate_tz = __builtin_ctzll(candidate);
            const int candidate_width = 64 - candidate_lz - candidate_tz;
            if (candidate_width < best_width) {
              best_width = candidate_width;
              best_lz = candidate_lz;
              best_tz = candidate_tz;
              best_age = age;
            }
          }
          if (best_age == 0) {
            writer.put1(1);
            writer.put1(1);
            writer.put1(0);
            writer.put(static_cast<uint64_t>(best_lz), 5);
            writer.put(static_cast<uint64_t>(best_tz), 6);
            writer.put(xor_previous >> best_tz, 64 - best_lz - best_tz);
            previous_lz = best_lz;
            previous_tz = best_tz;
            window_valid = true;
          } else {
            writer.put1(1);
            writer.put1(1);
            writer.put1(1);
            writer.put(static_cast<uint64_t>(best_age), 7);
            writer.put(static_cast<uint64_t>(best_lz), 5);
            writer.put(static_cast<uint64_t>(best_tz), 6);
            const uint64_t reference = history[(head - 1 - best_age) & 127U];
            writer.put((current ^ reference) >> best_tz,
                       64 - best_lz - best_tz);
          }
        }
      }
      history[head & 127U] = current;
      ++head;
      previous = current;
    }
    const auto code_bits = static_cast<uint32_t>(
        (writer.buf.size() * 8) + static_cast<size_t>(writer.cnt));
    writer.finish();
    const uint32_t be = htobe32(code_bits);
    std::memcpy(encoded.buf.data() + code_bits_offset, &be, sizeof(be));
    encoded.buf.insert(encoded.buf.end(), writer.buf.begin(), writer.buf.end());
  }
  return encoded;
}

// --- ALP (Adaptive Lossless floating-Point, SIGMOD'24) float codec -----------
// (scheme 20). Exact decimal factorization: every value that can be written
// v == (double)m / 10^e with an int64 mantissa m is stored as (m, shared e).
// The mantissa vector is compressed by a composed integer backend (BitWeave /
// DICT / RLE / CONST -- whichever encodes smallest). Values that do not factor
// exactly (non-decimal noise, -0.0, NaN/Inf, magnitudes past int64) become
// PFOR-style exceptions carrying the full 8B value. Region layout:
//   [exp u8 BE][backend u8 BE][nexc u16 BE]
//   [exc (pos u16 BE + val 8B BE) x nexc]
//   [inner region: backend scheme's ordinary self-contained region]
// backend holds the inner scheme ID (1/2/4/8); param is unused (the inner
// headers are authoritative and the validator walks them). The encode side
// verifies the round-trip (double)llround(v*10^e) / 10^e == v bitwise per
// value, so decode reproduces the original bits exactly; both sides divide by
// the same AlpFactorOf(exp) constant.
EncodedCol EncAlpF64(const std::vector<uint64_t>& bits) {
  if (bits.empty()) {
    return {};
  }
  const size_t n = bits.size();
  constexpr int kMaxExp = 18;
  size_t best_bytes = SIZE_MAX;
  int best_exp = 0;
  std::vector<int64_t> best_mant;
  std::vector<uint32_t> best_exc_pos;
  std::vector<uint64_t> best_exc_val;
  std::vector<int64_t> mant(n);
  std::vector<uint32_t> exc_pos;
  std::vector<uint64_t> exc_val;
  exc_val.reserve(n);
  for (int exp = 0; exp <= kMaxExp; ++exp) {
    const double f = AlpFactorOf(exp);
    exc_pos.clear();
    exc_val.clear();
    // Factorization: v == (double)m / 10^exp with m = round(v * 10^exp).
    // The bound keeps v * 10^exp inside int64 with headroom (else llround
    // is UB); NaN/Inf fail both comparisons and take the exception path.
    const double lim = 9.0e18 / f;
    for (size_t i = 0; i < n; ++i) {
      double d = NAN;
      std::memcpy(&d, &bits[i], sizeof(d));
      bool ok = false;
      int64_t m = 0;
      if (d > -lim && d < lim) {
        const long long mr = std::llround(d * f);
        // Divide (exact power-of-ten divisor), never multiply by an inexact
        // 1/f: the decode side runs the identical division, so this bitwise
        // verify guarantees decode reproduces the original bits.
        const double back = static_cast<double>(mr) / f;
        uint64_t bb = 0;
        std::memcpy(&bb, &back, sizeof(bb));
        if (bb == bits[i]) {
          m = static_cast<int64_t>(mr);
          ok = true;
        }
      }
      if (ok) {
        mant[i] = m;
      } else {
        mant[i] = 0;
        exc_pos.push_back(static_cast<uint32_t>(i));
        exc_val.push_back(bits[i]);
      }
    }
    int64_t mn = mant.front(), mx = mant.front();
    for (int64_t v : mant) {
      mn = std::min(mn, v);
      mx = std::max(mx, v);
    }
    const uint64_t range =
        static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
    int w = BitsNeeded(range);
    if (w == 0) {
      w = 1;
    }
    const size_t bytes =
        4 + (exc_pos.size() * 10) + 9 + ((n * static_cast<size_t>(w) + 7) / 8);
    if (bytes < best_bytes) {
      best_bytes = bytes;
      best_exp = exp;
      best_mant = mant;
      best_exc_pos = exc_pos;
      best_exc_val = exc_val;
    }
  }
  // Mantissa backend composition: the shared decimal transform feeds any
  // integer scheme. BitWeave is the general default; DICT wins on low-
  // cardinality prices, RLE on runs, CONST on constants. Pick by actual
  // encoded size over the same mantissa vector.
  std::vector<EncodedCol> backends;
  backends.push_back(EncBitWeaveI64(best_mant));
  {
    std::unordered_set<int64_t> distinct;
    distinct.reserve(n);
    for (int64_t v : best_mant) {
      distinct.insert(v);
    }
    if (distinct.size() <= 1024) {
      backends.push_back(EncDictI64(best_mant));
    }
  }
  backends.push_back(EncRleI64(best_mant));
  {
    bool all_same = true;
    for (int64_t v : best_mant) {
      if (v != best_mant.front()) {
        all_same = false;
        break;
      }
    }
    if (all_same) {
      backends.push_back(EncConstI64(best_mant.front()));
    }
  }
  const EncodedCol* inner = &backends.front();
  for (const auto& b : backends) {
    if (!b.buf.empty() && b.buf.size() < inner->buf.size()) {
      inner = &b;
    }
  }
  EncodedCol e;
  e.scheme = Scheme::kAlp;
  e.buf.push_back(static_cast<char>(best_exp));
  // Backend byte holds the inner scheme's ID (1 CONST / 2 RLE / 4 DICT /
  // 8 BitWeave); the inner region is that scheme's ordinary self-contained
  // region, so every reader dispatches through its existing decoders.
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(inner->scheme)));
  AppendBE16(e.buf, static_cast<uint16_t>(best_exc_pos.size()));
  for (size_t k = 0; k < best_exc_pos.size(); ++k) {
    AppendBE16(e.buf, static_cast<uint16_t>(best_exc_pos[k]));
    AppendBE64(e.buf, best_exc_val[k]);
  }
  e.param = 0;  // inner headers are authoritative (validator walks them)
  e.buf.insert(e.buf.end(), inner->buf.begin(), inner->buf.end());
  return e;
}

// Fused single-pass row-group profiler. One row-major sweep over group_rows
// extracts everything the column encoders and every footer section need, so
// no later stage re-walks Row objects. Previously each of these was its own
// pass: null bitmaps, stats (count/sum/zone/bloom/freq), HLL registers,
// inverted/xor key sets, PGM keys, encoder vals/ubits, and the
// distinct/mono/all_same scans inside the adaptive selector.
//
// Semantics mirror the historical loops exactly, including two quirks that
// must be preserved bit-for-bit: (a) stats-domain values count non-int64
// columns as 0 (zone maps/blooms/sums over zeros), while the encode domain
// follows the cell-type switch; (b) index keys join NULL cells as raw 0,
// exactly what the decode path reports.

// Direct-mapped front cache for the per-column mode map (col_freq). The
// mode update runs once per cell of every row group, and the map's probe is
// the profile's most expensive memory op: an int64 hash degenerates to a
// prime-modulo DIV plus a heap-node chain walk per access. The front cache
// absorbs the hot-key repeats behind one load+compare; on a miss it flushes
// the evicted key's unsynced delta back into the map and services the new
// key through the exact map path (cap rule included), so every mode_seen
// value -- and therefore mode_val/mode_cnt -- is bit-identical to the
// uncached walk.

// Column-major cell scratch for one row group. The row-group loop writes
// deserialized cells straight into these arrays (one sequential walk of the
// sorted-run payload blob) so the profiler reads per-column streams instead
// of chasing group_rows[i]'s heap-allocated cell vector once per cell --
// the AoS read pattern was latency-bound on a dependent
// Row -> values_ pointer -> Value payload load chain on every cell.
// Only fixed-width schemas take this path: varchar cells need their owned
// string storage, and those builds keep the Row pool.

// Row-group cell sink: validates and decodes one SortedRun payload row into
// out's column arrays at row_idx. The validation walk mirrors
// Row::DeserializeBounded exactly (same guards, same throw strings) so a
// corrupted blob surfaces the same error from either decode path; the
// varchar branch is unreachable because builds only select this path for
// int64/double schemas.
void BuildCellsInto(const SortedRun::Entry& e, const std::vector<char>& blob,
                    const Schema& sc, const std::vector<ValueType>& col_types,
                    size_t row_idx, RgCells* out) {
  if (e.IsDeleted() || e.row_offset_ >= blob.size()) {
    return;
  }
  constexpr slot_t kRowNullMapFlagLocal = 0x8000;
  const char* src = blob.data() + e.row_offset_;
  const size_t max_len = blob.size() - e.row_offset_;
  if (max_len < sizeof(uint16_t)) {
    throw std::runtime_error("truncated row header");
  }
  uint16_t count_raw = 0;
  DeserializeSlot(src, &count_raw);
  const bool has_map = (count_raw & kRowNullMapFlagLocal) != 0;
  const auto count = static_cast<uint16_t>(count_raw & ~kRowNullMapFlagLocal);
  if (count != sc.ColumnCount()) {
    throw std::runtime_error("column count mismatch");
  }
  const char* cursor = src + sizeof(uint16_t);
  size_t avail = max_len - sizeof(uint16_t);
  const char* nullmap = cursor;
  if (has_map) {
    const size_t bmp_bytes = (static_cast<size_t>(count) + 7) / 8;
    if (avail < bmp_bytes) {
      throw std::runtime_error("truncated row nullmap");
    }
    cursor += bmp_bytes;
    avail -= bmp_bytes;
  }
  for (uint16_t c = 0; c < count; ++c) {
    if (has_map && (nullmap[c / 8] & static_cast<char>(1U << (c % 8))) != 0) {
      out->types[c][row_idx] = static_cast<uint8_t>(ValueType::kNull);
      out->payload[c][row_idx] = 0;
      continue;
    }
    if (avail < sizeof(int64_t)) {
      throw std::runtime_error("row exceeds available bytes");
    }
    out->types[c][row_idx] = static_cast<uint8_t>(col_types[c]);
    uint64_t bits = 0;
    DeserializeU64(cursor, &bits);
    out->payload[c][row_idx] = bits;
    cursor += sizeof(int64_t);
    avail -= sizeof(int64_t);
  }
}

void ProfileRowGroup(std::span<const Row> group_rows, const Schema& sc,
                     std::vector<RgColumnProfile>& prof,
                     std::vector<FlatMapI64>& col_freq,
                     std::vector<int64_t>& col_mode_val,
                     std::vector<uint64_t>& col_mode_cnt,
                     std::vector<int64_t>& pgm_keys, bool& pgm_usable,
                     const RgCells* cells,
                     std::vector<std::vector<ModeFrontEntry>>& mode_front) {
  // The flag lives in a local for the sweep: through the reference the
  // compiler must reload it on every cell (the row loop stores through
  // potentially-aliasing vectors).
  bool pgm = pgm_usable;
  // The columnar path carries no Row span: the live row count travels in
  // the cell scratch (group_rows is empty there by design).
  const auto n =
      static_cast<uint32_t>(cells != nullptr ? cells->n : group_rows.size());
  const slot_t cc = sc.ColumnCount();
  // Reuse the caller's profile storage across row groups: assign() would
  // deep-copy a fresh RgColumnProfile (two flat hash tables plus four
  // vectors) for every group.
  if (prof.size() != static_cast<size_t>(cc)) {
    prof.clear();
    prof.resize(cc);
  } else {
    for (RgColumnProfile& P : prof) {
      P.Reset();
    }
  }
  const size_t bmp_bytes = (n + 7) / 8;
  for (slot_t c = 0; c < cc; ++c) {
    RgColumnProfile& P = prof[c];
    P.type = sc.GetColumn(c).Type();
    P.is_i64 = (P.type == ValueType::kInt64);
    P.is_double = (P.type == ValueType::kDouble);
    if (P.is_i64 || P.is_double) {
      // Sized up front so the sweep below can index instead of push_back:
      // every cell of the row-major loop writes vals[i]/ubits[i] exactly
      // once, and the capacity branch + finish-pointer churn of a reserved
      // push_back sat on ~2 stores per cell. The one-time zero-fill is
      // cheaper than the per-cell bookkeeping it replaces.
      P.vals.resize(n);
      P.ubits.resize(n);
    }
    P.null_bmp.assign(bmp_bytes, 0);
  }
  const slot_t kci = sc.KeyColumnIndex();
  // Column-major sweep. The historical walk was row-major (for each row, for
  // each column), which re-fetched &prof[c], its type flags and the column's
  // frequency map on every cell and kept ~15 profile accumulators live across
  // the widest branch fan-out the cell body has; the profile spent more cycles
  // on spill reloads than on its arithmetic. Walking one column at a time
  // keeps every accumulator in a register, hoists the column type out of the
  // cell loop entirely (int64 columns run a loop with no double/string
  // machinery at all), and changes nothing observable: every accumulator is
  // per-column and each column still sees its cells in row order.
  for (slot_t c = 0; c < cc; ++c) {
    RgColumnProfile& P = prof[c];
    const bool p_i64 = P.is_i64;
    const bool p_dbl = P.is_double;
    const bool is_key = (c == kci);
    bool do_pgm = pgm && is_key;
    // count == n for every walk above (each cell increments exactly once),
    // so the writeback stores n directly and no per-cell counter runs.
    uint64_t null_count = 0;
    int64_t sum = 0;
    // Set once the stats-domain sum leaves int64: `sum` keeps wrapping (same
    // recorded value as before) and P.sum_overflow marks every fold built
    // from it untrustworthy, matching the row path's "integer overflow in
    // SUM" refusal.
    bool sum_overflow = false;
    int64_t mn = INT64_MAX, mx = INT64_MIN;
    int64_t emin = INT64_MAX, emax = INT64_MIN;
    int64_t cmin = INT64_MAX, cmax = INT64_MIN;
    uint64_t bloom = 0;
    bool mono = true;
    bool has_null = false;
    bool tc = true;
    uint64_t mode_cnt = col_mode_cnt[c];
    int64_t mode_val = col_mode_val[c];
    uint8_t* const bmp = P.null_bmp.data();
    int64_t* const vals_p = (p_i64 || p_dbl) ? P.vals.data() : nullptr;
    uint64_t* const ubits_p = (p_i64 || p_dbl) ? P.ubits.data() : nullptr;
    uint8_t* const hll = P.hll.data();
    auto& fm = col_freq[c];
    auto& xs = P.xorset;
    auto& ds = P.distinct;
    if (p_i64) {
      // One XorMix64 per cell feeds the bloom bit, the mode front index, the
      // HLL register AND both map probes (the prehashed upserts below take it
      // instead of recomputing the mix chain two and three times per cell).
      // XorMix64(0) is a compile-time-constant fold for the NULL-cell path.
      const uint64_t zero_mix = XorMix64(0ULL);
      // Hoisted past the loop: fm's stores cannot alias mode_front[c]'s data
      // pointer, but through the vector member the compiler had to reload it
      // on every cell.
      ModeFrontEntry* const front = mode_front[c].data();
      if (cells != nullptr) {
        // Columnar cells: payload words stream sequentially (hardware
        // prefetch-friendly) and the per-cell Row -> values_ pointer chase
        // drops out entirely. Accumulator updates are byte-for-byte the
        // generic loop's; only the cell fetch differs.
        const uint64_t* const pay = cells->payload[c].data();
        const uint8_t* const typ = cells->types[c].data();
        int64_t prev = 0;
        bool pgm_alive = do_pgm;
        for (uint32_t i = 0; i < n; ++i) {
          const uint8_t t = typ[i];
          if (t == static_cast<uint8_t>(ValueType::kNull)) {
            bmp[i >> 3] = static_cast<uint8_t>(bmp[i >> 3] | (0x80 >> (i & 7)));
            has_null = true;
            ++null_count;
            mono = mono && (i == 0 || 0 >= prev);
            prev = 0;
            emin = 0 < emin ? 0 : emin;
            emax = 0 > emax ? 0 : emax;
            vals_p[i] = 0;
            ubits_p[i] = 0;
            ++*xs.UpsertSlotPrehashed(0ULL, zero_mix);
            if (pgm_alive) {
              pgm = false;
              pgm_keys.clear();
              pgm_alive = false;
            }
            continue;
          }
          const bool cell_i64 = (t == static_cast<uint8_t>(ValueType::kInt64));
          const auto full = static_cast<int64_t>(pay[i]);
          if (!cell_i64) {
            // A double cell in an int64 column leaves the stats domain
            // through AsInt64's throw, exactly like the generic loop.
            Value::ThrowAsInt64();
          }
          mono = mono && (i == 0 || full >= prev);
          prev = full;
          emin = full < emin ? full : emin;
          emax = full > emax ? full : emax;
          vals_p[i] = full;
          ubits_p[i] = static_cast<uint64_t>(full);
          sum_overflow |= __builtin_add_overflow(sum, full, &sum);
          const int64_t smin = full < mn ? full : mn;
          const int64_t smax = full > mx ? full : mx;
          mn = smin;
          mx = smax;
          const uint64_t mixed = XorMix64(static_cast<uint64_t>(full));
          bloom |= 1ULL << (mixed & 63);
          ModeFrontEntry& fe =
              front[(mixed >> (64 - kModeFrontBits)) & (kModeFrontSize - 1)];
          uint64_t mode_seen = 0;
          if (fe.key == full && fe.count != 0) {
            // Hot-key repeat: the front cache is authoritative for this key.
            mode_seen = ++fe.count;
          } else {
            if (fe.count != fe.synced) {
              // Evict: fold the unsynced delta back into the map first.
              *fm.UpsertSlotPrehashed(static_cast<uint64_t>(fe.key), fe.hash) +=
                  fe.count - fe.synced;
            }
            if (fm.size() < kMaxModeKeys) {
              mode_seen =
                  ++*fm.UpsertSlotPrehashed(static_cast<uint64_t>(full), mixed);
              fe.key = full;
              fe.hash = mixed;
              fe.count = mode_seen;
              fe.synced = mode_seen;
              fe.in_fm = 1;
            } else {
              uint64_t* const hit =
                  fm.FindPrehashed(static_cast<uint64_t>(full), mixed);
              if (hit == nullptr) {
                mode_seen = 0U;
                fe.key = full;
                fe.hash = mixed;
                fe.count = 0;
                fe.synced = 0;
                fe.in_fm = 0;
              } else {
                mode_seen = ++*hit;
                fe.key = full;
                fe.hash = mixed;
                fe.count = mode_seen;
                fe.synced = mode_seen;
                fe.in_fm = 1;
              }
            }
          }
          if (mode_seen > mode_cnt) {
            mode_cnt = mode_seen;
            mode_val = full;
          }
          const auto idx = static_cast<uint32_t>(mixed >> 58);
          const uint8_t clz =
              ((mixed << 6) != 0U)
                  ? static_cast<uint8_t>(__builtin_clzll(mixed << 6) + 1)
                  : static_cast<uint8_t>(63);
          const uint8_t cur = hll[idx];
          hll[idx] = clz > cur ? clz : cur;
          ++*xs.UpsertSlotPrehashed(static_cast<uint64_t>(full), mixed);
        }
        // PGM keys are exactly the encode-domain values while the walk
        // survives: a NULL (or, in the row path, non-int64) cell kills the
        // index for the whole chunk, so surviving to here means every cell of
        // this group contributed vals_p[i] in order. The historical per-cell
        // push_back carried a capacity branch per cell; one append does it.
        if (pgm_alive) {
          pgm_keys.insert(pgm_keys.end(), vals_p, vals_p + n);
        }
      } else {
        // Previous cell's encode-domain value for the mono check: the loop
        // below just wrote vals_p[i-1], so a register copy replaces the
        // store-to-load round trip.
        int64_t prev = 0;
        bool pgm_alive = do_pgm;
        for (uint32_t i = 0; i < n; ++i) {
          const Value& v = group_rows[i][c];
          const bool is_null = (v.type == ValueType::kNull);
          if (is_null) {
            bmp[i >> 3] = static_cast<uint8_t>(bmp[i >> 3] | (0x80 >> (i & 7)));
            has_null = true;
            ++null_count;
            // Encode domain: null cells join as raw 0 (vals/ubits/emin/emax/
            // mono see 0 exactly like the historical cmov path).
            mono = mono && (i == 0 || 0 >= prev);
            prev = 0;
            emin = 0 < emin ? 0 : emin;
            emax = 0 > emax ? 0 : emax;
            vals_p[i] = 0;
            ubits_p[i] = 0;
            // Index domain: NULL joins key 0 like the decode path reports.
            ++*xs.UpsertSlotPrehashed(0ULL, zero_mix);
            if (pgm_alive) {
              pgm = false;
              pgm_keys.clear();
              pgm_alive = false;
            }
            continue;
          }
          const bool cell_i64 = (v.type == ValueType::kInt64);
          const int64_t full = cell_i64 ? v.AsInt64() : 0;
          mono = mono && (i == 0 || full >= prev);
          prev = full;
          emin = full < emin ? full : emin;
          emax = full > emax ? full : emax;
          vals_p[i] = full;
          ubits_p[i] = static_cast<uint64_t>(full);
          // Stats domain: a non-int64 cell in an int64 column still throws via
          // AsInt64 exactly like the historical expression.
          const int64_t sv = cell_i64 ? full : v.AsInt64();
          sum_overflow |= __builtin_add_overflow(sum, sv, &sum);
          const int64_t smin = sv < mn ? sv : mn;
          const int64_t smax = sv > mx ? sv : mx;
          mn = smin;
          mx = smax;
          // One shared mix feeds the bloom bit, the mode map and the HLL
          // register below (identical to the fused row-major form).
          const uint64_t mixed = XorMix64(static_cast<uint64_t>(sv));
          bloom |= 1ULL << (mixed & 63);
          ModeFrontEntry& fe =
              front[(mixed >> (64 - kModeFrontBits)) & (kModeFrontSize - 1)];
          uint64_t mode_seen = 0;
          if (fe.key == sv && fe.count != 0) {
            mode_seen = ++fe.count;
          } else {
            if (fe.count != fe.synced) {
              *fm.UpsertSlotPrehashed(static_cast<uint64_t>(fe.key), fe.hash) +=
                  fe.count - fe.synced;
            }
            if (fm.size() < kMaxModeKeys) {
              mode_seen =
                  ++*fm.UpsertSlotPrehashed(static_cast<uint64_t>(sv), mixed);
              fe.key = sv;
              fe.hash = mixed;
              fe.count = mode_seen;
              fe.synced = mode_seen;
              fe.in_fm = 1;
            } else {
              uint64_t* const hit =
                  fm.FindPrehashed(static_cast<uint64_t>(sv), mixed);
              if (hit == nullptr) {
                mode_seen = 0U;
                fe.key = sv;
                fe.hash = mixed;
                fe.count = 0;
                fe.synced = 0;
                fe.in_fm = 0;
              } else {
                mode_seen = ++*hit;
                fe.key = sv;
                fe.hash = mixed;
                fe.count = mode_seen;
                fe.synced = mode_seen;
                fe.in_fm = 1;
              }
            }
          }
          if (mode_seen > mode_cnt) {
            mode_cnt = mode_seen;
            mode_val = sv;
          }
          const auto idx = static_cast<uint32_t>(mixed >> 58);
          const uint8_t clz =
              ((mixed << 6) != 0U)
                  ? static_cast<uint8_t>(__builtin_clzll(mixed << 6) + 1)
                  : static_cast<uint8_t>(63);
          const uint8_t cur = hll[idx];
          hll[idx] = clz > cur ? clz : cur;
          ++*xs.UpsertSlotPrehashed(static_cast<uint64_t>(full), mixed);
          if (!cell_i64) {
            tc = false;
          }
        }
        if (pgm_alive) {
          pgm_keys.insert(pgm_keys.end(), vals_p, vals_p + n);
        }
      }
      // In every i64 loop above the stats bounds track exactly the same
      // min/max as mn/mx (NULL cells skip both), so the historical per-cell
      // cmin/cmax moves were redundant; one assignment each does it.
      cmin = mn;
      cmax = mx;
    } else {
      if (cells != nullptr) {
        // Columnar fixed-width cells. Encode domain: int64 cells join as
        // their int64 value and double cells as their bit pattern -- both
        // are the raw payload word, so no type dispatch feeds eraw.
        const uint64_t* const pay = cells->payload[c].data();
        const uint8_t* const typ = cells->types[c].data();
        int64_t prev = 0;
        for (uint32_t i = 0; i < n; ++i) {
          const uint8_t t = typ[i];
          const bool is_null = (t == static_cast<uint8_t>(ValueType::kNull));
          if (is_null) {
            bmp[i >> 3] = static_cast<uint8_t>(bmp[i >> 3] | (0x80 >> (i & 7)));
            has_null = true;
          }
          if (p_dbl) {
            const int64_t eraw = is_null ? 0 : static_cast<int64_t>(pay[i]);
            mono = mono && (i == 0 || eraw >= prev);
            prev = eraw;
            emin = eraw < emin ? eraw : emin;
            emax = eraw > emax ? eraw : emax;
            if (ds.Find(eraw) == nullptr) {
              ds.InsertNew(eraw, 0);
            }
            vals_p[i] = eraw;
            ubits_p[i] = static_cast<uint64_t>(eraw);
          }
          if (!is_null) {
            mn = 0 < mn ? 0 : mn;
            mx = 0 > mx ? 0 : mx;
            bloom |= 1ULL << (XorMix64(static_cast<uint64_t>(0)) & 63);
          }
          if (do_pgm) {
            if (t != static_cast<uint8_t>(ValueType::kInt64)) {
              pgm = false;
              pgm_keys.clear();
              do_pgm = false;
            } else {
              pgm_keys.push_back(static_cast<int64_t>(pay[i]));
            }
          }
          if (is_key && !is_null &&
              t != static_cast<uint8_t>(ValueType::kInt64)) {
            tc = false;
          }
        }
      } else {
        int64_t prev = 0;
        for (uint32_t i = 0; i < n; ++i) {
          const Value& v = group_rows[i][c];
          const bool is_null = (v.type == ValueType::kNull);
          if (is_null) {
            bmp[i >> 3] = static_cast<uint8_t>(bmp[i >> 3] | (0x80 >> (i & 7)));
            has_null = true;
          }
          if (p_dbl) {
            // Encode domain: int64 cells join as their int64 value, double
            // cells as their bit pattern, everything else (incl. NULL) as 0.
            int64_t eraw = 0;
            if (!is_null) {
              if (v.type == ValueType::kInt64) {
                eraw = v.AsInt64();
              } else if (v.type == ValueType::kDouble) {
                double d = v.AsDouble();
                memcpy(&eraw, &d, sizeof(double));
              }
            }
            mono = mono && (i == 0 || eraw >= prev);
            prev = eraw;
            emin = eraw < emin ? eraw : emin;
            emax = eraw > emax ? eraw : emax;
            if (ds.Find(eraw) == nullptr) {
              ds.InsertNew(eraw, 0);
            }
            vals_p[i] = eraw;
            ubits_p[i] = static_cast<uint64_t>(eraw);
          }
          // Stats domain: non-int64 columns accumulate the historical
          // zero-valued stats (sum stays 0, bounds fold toward 0) and still set
          // their bloom bit per non-null cell.
          if (!is_null) {
            mn = 0 < mn ? 0 : mn;
            mx = 0 > mx ? 0 : mx;
            bloom |= 1ULL << (XorMix64(static_cast<uint64_t>(0)) & 63);
          }
          if (do_pgm) {
            if (v.type != ValueType::kInt64) {
              pgm = false;
              pgm_keys.clear();
              do_pgm = false;
            } else {
              pgm_keys.push_back(v.AsInt64());
            }
          }
          if (is_key && !is_null && v.type != ValueType::kInt64) {
            tc = false;
          }
        }
      }
    }
    P.count = n;
    P.null_count = null_count;
    P.sum = sum;
    P.sum_overflow = sum_overflow;
    P.mn = mn;
    P.mx = mx;
    P.emin = emin;
    P.emax = emax;
    P.cmin = cmin;
    P.cmax = cmax;
    P.bloom = bloom;
    P.mono = mono;
    P.has_null = has_null;
    P.typed_clean = tc;
    col_mode_cnt[c] = mode_cnt;
    col_mode_val[c] = mode_val;
  }
  for (slot_t c = 0; c < cc; ++c) {
    RgColumnProfile& P = prof[c];
    // int64 columns carry their distinct set in `xorset` (identical key set,
    // see the fused loop above); only double columns populate `distinct`.
    if (!P.is_i64 || P.xorset.size() < 2) {
      continue;
    }
    if (P.xorset.size() > kMaxIdxDistinct) {
      P.postings_big = true;
      continue;
    }
    // CSR build: offsets come straight from the exact per-key counts the
    // profile sweep left in `xorset`, so the row loop below only assigns row
    // ids through a <= 64-entry direct-mapped code table (one XorMix + one
    // probe, whole table L1-resident).
    auto& csr = P.postings;
    csr.rows.resize(n);
    csr.key_count = P.xorset.size();
    std::array<uint64_t, kMaxIdxDistinct> slot_cnt{};
    std::array<uint64_t, 4 * kMaxIdxDistinct> code_key{};
    std::array<uint32_t, 4 * kMaxIdxDistinct> code_slot{};
    std::array<uint8_t, 4 * kMaxIdxDistinct> code_used{};
    {
      constexpr size_t kMask = (4 * kMaxIdxDistinct) - 1;
      size_t slot = 0;
      P.xorset.ForEach([&](uint64_t key, uint64_t cnt) {
        size_t j = XorMix64(key) & kMask;
        while (code_used[j] != 0 && code_key[j] != key) {
          j = (j + 1) & kMask;
        }
        code_used[j] = 1;
        code_key[j] = key;
        code_slot[j] = static_cast<uint32_t>(slot);
        csr.keys[slot] = static_cast<int64_t>(key);
        slot_cnt[slot] = cnt;
        ++slot;
      });
      uint32_t acc = 0;
      for (size_t k = 0; k < slot; ++k) {
        csr.offsets[k] = acc;
        acc += static_cast<uint32_t>(slot_cnt[k]);
      }
      csr.offsets[slot] = acc;
    }
    {
      constexpr size_t kMask = (4 * kMaxIdxDistinct) - 1;
      std::array<uint32_t, kMaxIdxDistinct> fill{};
      uint16_t* const rows = csr.rows.data();
      const uint32_t* const offs = csr.offsets.data();
      // Columnar path: the key domain here is int64-or-null (a mistyped
      // cell already threw in the profile sweep above), so the raw payload
      // word IS the key and NULL joins key 0 exactly like the Row path.
      const uint64_t* const pay =
          cells != nullptr ? cells->payload[c].data() : nullptr;
      const uint8_t* const typ =
          cells != nullptr ? cells->types[c].data() : nullptr;
      for (uint32_t i = 0; i < n; ++i) {
        uint64_t key = 0;
        if (cells != nullptr) {
          if (typ[i] != static_cast<uint8_t>(ValueType::kNull)) {
            key = pay[i];
          }
        } else {
          const Value& v = group_rows[i][c];
          key = static_cast<uint64_t>(v.type == ValueType::kInt64 ? v.AsInt64()
                                                                  : 0);
        }
        size_t j = XorMix64(key) & kMask;
        while (code_used[j] == 0 || code_key[j] != key) {
          j = (j + 1) & kMask;
        }
        const uint32_t slot = code_slot[j];
        rows[offs[slot] + fill[slot]] = static_cast<uint16_t>(i);
        ++fill[slot];
      }
    }
  }
  pgm_usable = pgm;
}

// Adaptive encoder: exact-encodes each feasible candidate and keeps the
// smallest buffer (ties resolved by candidate priority order below). PLAIN
// is always the baseline fallback.
// Per-build environment knobs, read once per PaxChunk::BuildFromSortedRun
// call and threaded down into every row-group encode. The values are exactly
// what reading the variables inside would produce (same call stack), but
// five getenv probes per (row group, column) sat on the encode hot path --
// and setenv-before-build semantics are preserved because the read happens
// per build, never in a function-local static.
// Per-scheme linear decode cost, normalized to PLAIN = 1.0. The table
// is the encoder's cost model (see the comment block below for the
// measured basis); the fragment IR reads it through
// PaxChunk::SchemeDecodeCost so the estimate and the encoder never
// disagree about what a scheme costs to expand.
double SchemeDecodeCostInternal(PaxChunk::Scheme s) {
  switch (s) {
    // Measured (range_1000_dense scan t/s, normalized to PLAIN = 1.0):
    case PaxChunk::Scheme::kPlain:
      return 1.00;
    case PaxChunk::Scheme::kForBp:
      return 1.01;  // 765K t/s
    case PaxChunk::Scheme::kBitWeave:
      return 1.04;  // 745K t/s
    case PaxChunk::Scheme::kConst:
      return 1.00;
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kOpDict:
      return 1.30;
    case PaxChunk::Scheme::kRle:
      return 3.00;  // run walk
    case PaxChunk::Scheme::kDeltaFp:
      return 4.00;  // serial cumulative + unpack
    case PaxChunk::Scheme::kChimp128:
      return 3.00;
    case PaxChunk::Scheme::kFsst:
      return 2.00;  // string decode over small symbol table
    case PaxChunk::Scheme::kAlp:
      return 1.20;  // BitWeave-packed mantissa + one multiply per value
  }
  return 16.0;
}

namespace {
EncodedCol EncodeVarcharAdaptive(const std::vector<std::string_view>& sv,
                                 const AdaptiveEnv& env) {
  const bool kNoNewSchemes = env.no_new_schemes;
  EncodedCol best = EncPlainStr(sv);
  if (env.force_plain) {
    return best;
  }
  EncodedCol plain_cand = best;        // raw PLAIN, kept for FORCE_SCHEME
  std::vector<EncodedCol> candidates;  // priority order; strict '<' below
  candidates.reserve(4);
  if (EncodedCol const_col = EncConstStr(sv); !const_col.buf.empty()) {
    candidates.push_back(std::move(const_col));
  } else {
    // Order-preserving dictionary first: byte-identical to kDict (same
    // header/code width/entry payload) but its sorted dictionary makes
    // every predicate -- equality AND range -- a code-window test, so at
    // an equal size it strictly dominates for native readers. opt-out
    // (kNoNewSchemes) keeps kDict, which stale cross-runtime readers know.
    if (!kNoNewSchemes) {
      candidates.push_back(EncOpDictStr(sv));
    }
    candidates.push_back(EncDictStr(sv));
    // FSST: competitive when strings repeat long substrings (e.g. enum-like
    // or templated text). Costs a bit more to decode than DICT but often
    // wins on size for free-form text with shared suffixes/prefixes.
    if (!kNoNewSchemes) {
      candidates.push_back(EncFsstStr(sv));
    }
  }
  for (const auto& cand : candidates) {
    if (cand.buf.empty()) {
      continue;
    }
    if (cand.buf.size() < best.buf.size()) {
      best = cand;
    }
  }
  if (const char* fv = env.forced_scheme) {
    static const std::array<std::pair<const char*, Scheme>, 5> vmap = {{
        {"CONST", Scheme::kConst},
        {"DICT", Scheme::kDict},
        {"OPDICT", Scheme::kOpDict},
        {"FSST", Scheme::kFsst},
        {"PLAIN", Scheme::kPlain},
    }};
    bool matched_vmap = false;
    for (const auto& [name, want] : vmap) {
      if (std::strcmp(fv, name) != 0) {
        continue;
      }
      matched_vmap = true;
      if (want == Scheme::kPlain) {
        return plain_cand;
      }
      for (const auto& cand : candidates) {
        if (cand.scheme == want && !cand.buf.empty()) {
          return cand;
        }
      }
      if (want == Scheme::kFsst) {
        EncodedCol forced_fsst = EncFsstStr(sv);
        if (!forced_fsst.buf.empty()) {
          return forced_fsst;
        }
      }
      break;
    }
    static constexpr auto kNumericOnlyNames =
        std::to_array<const char*>({"RLE", "FORBP", "FOR_BP", "FORBA",
                                    "DELTAFP", "BITWEAVE", "ALP", "CHIMP128"});
    const bool numeric_only_force =
        !matched_vmap &&
        std::any_of(kNumericOnlyNames.begin(), kNumericOnlyNames.end(),
                    [fv](const char* n) { return std::strcmp(fv, n) == 0; });
    if (!numeric_only_force) {
      static std::atomic<bool> vwarned{false};
      bool expected = false;
      if (vwarned.compare_exchange_strong(expected, true)) {
        LOG(WARN) << "TINYLAMB_FORCE_SCHEME=" << fv
                  << " not applicable to this varchar column; keeping the"
                     " adaptive choice";
      }
    }
  }
  return best;
}
}  // namespace

EncodedCol EncodeColumnAdaptive(slot_t col_idx, const Schema& sc,
                                std::span<const Row> rows,
                                const RgColumnProfile& prof,
                                const AdaptiveEnv& env, const RgCells* cells) {
  const ValueType vt = sc.GetColumn(col_idx).Type();
  // Env hook: opt out of schemes >= 8 (e.g. stale cross-runtime readers).
  // Read per build, NOT a function-local static: a static latches the first
  // call's answer for the whole process, so a setenv between chunk builds
  // silently did nothing (the Pfor regression test relies on toggling it).
  const bool kNoNewSchemes = env.no_new_schemes;
  if (env.force_plain) {
    // A/B baseline: dense PLAIN regions regardless of data shape. Sized once
    // and written through a raw pointer; the per-cell vector::insert calls
    // dominated this loop at 1024 rows per group.
    EncodedCol best;
    best.scheme = Scheme::kPlain;
    const bool str_col = (vt == ValueType::kVarChar || vt == ValueType::kNull);
    if (cells != nullptr) {
      // Columnar fixed-width cells: the same BE64 words the row walk writes
      // (payload word == AsInt64 for int64 cells and the bit pattern for
      // double cells; NULL cells store 0), streamed from the per-column
      // scratch. Only reachable for int64/double schemas.
      const size_t nrows = prof.vals.size();
      const uint64_t* const pay = cells->payload[col_idx].data();
      best.buf.resize(nrows * 8);
      char* wp = best.buf.data();
      for (size_t i = 0; i < nrows; ++i) {
        const uint64_t be = htobe64(pay[i]);
        std::memcpy(wp, &be, 8);
        wp += 8;
      }
      return best;
    }
    size_t total = 0;
    if (str_col) {
      for (const auto& rw : rows) {
        const Value& v = rw[col_idx];
        total +=
            4 + (v.type == ValueType::kVarChar ? v.AsStringView().size() : 0);
      }
    } else {
      total = rows.size() * 8;
    }
    best.buf.resize(total);
    char* wp = best.buf.data();
    for (const auto& rw : rows) {
      const Value& v = rw[col_idx];
      if (str_col) {
        std::string_view s = v.type == ValueType::kVarChar ? v.AsStringView()
                                                           : std::string_view{};
        const auto len = static_cast<uint32_t>(s.size());
        const uint32_t be = htobe32(len);
        std::memcpy(wp, &be, 4);
        wp += 4;
        // Skip the copy for a zero-length piece: an empty std::string_view
        // has a null data() pointer, and memcpy(dst, nullptr, 0) is undefined
        // even though it writes nothing. UBSan flags it whenever a chunk
        // carries an empty string (or a non-varchar cell, which contributes an
        // empty view here).
        if (len != 0) {
          std::memcpy(wp, s.data(), len);
        }
        wp += len;
      } else {
        uint64_t raw64 = 0;
        if (v.type == ValueType::kInt64) {
          raw64 = static_cast<uint64_t>(v.AsInt64());
        } else if (v.type == ValueType::kDouble) {
          double d = v.AsDouble();
          memcpy(&raw64, &d, sizeof(double));
        }
        const uint64_t be = htobe64(raw64);
        std::memcpy(wp, &be, 8);
        wp += 8;
      }
    }
    return best;
  }
  if (vt == ValueType::kVarChar || vt == ValueType::kNull) {
    // String pipeline: CONST / OPDICT / DICT-VARCHAR (cap 256 codes) / FSST,
    // smallest buffer wins, PLAIN as the fallback.
    std::vector<std::string_view> sv;
    sv.reserve(rows.size());
    for (const auto& rw : rows) {
      const Value& v = rw[col_idx];
      sv.push_back(v.type == ValueType::kVarChar ? v.AsStringView()
                                                 : std::string_view{});
    }
    return EncodeVarcharAdaptive(sv, env);
  }

  // Numeric pipeline (int64 native; double bitcast to u64). Values, shape
  // flags, and the exact distinct set arrive from the fused row-group
  // profiler; no Row re-walk happens here.
  const bool is_double = (vt == ValueType::kDouble);
  const std::vector<int64_t>& vals = prof.vals;
  const std::vector<uint64_t>& ubits = prof.ubits;

  std::vector<EncodedCol> candidates;
  const char* forced_scheme = env.forced_scheme;
  static constexpr auto forced_map =
      std::to_array<std::pair<const char*, Scheme>>({
          {"CONST", Scheme::kConst},
          {"RLE", Scheme::kRle},
          {"FORBP", Scheme::kForBp},
          {"FOR_BP", Scheme::kForBp},
          {"FORBA", Scheme::kForBp},
          {"DICT", Scheme::kDict},
          {"OPDICT", Scheme::kOpDict},
          {"DELTAFP", Scheme::kDeltaFp},
          {"PLAIN", Scheme::kPlain},
          {"BITWEAVE", Scheme::kBitWeave},
          {"FSST", Scheme::kFsst},
          {"ALP", Scheme::kAlp},
          {"CHIMP128", Scheme::kChimp128},
      });
  Scheme forced_kind = Scheme::kPlain;
  bool forced_known = false;
  if (forced_scheme != nullptr) {
    for (const auto& [name, scheme] : forced_map) {
      if (std::strcmp(forced_scheme, name) == 0) {
        forced_kind = scheme;
        forced_known = true;
        break;
      }
    }
  }
  if (forced_scheme != nullptr) {
    candidates.reserve(16);
  }

  // PLAIN baseline: sized once and written through a raw pointer (one 8-byte
  // bswap store per value instead of AppendBE64's per-field bookkeeping).
  EncodedCol best;
  best.scheme = Scheme::kPlain;
  best.buf.resize(ubits.size() * 8);
  {
    char* wp = best.buf.data();
    for (uint64_t raw64 : ubits) {
      const uint64_t be = htobe64(raw64);
      std::memcpy(wp, &be, sizeof(be));
      wp += sizeof(be);
    }
  }
  // Priority order below => strict '<' keeps the earliest winner on ties.
  // Cost-model selection: minimize (encoded bytes) * decode_cost, where
  // decode_cost is DERIVED FROM MEASURED scan throughput (bench_new_schemes,
  // range_1000_dense, tuples/s normalized to PLAIN = 1.0) rather than
  // hand-tuned guesses. A per-column AccessHint then biases the choice toward
  // the encoding family that pays off under the expected query pattern: a
  // filter target rewards pushdown-capable schemes (EliasFano/Wavelet) since
  // they can answer predicates without materializing every value; an
  // aggregate/scanned column rewards fast linear decode (FOR-BA/BitWeave); a
  // sort key rewards order-preserving schemes (EliasFano/Delta-*). This makes
  // the selector evaluate compositions and price *capability*, not just raw
  // size.
  const AccessHint hint = sc.GetColumn(col_idx).Hint();
  auto decode_cost = [](Scheme s) -> double {
    return SchemeDecodeCostInternal(s);
  };
  auto hint_mult = [](AccessHint h, Scheme s) -> double {
    switch (h) {
      case AccessHint::kFilter:
        // kOpDict answers EQ/range counts as a code-window scan.
        if (s == Scheme::kOpDict) {
          return 0.60;
        }
        if (s == Scheme::kChimp128) {
          return 0.35;
        }
        return 1.0;
      case AccessHint::kAggregate:
        if (s == Scheme::kForBp || s == Scheme::kBitWeave ||
            s == Scheme::kPlain || s == Scheme::kAlp) {
          return 0.80;
        }
        if (s == Scheme::kDeltaFp) {
          return 1.20;
        }
        if (s == Scheme::kChimp128) {
          return 0.40;
        }
        return 1.0;
      case AccessHint::kPointLookup:
        if (s == Scheme::kRle) {
          return 1.50;  // poor random access
        }
        if (s == Scheme::kChimp128) {
          return 1.05;
        }
        return 1.0;
      case AccessHint::kSortKey:
      case AccessHint::kUnknown:
      default:
        return 1.0;
    }
  };
  double best_cost = static_cast<double>(best.buf.size());
  EncodedCol plain_cand = best;
  const bool budgeted = (forced_scheme == nullptr);
  double prune_cost = best_cost;
  bool prune_is_running_best = true;
  auto budget_for = [&](Scheme s) -> size_t {
    if (!budgeted) {
      return kNoEncodeBudget;
    }
    const double m = decode_cost(s) * hint_mult(hint, s);
    if (!(m > 0.0)) {
      return kNoEncodeBudget;
    }
    const double limit = prune_cost / m;
    if (limit <= 0.0) {
      return 0;
    }
    if (!(limit < static_cast<double>(SIZE_MAX))) {
      return kNoEncodeBudget;
    }
    return static_cast<size_t>(prune_is_running_best ? limit
                                                     : std::ceil(limit));
  };
  auto consider = [&](EncodedCol cand) {
    if (cand.buf.empty()) {
      return;
    }
    if (!budgeted) {
      candidates.push_back(cand);
    }
    const double c = static_cast<double>(cand.buf.size()) *
                     decode_cost(cand.scheme) * hint_mult(hint, cand.scheme);
    if (c < best_cost) {
      if (!prune_is_running_best || c <= prune_cost) {
        prune_cost = c;
        prune_is_running_best = true;
      }
      best = std::move(cand);
      best_cost = c;
    }
  };
  // An empty region must not index vals[0] (unreachable: groups are never
  // empty, but keep the historical guard shape).
  const bool all_same = !vals.empty() && prof.emin == prof.emax;
  if (forced_scheme == nullptr && all_same) {
    return EncConstI64(vals[0]);
  }
  const int distinct_hint =
      static_cast<int>(prof.is_i64 ? prof.xorset.size() : prof.distinct.size());
  if (forced_scheme != nullptr && forced_known &&
      (!kNoNewSchemes || static_cast<uint8_t>(forced_kind) <
                             static_cast<uint8_t>(Scheme::kFsst))) {
    EncodedCol direct;
    switch (forced_kind) {
      case Scheme::kPlain:
        direct = plain_cand;
        break;
      case Scheme::kConst:
        if (all_same) {
          direct = EncConstI64(vals[0]);
        }
        break;
      case Scheme::kRle:
        direct = EncRleI64(vals);
        break;
      case Scheme::kForBp:
        direct = EncForBA(vals);
        break;
      case Scheme::kDict:
        if (distinct_hint <= 1024) {
          direct = EncDictI64(vals);
        }
        break;
      case Scheme::kDeltaFp:
        if (!is_double) {
          direct = EncDeltaFp(vals);
        }
        break;
      case Scheme::kBitWeave:
        if (!is_double) {
          direct = EncBitWeaveI64(vals);
        }
        break;
      case Scheme::kAlp:
        if (is_double && vals.size() > 1) {
          direct = EncAlpF64(ubits);
        }
        break;
      case Scheme::kOpDict:
        if (!is_double && distinct_hint <= 1024) {
          direct = EncOpDictI64(vals);
        }
        break;
      case Scheme::kChimp128:
        if (is_double && !prof.has_null) {
          direct = EncChimp128F64(ubits);
        }
        break;
      case Scheme::kFsst:
        // Varchar-only forced schemes may stay set while compacting a mixed
        // table with numeric columns; keep the adaptive choice silently.
        return best;
    }
    if (!direct.buf.empty()) {
      return direct;
    }
  }
  EncodedCol bitweave_cand;
  if (!kNoNewSchemes && !is_double && vals.size() > 1) {
    bitweave_cand = EncBitWeaveI64(vals);
    if (budgeted && !bitweave_cand.buf.empty()) {
      const double c = static_cast<double>(bitweave_cand.buf.size()) *
                       decode_cost(Scheme::kBitWeave) *
                       hint_mult(hint, Scheme::kBitWeave);
      if (c < prune_cost) {
        prune_cost = c;
        prune_is_running_best = false;
      }
    }
  }
  if (all_same) {
    consider(EncConstI64(vals[0]));
  }
  consider(EncRleI64(vals, budget_for(Scheme::kRle)));
  if (distinct_hint <= 1024) {
    consider(EncDictI64(vals, budget_for(Scheme::kDict), distinct_hint));
  }
  if (!kNoNewSchemes && !is_double && distinct_hint <= 1024) {
    consider(EncOpDictI64(vals, budget_for(Scheme::kOpDict), distinct_hint));
  }
  if (!is_double && prof.mono) {
    consider(EncDeltaFp(vals, budget_for(Scheme::kDeltaFp)));
  }
  if (!bitweave_cand.buf.empty()) {
    consider(std::move(bitweave_cand));
  } else if (!kNoNewSchemes && !is_double) {
    consider(EncBitWeaveI64(vals, budget_for(Scheme::kBitWeave)));
  }
  consider(EncForBA(vals, budget_for(Scheme::kForBp)));
  if (!kNoNewSchemes && is_double && vals.size() > 1) {
    consider(EncAlpF64(ubits));
    if (!prof.has_null) {
      consider(EncChimp128F64(ubits));
    }
  }
  if (is_double && vals.size() == 1 && !prof.has_null &&
      forced_scheme != nullptr && std::strcmp(forced_scheme, "CHIMP128") == 0) {
    consider(EncChimp128F64(ubits));
  }

  // Test/benchmark hook: force a specific scheme regardless of size so every
  // decoder path stays measurable even when economically dominated.
  if (forced_scheme != nullptr) {
    if (forced_known) {
      for (const auto& cand : candidates) {
        if (cand.scheme == forced_kind && !cand.buf.empty()) {
          return cand;
        }
      }
    }
    // A silently-ignored force is a measurement trap: every path that applied
    // the force returned above, so reaching this point means the name was
    // unknown or the scheme infeasible (e.g. CONST on non-constant values).
    // Warn once.
    static std::atomic<bool> warned{false};
    bool expected = false;
    if (warned.compare_exchange_strong(expected, true)) {
      LOG(WARN) << "TINYLAMB_FORCE_SCHEME=" << forced_scheme
                << " not applicable to this column; keeping the adaptive"
                   " choice";
    }
  }
  return best;
}

}  // namespace pax_detail

namespace codec_benchmark {

namespace {

std::optional<EncodedBlock> WrapEncoded(EncodedCol encoded, uint32_t n,
                                        ValueKind kind) {
  if (encoded.buf.empty()) {
    return std::nullopt;
  }
  EncodedBlock block;
  block.bytes = std::move(encoded.buf);
  block.scheme = encoded.scheme;
  block.param = encoded.param;
  block.row_count = n;
  block.kind = kind;
  return block;
}

EncodedCol PlainNumeric(std::span<const uint64_t> values) {
  EncodedCol encoded;
  encoded.scheme = Scheme::kPlain;
  for (uint64_t value : values) {
    AppendBE64(encoded.buf, value);
  }
  return encoded;
}

}  // namespace

std::optional<EncodedBlock> EncodeInt64Block(Scheme scheme,
                                             std::span<const int64_t> values) {
  if (values.empty() || values.size() > UINT32_MAX) {
    return std::nullopt;
  }
  // These codecs were designed for physical row groups and may carry u16
  // counts/positions internally. Until a codec certifies a wider envelope,
  // decline large experimental blocks instead of emitting truncated headers.
  if (values.size() > UINT16_MAX &&
      (scheme != Scheme::kPlain && scheme != Scheme::kConst &&
       scheme != Scheme::kRle)) {
    return std::nullopt;
  }
  const std::vector<int64_t> input(values.begin(), values.end());
  EncodedCol encoded;
  switch (scheme) {
    case Scheme::kPlain: {
      std::vector<uint64_t> raw;
      raw.reserve(input.size());
      for (int64_t value : input) {
        raw.push_back(static_cast<uint64_t>(value));
      }
      encoded = PlainNumeric(raw);
      break;
    }
    case Scheme::kConst:
      if (!std::all_of(input.begin(), input.end(),
                       [&](int64_t value) { return value == input.front(); })) {
        return std::nullopt;
      }
      encoded = EncConstI64(input.front());
      break;
    case Scheme::kRle:
      encoded = EncRleI64(input);
      break;
    case Scheme::kForBp:
      encoded = EncForBA(input);
      break;
    case Scheme::kDict: {
      std::unordered_set<int64_t> distinct(input.begin(), input.end());
      if (distinct.size() > UINT16_MAX) {
        return std::nullopt;
      }
      encoded = EncDictI64(input);
      break;
    }
    case Scheme::kOpDict: {
      std::unordered_set<int64_t> distinct(input.begin(), input.end());
      if (distinct.size() > UINT16_MAX) {
        return std::nullopt;
      }
      encoded = EncOpDictI64(input);
      break;
    }
    case Scheme::kDeltaFp:
      encoded = EncDeltaFp(input);
      break;
    case Scheme::kBitWeave:
      encoded = EncBitWeaveI64(input);
      break;
    case Scheme::kChimp128:
    case Scheme::kAlp:
    case Scheme::kFsst:
      return std::nullopt;
  }
  return WrapEncoded(std::move(encoded), static_cast<uint32_t>(input.size()),
                     ValueKind::kInt64);
}

std::optional<EncodedBlock> EncodeDoubleBitsBlock(
    Scheme scheme, std::span<const uint64_t> values) {
  if (values.empty() || values.size() > UINT32_MAX) {
    return std::nullopt;
  }
  // These codecs were designed for physical row groups and may carry u16
  // counts/positions internally. Until a codec certifies a wider envelope,
  // decline large experimental blocks instead of emitting truncated headers.
  if (values.size() > UINT16_MAX &&
      (scheme != Scheme::kPlain && scheme != Scheme::kConst)) {
    return std::nullopt;
  }
  const std::vector<uint64_t> input(values.begin(), values.end());
  EncodedCol encoded;
  switch (scheme) {
    case Scheme::kPlain:
      encoded = PlainNumeric(input);
      break;
    case Scheme::kChimp128:
      encoded = EncChimp128F64(input);
      break;
    case Scheme::kAlp:
      encoded = EncAlpF64(input);
      break;
    default: {
      // Bit-pattern-compatible int64 codecs (kConst, kRle, kDict, kOpDict,
      // kForBp, kBitWeave) operate directly on the 64-bit IEEE-754
      // representation; delegate to EncodeInt64Block and tag the resulting
      // block as kDoubleBits.
      std::vector<int64_t> ints;
      ints.reserve(input.size());
      for (uint64_t b : input) {
        ints.push_back(static_cast<int64_t>(b));
      }
      auto delegated = EncodeInt64Block(scheme, ints);
      if (delegated.has_value()) {
        delegated->kind = ValueKind::kDoubleBits;
      }
      return delegated;
    }
  }
  return WrapEncoded(std::move(encoded), static_cast<uint32_t>(input.size()),
                     ValueKind::kDoubleBits);
}

std::optional<EncodedBlock> EncodeVarcharBlock(
    Scheme scheme, std::span<const std::string> values) {
  if (values.empty() || values.size() > UINT32_MAX) {
    return std::nullopt;
  }
  // These codecs were designed for physical row groups and may carry u16
  // counts/positions internally. Until a codec certifies a wider envelope,
  // decline large experimental blocks instead of emitting truncated headers.
  if (values.size() > UINT16_MAX &&
      (scheme != Scheme::kPlain && scheme != Scheme::kConst)) {
    return std::nullopt;
  }
  std::vector<std::string_view> views;
  views.reserve(values.size());
  for (const std::string& value : values) {
    views.push_back(value);
  }
  EncodedCol encoded;
  switch (scheme) {
    case Scheme::kPlain:
      encoded = EncPlainStr(views);
      break;
    case Scheme::kConst:
      encoded = EncConstStr(views);
      break;
    case Scheme::kDict:
      encoded = EncDictStr(views);
      break;
    case Scheme::kOpDict:
      encoded = EncOpDictStr(views);
      break;
    case Scheme::kFsst:
      encoded = EncFsstStr(views);
      break;
    default:
      return std::nullopt;
  }
  return WrapEncoded(std::move(encoded), static_cast<uint32_t>(values.size()),
                     ValueKind::kVarchar);
}

int64_t DecodeInt64At(const EncodedBlock& block, uint32_t index) {
  if (block.kind == ValueKind::kVarchar || index >= block.row_count ||
      block.bytes.empty()) {
    return 0;
  }
  return Int64RegionAt(block.bytes.data(), block.scheme, block.param,
                       block.row_count, index,
                       block.bytes.data() + block.bytes.size());
}

void DecodeInt64All(const EncodedBlock& block, std::span<int64_t> output) {
  const uint32_t n = block.row_count;
  if (block.kind == ValueKind::kVarchar || output.size() < n || n == 0 ||
      block.bytes.empty()) {
    return;
  }
  const char* const region = block.bytes.data();
  const char* const region_end = region + block.bytes.size();
  if (region == nullptr || region_end == nullptr) {
    return;
  }

  if (block.scheme == Scheme::kRle) {
    if (region + 4 > region_end) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    uint32_t row = 0;
    const char* p = region + 4;
    for (uint32_t run = 0; run < block.param && row < n; ++run) {
      if (p + 12 > region_end) {
        break;
      }
      const auto value = static_cast<int64_t>(ReadBE64(p));
      const uint32_t len = ReadBE32(p + 8);
      const auto end = static_cast<uint32_t>(
          std::min<uint64_t>(n, static_cast<uint64_t>(row) + len));
      std::fill(output.begin() + row, output.begin() + end, value);
      row = end;
      p += 12;
    }
    std::fill(output.begin() + row, output.begin() + n, 0);
    return;
  }

  if (block.scheme == Scheme::kDeltaFp) {
    if (block.param > 64) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    const uint32_t checkpoints =
        (n + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery;
    const size_t checkpoint_bytes = static_cast<size_t>(checkpoints) * 8;
    const auto avail = static_cast<size_t>(region_end - region);
    if (checkpoints == 0 || 8 + checkpoint_bytes > avail) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    const char* packed = region + 8 + checkpoint_bytes;
    // The walk reads deltas 1..n-1, i.e. ceil((n-1)*param/8) bytes past
    // `packed`. Checking only the start pointer let a truncated region be
    // read past the vector; fail closed.
    const size_t packed_bytes =
        ((static_cast<size_t>(n) - 1) * static_cast<size_t>(block.param) + 7) /
        8;
    if (packed_bytes > avail - 8 - checkpoint_bytes) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    uint64_t value = ReadBE64(region);
    output[0] = static_cast<int64_t>(value);
    for (uint32_t i = 1; i < n; ++i) {
      value += UnpackBitAt(packed, static_cast<uint64_t>(i - 1) * block.param,
                           static_cast<int>(block.param));
      output[i] = static_cast<int64_t>(value);
    }
    return;
  }

  if (DecodeCascadeI64All(region, block.scheme, block.param, n, region_end,
                          output.data())) {
    return;
  }

  for (uint32_t i = 0; i < n; ++i) {
    output[i] =
        Int64RegionAt(region, block.scheme, block.param, n, i, region_end);
  }
}

uint32_t LowerBoundInt64(const EncodedBlock& block, int64_t value) {
  if (block.kind == ValueKind::kVarchar || block.bytes.empty()) {
    return block.row_count;
  }
  uint32_t position = block.row_count;
  (void)RegionLowerBound(block.bytes.data(), block.scheme, block.param,
                         block.row_count, value, &position,
                         block.bytes.data() + block.bytes.size());
  return position;
}

std::string DecodeVarcharAt(const EncodedBlock& block, uint32_t index) {
  if (block.kind != ValueKind::kVarchar || index >= block.row_count ||
      block.bytes.empty()) {
    return {};
  }
  Value value = VarcharRegionAt(block.bytes.data(), block.scheme, block.param,
                                block.row_count, index,
                                block.bytes.data() + block.bytes.size());
  if (value.type != ValueType::kVarChar) {
    return {};
  }
  return std::string(value.AsStringView());
}

uint32_t LowerBoundVarchar(const EncodedBlock& block, std::string_view value) {
  if (block.kind != ValueKind::kVarchar) {
    return block.row_count;
  }
  uint32_t low = 0;
  uint32_t high = block.row_count;
  while (low < high) {
    const uint32_t middle = low + ((high - low) / 2);
    if (DecodeVarcharAt(block, middle) < value) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  return low;
}

bool VarcharRangeFold(const EncodedBlock& block, std::string_view low,
                      std::string_view high, uint32_t row_offset,
                      std::span<uint64_t> output_mask, uint64_t* count_out) {
  if (count_out == nullptr || block.kind != ValueKind::kVarchar ||
      block.bytes.empty() ||
      (!output_mask.empty() &&
       static_cast<uint64_t>(row_offset) + block.row_count >
           output_mask.size() * 64ULL)) {
    return false;
  }
  const char* region = block.bytes.data();
  const char* region_end = region + block.bytes.size();
  uint64_t count = 0;
  const auto match = [&](uint32_t row, std::string_view value) {
    if (value < low || value >= high) {
      return;
    }
    ++count;
    if (!output_mask.empty()) {
      const uint64_t output_row = static_cast<uint64_t>(row_offset) + row;
      output_mask[output_row >> 6] |= 1ULL << (output_row & 63ULL);
    }
  };

  if (block.scheme == Scheme::kPlain) {
    const char* cursor = region;
    for (uint32_t row = 0; row < block.row_count; ++row) {
      if (cursor + 4 > region_end) {
        return false;
      }
      const uint32_t length = ReadBE32(cursor);
      cursor += 4;
      if (cursor + length > region_end) {
        return false;
      }
      match(row, std::string_view(cursor, length));
      cursor += length;
    }
  } else if (block.scheme == Scheme::kFsst) {
    if (region + 6 > region_end) {
      return false;
    }
    const uint16_t symbol_count = ReadBE16(region);
    if (symbol_count > 256) {
      return false;
    }
    const uint32_t stream_length = ReadBE32(region + 2);
    const char* cursor = region + 6;
    std::vector<std::string_view> symbols(symbol_count);
    for (uint16_t symbol = 0; symbol < symbol_count; ++symbol) {
      if (cursor + 1 > region_end) {
        return false;
      }
      const auto length = static_cast<uint8_t>(*cursor++);
      if (cursor + length > region_end) {
        return false;
      }
      symbols[symbol] = std::string_view(cursor, length);
      cursor += length;
    }
    const char* offsets = cursor;
    if (offsets + (static_cast<size_t>(block.row_count) * 4) > region_end) {
      return false;
    }
    const char* stream = offsets + (static_cast<size_t>(block.row_count) * 4);
    if (stream + stream_length > region_end) {
      return false;
    }
    std::string scratch;
    for (uint32_t row = 0; row < block.row_count; ++row) {
      const uint32_t begin = ReadBE32(offsets + (static_cast<size_t>(row) * 4));
      const uint32_t end =
          row + 1 < block.row_count
              ? ReadBE32(offsets + ((static_cast<size_t>(row) + 1) * 4))
              : stream_length;
      if (begin > end || end > stream_length) {
        return false;
      }
      scratch.clear();
      const auto* code = reinterpret_cast<const uint8_t*>(stream + begin);
      const auto* code_end = reinterpret_cast<const uint8_t*>(stream + end);
      while (code < code_end) {
        const uint8_t symbol = *code++;
        if (symbol == 0) {
          if (code >= code_end) {
            return false;
          }
          scratch.push_back(static_cast<char>(*code++));
        } else if (symbol <= symbol_count) {
          scratch.append(symbols[symbol - 1]);
        }
      }
      match(row, scratch);
    }
  } else {
    return false;
  }
  *count_out = count;
  return true;
}

}  // namespace codec_benchmark

namespace {

struct alignas(64) AlignedSchemeCounter {
  std::atomic<uint64_t> count{0};
};

alignas(64) std::atomic<bool> g_pax_native_scheme_hist_enabled{false};
std::array<AlignedSchemeCounter, kPaxSchemeCount> g_pax_native_scheme_counts{};

void RecordPaxNativeSchemeUse(PaxChunk::Scheme scheme) noexcept {
  if (!g_pax_native_scheme_hist_enabled.load(std::memory_order_relaxed))
      [[likely]] {
    return;
  }
  const auto idx = static_cast<size_t>(scheme);
  if (idx < kPaxSchemeCount) {
    g_pax_native_scheme_counts[idx].count.fetch_add(1,
                                                    std::memory_order_relaxed);
  }
}

AdaptiveEnv CurrentPaxNativeEnv() {
  return AdaptiveEnv{
      .force_plain = ForcePlain(),
      .no_new_schemes =
          ::tinylamb::platform::GetEnv("TINYLAMB_NO_NEW_SCHEMES") != nullptr,
      .no_inv_idx = true,
      .forced_scheme = ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_SCHEME"),
  };
}

constexpr uint8_t kPaxNativeWireVersion = 1;

void AppendLeU16(std::vector<uint8_t>* out, uint16_t v) {
  const uint16_t le = htole16(v);
  const auto* p = reinterpret_cast<const uint8_t*>(&le);
  out->insert(out->end(), p, p + sizeof(le));
}

void AppendLeU32(std::vector<uint8_t>* out, uint32_t v) {
  const uint32_t le = htole32(v);
  const auto* p = reinterpret_cast<const uint8_t*>(&le);
  out->insert(out->end(), p, p + sizeof(le));
}

bool ReadLeU8(std::span<const uint8_t> raw, size_t* pos, uint8_t* out) {
  if (*pos + 1 > raw.size()) {
    return false;
  }
  *out = raw[(*pos)++];
  return true;
}

bool ReadLeU16(std::span<const uint8_t> raw, size_t* pos, uint16_t* out) {
  if (*pos + 2 > raw.size()) {
    return false;
  }
  uint16_t le = 0;
  std::memcpy(&le, raw.data() + *pos, sizeof(le));
  *pos += sizeof(le);
  *out = le16toh(le);
  return true;
}

bool ReadLeU32(std::span<const uint8_t> raw, size_t* pos, uint32_t* out) {
  if (*pos + 4 > raw.size()) {
    return false;
  }
  uint32_t le = 0;
  std::memcpy(&le, raw.data() + *pos, sizeof(le));
  *pos += sizeof(le);
  *out = le32toh(le);
  return true;
}

bool IsNumericPaxNativeType(ValueType type) noexcept {
  return type == ValueType::kInt64 || type == ValueType::kDouble ||
         type == ValueType::kDate;
}

bool IsVarcharOnlyPaxScheme(PaxChunk::Scheme scheme) noexcept {
  return scheme == PaxChunk::Scheme::kFsst;
}

bool IsVarcharPaxScheme(PaxChunk::Scheme scheme) noexcept {
  switch (scheme) {
    case PaxChunk::Scheme::kPlain:
    case PaxChunk::Scheme::kConst:
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kOpDict:
    case PaxChunk::Scheme::kFsst:
      return true;
    default:
      return false;
  }
}

bool ValidateFastRandomAccessNumericRegion(const char* region,
                                           size_t region_len,
                                           PaxChunk::Scheme scheme,
                                           uint32_t param, uint32_t n) noexcept;

bool DecodePaxNativeNumericSubRegion(const char* region, const char* region_end,
                                     PaxChunk::Scheme scheme, uint32_t param,
                                     uint32_t n, int64_t* output) {
  if (n == 0) {
    return true;
  }
  if (region == nullptr || region_end < region || output == nullptr ||
      IsVarcharOnlyPaxScheme(scheme)) {
    return false;
  }
  const auto region_len = static_cast<size_t>(region_end - region);
  if (scheme == PaxChunk::Scheme::kRle) {
    if (param > n || region_len < 4U || param > (region_len - 4U) / 12U) {
      return false;
    }
    return pax_detail::DecodeInnerI64All(region, static_cast<uint8_t>(scheme),
                                         param, n, region_end, output);
  } else if (scheme == PaxChunk::Scheme::kAlp) {
    if (region_len < 4U) {
      return false;
    }
    const int exp = static_cast<uint8_t>(region[0]);
    const uint32_t nexc = pax_detail::ReadBE16(region + 2);
    const size_t exc_bytes = static_cast<size_t>(nexc) * 10U;
    if (exp > 18 || nexc > n || region_len < 4U + exc_bytes) {
      return false;
    }
  } else if (IsPaxSchemeFastRandomAccess(scheme) &&
             !ValidateFastRandomAccessNumericRegion(region, region_len, scheme,
                                                    param, n)) {
    return false;
  }
  pax_detail::DecodeInt64RegionFast(region, region_end, scheme, param, n,
                                    output);
  return true;
}

bool DecodePaxNativeVarcharSubRegion(const char* region, const char* region_end,
                                     PaxChunk::Scheme scheme, uint32_t param,
                                     uint32_t n, const uint8_t* nulls,
                                     uint32_t row_base,
                                     std::vector<uint8_t>* bytes_out,
                                     std::vector<uint32_t>* ends_out,
                                     bool lengths_only, uint32_t* cursor_len) {
  if (n == 0) {
    return true;
  }
  if (region == nullptr || region_end < region || ends_out == nullptr ||
      cursor_len == nullptr || (!lengths_only && bytes_out == nullptr) ||
      !IsVarcharPaxScheme(scheme)) {
    return false;
  }
  auto emit = [&](uint32_t local_i, std::string_view sv) {
    if (nulls != nullptr && nulls[row_base + local_i] != 0) {
      (*ends_out)[row_base + local_i] = *cursor_len;
      return;
    }
    if (!lengths_only && !sv.empty()) {
      const auto* p = reinterpret_cast<const uint8_t*>(sv.data());
      bytes_out->insert(bytes_out->end(), p, p + sv.size());
    }
    *cursor_len += static_cast<uint32_t>(sv.size());
    (*ends_out)[row_base + local_i] = *cursor_len;
  };

  if (scheme == PaxChunk::Scheme::kPlain) {
    const char* p = region;
    for (uint32_t i = 0; i < n; ++i) {
      if (p + 4 > region_end) {
        return false;
      }
      const uint32_t len = ReadBE32(p);
      p += 4;
      if (std::cmp_less(region_end - p, len)) {
        return false;
      }
      emit(i, std::string_view(p, len));
      p += len;
    }
    return true;
  }
  if (scheme == PaxChunk::Scheme::kConst) {
    if (region + 4 > region_end) {
      return false;
    }
    const uint32_t len = ReadBE32(region);
    if (std::cmp_less(region_end - (region + 4), len)) {
      return false;
    }
    const std::string_view sv(region + 4, len);
    for (uint32_t i = 0; i < n; ++i) {
      emit(i, sv);
    }
    return true;
  }
  if (scheme == PaxChunk::Scheme::kFsst) {
    if (region + 6 > region_end) {
      return false;
    }
    const uint16_t symbol_count = ReadBE16(region);
    const uint32_t stream_len = ReadBE32(region + 2);
    if (symbol_count > 256) {
      return false;
    }
    const char* cursor = region + 6;
    std::array<std::string_view, 256> symbols{};
    for (uint16_t s = 0; s < symbol_count; ++s) {
      if (cursor >= region_end) {
        return false;
      }
      const auto slen = static_cast<uint8_t>(*cursor++);
      if (std::cmp_less(region_end - cursor, slen)) {
        return false;
      }
      symbols[s] = std::string_view(cursor, slen);
      cursor += slen;
    }
    if (static_cast<size_t>(region_end - cursor) <
        (static_cast<size_t>(n) * 4) + stream_len) {
      return false;
    }
    const char* offsets = cursor;
    const char* stream = offsets + (static_cast<size_t>(n) * 4);
    std::string scratch;
    for (uint32_t i = 0; i < n; ++i) {
      if (nulls != nullptr && nulls[row_base + i] != 0) {
        (*ends_out)[row_base + i] = *cursor_len;
        continue;
      }
      const uint32_t begin = ReadBE32(offsets + (static_cast<size_t>(i) * 4));
      const uint32_t end =
          (i + 1 < n) ? ReadBE32(offsets + ((static_cast<size_t>(i) + 1) * 4))
                      : stream_len;
      if (begin > end || end > stream_len) {
        return false;
      }
      scratch.clear();
      const auto* code = reinterpret_cast<const uint8_t*>(stream + begin);
      const auto* code_end = reinterpret_cast<const uint8_t*>(stream + end);
      while (code < code_end) {
        const uint8_t sym = *code++;
        if (sym == 0) {
          if (code >= code_end) {
            return false;
          }
          scratch.push_back(static_cast<char>(*code++));
        } else if (sym <= symbol_count) {
          scratch.append(symbols[sym - 1]);
        }
      }
      emit(i, scratch);
    }
    return true;
  }
  if (scheme == PaxChunk::Scheme::kDict ||
      scheme == PaxChunk::Scheme::kOpDict) {
    if (region + 2 > region_end) {
      return false;
    }
    const uint16_t ncodes = ReadBE16(region);
    if (ncodes == 0) {
      return false;
    }
    const int cw = BitsNeeded(ncodes - 1);
    const size_t dict_base =
        ((static_cast<size_t>(n) * static_cast<size_t>(cw)) + 7U) / 8U;
    if (region + 2 + dict_base > region_end) {
      return false;
    }
    std::vector<std::string_view> dict(ncodes);
    const char* d = region + 2 + dict_base;
    for (uint16_t c = 0; c < ncodes; ++c) {
      if (d + 4 > region_end) {
        return false;
      }
      const uint32_t l = ReadBE32(d);
      if (std::cmp_less(region_end - (d + 4), l)) {
        return false;
      }
      dict[c] = std::string_view(d + 4, l);
      d += 4 + l;
    }
    const char* codes = region + 2;
    for (uint32_t i = 0; i < n; ++i) {
      if (nulls != nullptr && nulls[row_base + i] != 0) {
        (*ends_out)[row_base + i] = *cursor_len;
        continue;
      }
      const uint64_t code = UnpackBitAt(
          codes, static_cast<uint64_t>(i) * static_cast<uint64_t>(cw), cw);
      emit(i, code < ncodes ? dict[code] : std::string_view{});
    }
    return true;
  }

  for (uint32_t i = 0; i < n; ++i) {
    if (nulls != nullptr && nulls[row_base + i] != 0) {
      (*ends_out)[row_base + i] = *cursor_len;
      continue;
    }
    Value tv = VarcharRegionAt(region, scheme, param, n, i, region_end);
    if (tv.type != ValueType::kVarChar) {
      return false;
    }
    emit(i, tv.AsStringView());
  }
  return true;
}

}  // namespace

PaxNativeBlock EncodePaxNativeNumericBlock(ValueType type, bool is_unsigned,
                                           std::span<const int64_t> values,
                                           std::span<const uint8_t> nulls,
                                           PaxColumnSchemeHint* hint) {
  PaxNativeBlock out;
  const ValueType pax_type =
      (type == ValueType::kDouble) ? ValueType::kDouble : ValueType::kInt64;
  out.type = pax_type;
  out.total_rows = static_cast<uint32_t>(values.size());
  if (values.empty()) {
    return out;
  }

  constexpr uint32_t kProbeInterval = 32;
  const AdaptiveEnv env = CurrentPaxNativeEnv();
  (void)is_unsigned;
  const Column col("c0", pax_type);
  const Schema sc("pax_native", {col});

  const uint32_t total = out.total_rows;
  const size_t sub_count =
      (total + PaxChunk::kRowGroupSize - 1) / PaxChunk::kRowGroupSize;
  out.subs.reserve(sub_count);

  RgCells cells;
  cells.payload.resize(1);
  cells.types.resize(1);
  std::vector<RgColumnProfile> prof(1);
  std::vector<FlatMapI64> col_freq;
  col_freq.emplace_back(kMaxModeKeys);
  std::vector<int64_t> col_mode_val(1, 0);
  std::vector<uint64_t> col_mode_cnt(1, 0);
  std::vector<int64_t> pgm_keys;
  std::vector<std::vector<ModeFrontEntry>> mode_front(
      1, std::vector<ModeFrontEntry>(kModeFrontSize));
  const auto non_null_tag = static_cast<uint8_t>(pax_type);
  const auto null_tag = static_cast<uint8_t>(ValueType::kNull);
  std::vector<int64_t> fast_i64;
  std::vector<uint64_t> fast_u64;

  for (uint32_t base = 0; base < total; base += PaxChunk::kRowGroupSize) {
    const uint32_t chunk_n =
        std::min<uint32_t>(PaxChunk::kRowGroupSize, total - base);
    if (hint != nullptr && hint->valid &&
        hint->blocks_since_probe < kProbeInterval &&
        env.forced_scheme == nullptr && !env.force_plain) {
      std::optional<codec_benchmark::EncodedBlock> fast_enc;
      if (pax_type == ValueType::kDouble) {
        fast_u64.resize(chunk_n);
        for (uint32_t i = 0; i < chunk_n; ++i) {
          const uint32_t r = base + i;
          const bool is_null = !nulls.empty() && nulls[r] != 0;
          fast_u64[i] = is_null ? 0ULL : static_cast<uint64_t>(values[r]);
        }
        fast_enc =
            codec_benchmark::EncodeDoubleBitsBlock(hint->scheme, fast_u64);
      } else {
        fast_i64.resize(chunk_n);
        for (uint32_t i = 0; i < chunk_n; ++i) {
          const uint32_t r = base + i;
          const bool is_null = !nulls.empty() && nulls[r] != 0;
          fast_i64[i] = is_null ? 0LL : values[r];
        }
        fast_enc = codec_benchmark::EncodeInt64Block(hint->scheme, fast_i64);
      }
      if (fast_enc.has_value() && !fast_enc->bytes.empty() &&
          fast_enc->bytes.size() <= (static_cast<size_t>(chunk_n) * 8) + 16) {
        ++hint->blocks_since_probe;
        RecordPaxNativeSchemeUse(fast_enc->scheme);
        PaxNativeSubRegion sub;
        sub.scheme = fast_enc->scheme;
        sub.param = fast_enc->param;
        sub.row_count = chunk_n;
        sub.bytes = std::move(fast_enc->bytes);
        out.subs.push_back(std::move(sub));
        continue;
      }
    }

    cells.n = chunk_n;
    cells.payload[0].resize(chunk_n);
    cells.types[0].resize(chunk_n);
    for (uint32_t i = 0; i < chunk_n; ++i) {
      const uint32_t r = base + i;
      const bool is_null = !nulls.empty() && nulls[r] != 0;
      if (is_null) {
        cells.types[0][i] = null_tag;
        cells.payload[0][i] = 0;
      } else {
        cells.types[0][i] = non_null_tag;
        cells.payload[0][i] = static_cast<uint64_t>(values[r]);
      }
    }
    bool pgm_usable = false;
    ProfileRowGroup({}, sc, prof, col_freq, col_mode_val, col_mode_cnt,
                    pgm_keys, pgm_usable, &cells, mode_front);
    EncodedCol enc = EncodeColumnAdaptive(0, sc, {}, prof[0], env, &cells);
    if (hint != nullptr) {
      hint->valid = true;
      hint->scheme = enc.scheme;
      hint->blocks_since_probe = 0;
    }
    RecordPaxNativeSchemeUse(enc.scheme);
    PaxNativeSubRegion sub;
    sub.scheme = enc.scheme;
    sub.param = enc.param;
    sub.row_count = chunk_n;
    sub.bytes = std::move(enc.buf);
    out.subs.push_back(std::move(sub));
  }
  return out;
}

PaxNativeBlock EncodePaxNativeVarcharBlock(std::span<const uint8_t> bytes,
                                           std::span<const uint32_t> ends,
                                           std::span<const uint8_t> nulls,
                                           uint32_t n,
                                           PaxColumnSchemeHint* hint) {
  PaxNativeBlock out;
  out.type = ValueType::kVarChar;
  out.total_rows = n;
  if (n == 0) {
    return out;
  }

  constexpr uint32_t kProbeInterval = 32;
  const AdaptiveEnv env = CurrentPaxNativeEnv();
  const size_t sub_count =
      (n + PaxChunk::kRowGroupSize - 1) / PaxChunk::kRowGroupSize;
  out.subs.reserve(sub_count);
  std::vector<std::string_view> sv;
  sv.reserve(std::min<uint32_t>(n, PaxChunk::kRowGroupSize));

  for (uint32_t base = 0; base < n; base += PaxChunk::kRowGroupSize) {
    const uint32_t chunk_n =
        std::min<uint32_t>(PaxChunk::kRowGroupSize, n - base);
    sv.clear();
    size_t raw_bytes = 0;
    for (uint32_t i = 0; i < chunk_n; ++i) {
      const uint32_t r = base + i;
      if (!nulls.empty() && nulls[r] != 0) {
        sv.emplace_back();
        raw_bytes += 4;
        continue;
      }
      const uint32_t begin = (r == 0) ? 0 : ends[r - 1];
      const uint32_t end = ends[r];
      if (end > begin && end <= bytes.size()) {
        sv.emplace_back(reinterpret_cast<const char*>(bytes.data() + begin),
                        end - begin);
        raw_bytes += 4 + (end - begin);
      } else {
        sv.emplace_back();
        raw_bytes += 4;
      }
    }
    EncodedCol enc;
    bool used_hint = false;
    if (hint != nullptr && hint->valid &&
        hint->blocks_since_probe < kProbeInterval &&
        env.forced_scheme == nullptr && !env.force_plain) {
      switch (hint->scheme) {
        case PaxChunk::Scheme::kPlain:
          enc = EncPlainStr(sv, raw_bytes);
          break;
        case PaxChunk::Scheme::kConst:
          enc = EncConstStr(sv);
          break;
        case PaxChunk::Scheme::kDict:
          enc = EncDictStr(sv);
          break;
        case PaxChunk::Scheme::kOpDict:
          enc = EncOpDictStr(sv);
          break;
        case PaxChunk::Scheme::kFsst:
          enc = EncFsstStr(sv);
          break;
        default:
          break;
      }
      if (!enc.buf.empty() && enc.buf.size() <= raw_bytes) {
        used_hint = true;
        ++hint->blocks_since_probe;
      }
    }
    if (!used_hint) {
      enc = EncodeVarcharAdaptive(sv, env);
      if (hint != nullptr) {
        hint->valid = true;
        hint->scheme = enc.scheme;
        hint->blocks_since_probe = 0;
      }
    }
    RecordPaxNativeSchemeUse(enc.scheme);
    PaxNativeSubRegion sub;
    sub.scheme = enc.scheme;
    sub.param = enc.param;
    sub.row_count = chunk_n;
    sub.bytes = std::move(enc.buf);
    out.subs.push_back(std::move(sub));
  }
  return out;
}

bool SerializePaxNativeBlock(const PaxNativeBlock& block,
                             std::vector<uint8_t>* out) {
  if (out == nullptr || block.subs.size() > UINT16_MAX) {
    return false;
  }
  size_t total_size = 8;
  for (const auto& sub : block.subs) {
    total_size += 13 + sub.bytes.size();
  }
  out->clear();
  out->reserve(total_size);
  out->push_back(kPaxNativeWireVersion);
  out->push_back(static_cast<uint8_t>(block.type));
  AppendLeU16(out, static_cast<uint16_t>(block.subs.size()));
  AppendLeU32(out, block.total_rows);
  for (const auto& sub : block.subs) {
    if (sub.bytes.size() > UINT32_MAX) {
      return false;
    }
    out->push_back(static_cast<uint8_t>(sub.scheme));
    AppendLeU32(out, sub.param);
    AppendLeU32(out, sub.row_count);
    AppendLeU32(out, static_cast<uint32_t>(sub.bytes.size()));
    if (!sub.bytes.empty()) {
      const auto* p = reinterpret_cast<const uint8_t*>(sub.bytes.data());
      out->insert(out->end(), p, p + sub.bytes.size());
    }
  }
  return true;
}

bool DeserializePaxNativeBlock(std::span<const uint8_t> raw,
                               PaxNativeBlock* out) {
  if (out == nullptr) {
    return false;
  }
  size_t pos = 0;
  uint8_t version = 0;
  uint8_t vt_raw = 0;
  uint16_t sub_count = 0;
  uint32_t total_rows = 0;
  if (!ReadLeU8(raw, &pos, &version) || version != kPaxNativeWireVersion ||
      !ReadLeU8(raw, &pos, &vt_raw) || !ReadLeU16(raw, &pos, &sub_count) ||
      !ReadLeU32(raw, &pos, &total_rows)) {
    return false;
  }
  PaxNativeBlock blk;
  blk.type = static_cast<ValueType>(vt_raw);
  blk.total_rows = total_rows;
  blk.subs.reserve(sub_count);
  uint64_t sum_rows = 0;
  for (uint16_t s = 0; s < sub_count; ++s) {
    uint8_t scheme_raw = 0;
    uint32_t param = 0;
    uint32_t row_count = 0;
    uint32_t byte_len = 0;
    if (!ReadLeU8(raw, &pos, &scheme_raw) || scheme_raw >= kPaxSchemeCount ||
        !ReadLeU32(raw, &pos, &param) || !ReadLeU32(raw, &pos, &row_count) ||
        !ReadLeU32(raw, &pos, &byte_len) ||
        row_count > PaxChunk::kRowGroupSize || byte_len > raw.size() - pos) {
      return false;
    }
    PaxNativeSubRegion sub;
    sub.scheme = static_cast<PaxChunk::Scheme>(scheme_raw);
    sub.param = param;
    sub.row_count = row_count;
    sub.bytes.resize(byte_len);
    if (byte_len > 0) {
      std::memcpy(sub.bytes.data(), raw.data() + pos, byte_len);
      pos += byte_len;
    }
    sum_rows += row_count;
    blk.subs.push_back(std::move(sub));
  }
  if (pos != raw.size() || sum_rows != total_rows) {
    return false;
  }
  *out = std::move(blk);
  return true;
}

bool DecodePaxNativeNumericBlock(const PaxNativeBlock& block,
                                 uint32_t expected_rows, int64_t* dst) {
  if (!IsNumericPaxNativeType(block.type) ||
      block.total_rows != expected_rows) {
    return false;
  }
  if (expected_rows == 0) {
    return true;
  }
  if (dst == nullptr) {
    return false;
  }
  uint32_t row_base = 0;
  for (const auto& sub : block.subs) {
    if (sub.row_count > expected_rows - row_base) {
      return false;
    }
    if (!DecodePaxNativeNumericSubRegion(
            sub.bytes.data(), sub.bytes.data() + sub.bytes.size(), sub.scheme,
            sub.param, sub.row_count, dst + row_base)) {
      return false;
    }
    row_base += sub.row_count;
  }
  return row_base == expected_rows;
}

bool DecodePaxNativeNumericBytes(std::span<const uint8_t> raw,
                                 uint32_t expected_rows, int64_t* dst) {
  size_t pos = 0;
  uint8_t version = 0;
  uint8_t vt_raw = 0;
  uint16_t sub_count = 0;
  uint32_t total_rows = 0;
  if (!ReadLeU8(raw, &pos, &version) || version != kPaxNativeWireVersion ||
      !ReadLeU8(raw, &pos, &vt_raw) ||
      !IsNumericPaxNativeType(static_cast<ValueType>(vt_raw)) ||
      !ReadLeU16(raw, &pos, &sub_count) || !ReadLeU32(raw, &pos, &total_rows) ||
      total_rows != expected_rows) {
    return false;
  }
  if (expected_rows == 0) {
    return pos == raw.size() && sub_count == 0;
  }
  if (dst == nullptr) {
    return false;
  }
  uint32_t row_base = 0;
  for (uint16_t s = 0; s < sub_count; ++s) {
    uint8_t scheme_raw = 0;
    uint32_t param = 0;
    uint32_t row_count = 0;
    uint32_t byte_len = 0;
    if (!ReadLeU8(raw, &pos, &scheme_raw) || scheme_raw >= kPaxSchemeCount ||
        !ReadLeU32(raw, &pos, &param) || !ReadLeU32(raw, &pos, &row_count) ||
        !ReadLeU32(raw, &pos, &byte_len) ||
        row_count > PaxChunk::kRowGroupSize ||
        row_count > expected_rows - row_base || byte_len > raw.size() - pos) {
      return false;
    }
    const char* region = reinterpret_cast<const char*>(raw.data() + pos);
    pos += byte_len;
    if (!DecodePaxNativeNumericSubRegion(
            region, region + byte_len,
            static_cast<PaxChunk::Scheme>(scheme_raw), param, row_count,
            dst + row_base)) {
      return false;
    }
    row_base += row_count;
  }
  return pos == raw.size() && row_base == expected_rows;
}

bool GatherPaxNativeNumericBytes(std::span<const uint8_t> raw,
                                 uint32_t expected_rows,
                                 std::span<const uint32_t> rows, int64_t* dst,
                                 uint64_t* point_rows_out,
                                 uint64_t* block_rows_out) {
  if (point_rows_out != nullptr) {
    *point_rows_out = 0;
  }
  if (block_rows_out != nullptr) {
    *block_rows_out = 0;
  }
  if (rows.empty()) {
    return true;
  }
  if (dst == nullptr) {
    return false;
  }
  size_t pos = 0;
  uint8_t version = 0;
  uint8_t vt_raw = 0;
  uint16_t sub_count = 0;
  uint32_t total_rows = 0;
  if (!ReadLeU8(raw, &pos, &version) || version != kPaxNativeWireVersion ||
      !ReadLeU8(raw, &pos, &vt_raw) ||
      !IsNumericPaxNativeType(static_cast<ValueType>(vt_raw)) ||
      !ReadLeU16(raw, &pos, &sub_count) || !ReadLeU32(raw, &pos, &total_rows) ||
      total_rows != expected_rows) {
    return false;
  }
  uint32_t row_base = 0;
  size_t ri = 0;
  const size_t nrows = rows.size();
  std::array<int64_t, PaxChunk::kRowGroupSize> sub_tmp{};
  std::vector<uint32_t> local_rows;
  for (uint16_t s = 0; s < sub_count; ++s) {
    uint8_t scheme_raw = 0;
    uint32_t param = 0;
    uint32_t row_count = 0;
    uint32_t byte_len = 0;
    if (!ReadLeU8(raw, &pos, &scheme_raw) || scheme_raw >= kPaxSchemeCount ||
        !ReadLeU32(raw, &pos, &param) || !ReadLeU32(raw, &pos, &row_count) ||
        !ReadLeU32(raw, &pos, &byte_len) ||
        row_count > PaxChunk::kRowGroupSize ||
        row_count > expected_rows - row_base || byte_len > raw.size() - pos) {
      return false;
    }
    const char* region = reinterpret_cast<const char*>(raw.data() + pos);
    const char* region_end = region + byte_len;
    pos += byte_len;
    const uint32_t row_end = row_base + row_count;

    // Skip sub-regions with zero hits in O(1) without touching payload bytes.
    if (ri >= nrows || rows[ri] >= row_end) {
      row_base = row_end;
      continue;
    }
    size_t ri_end = ri;
    while (ri_end < nrows && rows[ri_end] < row_end) {
      ++ri_end;
    }
    const size_t hit_count = ri_end - ri;
    const auto scheme = static_cast<PaxChunk::Scheme>(scheme_raw);

    if (scheme == PaxChunk::Scheme::kConst && byte_len >= 8) {
      const auto v = static_cast<int64_t>(pax_detail::ReadBE64(region));
      for (size_t j = ri; j < ri_end; ++j) {
        dst[j] = v;
      }
      if (point_rows_out != nullptr) {
        *point_rows_out += hit_count;
      }
    } else if (IsPaxSubRegionFastRandomAccess(
                   region, byte_len, scheme, row_count,
                   static_cast<uint32_t>(hit_count))) {
      local_rows.resize(hit_count);
      for (size_t j = 0; j < hit_count; ++j) {
        local_rows[j] = rows[ri + j] - row_base;
      }
      if (!GatherPaxSubRegionNumeric(region, byte_len, scheme, param, row_count,
                                     local_rows, dst + ri)) {
        return false;
      }
      if (point_rows_out != nullptr) {
        *point_rows_out += hit_count;
      }
    } else {
      if (!DecodePaxNativeNumericSubRegion(region, region_end, scheme, param,
                                           row_count, sub_tmp.data())) {
        return false;
      }
      for (size_t j = ri; j < ri_end; ++j) {
        dst[j] = sub_tmp[rows[j] - row_base];
      }
      if (block_rows_out != nullptr) {
        *block_rows_out += row_count;
      }
    }
    ri = ri_end;
    row_base = row_end;
  }
  return ri == nrows && pos == raw.size() && row_base == expected_rows;
}

bool DecodePaxNativeVarcharBlock(const PaxNativeBlock& block,
                                 const uint8_t* nulls, uint32_t expected_rows,
                                 std::vector<uint8_t>* bytes_out,
                                 std::vector<uint32_t>* ends_out,
                                 bool lengths_only) {
  if (block.type != ValueType::kVarChar || block.total_rows != expected_rows ||
      ends_out == nullptr || (!lengths_only && bytes_out == nullptr)) {
    return false;
  }
  if (bytes_out != nullptr) {
    bytes_out->clear();
  }
  ends_out->assign(expected_rows, 0);
  if (expected_rows == 0) {
    return true;
  }
  uint32_t row_base = 0;
  uint32_t cursor_len = 0;
  for (const auto& sub : block.subs) {
    if (sub.row_count > expected_rows - row_base) {
      return false;
    }
    if (!DecodePaxNativeVarcharSubRegion(
            sub.bytes.data(), sub.bytes.data() + sub.bytes.size(), sub.scheme,
            sub.param, sub.row_count, nulls, row_base, bytes_out, ends_out,
            lengths_only, &cursor_len)) {
      return false;
    }
    row_base += sub.row_count;
  }
  return row_base == expected_rows;
}

bool DecodePaxNativeVarcharBytes(std::span<const uint8_t> raw,
                                 const uint8_t* nulls, uint32_t expected_rows,
                                 std::vector<uint8_t>* bytes_out,
                                 std::vector<uint32_t>* ends_out,
                                 bool lengths_only,
                                 std::span<const uint32_t> selected_rows,
                                 bool* selected_rows_applied) {
  if (selected_rows_applied != nullptr) {
    *selected_rows_applied = false;
  }
  if (ends_out == nullptr || (!lengths_only && bytes_out == nullptr)) {
    return false;
  }
  if (!selected_rows.empty()) {
    if (selected_rows.back() >= expected_rows ||
        std::ranges::adjacent_find(selected_rows, std::greater_equal<>{}) !=
            selected_rows.end()) {
      return false;
    }
  }
  size_t pos = 0;
  uint8_t version = 0;
  uint8_t vt_raw = 0;
  uint16_t sub_count = 0;
  uint32_t total_rows = 0;
  if (!ReadLeU8(raw, &pos, &version) || version != kPaxNativeWireVersion ||
      !ReadLeU8(raw, &pos, &vt_raw) ||
      static_cast<ValueType>(vt_raw) != ValueType::kVarChar ||
      !ReadLeU16(raw, &pos, &sub_count) || !ReadLeU32(raw, &pos, &total_rows) ||
      total_rows != expected_rows) {
    return false;
  }
  if (bytes_out != nullptr) {
    bytes_out->clear();
  }
  ends_out->assign(expected_rows, 0);
  if (expected_rows == 0) {
    return pos == raw.size() && sub_count == 0;
  }
  if (!selected_rows.empty() && !lengths_only) {
    if (selected_rows_applied != nullptr) {
      *selected_rows_applied = true;
    }
    uint32_t row_base = 0;
    uint32_t cursor_len = 0;
    size_t ri = 0;
    const size_t nrows = selected_rows.size();
    std::vector<uint8_t> tmp_bytes;
    std::vector<uint32_t> tmp_ends;
    for (uint16_t s = 0; s < sub_count; ++s) {
      uint8_t scheme_raw = 0;
      uint32_t param = 0;
      uint32_t row_count = 0;
      uint32_t byte_len = 0;
      if (!ReadLeU8(raw, &pos, &scheme_raw) || scheme_raw >= kPaxSchemeCount ||
          !ReadLeU32(raw, &pos, &param) || !ReadLeU32(raw, &pos, &row_count) ||
          !ReadLeU32(raw, &pos, &byte_len) ||
          row_count > PaxChunk::kRowGroupSize ||
          row_count > expected_rows - row_base || byte_len > raw.size() - pos) {
        return false;
      }
      const char* region = reinterpret_cast<const char*>(raw.data() + pos);
      const char* region_end = region + byte_len;
      pos += byte_len;
      const uint32_t row_end = row_base + row_count;
      if (ri >= nrows || selected_rows[ri] >= row_end) {
        std::fill_n(ends_out->begin() + row_base, row_count, cursor_len);
        row_base = row_end;
        continue;
      }
      size_t ri_end = ri;
      while (ri_end < nrows && selected_rows[ri_end] < row_end) {
        ++ri_end;
      }
      const auto scheme = static_cast<PaxChunk::Scheme>(scheme_raw);
      if (!IsVarcharPaxScheme(scheme)) {
        return false;
      }
      const bool point_fast = scheme == PaxChunk::Scheme::kConst ||
                              scheme == PaxChunk::Scheme::kFsst ||
                              scheme == PaxChunk::Scheme::kDict ||
                              scheme == PaxChunk::Scheme::kOpDict;
      if (point_fast) {
        uint32_t next_row = row_base;
        std::string_view const_sv;
        if (scheme == PaxChunk::Scheme::kConst) {
          if (region + 4 > region_end) {
            return false;
          }
          const uint32_t clen = ReadBE32(region);
          if (std::cmp_less(region_end - (region + 4), clen)) {
            return false;
          }
          const_sv = std::string_view(region + 4, clen);
        }
        for (size_t j = ri; j < ri_end; ++j) {
          const uint32_t r = selected_rows[j];
          std::fill_n(ends_out->begin() + next_row, r - next_row, cursor_len);
          if (nulls == nullptr || nulls[r] == 0) {
            std::string_view sv;
            if (scheme == PaxChunk::Scheme::kConst) {
              sv = const_sv;
            } else {
              Value tv = VarcharRegionAt(region, scheme, param, row_count,
                                         r - row_base, region_end);
              if (tv.type != ValueType::kVarChar) {
                return false;
              }
              sv = tv.AsStringView();
            }
            if (!sv.empty()) {
              const auto* bp = reinterpret_cast<const uint8_t*>(sv.data());
              bytes_out->insert(bytes_out->end(), bp, bp + sv.size());
              cursor_len += static_cast<uint32_t>(sv.size());
            }
          }
          (*ends_out)[r] = cursor_len;
          next_row = r + 1;
        }
        std::fill_n(ends_out->begin() + next_row, row_end - next_row,
                    cursor_len);
      } else {
        tmp_bytes.clear();
        tmp_ends.assign(row_count, 0);
        uint32_t tmp_cursor = 0;
        const uint8_t* sub_nulls =
            nulls != nullptr ? nulls + row_base : nullptr;
        if (!DecodePaxNativeVarcharSubRegion(
                region, region_end, scheme, param, row_count, sub_nulls, 0,
                &tmp_bytes, &tmp_ends, /*lengths_only=*/false, &tmp_cursor)) {
          return false;
        }
        uint32_t next_row = row_base;
        for (size_t j = ri; j < ri_end; ++j) {
          const uint32_t r = selected_rows[j];
          const uint32_t local_r = r - row_base;
          std::fill_n(ends_out->begin() + next_row, r - next_row, cursor_len);
          if (nulls == nullptr || nulls[r] == 0) {
            const uint32_t s_begin = local_r == 0 ? 0U : tmp_ends[local_r - 1];
            const uint32_t s_end = tmp_ends[local_r];
            if (s_end > s_begin) {
              bytes_out->insert(bytes_out->end(), tmp_bytes.data() + s_begin,
                                tmp_bytes.data() + s_end);
              cursor_len += (s_end - s_begin);
            }
          }
          (*ends_out)[r] = cursor_len;
          next_row = r + 1;
        }
        std::fill_n(ends_out->begin() + next_row, row_end - next_row,
                    cursor_len);
      }
      ri = ri_end;
      row_base = row_end;
    }
    return ri == nrows && pos == raw.size() && row_base == expected_rows;
  }
  uint32_t row_base = 0;
  uint32_t cursor_len = 0;
  for (uint16_t s = 0; s < sub_count; ++s) {
    uint8_t scheme_raw = 0;
    uint32_t param = 0;
    uint32_t row_count = 0;
    uint32_t byte_len = 0;
    if (!ReadLeU8(raw, &pos, &scheme_raw) || scheme_raw >= kPaxSchemeCount ||
        !ReadLeU32(raw, &pos, &param) || !ReadLeU32(raw, &pos, &row_count) ||
        !ReadLeU32(raw, &pos, &byte_len) ||
        row_count > PaxChunk::kRowGroupSize ||
        row_count > expected_rows - row_base || byte_len > raw.size() - pos) {
      return false;
    }
    const char* region = reinterpret_cast<const char*>(raw.data() + pos);
    pos += byte_len;
    if (!DecodePaxNativeVarcharSubRegion(
            region, region + byte_len,
            static_cast<PaxChunk::Scheme>(scheme_raw), param, row_count, nulls,
            row_base, bytes_out, ends_out, lengths_only, &cursor_len)) {
      return false;
    }
    row_base += row_count;
  }
  return pos == raw.size() && row_base == expected_rows;
}

bool IsPaxSchemeFastRandomAccess(PaxChunk::Scheme sc) noexcept {
  switch (sc) {
    case PaxChunk::Scheme::kPlain:
    case PaxChunk::Scheme::kConst:
    case PaxChunk::Scheme::kForBp:
    case PaxChunk::Scheme::kBitWeave:
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kOpDict:
    case PaxChunk::Scheme::kAlp:
      return true;
    default:
      return false;
  }
}

bool IsPaxSubRegionFastRandomAccess(const char* region, size_t region_len,
                                    PaxChunk::Scheme scheme, uint32_t n,
                                    uint32_t alive) noexcept {
  if (n == 0 || alive == 0 || alive >= n) {
    return false;
  }
  if (scheme == PaxChunk::Scheme::kAlp) {
    if (region == nullptr || region_len < 4) {
      return false;
    }
    const int exp = static_cast<uint8_t>(region[0]);
    const auto backend =
        static_cast<PaxChunk::Scheme>(static_cast<uint8_t>(region[1]));
    const uint32_t nexc = pax_detail::ReadBE16(region + 2);
    if (exp > 18 || nexc > n ||
        region_len < 4 + (static_cast<size_t>(nexc) * 10)) {
      return false;
    }
    // Backend-aware ALP gather crossover (calibrated end-to-end on
    // FusedDoubleFilterAggregateNativeGrid across n in {256, 512, 1024},
    // prefix & dispersed selections, and nexc in {n/128, n/4}):
    // - kConst: SIMD batch fill is very fast; gather wins only at very low
    //   selectivity (< 6.25%, e.g. alive=8 even with nexc=256).
    // - kDict / kBitWeave: exception hits skip inner decoding, so the crossover
    //   tracks expected non-exception inner lookups `alive * (1 - nexc / n)`.
    //   DICT crosses around ~35.0% (`eff_alive * 20 < 7 * n^2`) and BITWEAVE
    //   crosses around ~38.5% (`eff_alive * 13 < 5 * n^2`).
    // - kRle / others: sequential inner scan -> always batch decode.
    switch (backend) {
      case PaxChunk::Scheme::kConst:
        return alive * 16 < n;
      case PaxChunk::Scheme::kDict: {
        const uint64_t eff_alive =
            static_cast<uint64_t>(alive) * (static_cast<uint64_t>(n) - nexc);
        const uint64_t n_sq =
            static_cast<uint64_t>(n) * static_cast<uint64_t>(n);
        return eff_alive * 20 < n_sq * 7;
      }
      case PaxChunk::Scheme::kBitWeave: {
        const uint64_t eff_alive =
            static_cast<uint64_t>(alive) * (static_cast<uint64_t>(n) - nexc);
        const uint64_t n_sq =
            static_cast<uint64_t>(n) * static_cast<uint64_t>(n);
        return eff_alive * 13 < n_sq * 5;
      }
      default:
        return false;
    }
  }
  if (alive * 4 >= n) {
    return false;
  }
  return IsPaxSchemeFastRandomAccess(scheme);
}

namespace {

bool ValidateFastRandomAccessNumericRegion(const char* region,
                                           size_t region_len,
                                           PaxChunk::Scheme scheme,
                                           uint32_t param,
                                           uint32_t n) noexcept {
  if (region == nullptr || n == 0) {
    return false;
  }
  switch (scheme) {
    case PaxChunk::Scheme::kPlain:
      return region_len >= static_cast<size_t>(n) * 8U;
    case PaxChunk::Scheme::kConst:
      return region_len >= 8U;
    case PaxChunk::Scheme::kForBp:
      return param >= 1U && param <= 8U &&
             region_len >= 8U + (static_cast<size_t>(n) * param);
    case PaxChunk::Scheme::kBitWeave: {
      if (region_len < 9U) {
        return false;
      }
      const uint32_t w = static_cast<uint8_t>(region[8]);
      if (w > 64U || (param != 0U && w != param)) {
        return false;
      }
      const size_t pack_bytes =
          ((static_cast<size_t>(n) * static_cast<size_t>(w)) + 7U) / 8U;
      return region_len >= 9U + pack_bytes;
    }
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kOpDict: {
      if (region_len < 2U) {
        return false;
      }
      const uint32_t ncodes = pax_detail::ReadBE16(region);
      if (ncodes == 0U || (param != 0U && ncodes != param)) {
        return false;
      }
      const auto cw =
          static_cast<uint32_t>(pax_detail::BitsNeeded(ncodes - 1U));
      const size_t code_bytes =
          ((static_cast<size_t>(n) * static_cast<size_t>(cw)) + 7U) / 8U;
      return region_len >= 2U + code_bytes + (static_cast<size_t>(ncodes) * 8U);
    }
    case PaxChunk::Scheme::kAlp: {
      if (region_len < 4U) {
        return false;
      }
      const int exp = static_cast<uint8_t>(region[0]);
      const auto backend =
          static_cast<PaxChunk::Scheme>(static_cast<uint8_t>(region[1]));
      const uint32_t nexc = pax_detail::ReadBE16(region + 2);
      const size_t exc_bytes = static_cast<size_t>(nexc) * 10U;
      if (exp > 18 || nexc > n || region_len < 4U + exc_bytes) {
        return false;
      }
      if (backend != PaxChunk::Scheme::kConst &&
          backend != PaxChunk::Scheme::kDict &&
          backend != PaxChunk::Scheme::kBitWeave) {
        return false;
      }
      return ValidateFastRandomAccessNumericRegion(
          region + 4U + exc_bytes, region_len - 4U - exc_bytes, backend, 0U, n);
    }
    default:
      return false;
  }
}

}  // namespace

bool GatherPaxSubRegionNumeric(const char* region, size_t region_len,
                               PaxChunk::Scheme scheme, uint32_t param,
                               uint32_t n,
                               std::span<const uint32_t> row_indices,
                               int64_t* dst) {
  if (row_indices.empty()) {
    return true;
  }
  if (region == nullptr || dst == nullptr ||
      !IsPaxSchemeFastRandomAccess(scheme) ||
      !ValidateFastRandomAccessNumericRegion(region, region_len, scheme, param,
                                             n)) {
    return false;
  }
  const char* region_end = region + region_len;
  if (scheme == PaxChunk::Scheme::kConst) {
    if (region_len < 8) {
      return false;
    }
    const auto v = static_cast<int64_t>(pax_detail::ReadBE64(region));
    for (size_t i = 0; i < row_indices.size(); ++i) {
      dst[i] = v;
    }
    return true;
  }
  if (scheme == PaxChunk::Scheme::kPlain) {
    if (region_len < static_cast<size_t>(n) * 8) {
      return false;
    }
    for (size_t i = 0; i < row_indices.size(); ++i) {
      const uint32_t r = row_indices[i];
      if (r >= n) {
        return false;
      }
      dst[i] = static_cast<int64_t>(
          pax_detail::ReadBE64(region + (static_cast<size_t>(r) * 8)));
    }
    return true;
  }
  if (scheme == PaxChunk::Scheme::kAlp) {
    if (region_len < 4) {
      return false;
    }
    const int exp = static_cast<uint8_t>(region[0]);
    const auto backend =
        static_cast<PaxChunk::Scheme>(static_cast<uint8_t>(region[1]));
    const uint32_t nexc = pax_detail::ReadBE16(region + 2);
    if (exp > 18 || nexc > n ||
        region_len < 4 + (static_cast<size_t>(nexc) * 10) ||
        (backend != PaxChunk::Scheme::kConst &&
         backend != PaxChunk::Scheme::kDict &&
         backend != PaxChunk::Scheme::kBitWeave)) {
      return false;
    }
    const char* exc = region + 4;
    const char* inner = exc + (static_cast<size_t>(nexc) * 10);
    const double factor = pax_detail::AlpFactorOf(exp);
    const bool is_const_inner = (backend == PaxChunk::Scheme::kConst);
    int64_t const_bits = 0;
    if (is_const_inner) {
      if (inner + 8 > region_end) {
        return false;
      }
      const auto m = static_cast<int64_t>(pax_detail::ReadBE64(inner));
      const double back = static_cast<double>(m) / factor;
      uint64_t bits = 0;
      std::memcpy(&bits, &back, sizeof(bits));
      const_bits = static_cast<int64_t>(bits);
    }
    // Single-pass merge between ascending `row_indices` and sorted exceptions:
    // O(alive + nexc) instead of O(alive * nexc).
    uint32_t ek = 0;
    uint32_t prev_r = 0;
    for (size_t i = 0; i < row_indices.size(); ++i) {
      const uint32_t r = row_indices[i];
      if (r >= n) {
        return false;
      }
      if (i > 0 && r < prev_r) {
        ek = 0;
      }
      prev_r = r;
      while (ek < nexc &&
             pax_detail::ReadBE16(exc + (static_cast<size_t>(ek) * 10)) < r) {
        ++ek;
      }
      if (ek < nexc &&
          pax_detail::ReadBE16(exc + (static_cast<size_t>(ek) * 10)) == r) {
        dst[i] = static_cast<int64_t>(
            pax_detail::ReadBE64(exc + (static_cast<size_t>(ek) * 10) + 2));
        continue;
      }
      if (is_const_inner) {
        dst[i] = const_bits;
        continue;
      }
      const int64_t m =
          pax_detail::Int64RegionAt(inner, backend, 0, n, r, region_end);
      const double back = static_cast<double>(m) / factor;
      uint64_t bits = 0;
      std::memcpy(&bits, &back, sizeof(bits));
      dst[i] = static_cast<int64_t>(bits);
    }
    return true;
  }
  if (scheme == PaxChunk::Scheme::kForBp) {
    const auto base = static_cast<int64_t>(pax_detail::ReadBE64(region));
    const char* payload = region + 8;
    for (size_t i = 0; i < row_indices.size(); ++i) {
      const uint32_t r = row_indices[i];
      if (r >= n) {
        return false;
      }
      const char* p = payload + (static_cast<size_t>(r) * param);
      const bool can_read_word =
          (static_cast<size_t>(region_end - p) >= sizeof(uint64_t));
      const uint64_t off =
          pax_detail::ReadForByteOffset(p, param, can_read_word);
      dst[i] = static_cast<int64_t>(static_cast<uint64_t>(base) + off);
    }
    return true;
  }
  if (scheme == PaxChunk::Scheme::kBitWeave) {
    const auto base = static_cast<int64_t>(pax_detail::ReadBE64(region));
    const int w = static_cast<uint8_t>(region[8]);
    const char* packed = region + 9;
    for (size_t i = 0; i < row_indices.size(); ++i) {
      const uint32_t r = row_indices[i];
      if (r >= n) {
        return false;
      }
      const uint64_t off = pax_detail::UnpackBitAt(
          packed, static_cast<uint64_t>(r) * static_cast<uint64_t>(w), w);
      dst[i] = static_cast<int64_t>(static_cast<uint64_t>(base) + off);
    }
    return true;
  }
  if (scheme == PaxChunk::Scheme::kDict ||
      scheme == PaxChunk::Scheme::kOpDict) {
    const uint32_t ncodes = pax_detail::ReadBE16(region);
    const int cw = pax_detail::BitsNeeded(ncodes - 1U);
    const size_t code_bytes =
        ((static_cast<size_t>(n) * static_cast<size_t>(cw)) + 7U) / 8U;
    const char* codes = region + 2;
    const char* dict = codes + code_bytes;
    for (size_t i = 0; i < row_indices.size(); ++i) {
      const uint32_t r = row_indices[i];
      if (r >= n) {
        return false;
      }
      const uint64_t code = pax_detail::UnpackBitAt(
          codes, static_cast<uint64_t>(r) * static_cast<uint64_t>(cw), cw);
      dst[i] = (code < ncodes) ? static_cast<int64_t>(pax_detail::ReadBE64(
                                     dict + (static_cast<size_t>(code) * 8U)))
                               : 0;
    }
    return true;
  }
  for (size_t i = 0; i < row_indices.size(); ++i) {
    const uint32_t r = row_indices[i];
    if (r >= n) {
      return false;
    }
    dst[i] = pax_detail::Int64RegionAt(region, scheme, param, n, r, region_end);
  }
  return true;
}

bool DecodePaxSubRegionNumeric(const char* region, size_t region_len,
                               PaxChunk::Scheme scheme, uint32_t param,
                               uint32_t n, int64_t* dst) {
  if (n == 0) {
    return true;
  }
  if (region == nullptr || dst == nullptr) {
    return false;
  }
  return DecodePaxNativeNumericSubRegion(region, region + region_len, scheme,
                                         param, n, dst);
}

bool MatchPaxSubRegionVarcharIn(const char* region, size_t region_len,
                                PaxChunk::Scheme scheme, uint32_t param,
                                uint32_t n, const std::string* needles,
                                size_t num_needles, bool and_mode,
                                uint64_t* mask_words, uint32_t* alive_out,
                                uint64_t* decompressed_bytes_out) {
  if (decompressed_bytes_out != nullptr) {
    *decompressed_bytes_out = 0;
  }
  if (alive_out == nullptr) {
    return false;
  }
  *alive_out = 0;
  if (n == 0) {
    return true;
  }
  if (region == nullptr || mask_words == nullptr) {
    return false;
  }
  const uint32_t nwords = (n + 63) / 64;
  if (num_needles == 0 || needles == nullptr) {
    std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    return true;
  }
  if (and_mode) {
    bool any_alive = false;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      if (mask_words[wi] != 0U) {
        any_alive = true;
        break;
      }
    }
    if (!any_alive) {
      return true;
    }
  }
  size_t min_needle_len = needles[0].size();
  size_t max_needle_len = needles[0].size();
  for (size_t k = 1; k < num_needles; ++k) {
    min_needle_len = std::min(min_needle_len, needles[k].size());
    max_needle_len = std::max(max_needle_len, needles[k].size());
  }
  auto matches = [&](std::string_view sv) noexcept {
    if (sv.size() < min_needle_len || sv.size() > max_needle_len) {
      return false;
    }
    for (size_t k = 0; k < num_needles; ++k) {
      if (sv == needles[k]) {
        return true;
      }
    }
    return false;
  };
  const char* region_end = region + region_len;
  if (scheme == PaxChunk::Scheme::kConst) {
    if (region_len < 4U) {
      return false;
    }
    const uint32_t len = pax_detail::ReadBE32(region);
    if (region_len - 4U < len) {
      return false;
    }
    const std::string_view sv(region + 4, len);
    if (!matches(sv)) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      return true;
    }
    uint32_t alive = 0;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      const uint32_t rem = n - (wi * 64U);
      const uint64_t full = (rem >= 64U) ? ~0ULL : ((uint64_t{1} << rem) - 1U);
      const uint64_t out_w = and_mode ? (mask_words[wi] & full) : full;
      mask_words[wi] = out_w;
      alive += static_cast<uint32_t>(std::popcount(out_w));
    }
    *alive_out = alive;
    return true;
  }
  if (scheme == PaxChunk::Scheme::kPlain) {
    const char* p = region;
    uint32_t alive = 0;
    uint64_t decoded_bytes = 0;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      const uint32_t base_r = wi * 64U;
      const uint32_t wlen = std::min<uint32_t>(64U, n - base_r);
      const uint64_t in_w = and_mode ? mask_words[wi] : ~0ULL;
      uint64_t word = 0;
      for (uint32_t bi = 0; bi < wlen; ++bi) {
        if (p + 4 > region_end) {
          return false;
        }
        const uint32_t len = pax_detail::ReadBE32(p);
        p += 4;
        if (std::cmp_less(region_end - p, len)) {
          return false;
        }
        if (((in_w >> bi) & 1ULL) != 0U) {
          decoded_bytes += len;
          if (matches(std::string_view(p, len))) {
            word |= (uint64_t{1} << bi);
          }
        }
        p += len;
      }
      mask_words[wi] = word;
      alive += static_cast<uint32_t>(std::popcount(word));
    }
    if (decompressed_bytes_out != nullptr) {
      *decompressed_bytes_out = decoded_bytes;
    }
    *alive_out = alive;
    return true;
  }
  if (scheme == PaxChunk::Scheme::kDict ||
      scheme == PaxChunk::Scheme::kOpDict) {
    if (region_len < 2U) {
      return false;
    }
    const uint32_t ncodes = pax_detail::ReadBE16(region);
    if (ncodes == 0U) {
      return false;
    }
    const int cw = pax_detail::BitsNeeded(ncodes - 1U);
    const size_t code_bytes =
        ((static_cast<size_t>(n) * static_cast<size_t>(cw)) + 7U) / 8U;
    if (region_len < 2U + code_bytes) {
      return false;
    }
    const char* codes = region + 2;
    const char* p = codes + code_bytes;
    std::vector<uint8_t> code_match(ncodes, 0);
    bool any_code_matches = false;
    uint64_t dict_bytes = 0;
    for (uint32_t c = 0; c < ncodes; ++c) {
      if (p + 4 > region_end) {
        return false;
      }
      const uint32_t len = pax_detail::ReadBE32(p);
      p += 4;
      if (std::cmp_less(region_end - p, len)) {
        return false;
      }
      dict_bytes += len;
      if (matches(std::string_view(p, len))) {
        code_match[c] = 1;
        any_code_matches = true;
      }
      p += len;
    }
    if (decompressed_bytes_out != nullptr) {
      *decompressed_bytes_out = dict_bytes;
    }
    const bool empty_matches = matches(std::string_view{});
    if (!any_code_matches && !empty_matches) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      return true;
    }
    uint32_t alive = 0;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      const uint32_t base_r = wi * 64U;
      const uint32_t wlen = std::min<uint32_t>(64U, n - base_r);
      uint64_t out_w = 0;
      if (and_mode) {
        uint64_t m = mask_words[wi];
        while (m != 0U) {
          const auto bi = static_cast<uint32_t>(std::countr_zero(m));
          m &= m - 1U;
          if (bi >= wlen) {
            break;
          }
          const uint32_t r = base_r + bi;
          const uint64_t code = pax_detail::UnpackBitAt(
              codes, static_cast<uint64_t>(r) * static_cast<uint64_t>(cw), cw);
          const bool ok =
              (code < ncodes) ? (code_match[code] != 0U) : empty_matches;
          if (ok) {
            out_w |= (uint64_t{1} << bi);
          }
        }
      } else {
        for (uint32_t bi = 0; bi < wlen; ++bi) {
          const uint32_t r = base_r + bi;
          const uint64_t code = pax_detail::UnpackBitAt(
              codes, static_cast<uint64_t>(r) * static_cast<uint64_t>(cw), cw);
          const bool ok =
              (code < ncodes) ? (code_match[code] != 0U) : empty_matches;
          if (ok) {
            out_w |= (uint64_t{1} << bi);
          }
        }
      }
      mask_words[wi] = out_w;
      alive += static_cast<uint32_t>(std::popcount(out_w));
    }
    *alive_out = alive;
    return true;
  }
  if (scheme == PaxChunk::Scheme::kFsst) {
    if (region_len < 6U) {
      return false;
    }
    const uint16_t symbol_count = pax_detail::ReadBE16(region);
    const uint32_t stream_len = pax_detail::ReadBE32(region + 2);
    if (symbol_count > 256U) {
      return false;
    }
    const char* cursor = region + 6;
    std::array<std::string_view, 256> symbols{};
    for (uint16_t s = 0; s < symbol_count; ++s) {
      if (cursor >= region_end) {
        return false;
      }
      const auto slen = static_cast<uint8_t>(*cursor++);
      if (std::cmp_less(region_end - cursor, slen)) {
        return false;
      }
      symbols[s] = std::string_view(cursor, slen);
      cursor += slen;
    }
    if (static_cast<size_t>(region_end - cursor) <
        (static_cast<size_t>(n) * 4U) + stream_len) {
      return false;
    }
    const char* offsets = cursor;
    const char* stream = offsets + (static_cast<size_t>(n) * 4U);
    std::string scratch;
    scratch.reserve(std::min<size_t>(max_needle_len + 8U, 256U));
    uint32_t alive = 0;
    uint64_t decoded_bytes = 0;
    for (uint32_t wi = 0; wi < nwords; ++wi) {
      const uint32_t base_r = wi * 64U;
      const uint32_t wlen = std::min<uint32_t>(64U, n - base_r);
      const uint64_t full_w =
          (wlen == 64U) ? ~0ULL : ((uint64_t{1} << wlen) - 1ULL);
      uint64_t in_w = and_mode ? (mask_words[wi] & full_w) : full_w;
      uint64_t out_w = 0;
      while (in_w != 0U) {
        const auto bi = static_cast<uint32_t>(std::countr_zero(in_w));
        in_w &= in_w - 1U;
        const uint32_t r = base_r + bi;
        const uint32_t begin =
            pax_detail::ReadBE32(offsets + (static_cast<size_t>(r) * 4U));
        const uint32_t end =
            (r + 1U < n) ? pax_detail::ReadBE32(
                               offsets + ((static_cast<size_t>(r) + 1U) * 4U))
                         : stream_len;
        if (begin > end || end > stream_len) {
          return false;
        }
        scratch.clear();
        bool too_long = false;
        const auto* code = reinterpret_cast<const uint8_t*>(stream + begin);
        const auto* code_end = reinterpret_cast<const uint8_t*>(stream + end);
        while (code < code_end) {
          const uint8_t sym = *code++;
          if (sym == 0U) {
            if (code >= code_end) {
              return false;
            }
            const char ch = static_cast<char>(*code++);
            if (scratch.size() >= max_needle_len) {
              too_long = true;
              break;
            }
            scratch.push_back(ch);
          } else if (sym <= symbol_count) {
            const std::string_view sv = symbols[sym - 1U];
            if (scratch.size() + sv.size() > max_needle_len) {
              too_long = true;
              break;
            }
            scratch.append(sv);
          }
        }
        decoded_bytes += scratch.size();
        if (!too_long && matches(scratch)) {
          out_w |= (uint64_t{1} << bi);
        }
      }
      mask_words[wi] = out_w;
      alive += static_cast<uint32_t>(std::popcount(out_w));
    }
    if (decompressed_bytes_out != nullptr) {
      *decompressed_bytes_out = decoded_bytes;
    }
    *alive_out = alive;
    return true;
  }
  std::vector<uint8_t> bytes;
  std::vector<uint32_t> ends(n, 0);
  uint32_t cursor = 0;
  if (!DecodePaxNativeVarcharSubRegion(region, region + region_len, scheme,
                                       param, n, nullptr, 0, &bytes, &ends,
                                       /*lengths_only=*/false, &cursor)) {
    return false;
  }
  if (decompressed_bytes_out != nullptr) {
    *decompressed_bytes_out = static_cast<uint64_t>(bytes.size());
  }
  uint32_t alive = 0;
  for (uint32_t wi = 0; wi < nwords; ++wi) {
    const uint32_t base_r = wi * 64;
    const uint32_t wlen = std::min<uint32_t>(64, n - base_r);
    uint64_t word = 0;
    for (uint32_t bi = 0; bi < wlen; ++bi) {
      const uint32_t r = base_r + bi;
      const uint32_t begin = (r == 0) ? 0 : ends[r - 1];
      const uint32_t end = ends[r];
      const std::string_view sv(
          reinterpret_cast<const char*>(bytes.data() + begin), end - begin);
      if (matches(sv)) {
        word |= (uint64_t{1} << bi);
      }
    }
    const uint64_t out_w = and_mode ? (mask_words[wi] & word) : word;
    mask_words[wi] = out_w;
    alive += static_cast<uint32_t>(std::popcount(out_w));
  }
  *alive_out = alive;
  return true;
}

std::array<uint64_t, kPaxSchemeCount> GetPaxNativeSchemeHistogram() noexcept {
  std::array<uint64_t, kPaxSchemeCount> snap{};
  for (size_t i = 0; i < kPaxSchemeCount; ++i) {
    snap[i] =
        g_pax_native_scheme_counts[i].count.load(std::memory_order_relaxed);
  }
  return snap;
}

void ResetPaxNativeSchemeHistogram() noexcept {
  g_pax_native_scheme_hist_enabled.store(true, std::memory_order_release);
  for (auto& c : g_pax_native_scheme_counts) {
    c.count.store(0, std::memory_order_relaxed);
  }
}

}  // namespace tinylamb
