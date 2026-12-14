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

EncodedCol EncRleBpI64(const std::vector<int64_t>& vals, size_t budget,
                       int known_distinct) {
  if (vals.size() < 2 || vals.size() > UINT32_MAX) {
    return {};
  }
  // runs == vals.size() is rejected after the run loop; the profiled
  // distinct count proves that shape up front.
  if (known_distinct > 0 &&
      static_cast<size_t>(known_distinct) == vals.size()) {
    return {};
  }
  std::vector<std::pair<int64_t, uint32_t>> runs;
  runs.reserve((vals.size() / 2) + 1);
  for (int64_t value : vals) {
    if (!runs.empty() && runs.back().first == value) {
      ++runs.back().second;
    } else {
      runs.emplace_back(value, 1);
    }
  }
  if (runs.size() < 2 || runs.size() == vals.size()) {
    return {};
  }
  int64_t minimum = runs.front().first;
  for (const auto& [value, length] : runs) {
    (void)length;
    minimum = std::min(minimum, value);
  }
  uint64_t max_offset = 0;
  uint32_t max_length = 0;
  for (const auto& [value, length] : runs) {
    max_offset = std::max(max_offset, static_cast<uint64_t>(value) -
                                          static_cast<uint64_t>(minimum));
    max_length = std::max(max_length, length);
  }
  const int value_width = BitsNeeded(max_offset);
  const int length_width = BitsNeeded(max_length);
  if (value_width <= 0 || value_width > 64 || length_width <= 0 ||
      length_width > 32) {
    return {};
  }
  // Exact region size: base + both widths + run count + two packed streams.
  if (14 + ((runs.size() * static_cast<size_t>(value_width) + 7) / 8) +
          ((runs.size() * static_cast<size_t>(length_width) + 7) / 8) >
      budget) {
    return {};
  }
  std::vector<uint64_t> value_offsets;
  std::vector<uint64_t> lengths;
  value_offsets.reserve(runs.size());
  lengths.reserve(runs.size());
  for (const auto& [value, length] : runs) {
    value_offsets.push_back(static_cast<uint64_t>(value) -
                            static_cast<uint64_t>(minimum));
    lengths.push_back(length);
  }
  EncodedCol e;
  e.scheme = Scheme::kRleBp;
  e.param = static_cast<uint32_t>(runs.size());
  AppendI64(e.buf, minimum);
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(value_width)));
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(length_width)));
  AppendBE32(e.buf, e.param);
  AppendPackBits(e.buf, value_offsets, value_width);
  AppendPackBits(e.buf, lengths, length_width);
  return e;
}

// Byte-aligned FOR-BA payload writer shared by kRleIdx's two streams: an
// 8-byte BE base + a 1-byte width + `count` little-endian offsets. `base` is
// the stream's own origin (the FOR-BA value it re-adds on decode), NOT the
// first offset.
void AppendForBaStream(std::vector<char>& buf, uint64_t base,
                       const std::vector<uint64_t>& offs, uint32_t bpv) {
  AppendI64(buf, static_cast<int64_t>(base));
  buf.push_back(static_cast<char>(static_cast<uint8_t>(bpv)));
  const size_t off0 = buf.size();
  BufTail(buf, static_cast<size_t>(bpv) * offs.size());
  char* wp = buf.data() + off0;
  for (const uint64_t off : offs) {
    for (uint32_t b = 0; b < bpv; ++b) {
      *wp++ = static_cast<char>((off >> (b * 8U)) & 0xFF);
    }
  }
}

// Width of a byte-aligned FOR-BA stream covering offsets [0, max_offset].
uint32_t ForBaStreamWidth(uint64_t max_offset) {
  uint32_t bpv = 1;
  while (bpv < 8 && (max_offset >> (bpv * 8U)) != 0) {
    ++bpv;
  }
  return bpv;
}

// kRleIdx (scheme 49): monotone run-length with a 16-run restart index.
//   [runs u32 BE][nidx u32 BE]
//   [values FOR-BA: base 8B BE, bpv u8, runs*bpv LE]
//   [lengths FOR-BA: base 8B BE, bpv u8, runs*bpv LE]
//   [restart: nidx x u32 BE]   entry e = row index of run 16*e
// The non-decreasing gate is what makes the run values sorted, which is in turn
// what lets every read path binary search instead of walking runs.
EncodedCol EncRleIdxI64(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.size() < 2 || vals.size() > PaxChunk::kRowGroupSize) {
    return {};
  }
  std::vector<int64_t> run_vals;
  std::vector<uint32_t> run_lens;
  run_vals.reserve((vals.size() / 2) + 1);
  run_lens.reserve((vals.size() / 2) + 1);
  for (int64_t value : vals) {
    // Non-decreasing gate (see the function comment): the read paths binary
    // search the run values, which is only sound when they are sorted.
    if (!run_vals.empty() && value < run_vals.back()) {
      return {};
    }
    if (!run_vals.empty() && run_vals.back() == value) {
      ++run_lens.back();
    } else {
      run_vals.push_back(value);
      run_lens.push_back(1);
    }
  }
  const auto runs = static_cast<uint32_t>(run_vals.size());
  if (runs < 2) {
    return {};
  }
  const uint32_t nidx =
      (runs + kRleIdxRestartStride - 1) / kRleIdxRestartStride;
  int64_t value_base = run_vals.front();
  uint64_t length_base = *std::min_element(run_lens.begin(), run_lens.end());
  uint64_t max_value_offset = 0;
  uint64_t max_length_offset = 0;
  for (uint32_t i = 0; i < runs; ++i) {
    max_value_offset =
        std::max(max_value_offset, static_cast<uint64_t>(run_vals[i]) -
                                       static_cast<uint64_t>(value_base));
    max_length_offset = std::max(
        max_length_offset, static_cast<uint64_t>(run_lens[i]) - length_base);
  }
  const uint32_t value_bpv = ForBaStreamWidth(max_value_offset);
  const uint32_t length_bpv = ForBaStreamWidth(max_length_offset);
  std::vector<uint64_t> value_offsets;
  std::vector<uint64_t> length_offsets;
  value_offsets.reserve(runs);
  length_offsets.reserve(runs);
  for (uint32_t i = 0; i < runs; ++i) {
    value_offsets.push_back(static_cast<uint64_t>(run_vals[i]) -
                            static_cast<uint64_t>(value_base));
    length_offsets.push_back(static_cast<uint64_t>(run_lens[i]) - length_base);
  }
  // Exact region size: 8-byte header + the two FOR-BA streams + the restart
  // table. No per-run floor applies (both streams may collapse to 8+1 bytes).
  const size_t size = 8 + (9 + static_cast<size_t>(runs) * value_bpv) +
                      (9 + static_cast<size_t>(runs) * length_bpv) +
                      (static_cast<size_t>(nidx) * 4);
  if (size > budget) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kRleIdx;
  e.param = runs;
  AppendBE32(e.buf, runs);
  AppendBE32(e.buf, nidx);
  AppendForBaStream(e.buf, static_cast<uint64_t>(value_base), value_offsets,
                    value_bpv);
  AppendForBaStream(e.buf, length_base, length_offsets, length_bpv);
  uint32_t row = 0;
  for (uint32_t idx_entry = 0; idx_entry < nidx; ++idx_entry) {
    const uint32_t run = idx_entry * kRleIdxRestartStride;
    if (run != 0) {
      for (uint32_t i = 0; i < kRleIdxRestartStride; ++i) {
        row += run_lens[run - kRleIdxRestartStride + i];
      }
    }
    AppendBE32(e.buf, row);
  }
  return e;
}

// kStreamVByte (scheme 50): byte-aligned variable-byte with a separate control
// plane and a 16-value block index.
//   [stream_len u32 BE][nblk u16 BE][block_off nblk x u16 BE]
//   [ctrl: ceil(n/4) bytes][payload: stream_len bytes]
// Each value contributes a 2-bit width selector (0..3 => 1..4 bytes) to its
// control byte and its little-endian zigzag, truncated to that width, to the
// payload. Exact size: 6 + 2*ceil(n/16) + ceil(n/4) + sum(widths).
//
// Applicability: every value must zigzag into 32 bits, which is exactly the
// int32 range [-2^31, 2^31-1] (INT32_MIN included -- zigzag(INT32_MIN) is
// 2^32-1, the largest value that still fits). Past that a fixed-width codec is
// no longer competitive anyway, so bailing costs the size race nothing -- and
// it is what keeps every width a single selector, hence the exact extent
// ValidateWalk can pin without a full decode. Zigzag (not the raw value) is
// what makes one scheme cover signed columns: the low w bytes of zigzag(v)
// determine v exactly, for either sign.
EncodedCol EncStreamVByteI64(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.empty() || vals.size() > PaxChunk::kRowGroupSize) {
    return {};
  }
  const auto n = static_cast<uint32_t>(vals.size());
  const uint32_t nblk = (n + kStreamVByteBlock - 1) / kStreamVByteBlock;
  const uint32_t ctrl_len = (n + kStreamVBytePerCtrl - 1) / kStreamVBytePerCtrl;
  // Adaptive selection re-runs this encoder for every row group, so the
  // control-plane scratch is thread_local (grown once) instead of paying a
  // malloc pair per attempt.
  thread_local std::vector<uint8_t> ctrl, payload, block_off;
  const ScopedTlsVectorTrim trim_ctrl{ctrl};
  const ScopedTlsVectorTrim trim_payload{payload};
  const ScopedTlsVectorTrim trim_block_off{block_off};
  ctrl.assign(ctrl_len, 0);
  payload.clear();
  payload.reserve(static_cast<size_t>(n) * 2);
  const auto offset_bytes = static_cast<size_t>(nblk) * 2;
  if (block_off.size() < offset_bytes) {
    block_off.resize(offset_bytes);
  }
  for (uint32_t i = 0; i < n; ++i) {
    if (i % kStreamVByteBlock == 0) {
      const size_t b = i / kStreamVByteBlock;
      const auto at = static_cast<uint32_t>(payload.size());
      block_off[b * 2] = static_cast<uint8_t>(at >> 8);
      block_off[(b * 2) + 1] = static_cast<uint8_t>(at & 0xFF);
    }
    const uint64_t z = StreamVByteZigZag(vals[i]);
    // > 4 bytes: the value cannot be represented (see the function comment).
    if (z > 0xFFFFFFFFULL) {
      return {};
    }
    uint32_t w = 1;
    while (w < kStreamVByteMaxWidth && (z >> (8 * w)) != 0) {
      ++w;
    }
    ctrl[i / kStreamVBytePerCtrl] = static_cast<uint8_t>(
        ctrl[i / kStreamVBytePerCtrl] |
        static_cast<uint8_t>((w - 1) << (6 - 2 * (i % kStreamVBytePerCtrl))));
    for (uint32_t b = 0; b < w; ++b) {
      payload.push_back(static_cast<uint8_t>((z >> (8 * b)) & 0xFF));
    }
    // Every remaining value still emits >= 1 payload byte, so when the
    // bytes written plus that minimum cross the budget the final size (which
    // only adds the header, control and offset terms) cannot fit. Checked
    // every 32 rows to keep the steady-state branch rare.
    if ((i & 31) == 0 && payload.size() + (n - i) > budget) {
      return {};
    }
  }
  const size_t size = 6 + (static_cast<size_t>(nblk) * 2) +
                      static_cast<size_t>(ctrl_len) + payload.size();
  if (size > budget) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kStreamVByte;
  e.param = static_cast<uint32_t>(payload.size());
  AppendBE32(e.buf, static_cast<uint32_t>(payload.size()));
  AppendBE16(e.buf, static_cast<uint16_t>(nblk));
  e.buf.insert(e.buf.end(), block_off.data(), block_off.data() + offset_bytes);
  e.buf.insert(e.buf.end(), ctrl.begin(), ctrl.end());
  e.buf.insert(e.buf.end(), payload.begin(), payload.end());
  return e;
}

EncodedCol EncRleDeltaI64(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.empty() || vals.size() > PaxChunk::kRowGroupSize) {
    return {};
  }
  std::vector<std::pair<int64_t, uint32_t>> runs;
  runs.reserve((vals.size() / 4) + 1);
  for (int64_t value : vals) {
    if (!runs.empty() && runs.back().first == value) {
      ++runs.back().second;
    } else {
      runs.emplace_back(value, 1);
    }
  }
  uint64_t max_zigzag = 0;
  for (size_t i = 1; i < runs.size(); ++i) {
    const uint64_t diff = static_cast<uint64_t>(runs[i].first) -
                          static_cast<uint64_t>(runs[i - 1].first);
    const uint64_t zigzag = EncodeZigZag64(diff);
    max_zigzag = std::max(max_zigzag, zigzag);
  }
  uint32_t max_length = 0;
  for (const auto& run : runs) {
    max_length = std::max(max_length, run.second);
  }
  const uint32_t value_width =
      std::max<uint32_t>(1, static_cast<uint32_t>(BitsNeeded(max_zigzag)));
  const uint32_t length_width =
      std::max<uint32_t>(1, static_cast<uint32_t>(BitsNeeded(max_length)));
  if (value_width > 64 || length_width > 32) {
    return {};
  }
  // Exact region size: base + both widths + run count + two packed streams.
  if (14 + (((runs.size() - 1) * value_width + 7) / 8) +
          ((runs.size() * static_cast<size_t>(length_width) + 7) / 8) >
      budget) {
    return {};
  }

  std::vector<uint64_t> deltas;
  deltas.reserve(runs.empty() ? 0 : runs.size() - 1);
  for (size_t i = 1; i < runs.size(); ++i) {
    const uint64_t diff = static_cast<uint64_t>(runs[i].first) -
                          static_cast<uint64_t>(runs[i - 1].first);
    deltas.push_back(EncodeZigZag64(diff));
  }
  std::vector<uint64_t> lengths;
  lengths.reserve(runs.size());
  for (const auto& run : runs) {
    lengths.push_back(run.second);
  }

  EncodedCol encoded;
  encoded.scheme = Scheme::kRleDelta;
  encoded.param = static_cast<uint32_t>(runs.size());
  AppendI64(encoded.buf, runs.front().first);
  encoded.buf.push_back(static_cast<char>(static_cast<uint8_t>(value_width)));
  encoded.buf.push_back(static_cast<char>(static_cast<uint8_t>(length_width)));
  AppendBE32(encoded.buf, encoded.param);
  AppendPackBits(encoded.buf, deltas, static_cast<int>(value_width));
  AppendPackBits(encoded.buf, lengths, static_cast<int>(length_width));
  return encoded;
}

bool RleDeltaAdaptiveApplicable(const std::vector<int64_t>& vals,
                                const EncodedCol& encoded) {
  if (vals.size() < 4 || vals.size() > PaxChunk::kRowGroupSize) {
    return false;
  }
  size_t runs = 0;
  for (size_t i = 0; i < vals.size(); ++i) {
    if (i == 0 || vals[i] != vals[i - 1]) {
      ++runs;
    }
  }
  if (runs < 2 || runs * 4 > vals.size() * 3) {
    return false;
  }
  return !encoded.buf.empty() && encoded.buf.size() * 5 < vals.size() * 8 * 4;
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

// per run (see RleDictRegionCountSum), so run-structured low-cardinality
// columns get kRle's O(runs) scan shape at a fraction of its bytes.
//   Region layout: [d u16 BE][dict d x 8B BE][runs u32 BE]
//                  [{code ceil(cw/8) B BE}{len u32 BE}] x runs
//   param stores the run count (mirrors kRle).
EncodedCol EncRleDictI64(const std::vector<int64_t>& vals, size_t budget,
                         int known_distinct) {
  if (vals.empty()) {
    return {};
  }
  // Exact region size once the distinct count and the run count are known:
  // count + 8 B/dictionary entry + run count + (code byte + 4 B length)/run.
  if (known_distinct > 0) {
    const int cb =
        (BitsNeeded(static_cast<uint64_t>(known_distinct - 1)) + 7) / 8;
    const size_t runs = CountRuns(vals);
    if (6 + (8 * static_cast<size_t>(known_distinct)) +
            (runs * (static_cast<size_t>(cb) + 4)) >
        budget) {
      return {};
    }
  }
  // u16 code space; EncodeColumnAdaptive gates candidates at 1024 distinct
  // (mirrors EncDictI64 / EncOpDictI64).
  FlatMapI64 code(vals.size());
  std::vector<int64_t> dict;
  dict.reserve(vals.size());
  std::vector<std::pair<uint16_t, uint32_t>> runs;
  runs.reserve(vals.size());
  for (int64_t v : vals) {
    uint16_t cv = 0;
    if (const uint64_t* found = code.Find(v)) {
      cv = static_cast<uint16_t>(*found);
    } else {
      cv = static_cast<uint16_t>(dict.size());
      code.InsertNew(v, cv);
      dict.push_back(v);
    }
    if (!runs.empty() && runs.back().first == cv) {
      ++runs.back().second;
    } else {
      runs.emplace_back(cv, 1);
    }
  }
  const int cw = BitsNeeded(dict.size() - 1);
  const int cb = (cw + 7) / 8;  // code bytes per run: 1 or 2
  EncodedCol e;
  e.scheme = Scheme::kRleDict;
  e.param = static_cast<uint32_t>(runs.size());
  AppendBE16(e.buf, static_cast<uint16_t>(dict.size()));
  for (int64_t v : dict) {
    AppendI64(e.buf, v);
  }
  AppendBE32(e.buf, static_cast<uint32_t>(runs.size()));
  for (const auto& [c, len] : runs) {
    for (int b = cb - 1; b >= 0; --b) {
      e.buf.push_back(
          static_cast<char>((static_cast<uint64_t>(c) >> (b * 8)) & 0xFF));
    }
    AppendBE32(e.buf, len);
  }
  return e;
}

// Order-preserving run x dictionary (kOpRle): kRleDict's byte layout but
// the dictionary is sorted ascending, so codes are rank-ordered (code <
// code' <=> dict[code] < dict[code']). Range predicates fold to a code
// window over the sorted dict (no pass table) and the run stream still
// collapses run-structured low-cardinality columns.
EncodedCol EncOpRleI64(const std::vector<int64_t>& vals, size_t budget,
                       int known_distinct) {
  if (vals.size() <= 1) {
    return {};
  }
  // Same all-distinct shortcut as kRle/kRleBp: the encoder's own
  // runs == vals.size() decline, proven by the profiled distinct count
  // before the CountRuns pass, the dictionary sort and the per-value
  // binary searches.
  if (known_distinct > 0 &&
      static_cast<size_t>(known_distinct) == vals.size()) {
    return {};
  }
  // Priced before the sort + per-value binary search below, which is the
  // dominant cost of this candidate.
  if (known_distinct > 0) {
    const int cb =
        (BitsNeeded(static_cast<uint64_t>(known_distinct - 1)) + 7) / 8;
    const size_t runs = CountRuns(vals);
    if (6 + (8 * static_cast<size_t>(known_distinct)) +
            (runs * (static_cast<size_t>(cb) + 4)) >
        budget) {
      return {};
    }
  }
  std::vector<int64_t> dict(vals.begin(), vals.end());
  // Same pre-sorted skip as EncOpDictI64: clustered columns arrive sorted.
  if (!std::is_sorted(dict.begin(), dict.end())) {
    std::sort(dict.begin(), dict.end());
  }
  dict.erase(std::unique(dict.begin(), dict.end()), dict.end());
  // u16 code space; EncodeColumnAdaptive gates candidates at 1024 distinct
  // (mirrors EncRleDictI64 / EncOpDictI64).
  if (dict.size() > 1024) {
    return {};
  }
  std::vector<std::pair<uint16_t, uint32_t>> runs;
  runs.reserve((vals.size() / 8) + 1);
  for (int64_t v : vals) {
    const uint16_t c = static_cast<uint16_t>(
        std::lower_bound(dict.begin(), dict.end(), v) - dict.begin());
    if (!runs.empty() && runs.back().first == c) {
      ++runs.back().second;
    } else {
      runs.emplace_back(c, 1);
    }
  }
  // kRle emits the same byte stream minus the dictionary: when every run
  // is length 1 a dict is pure overhead; the size comparison decides.
  if (runs.size() == vals.size()) {
    return {};
  }
  const int cw = BitsNeeded(dict.size() - 1);
  const int cb = (cw + 7) / 8;  // code bytes per run: 1 or 2
  EncodedCol e;
  e.scheme = Scheme::kOpRle;
  e.param = static_cast<uint32_t>(runs.size());
  AppendBE16(e.buf, static_cast<uint16_t>(dict.size()));
  for (int64_t v : dict) {
    AppendI64(e.buf, v);
  }
  AppendBE32(e.buf, static_cast<uint32_t>(runs.size()));
  for (const auto& [c, len] : runs) {
    for (int b = cb - 1; b >= 0; --b) {
      e.buf.push_back(
          static_cast<char>((static_cast<uint64_t>(c) >> (b * 8)) & 0xFF));
    }
    AppendBE32(e.buf, len);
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

EncodedCol EncBitmap(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.empty()) {
    return {};
  }
  int64_t mn = vals.front(), mx = vals.front();
  for (int64_t v : vals) {
    mn = std::min(mn, v);
    mx = std::max(mx, v);
  }
  // Exact region size: the two boundary values plus a full-column bitmap.
  if (16 + ((vals.size() + 7) / 8) > budget) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kBitmap;
  e.param = 0;
  AppendI64(e.buf, mx);  // "true" = max value
  AppendI64(e.buf, mn);
  const size_t bytes = (vals.size() + 7) / 8;
  e.buf.insert(e.buf.end(), bytes, '\0');
  for (size_t i = 0; i < vals.size(); ++i) {
    if (vals[i] == mx) {
      e.buf[16 + (i / 8)] =
          static_cast<char>(e.buf[16 + (i / 8)] | (0x80 >> (i & 7)));
    }
  }
  return e;
}

// Word-Aligned Hybrid bitmap (scheme 46): kBitmap's two-value contract with
// lexicographic, the same order std::string_view and StrPredicate compare
// in) and each code = the rank of its value. Equal size to kDict, but range
// predicates collapse to a code window: VarcharRegionMatchCount binary-
// searches the window bounds once and then scans codes -- no per-query
// dictionary evaluation or pass table.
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

// Front coding (incremental/prefix encoding): each value stores only the
// suffix after the prefix shared with the previous value in row order, plus
// periodic restart entries that store the full string. Wins on sorted
// sequences and on prefix-heavy strings (URLs, paths, hierarchical IDs,
// timestamp strings) where FSST's substring mining has nothing to grip and
// DICT hits its code cap; degenerates to PLAIN's exact size (plen 0 means
// the 4B entry header duplicates PLAIN's 4B length prefix) when nothing
// is shared.
//   Region layout:
//     [nrestart u16 BE][stream_len u32 BE]
//     [restart u32 BE x nrestart]   stream offsets of the full-string entries
//     [entry stream: {plen u16 BE}{slen u16 BE}{suffix bytes}] x n
//   value_i = prev_value[0..plen) + suffix; entries at i % restart_every == 0
//   carry plen = 0. param = restart_every, bit 15 set when the sequence is
//   non-decreasing (the predicate kernels then answer EQ/order counts by
//   compressed-domain binary search; the sequential walk stays available for
//   any shape). Strings over 65535 bytes (slen u16 cap; the memtable caps
//   varchars at 64 KiB) leave the scheme infeasible.
EncodedCol EncFrontCodeStr(const std::vector<std::string_view>& sv,
                           uint32_t restart_every) {
  EncodedCol e;
  e.scheme = Scheme::kFrontCode;
  if (restart_every == 0 || restart_every > 1024) {
    return {};
  }
  const auto n = static_cast<uint32_t>(sv.size());
  if (n == 0) {
    e.param = restart_every;
    AppendBE16(e.buf, 0);  // nrestart
    AppendBE32(e.buf, 0);  // stream_len
    return e;
  }
  std::vector<char> entries;
  std::vector<uint32_t> restarts;
  restarts.reserve((n + restart_every - 1) / restart_every);
  std::string prev;
  // The 64 KiB worst-case is rare; let the string grow to the actual shared
  // prefix instead of allocating the maximum for every column block.
  // prev.reserve(65536);
  bool sorted = true;
  for (uint32_t i = 0; i < n; ++i) {
    const std::string_view s = sv[i];
    if (s.size() > 65535) {
      return {};
    }
    if (s < std::string_view(prev)) {
      sorted = false;
    }
    uint32_t plen = 0;
    if (i % restart_every != 0) {
      // Shared bytes with the previous value, capped at the u16 plen field.
      // std::mismatch stops at the shorter range, so common <= prev.size().
      const size_t common = static_cast<size_t>(
          std::mismatch(s.begin(), s.end(), prev.begin(), prev.end()).first -
          s.begin());
      plen = static_cast<uint32_t>(std::min<size_t>(common, 65535));
    }
    const uint32_t slen = static_cast<uint32_t>(s.size()) - plen;
    if (i % restart_every == 0) {
      restarts.push_back(static_cast<uint32_t>(entries.size()));
    }
    AppendBE16(entries, static_cast<uint16_t>(plen));
    AppendBE16(entries, static_cast<uint16_t>(slen));
    entries.insert(entries.end(), s.begin() + plen, s.end());
    prev.assign(s.begin(), s.end());
  }
  // stream_len and the restart offsets are u32, nrestart is u16: an input
  // whose entries exceed 4 GiB (65535 x 65535-byte strings does) or whose
  // restart count exceeds 64 K would wrap the fields and emit a
  // self-inconsistent region. Fail the encode instead.
  if (entries.size() > UINT32_MAX || restarts.size() > UINT16_MAX) {
    return {};
  }
  e.param = restart_every | (sorted ? 0x8000U : 0U);
  AppendBE16(e.buf, static_cast<uint16_t>(restarts.size()));
  AppendBE32(e.buf, static_cast<uint32_t>(entries.size()));
  for (uint32_t off : restarts) {
    AppendBE32(e.buf, off);
  }
  e.buf.insert(e.buf.end(), entries.begin(), entries.end());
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

EncodedCol EncBp128I64(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.empty() || vals.size() > PaxChunk::kRowGroupSize) {
    return {};
  }
  const uint32_t blocks =
      (static_cast<uint32_t>(vals.size()) + kBp128BlockRows - 1) /
      kBp128BlockRows;
  std::vector<int64_t> minima(blocks);
  std::vector<int64_t> maxima(blocks);
  std::vector<platform::Int128> sums(blocks, 0);
  std::vector<uint32_t> widths(blocks, 0);
  for (uint32_t block = 0; block < blocks; ++block) {
    const size_t start = static_cast<size_t>(block) * kBp128BlockRows;
    const size_t end = std::min(vals.size(), start + kBp128BlockRows);
    int64_t minimum = vals[start];
    int64_t maximum = vals[start];
    platform::Int128 sum = 0;
    for (size_t row = start; row < end; ++row) {
      minimum = std::min(minimum, vals[row]);
      maximum = std::max(maximum, vals[row]);
      sum += vals[row];
    }
    minima[block] = minimum;
    maxima[block] = maximum;
    sums[block] = sum;
    widths[block] = static_cast<uint32_t>(BitsNeeded(
        static_cast<uint64_t>(maximum) - static_cast<uint64_t>(minimum)));
  }

  // Exact region size: per-block metadata (min, max, 128-bit sum, width)
  // plus one packed stream per block. Widths are known from the block scan.
  {
    size_t exact = static_cast<size_t>(blocks) * kBp128MetadataBytes;
    for (uint32_t block = 0; block < blocks; ++block) {
      const size_t start = static_cast<size_t>(block) * kBp128BlockRows;
      const size_t end = std::min(vals.size(), start + kBp128BlockRows);
      exact +=
          ((end - start) * widths[block] + 7) / 8;  // AppendPackBits rounds up
    }
    if (exact > budget) {
      return {};
    }
  }
  EncodedCol encoded;
  encoded.scheme = Scheme::kBp128;
  encoded.param = blocks;
  encoded.buf.reserve((static_cast<size_t>(blocks) * kBp128MetadataBytes) +
                      vals.size());
  for (uint32_t block = 0; block < blocks; ++block) {
    AppendBE64(encoded.buf, static_cast<uint64_t>(minima[block]));
    AppendBE64(encoded.buf, static_cast<uint64_t>(maxima[block]));
    const auto sum_bits = static_cast<platform::UInt128>(sums[block]);
    AppendBE64(encoded.buf, static_cast<uint64_t>(sum_bits >> 64));
    AppendBE64(encoded.buf, static_cast<uint64_t>(sum_bits));
    encoded.buf.push_back(static_cast<char>(widths[block]));
  }
  for (uint32_t block = 0; block < blocks; ++block) {
    const size_t start = static_cast<size_t>(block) * kBp128BlockRows;
    const size_t end = std::min(vals.size(), start + kBp128BlockRows);
    std::vector<uint64_t> offsets;
    offsets.reserve(end - start);
    for (size_t row = start; row < end; ++row) {
      offsets.push_back(static_cast<uint64_t>(vals[row]) -
                        static_cast<uint64_t>(minima[block]));
    }
    AppendPackBits(encoded.buf, offsets, static_cast<int>(widths[block]));
  }
  return encoded;
}

// --- Generic cascaded composites (schemes 24-26) -----------------------------
// BtrBlocks-style recursive compression: a composite's substreams (RLE value
// and length lists, dictionary code streams, frequency exceptions) are each
// stored as an ordinary self-contained inner region, so the leaf schemes keep
// one canonical byte format and the readers recurse exactly once.
//
// EncodeInnerI64 re-runs the leaf chooser on a substream and returns the
// smallest encoding. Empty input yields an empty region (callers treat that
// as infeasible -- a composite with no substream is meaningless).

EncodedCol EncodeInnerI64(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.empty()) {
    return {};
  }
  if (vals.size() == 1) {
    EncodedCol plain;
    plain.scheme = Scheme::kPlain;
    const uint64_t be = htobe64(static_cast<uint64_t>(vals.front()));
    plain.buf.resize(sizeof(be));
    std::memcpy(plain.buf.data(), &be, sizeof(be));
    return plain;
  }

  const bool all_same =
      std::all_of(vals.begin(), vals.end(),
                  [&](int64_t value) { return value == vals[0]; });
  if (all_same) {
    return EncConstI64(vals.front());
  }

  const size_t plain_size = vals.size() * 8;
  size_t best_size = plain_size;
  EncodedCol best;
  auto consider = [&](EncodedCol candidate) {
    if (!candidate.buf.empty() && candidate.buf.size() < best_size) {
      best_size = candidate.buf.size();
      best = std::move(candidate);
    }
  };
  consider(EncRleI64(vals, budget));
  consider(EncForBA(vals, budget));
  consider(EncDictI64(vals, budget));
  consider(EncBitWeaveI64(vals, budget));
  if (!best.buf.empty()) {
    return best;
  }

  best.scheme = Scheme::kPlain;
  best.buf.resize(plain_size);
  char* wp = best.buf.data();
  for (int64_t value : vals) {
    const uint64_t be = htobe64(static_cast<uint64_t>(value));
    std::memcpy(wp, &be, sizeof(be));
    wp += sizeof(be);
  }
  return best;
}

// Frequency encoding (kFreq): dominant value + exception bitmap + inner-
// encoded exception list. Wins on skewed columns where one value dominates
// but more than two distinct values exist (kBitmap's niche) -- exceptions
// are stored once each in a self-contained region instead of inflating a
// dictionary.
//   [top i64 BE][inner_scheme u8][inner_param u32 BE][nexc u16 BE]
//   [bitmap ceil(n/8) B MSB-first][inner region: nexc values, row order]
//   param = nexc.
EncodedCol EncFreqI64(const std::vector<int64_t>& vals, size_t budget) {
  const auto n = static_cast<uint32_t>(vals.size());
  if (n == 0) {
    return {};
  }
  // Mode via a flat open-addressed count table: distinct is already profiled
  // small for dict-family columns, but FREQ is also profitable on long tails,
  // so there is no distinct cap here beyond the u16 exception field. The flat
  // table avoids one heap node per value that std::unordered_map allocated on
  // every row group of every skewed column. The table itself is a
  // thread_local reused across attempts: ResetFor re-establishes the same
  // capacity contract the constructor gave without re-allocating.
  thread_local FlatMapI64 freq(0);
  freq.ResetFor(vals.size());
  int64_t top = vals.front();
  uint32_t top_cnt = 0;
  for (int64_t v : vals) {
    uint64_t* slot = freq.Find(v);
    uint32_t c = 0;
    if (slot == nullptr) {
      c = 1;
      freq.InsertNew(v, 1);
    } else {
      c = static_cast<uint32_t>(++*slot);
    }
    if (c > top_cnt) {
      top_cnt = c;
      top = v;
    }
  }
  const uint64_t nexc = static_cast<uint64_t>(n) - top_cnt;
  if (nexc == 0 || nexc > UINT16_MAX) {
    return {};  // 0 exceptions: kConst wins
  }
  // Floor on the region: 8B top + scheme/param/nexc header + a full-column
  // bitmap, so a long-tail column is retired before the exception list and its
  // inner encode are built.
  const size_t stride = (n + 7) / 8;
  if (15 + stride > budget) {
    return {};
  }
  thread_local std::vector<int64_t> exc;
  exc.clear();
  exc.reserve(nexc);
  for (int64_t v : vals) {
    if (v != top) {
      exc.push_back(v);
    }
  }
  // The inner budget tightens by the committed 15-byte header + bitmap: an
  // inner region past the remainder pushes the total over budget, and an
  // over-budget candidate can never win the budgeted cascade (its cost
  // exceeds prune_cost, the incumbent the budget derives from). Forced-scheme
  // calls run with no budget, so this retires losing work only.
  EncodedCol inner = EncodeInnerI64(exc, budget - 15 - stride);
  if (inner.buf.empty()) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kFreq;
  e.param = static_cast<uint32_t>(nexc);
  AppendI64(e.buf, top);
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(inner.scheme)));
  AppendBE32(e.buf, inner.param);
  AppendBE16(e.buf, static_cast<uint16_t>(nexc));
  const size_t bmp_off = e.buf.size();
  e.buf.insert(e.buf.end(), (n + 7) / 8, '\0');
  for (uint32_t i = 0; i < n; ++i) {
    if (vals[i] == top) {
      e.buf[bmp_off + (i >> 3)] =
          static_cast<char>(e.buf[bmp_off + (i >> 3)] | (0x80 >> (i & 7)));
    }
  }
  e.buf.insert(e.buf.end(), inner.buf.begin(), inner.buf.end());
  return e;
}

// Top-K frequency encoding (kTopk): the K=15 most frequent distinct values
// ("hot") stored ascending with an exact per-slot count, one NIBBLE per row
// (code = rank of the value among the hot set, 15 = exception sentinel), and
// the exceptions in a self-contained inner region. kFreq generalized to a
// hot HEAD -- the shape a dictionary family scheme cannot afford (d in the
// hundreds costs 10B/entry) but a zipf tail still concentrates into 15 slots
// covering most rows at 4 bits each. No exception bitmap: the sentinel code
// marks the exception rows, so the nibble stream alone decides hot vs cold.
// The inline frequency table is verified by ValidateWalk for integrity;
// COUNT/SUM compressed-domain folds walk the nibble stream once to build
// the live histogram rather than trusting the stored counts directly.
//   [d u16 BE][nexc u16 BE][hot 15 x 8B BE ascending, slots >= d zero]
//   [freq 15 x u16 BE, freq[c] >= 1 for c < d, 0 above]
//   [ischeme u8][iparam u32 BE]
//   [nibbles ceil(n/2) B MSB-nibble-first: codes 0..d-1 hot, 15 exception]
//   [inner region: nexc exception values in row order; omitted at nexc==0]
//   param = nexc.
EncodedCol EncTopKI64(const std::vector<int64_t>& vals, size_t budget) {
  const auto n = static_cast<uint32_t>(vals.size());
  constexpr uint32_t kHot = 15;
  if (n < 2 || n > PaxChunk::kRowGroupSize) {
    return {};
  }
  // Floor before the frequency pass: header + hot/freq tables + the nibble
  // plane are committed on every emission, so a budget below them retires
  // the candidate before a single value is hashed (same strict cut the
  // post-select check makes, hence the same winner).
  constexpr size_t kTopkHeaderEarly = 2 + 2 + (15 * 8) + (15 * 2) + 1 + 4;
  if (kTopkHeaderEarly + ((static_cast<size_t>(n) + 1) / 2) > budget) {
    return {};
  }
  thread_local FlatMapI64 freq(0);
  freq.ResetFor(n);
  // Distinct values in first-appearance order: `ord` breaks count ties
  // deterministically (stable under hash-seed and iteration-order changes,
  // matching EncDictI64's first-appearance code assignment).
  thread_local std::vector<int64_t> seen;
  seen.clear();
  seen.reserve(64);
  for (int64_t v : vals) {
    uint64_t* slot = freq.Find(v);
    if (slot == nullptr) {
      freq.InsertNew(v, 1);
      seen.push_back(v);
    } else {
      ++*slot;
    }
  }
  if (seen.size() < 2) {
    return {};  // all-equal: kConst's, not a "top" of any
  }
  struct HotCand {
    uint32_t cnt;
    uint32_t ord;
    int64_t v;
  };
  thread_local std::vector<HotCand> cands;
  cands.clear();
  cands.reserve(seen.size());
  for (uint32_t i = 0; i < seen.size(); ++i) {
    cands.push_back(HotCand{.cnt = static_cast<uint32_t>(*freq.Find(seen[i])),
                            .ord = i,
                            .v = seen[i]});
  }
  // Count desc, then first appearance asc. Only the hot window is consulted
  // below (everything past the first kHot candidates is dead), so a bounded
  // heap-select plus a 15-element sort produces the identical top-15 in
  // O(d + k^2) instead of a full O(d log d) introsort over up to 1024
  // candidates.
  const auto hot_cmp = [](const HotCand& a, const HotCand& b) {
    if (a.cnt != b.cnt) {
      return a.cnt > b.cnt;
    }
    return a.ord < b.ord;
  };
  if (cands.size() > kHot) {
    std::partial_sort(cands.begin(), cands.begin() + kHot, cands.end(),
                      hot_cmp);
  } else {
    std::sort(cands.begin(), cands.end(), hot_cmp);
  }
  const uint32_t d = static_cast<uint32_t>(
      std::min<size_t>(cands.size(), kHot));  // hot slots on the wire
  uint64_t cov = 0;
  for (uint32_t c = 0; c < d; ++c) {
    cov += cands[c].cnt;
  }
  // Head gate: below two thirds of the block the dead half of the nibble
  // plane plus an O(nexc) tail evaluation behind every range fold make the
  // region exception payload with a dead hot table -- a uniform-30 column
  // sits at ~52% and must not emit (the dictionary family wins size AND
  // range on it). The closed-form kernels are only honest above this line.
  if (cov * 3 <= static_cast<uint64_t>(n) * 2) {
    return {};
  }
  const uint64_t nexc = static_cast<uint64_t>(n) - cov;
  if (nexc > UINT16_MAX) {
    return {};  // header cap, same as kFreq
  }
  // Floor on the region: 159B of hot/freq/nexc/inner-scheme header + the
  // nibble stream.
  constexpr size_t kTopkHeader = 2 + 2 + (15 * 8) + (15 * 2) + 1 + 4;  // 159
  if (kTopkHeader + ((static_cast<size_t>(n) + 1) / 2) > budget) {
    return {};
  }
  // Ascending hot order => code = rank => range predicates fold as one
  // contiguous code window (kOpDict/kHuffDict convention).
  std::sort(cands.begin(), cands.begin() + d,
            [](const HotCand& a, const HotCand& b) { return a.v < b.v; });
  FlatMapI64 code_of(static_cast<size_t>(kHot) * 2);
  for (uint32_t c = 0; c < d; ++c) {
    code_of.InsertNew(cands[c].v, c);
  }
  const auto nexc32 = static_cast<uint32_t>(nexc);
  thread_local std::vector<int64_t> exc;
  exc.clear();
  if (nexc32 > 0) {
    exc.reserve(nexc32);
  }
  EncodedCol e;
  e.buf.reserve(kTopkHeader + ((static_cast<size_t>(n) + 1) / 2) +
                (static_cast<size_t>(nexc32) * 8));
  AppendBE16(e.buf, static_cast<uint16_t>(d));
  AppendBE16(e.buf, static_cast<uint16_t>(nexc));
  for (uint32_t c = 0; c < kHot; ++c) {
    AppendI64(e.buf, c < d ? cands[c].v : 0);
  }
  for (uint32_t c = 0; c < kHot; ++c) {
    AppendBE16(e.buf, c < d ? static_cast<uint16_t>(cands[c].cnt) : 0);
  }
  const size_t ischeme_off = e.buf.size();
  e.buf.insert(e.buf.end(), 5, '\0');  // [ischeme u8][iparam u32], filled below
  const size_t nib_off = e.buf.size();
  e.buf.insert(e.buf.end(), (static_cast<size_t>(n) + 1) / 2, '\0');
  for (uint32_t i = 0; i < n; ++i) {
    const uint64_t* slot = code_of.Find(vals[i]);
    const uint64_t code = slot != nullptr ? *slot : 15;
    if (slot == nullptr) {
      exc.push_back(vals[i]);
    }
    const auto byte = static_cast<uint8_t>(e.buf[nib_off + (i >> 1)]);
    e.buf[nib_off + (i >> 1)] = static_cast<char>(
        (i & 1) == 0 ? (byte & 0x0F) | static_cast<uint8_t>(code << 4)
                     : (byte & 0xF0) | static_cast<uint8_t>(code));
  }
  if (nexc32 > 0) {
    // The inner budget tightens by the committed region so far (header +
    // hot table + nibble plane): an inner region past the remainder pushes
    // the total over budget, and an over-budget candidate can never win the
    // budgeted cascade. Forced-scheme calls run with no budget.
    if (e.buf.size() + 8 > budget) {
      return {};
    }
    EncodedCol inner = EncodeInnerI64(exc, budget - e.buf.size());
    if (inner.buf.empty()) {
      return {};
    }
    e.buf[ischeme_off] = static_cast<char>(static_cast<uint8_t>(inner.scheme));
    const uint32_t be = htobe32(inner.param);
    std::memcpy(e.buf.data() + ischeme_off + 1, &be, sizeof(be));
    e.buf.insert(e.buf.end(), inner.buf.begin(), inner.buf.end());
  } else {
    e.buf[ischeme_off] = 0;  // kPlain: no inner bytes exist to decode
  }
  e.scheme = Scheme::kTopk;
  e.param = nexc32;
  return e;
}

// Exact arithmetic-progression model (kArith): a + i*d with a u16-capped
// exception list. The LECO-family linear model with EXACT-model enforcement:
// rows off the line are stored verbatim in an inner region, so the on-line
// part answers predicates as a closed-form index window, EQ as one candidate
// index, and SUM as n*a + d*n(n-1)/2 -- capabilities no delta scheme offers
// without materializing the prefix. Wins on fixed-rate clocks, sequence
// columns, and ramps with rare outliers (kDeltaBitweave's dd == 0 input).
//   [a i64 BE][d i64 BE][ischeme u8][iparam u32 BE][nexc u16 BE]
//   [bitmap ceil(n/8) B MSB-first: bit i = 1 iff row i is on-line]
//   [inner region: nexc exception values in row order; omitted at nexc==0]
//   param = nexc.
// Applicability: d is the MODE of the consecutive differences (anchored at
// the first run of that step, so ramps may start mid-block), and the line
// must cover at least HALF the block -- below that, delta schemes win on
// size anyway and the region would be exception payload with a dead model.
// d == 0 always bails: identical bytes to kFreq (minus the dead d field)
// and kConst owns the all-same case.
EncodedCol EncArithI64(const std::vector<int64_t>& vals, size_t budget) {
  const auto n = static_cast<uint32_t>(vals.size());
  if (n < 2) {
    return {};
  }
  if (n > 2) {
    const uint64_t step =
        static_cast<uint64_t>(vals[1]) - static_cast<uint64_t>(vals[0]);
    bool exact = step != 0;
    for (uint32_t i = 1; exact && i < n; ++i) {
      exact =
          static_cast<uint64_t>(vals[i]) - static_cast<uint64_t>(vals[i - 1]) ==
          step;
    }
    if (exact) {
      EncodedCol e;
      e.scheme = Scheme::kArith;
      e.param = 0;
      AppendI64(e.buf, vals[0]);
      AppendI64(e.buf, static_cast<int64_t>(step));
      e.buf.push_back(static_cast<char>(Scheme::kConst));
      AppendBE32(e.buf, 0);
      AppendBE16(e.buf, 0);
      const size_t bitmap_bytes = (static_cast<size_t>(n) + 7) / 8;
      e.buf.resize(e.buf.size() + bitmap_bytes, static_cast<char>(0xFF));
      if ((n & 7U) != 0) {
        e.buf.back() = static_cast<char>(0xFFU << (8U - (n & 7U)));
      }
      return e;
    }
  }
  // Wrapping u64 model arithmetic: a + i*d for extreme inputs wraps instead
  // of invoking signed-overflow UB, and the decoder mirrors it exactly.
  // Flat open-addressed counts instead of std::unordered_map: the mode scan
  // visits every diff of every row group, and the node-per-key map paid an
  // allocation on each new step value. The mode selection reads only the
  // running counts in row order (strict '>'), never iteration order, so any
  // map with the same upsert semantics yields the same mode_d/mode_cnt.
  thread_local FlatMapI64 diff_freq(0);
  diff_freq.ResetFor(n);
  uint64_t mode_d = 0;
  uint32_t mode_cnt = 0;
  for (uint32_t i = 0; i + 1 < n; ++i) {
    const uint64_t di =
        static_cast<uint64_t>(vals[i + 1]) - static_cast<uint64_t>(vals[i]);
    if (di == 0) {
      continue;  // constant step is kFreq/kConst territory
    }
    uint64_t* slot = diff_freq.Find(static_cast<int64_t>(di));
    uint32_t c = 0;
    if (slot == nullptr) {
      c = 1;
      diff_freq.InsertNew(static_cast<int64_t>(di), 1);
    } else {
      c = static_cast<uint32_t>(++*slot);
    }
    if (c > mode_cnt) {
      mode_cnt = c;
      mode_d = di;
    }
  }
  // Fewer than two occurrences of one step cannot put >= 2 consecutive
  // rows on a line: nothing worth modeling.
  if (mode_cnt < 2) {
    return {};
  }
  // Anchor on the first run of the modal step: on-line rows are i with
  // v_i == a + i*d, and a run starting at j fixes a = vals[j] - j*d.
  size_t j = 0;
  while (j + 1 < n &&
         static_cast<uint64_t>(vals[j + 1]) - static_cast<uint64_t>(vals[j]) !=
             mode_d) {
    ++j;
  }
  const uint64_t a =
      static_cast<uint64_t>(vals[j]) - (static_cast<uint64_t>(j) * mode_d);
  uint32_t nexc = 0;
  for (uint32_t i = 0; i < n; ++i) {
    if (static_cast<uint64_t>(vals[i]) !=
        a + (static_cast<uint64_t>(i) * mode_d)) {
      ++nexc;
    }
  }
  // Applicability gate: the model must explain the majority of rows.
  if (nexc * 2 >= n) {
    return {};
  }
  if (nexc > UINT16_MAX) {
    return {};  // header cap, same as kFreq
  }
  thread_local std::vector<int64_t> exc;
  exc.clear();
  exc.reserve(nexc);
  for (uint32_t i = 0; i < n; ++i) {
    if (static_cast<uint64_t>(vals[i]) !=
        a + (static_cast<uint64_t>(i) * mode_d)) {
      exc.push_back(vals[i]);
    }
  }
  EncodedCol inner;
  inner.scheme = Scheme::kConst;  // nexc == 0: no inner region at all
  if (nexc > 0) {
    inner = EncodeInnerI64(exc, budget);
    if (inner.buf.empty()) {
      return {};
    }
  }
  EncodedCol e;
  e.scheme = Scheme::kArith;
  e.param = nexc;
  AppendI64(e.buf, static_cast<int64_t>(a));
  AppendI64(e.buf, static_cast<int64_t>(mode_d));
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(inner.scheme)));
  AppendBE32(e.buf, inner.param);
  AppendBE16(e.buf, static_cast<uint16_t>(nexc));
  const size_t bmp_off = e.buf.size();
  e.buf.insert(e.buf.end(), (static_cast<size_t>(n) + 7) / 8, '\0');
  for (uint32_t i = 0; i < n; ++i) {
    if (static_cast<uint64_t>(vals[i]) ==
        a + (static_cast<uint64_t>(i) * mode_d)) {
      e.buf[bmp_off + (i >> 3)] =
          static_cast<char>(e.buf[bmp_off + (i >> 3)] | (0x80 >> (i & 7)));
    }
  }
  e.buf.insert(e.buf.end(), inner.buf.begin(), inner.buf.end());
  return e;
}

// Piecewise-linear exact model (kPla): kArith's per-region line generalized
// to nseg variable-length lines. Wins where kArith bails at its
// majority-off-line gate: multi-rate series (slope changes, plateau+ramp
// mixes, sawtooth clocks) collapse to 20B per segment, and every predicate
// still folds to closed-form index windows -- O(nseg + nexc) per row group,
// no per-row evaluation. Segmentation follows the greedy maximal equal-step
// runs, then (1) runs shorter than 3 rows are absorbed into the preceding
// segment as exceptions (a lone outlier must not cost a 20B table entry)
// and (2) adjacent segments that end up collinear are merged -- without the
// merge, a noisy ramp splits at every absorbed outlier and nseg explodes.
// Gates: nseg >= 2 (a single line IS kArith; keeps the niches disjoint),
// nseg <= n/4 (average span >= 4 rows or the table cannot amortize),
// nexc*2 < n (the model must explain the majority, mirroring kArith).
//   [nseg u16 BE][nseg x (first i64 BE, d i64 BE, end u32 BE)]
//   [ischeme u8][iparam u32 BE][nexc u16 BE]
//   [bitmap ceil(n/8) B MSB-first: bit i = 1 iff row i is on-line]
//   [inner region: nexc exception values in row order; omitted at nexc==0]
//   param = nseg. `end` is exclusive and spans exception rows too; the
//   bitmap, not the table, decides on-line.
EncodedCol EncPlaI64(const std::vector<int64_t>& vals, size_t budget) {
  const auto n = static_cast<uint32_t>(vals.size());
  if (n < 8) {
    return {};
  }
  // Wrapping u64 diffs: the model arithmetic is two's-complement (kArith's
  // convention), so a wrapping sequence is still one exact run.
  struct PlaRun {
    uint32_t start;
    uint32_t end;  // exclusive, from the greedy pass
    uint64_t first;
    uint64_t d;
  };
  std::vector<PlaRun> runs;
  runs.reserve(n);
  for (uint32_t i = 0; i < n;) {
    const auto first = static_cast<uint64_t>(vals[i]);
    uint64_t d = 0;
    uint32_t j = i + 1;
    if (j < n) {
      d = static_cast<uint64_t>(vals[j]) - first;
      ++j;
      while (j < n && static_cast<uint64_t>(vals[j]) -
                              static_cast<uint64_t>(vals[j - 1]) ==
                          d) {
        ++j;
      }
    }
    runs.push_back(PlaRun{.start = i, .end = j, .first = first, .d = d});
    i = j;
  }
  // Short-run absorption + collinear merge in one pass over the kept runs.
  // A kept run's `end` extends over absorbed spans (those rows become
  // exceptions via the bitmap); `first`/`d` stay anchored at the run start,
  // so kept-run rows remain exactly on-line.
  std::vector<PlaRun> kept;
  kept.reserve(runs.size());
  for (const PlaRun& run : runs) {
    if (run.end - run.start < 3 && !kept.empty()) {
      kept.back().end = run.end;  // absorbed: <= 2 exception rows
      continue;
    }
    // Merge into the previous kept segment when collinear with a shared
    // junction point: same step AND the junction row lies on the previous
    // line (then every on-line row here lies on it too).
    if (!kept.empty()) {
      PlaRun& prev = kept.back();
      const uint64_t junction =
          prev.first + (static_cast<uint64_t>(run.start - prev.start) * prev.d);
      if (prev.d == run.d && junction == run.first) {
        prev.end = run.end;
        continue;
      }
    }
    kept.push_back(run);
  }
  const auto nseg = static_cast<uint32_t>(kept.size());
  if (nseg < 2 || nseg > UINT16_MAX || nseg > n / 4) {
    return {};
  }
  // One cursor walk classifies every row: on-line (bitmap bit set) or an
  // exception. Kept starts are non-decreasing and tile [0, n] through the
  // extended ends, so the cursor advances monotonically.
  std::vector<uint8_t> bmp((static_cast<size_t>(n) + 7) / 8, 0);
  std::vector<int64_t> exc;
  exc.reserve(n / 16);
  {
    size_t j = 0;
    uint32_t start = 0;
    for (uint32_t i = 0; i < n; ++i) {
      while (i >= kept[j].end) {
        start = kept[j].end;
        ++j;
      }
      const auto model = static_cast<int64_t>(
          kept[j].first + (static_cast<uint64_t>(i - start) * kept[j].d));
      if (vals[i] == model) {
        bmp[i >> 3] = static_cast<uint8_t>(bmp[i >> 3] | (0x80 >> (i & 7)));
      } else {
        exc.push_back(vals[i]);
      }
    }
  }
  const auto nexc = static_cast<uint32_t>(exc.size());
  if (nexc * 2U >= n || nexc > UINT16_MAX) {
    return {};
  }
  EncodedCol inner;
  inner.scheme = Scheme::kConst;  // nexc == 0: no inner region at all
  if (nexc > 0) {
    inner = EncodeInnerI64(exc, budget);
    if (inner.buf.empty()) {
      return {};
    }
  }
  EncodedCol e;
  e.scheme = Scheme::kPla;
  e.param = nseg;
  AppendBE16(e.buf, static_cast<uint16_t>(nseg));
  for (const PlaRun& seg : kept) {
    AppendI64(e.buf, static_cast<int64_t>(seg.first));
    AppendI64(e.buf, static_cast<int64_t>(seg.d));
    AppendBE32(e.buf, seg.end);
  }
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(inner.scheme)));
  AppendBE32(e.buf, inner.param);
  AppendBE16(e.buf, static_cast<uint16_t>(nexc));
  e.buf.insert(e.buf.end(), reinterpret_cast<const char*>(bmp.data()),
               reinterpret_cast<const char*>(bmp.data()) + bmp.size());
  e.buf.insert(e.buf.end(), inner.buf.begin(), inner.buf.end());
  return e;
}

// Modular affine exact model (kMod): v_i = (a + b*i) mod m on every on-model
// row, kArith's exception envelope (bitmap + inner region) around it. The
// wire format and encoder gate are pinned by Scheme::kMod's enum comment.
// Candidate moduli come from opposite-sign diff pairs: consecutive on-model
// rows differ by +b or by b - m (one wrap), so any positive/negative diff
// pair fixes m = pos - neg and b = pos exactly. The first kModMaxDistinct
// distinct diffs are kept and every opposite-sign pair among them becomes a
// candidate (deduped, capped); each candidate is verified by one add-and-wrap
// walk and the fewest-exception wrapped candidate wins. Gates: n >= 8, every
// value non-negative, m in [2, 2^63], nexc*2 < n (kArith's majority-on-model
// rule), and at least one ON-MODEL wrap -- a wrap-free window is exactly
// kArith's affine sequence and must stay its niche.
EncodedCol EncModI64(const std::vector<int64_t>& vals, size_t budget) {
  constexpr size_t kModMaxDistinct = 16;
  constexpr size_t kModMaxCandidates = 8;
  const auto n = static_cast<uint32_t>(vals.size());
  if (n < 8) {
    return {};
  }
  // Region floor: a/b/m (3x8B) + ischeme/iparam/nexc (7B) + the on-model
  // bitmap; exceptions only add. Under-budget candidates are retired before
  // the per-candidate walks.
  if (31 + ((static_cast<size_t>(n) + 7) / 8) > budget) {
    return {};
  }
  for (int64_t v : vals) {
    if (v < 0) {
      return {};
    }
  }
  std::array<int64_t, kModMaxDistinct> distinct{};
  size_t ndistinct = 0;
  for (uint32_t i = 0; i + 1 < n && ndistinct < kModMaxDistinct; ++i) {
    const auto di = static_cast<int64_t>(static_cast<uint64_t>(vals[i + 1]) -
                                         static_cast<uint64_t>(vals[i]));
    bool seen = false;
    for (size_t j = 0; j < ndistinct && !seen; ++j) {
      seen = distinct[j] == di;
    }
    if (!seen) {
      distinct[ndistinct++] = di;
    }
  }
  struct ModCand {
    uint64_t b;
    uint64_t m;
  };
  std::array<ModCand, kModMaxCandidates> cands{};
  size_t ncands = 0;
  for (size_t p = 0; p < ndistinct && ncands < kModMaxCandidates; ++p) {
    if (distinct[p] <= 0) {
      continue;
    }
    const auto dp = static_cast<uint64_t>(distinct[p]);
    for (size_t q = 0; q < ndistinct && ncands < kModMaxCandidates; ++q) {
      if (distinct[q] >= 0) {
        continue;
      }
      const uint64_t m = dp - static_cast<uint64_t>(distinct[q]);
      // b < m holds structurally (q < 0), but the u64 subtraction can wrap
      // for extreme pairs; reject anything outside the storable range.
      if (m < 2 || m > (UINT64_C(1) << 63)) {
        continue;
      }
      bool dup = false;
      for (size_t c = 0; c < ncands && !dup; ++c) {
        dup = cands[c].b == dp && cands[c].m == m;
      }
      if (dup) {
        continue;
      }
      cands[ncands].b = dp;
      cands[ncands].m = m;
      ++ncands;
    }
  }
  uint32_t best_exc = UINT32_MAX;
  uint64_t best_a = 0;
  uint64_t best_b = 0;
  uint64_t best_m = 0;
  for (size_t c = 0; c < ncands; ++c) {
    const uint64_t b = cands[c].b;
    const uint64_t m = cands[c].m;
    // The phase `a` is (vals[j] - b*j) mod m for ANY on-model row j; row 0
    // is often an exception itself (a bumped head), so try a handful of
    // early anchors and keep the fewest-exception phase per candidate.
    for (uint32_t anchor = 0; anchor < 4 && anchor < n; ++anchor) {
      const uint64_t a =
          (static_cast<uint64_t>(vals[anchor]) + m -
           static_cast<uint64_t>(static_cast<platform::UInt128>(b) * anchor %
                                 static_cast<platform::UInt128>(m))) %
          m;
      // The model trajectory is a, a+b, a+2b, ... with one conditional
      // subtract per step, so `cur` is strictly increasing until it first
      // reaches m and can only wrap after that. If even a + b*(n-1) never
      // reaches m, cur rises over the whole window and the wrapped verdict
      // -- the only path into `best` -- can never fire, so this anchor's
      // walk would be discarded no matter what exception count it posted.
      // Skip the walk; `best` stays byte-identical.
      if (static_cast<platform::UInt128>(a) +
              (static_cast<platform::UInt128>(b) * (n - 1)) <
          static_cast<platform::UInt128>(m)) {
        continue;
      }
      uint32_t exc = 0;
      bool wrapped = false;
      bool prev_on = false;
      uint64_t prev_val = 0;
      uint64_t cur = a;
      // An anchor only wins by ending strictly below BOTH the majority gate
      // (best_exc * 2 < n) and the running best; once the live count crosses
      // that bound this (candidate, anchor) pair can no longer be selected,
      // so stop the scan. The stored best stays identical: a pair that
      // cannot win never updates it, and its wrapped-model verdict is only
      // consulted for selection.
      uint32_t exc_limit = n / 2U;
      exc_limit = std::min(best_exc, exc_limit);
      for (uint32_t i = 0; i < n; ++i) {
        const auto v = static_cast<uint64_t>(vals[i]);
        if (v == cur) {
          if (prev_on && cur < prev_val) {
            wrapped = true;
          }
          prev_on = true;
          prev_val = cur;
        } else {
          ++exc;
          prev_on = false;
          if (exc >= exc_limit) {
            break;
          }
        }
        cur += b;  // cur < m and b < m: one conditional subtract steps it
        if (cur >= m) {
          cur -= m;
        }
      }
      if (exc >= exc_limit) {
        continue;
      }
      if (wrapped && exc < best_exc) {
        best_exc = exc;
        best_a = a;
        best_b = b;
        best_m = m;
      }
      // A wrapped phase with zero exceptions is the global optimum (strict
      // '<' can never be beaten), so no further anchor can improve it.
      if (best_exc == 0) {
        break;
      }
    }
  }
  // The majority-on-model gate (kArith's) plus the header cap.
  if (best_exc == UINT32_MAX || best_exc * 2U >= n || best_exc > UINT16_MAX) {
    return {};
  }
  // Recollect the exception rows against the winning candidate.
  std::vector<int64_t> exc;
  exc.reserve(best_exc);
  uint64_t cur = best_a;
  for (uint32_t i = 0; i < n; ++i) {
    const auto v = static_cast<uint64_t>(vals[i]);
    if (v != cur) {
      exc.push_back(vals[i]);
    }
    cur += best_b;
    if (cur >= best_m) {
      cur -= best_m;
    }
  }
  EncodedCol inner;
  inner.scheme = Scheme::kConst;  // nexc == 0: no inner region at all
  if (best_exc > 0) {
    inner = EncodeInnerI64(exc, budget);
    if (inner.buf.empty()) {
      return {};
    }
  }
  EncodedCol e;
  e.scheme = Scheme::kMod;
  e.param = best_exc;
  AppendBE64(e.buf, best_a);
  AppendBE64(e.buf, best_b);
  AppendBE64(e.buf, best_m);
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(inner.scheme)));
  AppendBE32(e.buf, inner.param);
  AppendBE16(e.buf, static_cast<uint16_t>(best_exc));
  const size_t bmp_off = e.buf.size();
  e.buf.insert(e.buf.end(), (static_cast<size_t>(n) + 7) / 8, '\0');
  cur = best_a;
  for (uint32_t i = 0; i < n; ++i) {
    const auto v = static_cast<uint64_t>(vals[i]);
    if (v == cur) {
      e.buf[bmp_off + (i >> 3)] =
          static_cast<char>(e.buf[bmp_off + (i >> 3)] | (0x80 >> (i & 7)));
    }
    cur += best_b;
    if (cur >= best_m) {
      cur -= best_m;
    }
  }
  e.buf.insert(e.buf.end(), inner.buf.begin(), inner.buf.end());
  return e;
}

// Interleaved arithmetic lanes (kLane): the row-major interleave of K
// arithmetic progressions, kArith's exception envelope around the lane grid.
// Candidate lane counts 2..min(16, n/4) are each verified by one wrapped
// walk that aborts at the majority gate; the smallest estimated wire (the
// 16-bytes-per-lane plane plus a 2-bytes-per-exception inner estimate)
// wins, then the winner is collected and encoded for real. Gates: n >= 16,
// every lane carries at least 4 rows (nd <= n/4, so the per-lane header
// amortizes), and nexc * 2 < n (kArith's majority-on-model rule) -- below
// the gates the column belongs to kArith (nd == 1), the flat bit-packers
// (heavy noise), or the dictionary family (small alphabets).
EncodedCol EncLaneI64(const std::vector<int64_t>& vals, size_t budget) {
  const auto n = static_cast<uint32_t>(vals.size());
  if (n < 16) {
    return {};
  }
  // Region floor: the smallest shape is nd=2 (1B lane count + 2x16B
  // base/step pairs + 7B inner-scheme header) plus the on-model bitmap. A
  // budget under this can never fit any lane encoding, so the 2..nd_cap
  // walk sweep is skipped whole.
  if (1 + 32 + 7 + ((static_cast<size_t>(n) + 7) / 8) > budget) {
    return {};
  }
  const uint32_t nd_cap = std::min<uint32_t>(16, n / 4);
  uint32_t best_nd = 0;
  uint32_t best_exc = UINT32_MAX;
  uint32_t best_score = UINT32_MAX;
  std::array<uint64_t, 16> best_base{};
  std::array<uint64_t, 16> best_step{};
  // One wrapped lane walk for a compile-time lane count: the first ND rows
  // pin the bases, the next ND pin the steps, and the rest verify with the
  // per-lane state (base/step/cur) held in registers -- the historical
  // runtime-ND walk paid a tick array branch and a modulo per row for the
  // same arithmetic. exc == n/2 aborts exactly like the majority gate.
  auto lane_walk = [&](auto nd_tag, uint64_t* base_out, uint64_t* step_out) {
    constexpr uint32_t ND = decltype(nd_tag)::value;
    const auto* const v = reinterpret_cast<const uint64_t*>(vals.data());
    std::array<uint64_t, ND> base{};
    std::array<uint64_t, ND> step{};
    std::array<uint64_t, ND> cur{};
    for (uint32_t l = 0; l < ND; ++l) {
      base[l] = v[l];
      cur[l] = v[l];
    }
    for (uint32_t i = ND; i < 2 * ND; ++i) {
      const uint32_t l = i - ND;
      step[l] = v[i] - cur[l];
      cur[l] = v[i];
    }
    const uint32_t lim = (n + 1U) / 2U;
    uint32_t exc = 0;
#ifdef __AVX2__
    if constexpr ((ND & (ND - 1U)) == 0U && ND >= 4U) {
      // AVX2 block walk for power-of-two lane counts: one block covers one
      // tick of every lane (rows i..i+ND-1 map to lanes 0..ND-1), so the
      // model expectation is a whole-register cur+step and cur advances by
      // step unconditionally -- exactly the scalar body's update. The
      // majority-gate break is per-row in the scalar form; when a block
      // crosses `lim` the block is replayed scalar from its start so the
      // recorded exc (and the exact break point feeding the
      // exc*2 >= n scoring gate) stays identical to the historical walk.
      // ND == 2 keeps the scalar path: a 2x i64 block saves nothing over
      // the two scalar iterations it replaces.
      constexpr uint32_t R = ND / 4U;
      struct alignas(32) Avx2Vec {
        __m256i v;
      };
      std::array<Avx2Vec, R> cv{};
      std::array<Avx2Vec, R> sv{};
      for (uint32_t r = 0; r < R; ++r) {
        // The register state starts at the PINNING cursor, not the row
        // origin: the scalar walk's cur[] already advanced to v[ND..2ND)
        // (tick 1) while base[] still holds tick 0, so seeding cv from base
        // would run the whole block walk one tick behind the observation.
        cv[r].v = _mm256_loadu_si256(
            reinterpret_cast<const __m256i*>(cur.data() + (4U * r)));
        sv[r].v = _mm256_loadu_si256(
            reinterpret_cast<const __m256i*>(step.data() + (4U * r)));
      }
      uint32_t i = 2U * ND;
      bool crossed = false;
      for (; i + ND <= n; i += ND) {
        const uint32_t before = exc;
        std::array<Avx2Vec, R> ex{};
        uint32_t mism = 0;
        uint32_t b = i;
        for (uint32_t r = 0; r < R; ++r) {
          const __m256i vv =
              _mm256_loadu_si256(reinterpret_cast<const __m256i*>(v + b));
          ex[r].v = _mm256_add_epi64(cv[r].v, sv[r].v);
          // cmpeq is 1s on match; mismatches per 4-lane reg = 4 - popcount.
          const uint32_t m4 =
              static_cast<uint32_t>(_mm256_movemask_pd(
                  _mm256_castsi256_pd(_mm256_cmpeq_epi64(vv, ex[r].v)))) &
              0xFU;
          mism += 4U - static_cast<uint32_t>(__builtin_popcount(m4));
          b += 4U;
        }
        exc += mism;
        if (exc >= lim) {
          exc = before;
          crossed = true;
          break;
        }
        for (uint32_t r = 0; r < R; ++r) {
          cv[r] = ex[r];
        }
      }
      if (crossed) {
        // Replay the crossing block row by row from the last committed
        // state so the recorded exc lands exactly where the scalar walk
        // stops (exc == lim) and the cur bookkeeping stays identical.
        for (uint32_t r = 0; r < R; ++r) {
          _mm256_storeu_si256(reinterpret_cast<__m256i*>(cur.data() + (4U * r)),
                              cv[r].v);
        }
        uint32_t l = 0;
        for (uint32_t j = i; j < n; ++j) {
          const uint64_t exp = cur[l] + step[l];
          if (v[j] != exp) {
            ++exc;
            if (exc >= lim) {
              break;
            }
          }
          cur[l] = exp;
          if (++l == ND) {
            l = 0;
          }
        }
        std::copy(base.begin(), base.end(), base_out);
        std::copy(step.begin(), step.end(), step_out);
        return exc;
      }
      for (uint32_t r = 0; r < R; ++r) {
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(cur.data() + (4U * r)),
                            cv[r].v);
      }
      uint32_t l = 0;
      for (; i < n; ++i) {
        const uint64_t exp = cur[l] + step[l];
        if (v[i] != exp) {
          ++exc;
          if (exc >= lim) {
            break;
          }
        }
        cur[l] = exp;
        if (++l == ND) {
          l = 0;
        }
      }
      std::copy(base.begin(), base.end(), base_out);
      std::copy(step.begin(), step.end(), step_out);
      return exc;
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    if constexpr ((ND & (ND - 1U)) == 0U && ND >= 4U) {
      constexpr uint32_t R = ND / 2U;
      std::array<uint64x2_t, R> cv{};
      std::array<uint64x2_t, R> sv{};
      for (uint32_t r = 0; r < R; ++r) {
        cv[r] = vld1q_u64(cur.data() + (2U * r));
        sv[r] = vld1q_u64(step.data() + (2U * r));
      }
      uint32_t i = 2U * ND;
      for (; i + ND <= n; i += ND) {
        const uint32_t before = exc;
        std::array<uint64x2_t, R> ex{};
        uint32_t mism = 0;
        uint32_t b = i;
        for (uint32_t r = 0; r < R; ++r) {
          const uint64x2_t vv = vld1q_u64(v + b);
          ex[r] = vaddq_u64(cv[r], sv[r]);
          const uint64x2_t eq = vceqq_u64(vv, ex[r]);
          mism += 2U - static_cast<uint32_t>(vaddvq_u64(vshrq_n_u64(eq, 63)));
          b += 2U;
        }
        exc += mism;
        if (exc >= lim) {
          exc = before;
          break;
        }
        for (uint32_t r = 0; r < R; ++r) {
          cv[r] = ex[r];
        }
      }
      for (uint32_t r = 0; r < R; ++r) {
        vst1q_u64(cur.data() + (2U * r), cv[r]);
      }
      uint32_t l = 0;
      for (; i < n; ++i) {
        const uint64_t exp = cur[l] + step[l];
        if (v[i] != exp) {
          ++exc;
          if (exc >= lim) {
            break;
          }
        }
        cur[l] = exp;
        if (++l == ND) {
          l = 0;
        }
      }
      std::copy(base.begin(), base.end(), base_out);
      std::copy(step.begin(), step.end(), step_out);
      return exc;
    }
#endif
    uint32_t l = 0;
    for (uint32_t i = 2 * ND; i < n; ++i) {
      const uint64_t exp = cur[l] + step[l];
      if (v[i] != exp) {
        ++exc;
        if (exc >= lim) {
          break;
        }
      }
      cur[l] = exp;
      if (++l == ND) {
        l = 0;
      }
    }
    std::copy(base.begin(), base.end(), base_out);
    std::copy(step.begin(), step.end(), step_out);
    return exc;
  };
  for (uint32_t nd = 2; nd <= nd_cap; ++nd) {
    std::array<uint64_t, 16> base{};
    std::array<uint64_t, 16> step{};
    uint32_t exc = 0;
    switch (nd) {
      case 2:
        exc = lane_walk(std::integral_constant<uint32_t, 2>{}, base.data(),
                        step.data());
        break;
      case 3:
        exc = lane_walk(std::integral_constant<uint32_t, 3>{}, base.data(),
                        step.data());
        break;
      case 4:
        exc = lane_walk(std::integral_constant<uint32_t, 4>{}, base.data(),
                        step.data());
        break;
      case 5:
        exc = lane_walk(std::integral_constant<uint32_t, 5>{}, base.data(),
                        step.data());
        break;
      case 6:
        exc = lane_walk(std::integral_constant<uint32_t, 6>{}, base.data(),
                        step.data());
        break;
      case 7:
        exc = lane_walk(std::integral_constant<uint32_t, 7>{}, base.data(),
                        step.data());
        break;
      case 8:
        exc = lane_walk(std::integral_constant<uint32_t, 8>{}, base.data(),
                        step.data());
        break;
      case 9:
        exc = lane_walk(std::integral_constant<uint32_t, 9>{}, base.data(),
                        step.data());
        break;
      case 10:
        exc = lane_walk(std::integral_constant<uint32_t, 10>{}, base.data(),
                        step.data());
        break;
      case 11:
        exc = lane_walk(std::integral_constant<uint32_t, 11>{}, base.data(),
                        step.data());
        break;
      case 12:
        exc = lane_walk(std::integral_constant<uint32_t, 12>{}, base.data(),
                        step.data());
        break;
      case 13:
        exc = lane_walk(std::integral_constant<uint32_t, 13>{}, base.data(),
                        step.data());
        break;
      case 14:
        exc = lane_walk(std::integral_constant<uint32_t, 14>{}, base.data(),
                        step.data());
        break;
      case 15:
        exc = lane_walk(std::integral_constant<uint32_t, 15>{}, base.data(),
                        step.data());
        break;
      default:
        exc = lane_walk(std::integral_constant<uint32_t, 16>{}, base.data(),
                        step.data());
        break;
    }
    if (exc * 2U >= n || exc > UINT16_MAX) {
      continue;
    }
    // Wire estimate: the lane plane dominates, the exception inner region
    // is priced at 2B per exception (between a compressed and a raw list).
    const uint32_t score = (16U * nd) + (2U * exc);
    if (best_nd == 0 || score < best_score) {
      best_nd = nd;
      best_exc = exc;
      best_score = score;
      best_base = base;
      best_step = step;
    }
  }
  if (best_nd == 0) {
    return {};
  }
  // Recollect the exception values and the on-model bitmap against the
  // winning lane grid (one walk; ticks 0 and 1 are structurally on-model).
  // The RECOLLECTED list is what the wire carries -- the decode contract is
  // "bitmap bit ? base+step*tick : next exception value" over ALL rows -- so
  // its count is authoritative. The scoring walk above aborts at exc == n/2
  // as a cost heuristic, and past that break the model keeps drifting while
  // the recollection keeps scoring, so the two counts can disagree exactly
  // when the walk stopped early (fuzz seed: nd=2 over a period-9 column,
  // n=63, walk exc=31 vs recollected 54 -- param said 31, the bitmap had 9
  // on-model bits, ValidateWalk's popcount pin rejected the cell). Re-runs
  // the majority gate on the honest count; a column whose per-lane model
  // degrades past the halfway mark simply declines.
  std::vector<int64_t> exc;
  exc.reserve(best_exc);
  std::string bmp(static_cast<size_t>(n + 7) / 8, '\0');
  {
    std::array<uint32_t, 16> tick{};
    uint32_t l = 0;
    for (uint32_t i = 0; i < n; ++i) {
      const uint32_t t = tick[l];
      if (t < 2 ||
          static_cast<uint64_t>(vals[i]) == best_base[l] + (best_step[l] * t)) {
        bmp[i >> 3] = static_cast<char>(bmp[i >> 3] | (0x80 >> (i & 7)));
      } else {
        exc.push_back(vals[i]);
      }
      ++tick[l];
      if (++l == best_nd) {
        l = 0;
      }
    }
  }
  if (exc.size() > UINT16_MAX || exc.size() * 2U >= n) {
    return {};
  }
  EncodedCol inner;
  inner.scheme = Scheme::kConst;  // nexc == 0: no inner region at all
  if (best_exc > 0) {
    inner = EncodeInnerI64(exc, budget);
    if (inner.buf.empty()) {
      return {};
    }
  }
  EncodedCol e;
  e.scheme = Scheme::kLane;
  e.param = static_cast<uint32_t>(exc.size());
  e.buf.push_back(static_cast<char>(best_nd));
  for (uint32_t l = 0; l < best_nd; ++l) {
    AppendBE64(e.buf, best_base[l]);
    AppendBE64(e.buf, best_step[l]);
  }
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(inner.scheme)));
  AppendBE32(e.buf, inner.param);
  AppendBE16(e.buf, static_cast<uint16_t>(best_exc));
  e.buf.insert(e.buf.end(), bmp.begin(), bmp.end());
  e.buf.insert(e.buf.end(), inner.buf.begin(), inner.buf.end());
  return e;
}

// Sparse null-majority encoding (kSparse): stores only the non-null rows as
// a strictly increasing FOR-BA position list plus a dense inner-encoded
// value list. Nulls still decode as raw 0 (the engine-wide convention), so
// the win is purely capacity: a column that is 95% NULL pays ~2B per live
// row instead of a full payload slot for every row.
//   [vscheme u8][vparam u32 BE][vlen u32 BE][pos_bpv u8][nnz u32 BE]
//   [positions region: FOR-BA layout (base i64 BE + nnz x pos_bpv LE)]
//   [values region: vlen bytes, leaf-scheme inner region, nnz entries]
//   param = nnz (echoed in the header, like kRleX's runs).
EncodedCol EncSparseI64(const std::vector<int64_t>& vals,
                        const std::vector<uint8_t>& null_bmp, size_t budget) {
  const auto n = static_cast<uint32_t>(vals.size());
  // A missing/short bitmap means "no nulls recorded": without it every row
  // would land in the position list and the scheme is pure overhead.
  if (n == 0 || null_bmp.size() < (static_cast<size_t>(n) + 7) / 8) {
    return {};
  }
  std::vector<int64_t> pos;
  std::vector<int64_t> dense;
  pos.reserve(n);
  dense.reserve(n);
  for (uint32_t i = 0; i < n; ++i) {
    const bool is_null = (null_bmp[i >> 3] & (0x80 >> (i & 7))) != 0;
    if (!is_null) {
      pos.push_back(static_cast<int64_t>(i));
      dense.push_back(vals[i]);
    }
  }
  const auto nnz = static_cast<uint32_t>(pos.size());
  // nnz == n is unreachable (the caller gates on has_null); nnz == 0 is an
  // all-null column where kConst's 8B is unbeatable. Both bail.
  if (nnz == 0 || nnz == n) {
    return {};
  }
  // 14-byte header + the FOR-BA position list (>= 8 + nnz bytes) + a
  // non-empty values region. The values region may be kConst, so nnz bytes
  // is all that can be claimed as a floor.
  if (14 + 8 + static_cast<size_t>(nnz) + 1 > budget) {
    return {};
  }
  // Split the budget: both inner regions plus the 14-byte header must fit.
  constexpr size_t kSparseHeaderBytes = 14;
  const size_t pos_budget = (budget - kSparseHeaderBytes) / 2;
  EncodedCol pe = EncForBA(pos, pos_budget);
  if (pe.buf.empty()) {
    return {};
  }
  const size_t value_budget =
      budget - kSparseHeaderBytes - std::min(pos_budget, pe.buf.size());
  EncodedCol ve = EncodeInnerI64(dense, value_budget);
  if (ve.buf.empty() ||
      kSparseHeaderBytes + pe.buf.size() + ve.buf.size() > budget) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kSparse;
  e.param = nnz;
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(ve.scheme)));
  AppendBE32(e.buf, ve.param);
  AppendBE32(e.buf, static_cast<uint32_t>(ve.buf.size()));
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(pe.param)));
  AppendBE32(e.buf, nnz);
  e.buf.insert(e.buf.end(), pe.buf.begin(), pe.buf.end());
  e.buf.insert(e.buf.end(), ve.buf.begin(), ve.buf.end());
  return e;
}

// Cascaded dictionary (kDictX): the code stream is an inner int64 region
// (RLE on clustered codes, FOR-BA on dense low codes, ...) and the
// dictionary is a flat 8B-entry pool. Beats kDict whenever codes compress
// below the packed-cw floor.
//   [d u16 BE][code_scheme u8][code_param u32 BE][clen u32 BE]
//   [codes region: n entries][pool_scheme u8 = 0][dict d x 8B BE]
//   param = d.
EncodedCol EncDictXI64(const std::vector<int64_t>& vals, size_t budget,
                       int known_distinct) {
  if (vals.empty()) {
    return {};
  }
  if (known_distinct > 0 &&
      20 + (8 * static_cast<size_t>(known_distinct)) > budget) {
    return {};
  }
  // Thread-local scratch: this encoder re-runs for every row group.
  thread_local std::vector<int64_t> dict;
  dict.reserve(vals.size());
  dict.clear();
  FlatMapI64 code(vals.size());
  thread_local std::vector<int64_t> codes;
  codes.clear();
  codes.reserve(vals.size());
  for (int64_t v : vals) {
    if (const uint64_t* found = code.Find(v)) {
      codes.push_back(static_cast<int64_t>(*found));
    } else {
      if (dict.size() >= UINT16_MAX) {
        return {};
      }
      const uint64_t cv = dict.size();
      code.InsertNew(v, cv);
      dict.push_back(v);
      codes.push_back(static_cast<int64_t>(cv));
    }
  }
  // Exact floor: count + inner descriptor + 8 B/dictionary entry. The inner
  // budget tightens by that committed prefix (7 + 8d + ce is the whole
  // region; an over-budget candidate can never win the budgeted cascade,
  // and forced-scheme calls run with no budget).
  if (7 + (8 * dict.size()) > budget) {
    return {};
  }
  EncodedCol ce = EncodeInnerI64(codes, budget - 7 - (8 * dict.size()));
  if (ce.buf.empty() || ce.buf.size() > UINT32_MAX) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kDictX;
  e.param = static_cast<uint32_t>(dict.size());
  AppendBE16(e.buf, static_cast<uint16_t>(dict.size()));
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(ce.scheme)));
  AppendBE32(e.buf, ce.param);
  AppendBE32(e.buf, static_cast<uint32_t>(ce.buf.size()));
  e.buf.insert(e.buf.end(), ce.buf.begin(), ce.buf.end());
  e.buf.push_back(0);  // pool_scheme: flat int64 dictionary
  for (int64_t v : dict) {
    AppendI64(e.buf, v);
  }
  return e;
}

// Varchar variant (kDictX): same cascaded code stream; the dictionary is
// either the flat [len u32][bytes] list (pool_scheme 0, same as kDict) or an
// FSST region over the distinct entries (pool_scheme 15) -- the paper's
// Dict+FSST cascade, compressing the string pool itself.
EncodedCol EncDictXStr(const std::vector<std::string_view>& sv) {
  if (sv.empty()) {
    return {};
  }
  std::vector<std::string_view> dict;
  dict.reserve(sv.size());
  std::unordered_map<std::string_view, uint16_t> code;
  std::vector<int64_t> codes;
  codes.reserve(sv.size());
  for (const auto& s : sv) {
    auto it = code.find(s);
    if (it == code.end()) {
      if (dict.size() >= UINT16_MAX) {
        return {};
      }
      it = code.emplace(s, static_cast<uint16_t>(dict.size())).first;
      dict.push_back(s);
    }
    codes.push_back(static_cast<int64_t>(it->second));
  }
  EncodedCol ce = EncodeInnerI64(codes);
  if (ce.buf.empty() || ce.buf.size() > UINT32_MAX) {
    return {};
  }
  // Pool choice: flat entry list vs FSST-compressed pool, whichever smaller.
  std::vector<char> flat_pool;
  flat_pool.reserve(dict.size());
  flat_pool.push_back(0);  // pool_scheme = flat
  for (const auto& s : dict) {
    AppendBE32(flat_pool, static_cast<uint32_t>(s.size()));
    flat_pool.insert(flat_pool.end(), s.begin(), s.end());
  }
  EncodedCol fsst_pool = EncFsstStr(dict);
  const bool use_fsst =
      !fsst_pool.buf.empty() && fsst_pool.buf.size() + 1 < flat_pool.size();
  EncodedCol e;
  e.scheme = Scheme::kDictX;
  e.param = static_cast<uint32_t>(dict.size());
  AppendBE16(e.buf, static_cast<uint16_t>(dict.size()));
  e.buf.push_back(static_cast<char>(static_cast<uint8_t>(ce.scheme)));
  AppendBE32(e.buf, ce.param);
  AppendBE32(e.buf, static_cast<uint32_t>(ce.buf.size()));
  e.buf.insert(e.buf.end(), ce.buf.begin(), ce.buf.end());
  if (use_fsst) {
    e.buf.push_back(static_cast<char>(static_cast<uint8_t>(Scheme::kFsst)));
    e.buf.insert(e.buf.end(), fsst_pool.buf.begin(), fsst_pool.buf.end());
  } else {
    e.buf.insert(e.buf.end(), flat_pool.begin(), flat_pool.end());
  }
  return e;
}

// TEMPLATE (scheme 64) encoder: infer a literal + fixed-width-digit-run
// template from row 0, verify every row against it (deviators become
// exception strings), and store each digit run as an ordinary int64 leaf
// region. See the kTemplate enum block for the wire and the gate rationale.
EncodedCol EncTemplateStr(const std::vector<std::string_view>& sv) {
  const auto n = static_cast<uint32_t>(sv.size());
  if (n < 8 || n > PaxChunk::kRowGroupSize) {
    return {};
  }
  // Distinct-count fence: below 97 distinct the dictionary family stores
  // the same strings smaller AND already answers EQ from its pass table --
  // this scheme exists for the columns past the dictionary's reach.
  {
    std::vector<std::string_view> uniq(sv);
    std::sort(uniq.begin(), uniq.end());
    uniq.erase(std::unique(uniq.begin(), uniq.end()), uniq.end());
    if (uniq.size() < 97) {
      return {};
    }
  }
  // Template inference from row 0: maximal digit runs become segments; the
  // bytes between them are the literal skeleton, stored as (offset, length)
  // pairs INTO sv[0] so the skeleton never lives in two places.
  const std::string_view t0 = sv[0];
  std::array<uint32_t, kTemplateMaxSegments> widths{};
  std::array<size_t, kTemplateMaxSegments> dig_begin{};
  std::array<size_t, kTemplateMaxSegments> dig_end{};
  uint32_t nseg = 0;
  for (size_t i = 0; i < t0.size();) {
    if (t0[i] >= '0' && t0[i] <= '9') {
      if (nseg >= kTemplateMaxSegments) {
        return {};
      }
      dig_begin[nseg] = i;
      while (i < t0.size() && t0[i] >= '0' && t0[i] <= '9') {
        ++i;
      }
      dig_end[nseg] = i;
      if (i - dig_begin[nseg] > kTemplateMaxWidth) {
        return {};
      }
      widths[nseg] = static_cast<uint32_t>(dig_end[nseg] - dig_begin[nseg]);
      ++nseg;
    } else {
      ++i;
    }
  }
  if (nseg == 0) {
    return {};  // no digit run: kConst / kDict territory
  }
  std::array<size_t, kTemplateMaxSegments + 1> lit_begin{};
  std::array<size_t, kTemplateMaxSegments + 1> lit_len{};
  for (uint32_t s = 0; s <= nseg; ++s) {
    const size_t begin = s == 0 ? 0 : dig_end[s - 1];
    const size_t end = s == nseg ? t0.size() : dig_begin[s];
    lit_begin[s] = begin;
    lit_len[s] = end - begin;
    if (lit_len[s] > UINT16_MAX) {
      return {};  // literals are u16-prefixed
    }
  }
  // Classify every row against the template; collect digit values for the
  // conforming rows in row order. Digit runs must hold exactly `widths[s]`
  // ASCII digits and parse below 2^63 (width <= 18 guarantees it).
  uint32_t nexc = 0;
  std::array<std::vector<int64_t>, kTemplateMaxSegments> seg_vals;
  std::vector<uint8_t> bmp((static_cast<size_t>(n) + 7) / 8, 0);
  std::vector<std::string_view> exceptions;
  exceptions.reserve(n);
  for (uint32_t row = 0; row < n; ++row) {
    const std::string_view s = sv[row];
    size_t pos = 0;
    std::array<int64_t, kTemplateMaxSegments> vals{};
    bool ok = true;
    for (uint32_t seg = 0; seg < nseg && ok; ++seg) {
      if (s.size() < pos + lit_len[seg] ||
          s.compare(pos, lit_len[seg],
                    t0.substr(lit_begin[seg], lit_len[seg])) != 0) {
        ok = false;
        break;
      }
      pos += lit_len[seg];
      if (s.size() < pos + widths[seg]) {
        ok = false;
        break;
      }
      uint64_t v = 0;
      for (uint32_t d = 0; d < widths[seg]; ++d) {
        const char c = s[pos + d];
        if (c < '0' || c > '9') {
          ok = false;
          break;
        }
        v = (v * 10) + static_cast<uint64_t>(c - '0');
      }
      if (!ok) {
        break;
      }
      pos += widths[seg];
      vals[seg] = static_cast<int64_t>(v);
    }
    if (ok && (s.size() != pos + lit_len[nseg] ||
               s.compare(pos, lit_len[nseg],
                         t0.substr(lit_begin[nseg], lit_len[nseg])) != 0)) {
      ok = false;
    }
    if (!ok) {
      ++nexc;
      exceptions.push_back(s);
      continue;
    }
    bmp[row >> 3] |= static_cast<uint8_t>(0x80U >> (row & 7));
    for (uint32_t seg = 0; seg < nseg; ++seg) {
      seg_vals[seg].push_back(vals[seg]);
    }
  }
  // The kArith majority rule: at least three quarters of the rows conform,
  // else the exception strings erode the win.
  if (nexc * 4 > n) {
    return {};
  }
  // Assemble: [nseg u8][nexc u16][widths][literals][bmp][segments][exceptions]
  EncodedCol e;
  e.scheme = Scheme::kTemplate;
  e.param = nexc;
  e.buf.push_back(static_cast<char>(nseg));
  AppendBE16(e.buf, static_cast<uint16_t>(nexc));
  for (uint32_t seg = 0; seg < nseg; ++seg) {
    e.buf.push_back(static_cast<char>(widths[seg]));
  }
  for (uint32_t k = 0; k <= nseg; ++k) {
    AppendBE16(e.buf, static_cast<uint16_t>(lit_len[k]));
    e.buf.insert(
        e.buf.end(), t0.begin() + static_cast<std::ptrdiff_t>(lit_begin[k]),
        t0.begin() + static_cast<std::ptrdiff_t>(lit_begin[k] + lit_len[k]));
  }
  e.buf.insert(e.buf.end(), reinterpret_cast<const char*>(bmp.data()),
               reinterpret_cast<const char*>(bmp.data() + bmp.size()));
  for (uint32_t seg = 0; seg < nseg; ++seg) {
    EncodedCol inner = EncodeInnerI64(seg_vals[seg]);
    if (inner.buf.empty() || inner.buf.size() > UINT32_MAX) {
      return {};
    }
    e.buf.push_back(static_cast<char>(static_cast<uint8_t>(inner.scheme)));
    AppendBE32(e.buf, inner.param);
    AppendBE32(e.buf, static_cast<uint32_t>(inner.buf.size()));
    e.buf.insert(e.buf.end(), inner.buf.begin(), inner.buf.end());
  }
  for (const std::string_view x : exceptions) {
    AppendBE32(e.buf, static_cast<uint32_t>(x.size()));
    e.buf.insert(e.buf.end(), x.begin(), x.end());
  }
  return e;
}

// DSTREAM (scheme 65) encoder: mine a symbol table (every frequent single
// byte plus the FSST 2..8 substring pool), greedily longest-match every row
// into code bytes, and store them as length-delimited records behind a
// 16-row restart table -- FSST's mined dictionary with a leaner per-row
// index (u8 clen + codes instead of a 4B offset table) and an exact memcmp
// EQ fold. See the kDStream enum block for the wire and the gate rationale.
EncodedCol EncDStreamStr(const std::vector<std::string_view>& sv) {
  const auto n = static_cast<uint32_t>(sv.size());
  if (n < 8 || n > PaxChunk::kRowGroupSize) {
    return {};
  }
  // Distinct-count fence: below 97 distinct the dictionary family stores
  // the same strings smaller AND already answers EQ from its pass table --
  // this scheme exists for the columns past the dictionary's reach.
  {
    std::vector<std::string_view> uniq(sv);
    std::sort(uniq.begin(), uniq.end());
    uniq.erase(std::unique(uniq.begin(), uniq.end()), uniq.end());
    if (uniq.size() < 97) {
      return {};
    }
  }
  // Byte frequencies first: singles are the escape killers (one covered
  // byte value saves 1B per occurrence), and the multi-byte pool is scored
  // against them. 64 single-byte slots (a text column's covered alphabet
  // rarely exceeds this) leave ~195 slots for the substring pool.
  std::array<uint64_t, 256> byte_freq{};
  for (const std::string_view s : sv) {
    for (const char ch : s) {
      ++byte_freq[static_cast<uint8_t>(ch)];
    }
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
      return a.len < b.len;
    }
    return a.key > b.key;
  };
  std::vector<Candidate> symbols;
  symbols.reserve(kDStreamMaxSymbols);
  constexpr uint32_t kMaxSingles = 64;
  uint32_t nsingles = 0;
  {
    // Deterministic order: descending frequency, then ascending byte value.
    std::array<uint32_t, 256> order{};
    for (uint32_t b = 0; b < 256; ++b) {
      order[b] = b;
    }
    std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
      if (byte_freq[a] != byte_freq[b]) {
        return byte_freq[a] > byte_freq[b];
      }
      return a < b;
    });
    for (uint32_t b = 0; b < 256 && nsingles < kMaxSingles; ++b) {
      if (byte_freq[order[b]] == 0) {
        break;
      }
      symbols.push_back({order[b], byte_freq[order[b]], 1});
      ++nsingles;
    }
  }
  // Substring pool (2..8), FSST's mining: freq * (len - 1) benefit, one
  // open-addressed map per length, bounded min-heap for the remaining
  // symbol budget.
  std::array<FlatMapI64, kDStreamMaxSymbolLen - 1> freq_by_len{
      FlatMapI64(16), FlatMapI64(16), FlatMapI64(16), FlatMapI64(16),
      FlatMapI64(16), FlatMapI64(16), FlatMapI64(16)};
  for (const std::string_view s : sv) {
    const char* p = s.data();
    const size_t L = s.size();
    for (size_t pos = 0; pos < L; ++pos) {
      const size_t maxL = std::min<size_t>(kDStreamMaxSymbolLen, L - pos);
      uint64_t raw = 0;
      std::memcpy(&raw, p + pos, maxL);  // zero-padded beyond maxL
      for (size_t l = 2; l <= maxL; ++l) {
        const uint64_t key = l == 8 ? raw : (raw & ((1ULL << (8 * l)) - 1ULL));
        ++*freq_by_len[l - 2].UpsertSlot(key);
      }
    }
  }
  const uint32_t multi_budget = kDStreamMaxSymbols - nsingles;
  std::vector<Candidate> top;
  top.reserve(multi_budget);
  for (size_t l = 2; l <= kDStreamMaxSymbolLen; ++l) {
    freq_by_len[l - 2].ForEach([&](uint64_t key, uint64_t freq) {
      const Candidate cand{.key = key,
                           .score = freq * static_cast<uint64_t>(l - 1),
                           .len = static_cast<uint32_t>(l)};
      if (top.size() < multi_budget) {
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
  symbols.insert(symbols.end(), top.begin(), top.end());
  // Code assignment in the deterministic selection order (singles first --
  // low codes, then multis by score). Greedy longest match needs a
  // per-length code lookup; the singles live in their own map slot.
  const auto nsym = static_cast<uint32_t>(symbols.size());
  std::array<FlatMapI64, kDStreamMaxSymbolLen> code_by_len{
      FlatMapI64(64),  FlatMapI64(254), FlatMapI64(254), FlatMapI64(254),
      FlatMapI64(254), FlatMapI64(254), FlatMapI64(254), FlatMapI64(254)};
  for (uint32_t c = 0; c < nsym; ++c) {
    code_by_len[symbols[c].len - 1].InsertNew(symbols[c].key,
                                              static_cast<uint64_t>(c) + 1);
  }
  // Encode each row; records over the u8 code-length cap fall to the
  // exception list (plain strings, row order, behind the kArith bitmap).
  std::vector<uint8_t> stream;
  stream.reserve(1024);
  std::vector<uint32_t> restarts;
  restarts.reserve((n + kDStreamRestart - 1) / kDStreamRestart);
  std::vector<uint8_t> bmp((static_cast<size_t>(n) + 7) / 8, 0);
  std::vector<std::string_view> exceptions;
  exceptions.reserve(n);
  uint32_t nexc = 0;
  uint32_t nconf = 0;
  std::array<uint8_t, 256>
      buf{};  // per-row code scratch (the u8 clen caps records at 255)
  for (uint32_t i = 0; i < n; ++i) {
    const std::string_view s = sv[i];
    const char* p = s.data();
    const size_t L = s.size();
    size_t pos = 0;
    size_t clen = 0;
    bool over = false;
    while (pos < L) {
      int bestL = 0;
      const size_t maxL = std::min<size_t>(kDStreamMaxSymbolLen, L - pos);
      uint64_t raw = 0;
      std::memcpy(&raw, p + pos, maxL);
      for (int l = static_cast<int>(maxL); l >= 1; --l) {
        const uint64_t key = l == 8 ? raw : (raw & ((1ULL << (8 * l)) - 1ULL));
        if (const uint64_t* code =
                code_by_len[static_cast<size_t>(l) - 1].Find(key)) {
          if (clen >= 255) {
            over = true;
            break;
          }
          buf[clen++] = static_cast<uint8_t>(*code);
          bestL = l;
          break;
        }
      }
      if (over) {
        break;
      }
      if (bestL == 0) {
        // Escape: two code bytes for one raw byte.
        if (clen + 2 > 255) {
          over = true;
          break;
        }
        buf[clen++] = 0;
        buf[clen++] = static_cast<uint8_t>(p[pos]);
        pos += 1;
      } else {
        pos += static_cast<size_t>(bestL);
      }
    }
    if (over) {
      ++nexc;
      exceptions.push_back(s);
      continue;
    }
    bmp[i >> 3] |= static_cast<uint8_t>(0x80U >> (i & 7));
    if (nconf % kDStreamRestart == 0) {
      restarts.push_back(static_cast<uint32_t>(stream.size()));
    }
    stream.push_back(static_cast<uint8_t>(clen));
    stream.insert(stream.end(), buf.begin(), buf.begin() + clen);
    ++nconf;
  }
  // The kArith majority rule: only rows past the code-length cap land in
  // the exception list, so a rejection here means the column is mostly
  // >255-code-length strings -- not this scheme's shape.
  if (nexc * 4 > n) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kDStream;
  e.param = nexc;
  e.buf.push_back(static_cast<char>(nsym));
  for (uint32_t c = 0; c < nsym; ++c) {
    e.buf.push_back(static_cast<char>(symbols[c].len));
    const char* sym = reinterpret_cast<const char*>(&symbols[c].key);
    e.buf.insert(e.buf.end(), sym, sym + symbols[c].len);
  }
  AppendBE16(e.buf, static_cast<uint16_t>(restarts.size()));
  AppendBE32(e.buf, static_cast<uint32_t>(stream.size()));
  for (const uint32_t off : restarts) {
    AppendBE32(e.buf, off);
  }
  e.buf.insert(e.buf.end(), reinterpret_cast<const char*>(stream.data()),
               reinterpret_cast<const char*>(stream.data() + stream.size()));
  e.buf.insert(e.buf.end(), reinterpret_cast<const char*>(bmp.data()),
               reinterpret_cast<const char*>(bmp.data() + bmp.size()));
  for (const std::string_view x : exceptions) {
    AppendBE32(e.buf, static_cast<uint32_t>(x.size()));
    e.buf.insert(e.buf.end(), x.begin(), x.end());
  }
  return e;
}

// Patched FOR (PFOR) with exceptions: base + narrow w-bit packed offsets,
// outliers stored separately. Layout:
//   [base 8B BE][w u8][nexc u16 BE][packed low-w offsets: n*w bits]
//   [exc_pos u16 BE x nexc][exc_val 8B BE x nexc].
// Packed part holds (v-base) & ((1<<w)-1); exception slots overwrite with
// the full value on decode. w is chosen to minimize total bytes.
EncodedCol EncPforI64(const std::vector<int64_t>& vals, size_t budget) {
  if (vals.empty()) {
    return {};
  }
  int64_t mn = vals.front();
  for (int64_t v : vals) {
    mn = std::min(mn, v);
  }
  const auto mn_u = static_cast<uint64_t>(mn);
  // Adaptive selection re-runs this encoder for every row group, so the
  // offset buffer lives in a thread-local scratch grown once.
  thread_local std::vector<uint64_t> offs;
  offs.resize(vals.size());
  {
    uint64_t* op = offs.data();
    for (int64_t v : vals) {
      *op++ = static_cast<uint64_t>(v) - mn_u;
    }
  }
  const size_t n = vals.size();
  // One pass buckets every offset by its bit width; the exception count for
  // width w (offsets with a bit set at or above w) is a suffix sum over the
  // buckets, replacing the O(n) scan the old loop ran per width.
  std::array<uint32_t, 65> hist{};
  for (uint64_t o : offs) {
    ++hist[static_cast<size_t>(BitsNeeded(o))];
  }
  std::array<size_t, 65> suf{};
  suf[64] = 0;
  for (size_t b = 64; b >= 1; --b) {
    suf[b - 1] = suf[b] + hist[b];
  }
  int best_w = 64;
  size_t best_bytes = SIZE_MAX;
  for (size_t w = 1; w <= 64; ++w) {
    const size_t packed = ((n * w) + 7) / 8;
    // Packed part alone exceeds the budget => no width can win.
    if (11 + packed > budget) {
      break;
    }
    // The packed part is a hard lower bound on the region size (the
    // exception term is >= 0), so once it reaches the best size found so far
    // no wider width can strictly beat it.
    if (11 + packed >= best_bytes) {
      break;
    }
    const size_t nexc = suf[w];
    const size_t bytes = 11 + packed + (nexc * 10);
    if (bytes < best_bytes) {
      best_bytes = bytes;
      best_w = static_cast<int>(w);
    }
    if (nexc == 0) {
      break;  // wider w only grows the packed part
    }
  }
  if (best_bytes > budget) {
    return {};
  }
  EncodedCol e;
  e.scheme = Scheme::kPfor;
  e.param = static_cast<uint32_t>(best_w);
  AppendBE64(e.buf, mn_u);
  e.buf.push_back(static_cast<char>(best_w));
  std::vector<std::pair<uint16_t, int64_t>> exc;
  exc.reserve(n);
  std::vector<uint64_t> low;
  low.reserve(n);
  uint64_t lomask = ~0ULL;
  if (best_w < 64) {
    lomask = (best_w == 0) ? 0ULL : ((1ULL << best_w) - 1ULL);
  }
  for (size_t i = 0; i < n; ++i) {
    low.push_back(offs[i] & lomask);
    if (best_w < 64 && (offs[i] >> best_w) != 0) {
      exc.emplace_back(static_cast<uint16_t>(i), vals[i]);
    }
  }
  AppendBE16(e.buf, static_cast<uint16_t>(exc.size()));
  AppendPackBits(e.buf, low, best_w);
  for (const auto& [pos, v] : exc) {
    AppendBE16(e.buf, pos);
    AppendI64(e.buf, v);
  }
  return e;
}

// kFastPfor (scheme 66) encoder: kBp128's per-block envelope plus kPfor's
// exception patching. Each 128-row block stores its min/max/sum brackets, the
// narrowest width w whose REGULAR offsets (v - block min) all fit, and the
// offsets that overflow 2^w as exceptions (position bitmap + full values).
// The width sweep is kPfor's histogram-suffix-sums trick applied per block;
// the packed lanes keep ALL rows' low bits (dense lanes are what lets the
// bulk decode reuse kBp128's AVX2 kernels).
EncodedCol EncFastPforI64(const std::vector<int64_t>& vals, size_t budget) {
  const auto n = static_cast<uint32_t>(vals.size());
  if (n == 0) {
    return {};
  }
  const uint32_t nblk = (n + kFastPforBlockRows - 1) / kFastPforBlockRows;
  if (nblk > kFastPforMaxBlocks) {
    return {};
  }
  // Adaptive selection re-runs this encoder for every row group, so the
  // offset buffer lives in a thread-local scratch grown once (kPfor's trick).
  thread_local std::vector<uint64_t> offs;
  offs.resize(n);
  // The wire lays ALL block metadata first (fixed kFastPforMetaBytes stride,
  // the kBp128 envelope) and the payloads after; compute every block's
  // parameters before the first byte is written.
  struct FastPforPlan {
    int64_t mn;
    int64_t mx;
    uint64_t sum_hi;
    uint64_t sum_lo;
    uint32_t w;
    uint16_t nexc;
  };
  std::vector<FastPforPlan> plan(nblk);
  for (uint32_t b = 0; b < nblk; ++b) {
    const uint32_t start = b * kFastPforBlockRows;
    const uint32_t rows = std::min(kFastPforBlockRows, n - start);
    int64_t mn = INT64_MAX;
    int64_t mx = INT64_MIN;
    platform::Int128 sum = 0;
    for (uint32_t t = 0; t < rows; ++t) {
      const int64_t v = vals[start + t];
      mn = std::min(v, mn);
      mx = std::max(v, mx);
      sum += v;
    }
    const auto mn_u = static_cast<uint64_t>(mn);
    std::array<uint32_t, 65> hist{};
    for (uint32_t t = 0; t < rows; ++t) {
      const uint64_t off = static_cast<uint64_t>(vals[start + t]) - mn_u;
      offs[start + t] = off;
      ++hist[static_cast<size_t>(BitsNeeded(off))];
    }
    std::array<size_t, 65> suf{};
    suf[64] = 0;
    for (size_t bw = 64; bw >= 1; --bw) {
      suf[bw - 1] = suf[bw] + hist[bw];
    }
    // suf[w] counts offsets >= 2^w: the exceptions width w cannot hold.
    size_t best_w = 64;
    size_t best_bytes = SIZE_MAX;
    for (size_t w = 0; w <= 64; ++w) {
      const size_t nexc = suf[w];
      const size_t bytes = kFastPforMetaBytes + ((rows + 7U) / 8U) +
                           (((static_cast<size_t>(rows) * w) + 7) / 8) +
                           (nexc * 8);
      if (bytes < best_bytes) {
        best_bytes = bytes;
        best_w = w;
      }
      if (nexc == 0) {
        break;  // wider w only grows the packed part
      }
    }
    FastPforPlan& bp = plan[b];
    bp.mn = mn;
    bp.mx = mx;
    const auto sum_u = static_cast<platform::UInt128>(sum);
    bp.sum_hi = static_cast<uint64_t>(sum_u >> 64);
    bp.sum_lo = static_cast<uint64_t>(sum_u);
    bp.w = static_cast<uint32_t>(best_w);
    bp.nexc = static_cast<uint16_t>(
        best_w >= 64 ? 0 : suf[best_w]);  // offsets >= 2^w
  }
  if (budget != kNoEncodeBudget) {
    size_t planned_bytes = static_cast<size_t>(nblk) * kFastPforMetaBytes;
    for (uint32_t b = 0; b < nblk; ++b) {
      const uint32_t start = b * kFastPforBlockRows;
      const uint32_t rows = std::min(kFastPforBlockRows, n - start);
      planned_bytes += ((rows + 7U) / 8U) +
                       (((static_cast<size_t>(rows) * plan[b].w) + 7) / 8) +
                       (static_cast<size_t>(plan[b].nexc) * 8);
      if (planned_bytes > budget) {
        return {};
      }
    }
  }
  EncodedCol e;
  e.scheme = Scheme::kFastPfor;
  e.param = nblk;
  e.buf.reserve((static_cast<size_t>(nblk) * kFastPforMetaBytes) +
                static_cast<size_t>(n));
  for (const FastPforPlan& bp : plan) {
    AppendBE64(e.buf, static_cast<uint64_t>(bp.mn));
    AppendBE64(e.buf, static_cast<uint64_t>(bp.mx));
    AppendBE64(e.buf, bp.sum_hi);
    AppendBE64(e.buf, bp.sum_lo);
    e.buf.push_back(static_cast<char>(static_cast<uint8_t>(bp.w)));
    AppendBE16(e.buf, bp.nexc);
  }
  // Payloads, blocks in order: [bmp][packed lanes][exception values].
  std::vector<uint64_t> low;
  low.reserve(kFastPforBlockRows);
  std::vector<uint64_t> exc_vals;
  exc_vals.reserve(kFastPforBlockRows);
  std::vector<char> bmp;
  for (uint32_t b = 0; b < nblk; ++b) {
    const FastPforPlan& bp = plan[b];
    const uint32_t start = b * kFastPforBlockRows;
    const uint32_t rows = std::min(kFastPforBlockRows, n - start);
    const uint64_t lomask =
        bp.w >= 64 ? ~UINT64_C(0) : ((UINT64_C(1) << bp.w) - 1U);
    // Bitmap: MSB-first per byte, set = exception (the kArith/kBitmap
    // convention the kernels load with Rle8ReverseByte).
    bmp.assign((rows + 7U) / 8U, '\0');
    low.clear();
    exc_vals.clear();
    for (uint32_t t = 0; t < rows; ++t) {
      const uint64_t off = offs[start + t];
      low.push_back(off & lomask);
      if (bp.w < 64 && (off >> bp.w) != 0) {
        char& byte = bmp[t >> 3];
        byte = static_cast<char>(byte | (0x80 >> (t & 7U)));
        exc_vals.push_back(static_cast<uint64_t>(vals[start + t]));
      }
    }
    if (exc_vals.size() != bp.nexc) {
      return {};  // internal consistency
    }
    e.buf.insert(e.buf.end(), bmp.begin(), bmp.end());
    AppendPackBits(e.buf, low, static_cast<int>(bp.w));
    for (const uint64_t v : exc_vals) {
      AppendBE64(e.buf, v);
    }
  }
  if (e.buf.size() > budget) {
    return {};
  }
  return e;
}

// True when the column's first differences span no more than 15 (a single
// 4-bit delta code covers them, exceptions impossible) -- the
// sequential-replay delta family's home turf (see the consider() fence).
bool DeltaFastPforStationaryDeltas(const std::vector<int64_t>& vals) {
  if (vals.size() < 2) {
    return false;
  }
  uint64_t dmin = 0;
  uint64_t dmax = 0;
  bool first = true;
  for (size_t i = 1; i < vals.size(); ++i) {
    const uint64_t d =
        static_cast<uint64_t>(vals[i]) - static_cast<uint64_t>(vals[i - 1]);
    if (first) {
      dmin = dmax = d;
      first = false;
      continue;
    }
    if (static_cast<int64_t>(d) < static_cast<int64_t>(dmin)) {
      dmin = d;
    }
    if (static_cast<int64_t>(d) > static_cast<int64_t>(dmax)) {
      dmax = d;
    }
  }
  if (first) {
    return false;
  }
  // dmax >= dmin in SIGNED order, so the wrapping subtract is the true span.
  return dmax - dmin < 16;
}

// kDeltaFastPfor (scheme 67) encoder: kS4's first-difference transform plus
// kPfor's exception patching plus kBp128/FastPFOR's per-block bracket
// envelope. Each 128-row block stores its base (the first value), the TRUE
// value min/max/sum brackets, its minimum delta dmin (SIGNED order, stored
// as the uint64 bit pattern), the narrowest width w whose REGULAR
// (d - dmin) all fit, and the deltas that overflow 2^w as exceptions
// (position bitmap + full delta values). The width sweep is kPfor's
// histogram-suffix-sums trick applied per block over the block's deltas; the
// packed lanes keep ALL deltas' low bits (dense lanes are what lets the bulk
// decode reuse kBp128's AVX2 kernels). The replay arithmetic is
// unsigned-wrapping, so a column visiting both int64 extremes round-trips
// bit for bit (the kS4/D2PFOR convention).
EncodedCol EncDeltaFastPforI64(const std::vector<int64_t>& vals,
                               size_t budget) {
  const auto n = static_cast<uint32_t>(vals.size());
  if (n == 0) {
    return {};
  }
  const uint32_t nblk =
      (n + kDeltaFastPforBlockRows - 1) / kDeltaFastPforBlockRows;
  if (nblk > kDeltaFastPforMaxBlocks) {
    return {};
  }
  // Adaptive selection re-runs this encoder for every row group, so the
  // delta buffer lives in a thread-local scratch grown once (kPfor's trick).
  thread_local std::vector<uint64_t> deltas;
  deltas.resize(n);
  // The wire lays ALL block metadata first (fixed kDeltaFastPforMetaBytes
  // stride, the kBp128 envelope) and the payloads after; compute every
  // block's parameters before the first byte is written.
  struct DeltaFastPforPlan {
    int64_t base;
    int64_t mn;
    int64_t mx;
    uint64_t sum_hi;
    uint64_t sum_lo;
    uint64_t dmin;
    uint32_t w;
    uint16_t nexc;
  };
  std::vector<DeltaFastPforPlan> plan(nblk);
  for (uint32_t b = 0; b < nblk; ++b) {
    const uint32_t start = b * kDeltaFastPforBlockRows;
    const uint32_t rows = std::min(kDeltaFastPforBlockRows, n - start);
    const uint32_t deltas_n = rows - 1;
    int64_t mn = INT64_MAX;
    int64_t mx = INT64_MIN;
    platform::Int128 sum = 0;
    for (uint32_t t = 0; t < rows; ++t) {
      const int64_t v = vals[start + t];
      mn = std::min(v, mn);
      mx = std::max(v, mx);
      sum += v;
      if (t != 0) {
        deltas[start + t] = static_cast<uint64_t>(vals[start + t]) -
                            static_cast<uint64_t>(vals[start + t - 1]);
      }
    }
    // dmin: the block's minimum delta in SIGNED order (the unsigned-wrapping
    // subtract d - dmin then lands every regular delta in [0, max-min]).
    // rows == 1 keeps dmin == 0: there are no deltas, the field is unused.
    uint64_t dmin = 0;
    for (uint32_t t = 1; t < rows; ++t) {
      if (t == 1 || static_cast<int64_t>(deltas[start + t]) <
                        static_cast<int64_t>(dmin)) {
        dmin = deltas[start + t];
      }
    }
    std::array<uint32_t, 65> hist{};
    for (uint32_t t = 1; t < rows; ++t) {
      ++hist[static_cast<size_t>(BitsNeeded(deltas[start + t] - dmin))];
    }
    std::array<size_t, 65> suf{};
    suf[64] = 0;
    for (size_t bw = 64; bw >= 1; --bw) {
      suf[bw - 1] = suf[bw] + hist[bw];
    }
    // suf[w] counts (d - dmin) >= 2^w: the exceptions width w cannot hold.
    size_t best_w = 64;
    size_t best_bytes = SIZE_MAX;
    for (size_t w = 0; w <= 64; ++w) {
      const size_t nexc = suf[w];
      const size_t bytes = kDeltaFastPforMetaBytes + ((deltas_n + 7U) / 8U) +
                           (((static_cast<size_t>(deltas_n) * w) + 7) / 8) +
                           (nexc * 8);
      if (bytes < best_bytes) {
        best_bytes = bytes;
        best_w = w;
      }
      if (nexc == 0) {
        break;  // wider w only grows the packed part
      }
    }
    DeltaFastPforPlan& bp = plan[b];
    bp.base = vals[start];
    bp.mn = mn;
    bp.mx = mx;
    const auto sum_u = static_cast<platform::UInt128>(sum);
    bp.sum_hi = static_cast<uint64_t>(sum_u >> 64);
    bp.sum_lo = static_cast<uint64_t>(sum_u);
    bp.dmin = dmin;
    bp.w = static_cast<uint32_t>(best_w);
    bp.nexc = static_cast<uint16_t>(
        best_w >= 64 ? 0 : suf[best_w]);  // (d - dmin) >= 2^w
  }
  if (budget != kNoEncodeBudget) {
    size_t planned_bytes = static_cast<size_t>(nblk) * kDeltaFastPforMetaBytes;
    for (uint32_t b = 0; b < nblk; ++b) {
      const uint32_t start = b * kDeltaFastPforBlockRows;
      const uint32_t rows = std::min(kDeltaFastPforBlockRows, n - start);
      const uint32_t deltas_n = rows - 1U;
      planned_bytes += ((deltas_n + 7U) / 8U) +
                       (((static_cast<size_t>(deltas_n) * plan[b].w) + 7) / 8) +
                       (static_cast<size_t>(plan[b].nexc) * 8);
      if (planned_bytes > budget) {
        return {};
      }
    }
  }
  EncodedCol e;
  e.scheme = Scheme::kDeltaFastPfor;
  e.param = nblk;
  e.buf.reserve((static_cast<size_t>(nblk) * kDeltaFastPforMetaBytes) +
                static_cast<size_t>(n));
  for (const DeltaFastPforPlan& bp : plan) {
    AppendBE64(e.buf, static_cast<uint64_t>(bp.base));
    AppendBE64(e.buf, static_cast<uint64_t>(bp.mn));
    AppendBE64(e.buf, static_cast<uint64_t>(bp.mx));
    AppendBE64(e.buf, bp.sum_hi);
    AppendBE64(e.buf, bp.sum_lo);
    e.buf.push_back(static_cast<char>(static_cast<uint8_t>(bp.w)));
    AppendBE16(e.buf, bp.nexc);
    AppendBE64(e.buf, bp.dmin);
  }
  // Payloads, blocks in order: [bmp][packed lanes][exception deltas].
  std::vector<uint64_t> low;
  low.reserve(kDeltaFastPforBlockRows);
  std::vector<uint64_t> exc_vals;
  exc_vals.reserve(kDeltaFastPforBlockRows);
  std::vector<char> bmp;
  for (uint32_t b = 0; b < nblk; ++b) {
    const DeltaFastPforPlan& bp = plan[b];
    const uint32_t start = b * kDeltaFastPforBlockRows;
    const uint32_t rows = std::min(kDeltaFastPforBlockRows, n - start);
    const uint64_t lomask =
        bp.w >= 64 ? ~UINT64_C(0) : ((UINT64_C(1) << bp.w) - 1U);
    // Bitmap over deltas: MSB-first per byte, bit t-1 = delta t is an
    // exception (the kArith/kBitmap convention the kernels load with
    // Rle8ReverseByte).
    bmp.assign(((rows - 1U) + 7U) / 8U, '\0');
    low.clear();
    exc_vals.clear();
    for (uint32_t t = 1; t < rows; ++t) {
      const uint64_t d = deltas[start + t];
      const uint64_t rel = d - bp.dmin;
      low.push_back(rel & lomask);
      if (bp.w < 64 && (rel >> bp.w) != 0) {
        const uint32_t bit = t - 1;
        char& byte = bmp[bit >> 3];
        byte = static_cast<char>(byte | (0x80 >> (bit & 7U)));
        exc_vals.push_back(d);
      }
    }
    if (exc_vals.size() != bp.nexc) {
      return {};  // internal consistency
    }
    e.buf.insert(e.buf.end(), bmp.begin(), bmp.end());
    AppendPackBits(e.buf, low, static_cast<int>(bp.w));
    for (const uint64_t v : exc_vals) {
      AppendBE64(e.buf, v);
    }
  }
  if (e.buf.size() > budget) {
    return {};
  }
  return e;
}

// Elias-Fano for monotonic non-decreasing int64 columns. Layout:
//   [base i64 BE][maxd i64 BE][l u8]
//   [high bitmap: (n + (maxd>>l)) bits][low bits: n*l bits, MSB-first]
//   param = l. decode via select() on the high bitmap.
EncodedCol EncEliasFanoI64(const std::vector<int64_t>& vals, size_t budget) {
  const size_t n = vals.size();
  if (n < 2) {
    return {};
  }
  for (size_t i = 1; i < n; ++i) {
    if (vals[i] < vals[i - 1]) {
      return {};  // not monotonic: infeasible
    }
  }
  // Minimum wire size: base i64 (8) + maxd i64 (8) + l u8 (1) = 17 bytes.
  if (budget < 17) {
    return {};
  }
  const int64_t base = vals.front();
  uint64_t maxd =
      static_cast<uint64_t>(vals.back()) - static_cast<uint64_t>(base);
  const int hi_bits = BitsNeeded(maxd);
  const int l =
      hi_bits == 0
          ? 0
          : std::max(0, hi_bits - BitsNeeded(std::max<uint64_t>(n, 1) - 1));
  const uint64_t high_max = (l >= 64) ? 0 : (maxd >> l);
  const size_t hlen = n + static_cast<size_t>(high_max);
  std::vector<char> hbmp((hlen + 7) / 8, '\0');
  std::vector<uint64_t> lows;
  lows.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    // Unsigned domain: `vals[i] - base` as SIGNED int64 overflows UB when
    // the column straddles the extremes ([INT64_MIN, 0] hit this under
    // UBSan via the schema fuzzer). Two's-complement wrap is exactly the
    // delta EF expects.
    const uint64_t d =
        static_cast<uint64_t>(vals[i]) - static_cast<uint64_t>(base);
    const uint64_t h = (l >= 64) ? 0 : (d >> l);
    const size_t pos = i + static_cast<size_t>(h);
    hbmp[pos >> 3] = static_cast<char>(hbmp[pos >> 3] | (0x80 >> (pos & 7)));
    lows.push_back(d & ((l == 0) ? 0 : ((1ULL << l) - 1)));
  }
  EncodedCol e;
  e.scheme = Scheme::kEliasFano;
  e.param = static_cast<uint32_t>(l);
  AppendBE64(e.buf, static_cast<uint64_t>(base));
  AppendBE64(e.buf, maxd);
  e.buf.push_back(static_cast<char>(l));
  e.buf.insert(e.buf.end(), hbmp.begin(), hbmp.end());
  AppendPackBits(e.buf, lows, l);
  return e;
}

// Select the position of the (idx+1)-th set bit in a bitmap of `len` bits.
uint64_t SelectBit(const char* hbmp, uint64_t len, uint64_t idx) {
  // Word-wise skip: the bitmap is MSB-first, so a BE-loaded 64-bit word
  // covers bits [64w, 64w+64) with bit q at (63 - q). Popcount skips whole
  // words instead of testing bit-by-bit -- this sits on the per-row
  // Elias-Fano decode path (ReadColumnValue/ReadRow), where the old
  // one-bit-per-iteration scan dominated full scans.
  uint64_t seen = 0;
  uint64_t w = 0;
  for (; (w + 1) * 64 <= len; ++w) {
    const uint64_t word = ReadBE64(hbmp + (w * 8));
    if (word == 0) {
      continue;
    }
    const auto cnt = static_cast<uint64_t>(__builtin_popcountll(word));
    if (seen + cnt > idx) {
      // The (idx+1)-th set bit overall is the (idx-seen)-th set bit of this
      // word, MSB-first.
      return (w * 64) + SelectFromWord(word, idx - seen);
    }
    seen += cnt;
  }
  // Bit-exact tail for the trailing partial word.
  for (uint64_t p = w * 64; p < len; ++p) {
    const uint64_t bit =
        (static_cast<uint8_t>(hbmp[p >> 3]) >> (7 - (p & 7))) & 1;
    if (bit != 0U) {
      if (seen == idx) {
        return p;
      }
      ++seen;
    }
  }
  return len;  // should not happen for well-formed EF
}

// Select the (idx+1)-th set bit starting from the every-8th-set-bit sample
// directory built by PaxChunk::BuildEfSelectDirs: dir[idx>>3] is the position
// of the (idx & ~7)-th set bit, so at most 7 more set bits need to be walked
// (one or two words) instead of re-scanning from word 0. Bit-exact equal to
// SelectBit for every directory the builder emits.
uint64_t SelectBitDir(const char* hbmp, uint64_t len, uint64_t idx,
                      const uint32_t* dir) {
  const uint64_t p0 = dir[idx >> 3];
  if (p0 >= len) {
    return len;
  }
  const uint64_t base = idx & ~uint64_t{7};
  if (idx == base) {
    return p0;
  }
  uint64_t seen = base + 1;
  const uint64_t w0 = p0 >> 6;
  if ((w0 + 1) * 64 <= len) {
    const auto off = static_cast<unsigned>(p0 & 63);
    uint64_t x = ReadBE64(hbmp + (w0 * 8)) &
                 ((static_cast<uint64_t>(1) << (63 - off)) - 1);
    while (x != 0) {
      const int hi = 63 - __builtin_clzll(x);
      if (seen == idx) {
        return (w0 * 64) + static_cast<uint64_t>(63 - hi);
      }
      ++seen;
      x &= (static_cast<uint64_t>(1) << hi) - 1;
    }
    uint64_t w = w0 + 1;
    for (; (w + 1) * 64 <= len; ++w) {
      const uint64_t word = ReadBE64(hbmp + (w * 8));
      if (word == 0) {
        continue;
      }
      const auto cnt = static_cast<uint64_t>(__builtin_popcountll(word));
      if (seen + cnt > idx) {
        return (w * 64) + SelectFromWord(word, idx - seen);
      }
      seen += cnt;
    }
    for (uint64_t p = w * 64; p < len; ++p) {
      const uint64_t bit =
          (static_cast<uint8_t>(hbmp[p >> 3]) >> (7 - (p & 7))) & 1;
      if (bit != 0U) {
        if (seen == idx) {
          return p;
        }
        ++seen;
      }
    }
    return len;
  }
  for (uint64_t p = p0 + 1; p < len; ++p) {
    const uint64_t bit =
        (static_cast<uint8_t>(hbmp[p >> 3]) >> (7 - (p & 7))) & 1;
    if (bit != 0U) {
      if (seen == idx) {
        return p;
      }
      ++seen;
    }
  }
  return len;
}

// Zigzag: signed domain -> unsigned (small magnitudes stay small). Uses only
// unsigned arithmetic (INT64_MIN-safe).
uint64_t ZigZagEnc(int64_t v) {
  return (static_cast<uint64_t>(v) << 1) ^
         static_cast<uint64_t>(-(v < 0 ? 1 : 0));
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

EncodedCol EncAlpRdTansF64(const std::vector<uint64_t>& bits) {
  if (bits.empty() || bits.size() > PaxChunk::kRowGroupSize) {
    return {};
  }
  struct CandidateBlock {
    std::vector<int64_t> values;
    std::vector<uint8_t> payload;
    uint8_t leaf_id = 0;
    uint32_t leaf_param = 0;
    uint8_t flags = 0;
    uint64_t first = 0;
    uint64_t minimum = 0;
    uint64_t maximum = 0;
    uint64_t sum = 0;
    std::vector<char> stream;
    uint32_t stream_bits = 0;
  };
  const uint32_t block_count =
      (static_cast<uint32_t>(bits.size()) + kAlpRdTansBlockRows - 1) /
      kAlpRdTansBlockRows;
  EncodedCol best;
  size_t best_size = SIZE_MAX;
  for (uint32_t right_width = 44; right_width <= 56; ++right_width) {
    std::unordered_map<uint32_t, uint32_t> frequencies;
    for (uint64_t raw : bits) {
      const auto front = static_cast<uint32_t>(raw >> right_width);
      if (front <= UINT16_MAX) {
        ++frequencies[front];
      }
    }
    if (frequencies.empty()) {
      continue;
    }
    std::vector<std::pair<uint32_t, uint32_t>> ranked;
    ranked.reserve(frequencies.size());
    for (const auto& entry : frequencies) {
      ranked.emplace_back(entry.first, entry.second);
    }
    std::sort(ranked.begin(), ranked.end(),
              [](const auto& left, const auto& right) {
                if (left.second != right.second) {
                  return left.second > right.second;
                }
                return left.first < right.first;
              });
    if (ranked.size() > 8) {
      ranked.resize(8);
    }
    std::sort(ranked.begin(), ranked.end(),
              [](const auto& left, const auto& right) {
                return left.first < right.first;
              });
    std::array<uint16_t, 8> fronts{};
    for (size_t i = 0; i < ranked.size(); ++i) {
      fronts[i] = static_cast<uint16_t>(ranked[i].first);
    }
    std::vector<CandidateBlock> candidates(block_count);
    bool feasible = true;
    for (uint32_t block = 0; block < block_count; ++block) {
      const size_t start = static_cast<size_t>(block) * kAlpRdTansBlockRows;
      const size_t end = std::min(bits.size(), start + kAlpRdTansBlockRows);
      const auto rows = static_cast<uint32_t>(end - start);
      std::vector<int64_t>& values = candidates[block].values;
      values.reserve(static_cast<size_t>(4) * rows);
      std::vector<int64_t> codes;
      std::vector<int64_t> tails;
      std::vector<int64_t> exceptions;
      std::vector<int64_t> exception_values;
      exception_values.reserve(rows);
      codes.reserve(rows);
      tails.reserve(rows);
      for (size_t row = start; row < end; ++row) {
        const uint64_t raw = bits[row];
        const auto front = static_cast<uint32_t>(raw >> right_width);
        const uint64_t tail = raw & ((UINT64_C(1) << right_width) - 1U);
        int rank = -1;
        for (size_t d = 0; d < ranked.size(); ++d) {
          if (fronts[d] == front) {
            rank = static_cast<int>(d);
            break;
          }
        }
        codes.push_back(rank < 0 ? 0 : rank);
        tails.push_back(static_cast<int64_t>(tail));
        if (rank < 0) {
          exceptions.push_back(static_cast<int64_t>(row - start));
          exception_values.push_back(static_cast<int64_t>(raw));
        }
      }
      values.insert(values.end(), codes.begin(), codes.end());
      values.insert(values.end(), tails.begin(), tails.end());
      values.insert(values.end(), exceptions.begin(), exceptions.end());
      values.insert(values.end(), exception_values.begin(),
                    exception_values.end());
      EncodedCol pfor = EncPforI64(values);
      EncodedCol bp128 = EncBp128I64(values);
      EncodedCol* leaf = nullptr;
      if (!pfor.buf.empty() &&
          (bp128.buf.empty() || pfor.buf.size() <= bp128.buf.size())) {
        leaf = &pfor;
      } else if (!bp128.buf.empty()) {
        leaf = &bp128;
      }
      if (leaf == nullptr) {
        feasible = false;
        break;
      }
      CandidateBlock& candidate = candidates[block];
      candidate.leaf_id = static_cast<uint8_t>(leaf->scheme);
      candidate.leaf_param = leaf->param;
      candidate.payload.resize(leaf->buf.size());
      if (!leaf->buf.empty()) {
        std::memcpy(candidate.payload.data(), leaf->buf.data(),
                    leaf->buf.size());
      }
      uint64_t first = 0;
      uint64_t minimum = 0;
      uint64_t maximum = 0;
      uint64_t sum = 0;
      bool numeric = false;
      if (!AlpRdTansComputeMetadata(bits.data() + start, rows, &first, &minimum,
                                    &maximum, &sum, &numeric)) {
        feasible = false;
        break;
      }
      candidate.flags = static_cast<uint8_t>(2U | (numeric ? 1U : 0U));
      candidate.first = first;
      candidate.minimum = minimum;
      candidate.maximum = maximum;
      candidate.sum = sum;
    }
    if (!feasible) {
      continue;
    }
    std::vector<std::vector<uint8_t>> payloads;
    payloads.reserve(candidates.size());
    for (const CandidateBlock& candidate : candidates) {
      payloads.push_back(candidate.payload);
    }
    AlpRdTansModel model;
    if (!AlpRdTansBuildModel(payloads, &model)) {
      continue;
    }
    for (CandidateBlock& candidate : candidates) {
      if (!AlpRdTansEncode(candidate.payload, model, &candidate.stream,
                           &candidate.stream_bits)) {
        feasible = false;
        break;
      }
    }
    if (!feasible) {
      continue;
    }
    std::vector<char> descriptors(
        static_cast<size_t>(block_count) * kAlpRdTansDescriptorBytes, '\0');
    std::vector<char> streams;
    uint32_t stream_offset = 0;
    auto put8 = [](char* p, uint8_t value) { *p = static_cast<char>(value); };
    auto put32 = [](char* p, uint32_t value) {
      const uint32_t be = htobe32(value);
      std::memcpy(p, &be, sizeof(be));
    };
    auto put64 = [](char* p, uint64_t value) {
      const uint64_t be = htobe64(value);
      std::memcpy(p, &be, sizeof(be));
    };
    for (uint32_t block = 0; block < block_count; ++block) {
      const CandidateBlock& candidate = candidates[block];
      char* descriptor = descriptors.data() + (static_cast<size_t>(block) *
                                               kAlpRdTansDescriptorBytes);
      const uint32_t rows = static_cast<uint32_t>(std::min<size_t>(
          kAlpRdTansBlockRows,
          bits.size() - (static_cast<size_t>(block) * kAlpRdTansBlockRows)));
      put8(descriptor, static_cast<uint8_t>(rows));
      put8(descriptor + 1, candidate.flags);
      put32(descriptor + 8, candidate.leaf_param);
      put32(descriptor + 12, static_cast<uint32_t>(candidate.values.size()));
      put8(descriptor + 4, candidate.leaf_id);
      put64(descriptor + 16, candidate.first);
      put64(descriptor + 24, candidate.minimum);
      put64(descriptor + 32, candidate.maximum);
      put64(descriptor + 40, candidate.sum);
      put32(descriptor + 48, stream_offset);
      put32(descriptor + 52, static_cast<uint32_t>(candidate.stream.size()));
      put32(descriptor + 56, candidate.stream_bits);
      if (candidate.stream.size() > UINT32_MAX - stream_offset) {
        feasible = false;
        break;
      }
      stream_offset += static_cast<uint32_t>(candidate.stream.size());
      streams.insert(streams.end(), candidate.stream.begin(),
                     candidate.stream.end());
    }
    if (!feasible) {
      continue;
    }
    EncodedCol encoded;
    encoded.scheme = Scheme::kAlpRdTans;
    encoded.param = block_count;
    encoded.buf.push_back(static_cast<char>(1));
    encoded.buf.push_back(static_cast<char>(0));
    AppendBE16(encoded.buf, static_cast<uint16_t>(block_count));
    encoded.buf.push_back(static_cast<char>(right_width));
    encoded.buf.push_back(static_cast<char>(ranked.size()));
    encoded.buf.push_back(static_cast<char>(8));
    encoded.buf.push_back(static_cast<char>(0));
    AppendBE16(encoded.buf, model.count);
    AppendBE16(encoded.buf, 0);
    for (size_t i = 0; i < ranked.size(); ++i) {
      AppendBE16(encoded.buf, fronts[i]);
    }
    for (uint32_t i = 0; i < model.count; ++i) {
      encoded.buf.push_back(static_cast<char>(model.symbols[i]));
      AppendBE16(encoded.buf, model.frequencies[i]);
    }
    encoded.buf.insert(encoded.buf.end(), descriptors.begin(),
                       descriptors.end());
    encoded.buf.insert(encoded.buf.end(), streams.begin(), streams.end());
    if (encoded.buf.size() >= best_size) {
      continue;
    }
    best_size = encoded.buf.size();
    best = std::move(encoded);
  }
  if (best.buf.empty()) {
    return {};
  }
#ifndef NDEBUG
  AlpRdTansRegion parsed;
  if (!ParseAlpRdTansRegion(best.buf.data(), static_cast<uint32_t>(bits.size()),
                            block_count, best.buf.data() + best.buf.size(),
                            &parsed) ||
      !AlpRdTansMetadataMatches(parsed)) {
    return {};
  }
#endif
  return best;
}

EncodedCol EncPatasF64WithBudget(const std::vector<uint64_t>& bits,
                                 size_t budget) {
  if (bits.empty() || bits.size() > PaxChunk::kRowGroupSize) {
    return {};
  }
  struct CandidateBlock {
    std::vector<uint8_t> meta;
    std::vector<uint8_t> payload;
    uint8_t flags = 0;
    uint64_t first = 0;
    uint64_t minimum = 0;
    uint64_t maximum = 0;
    uint64_t sum = 0;
  };
  const auto n = static_cast<uint32_t>(bits.size());
  const uint32_t block_count = (n + kPatasBlockRows - 1U) / kPatasBlockRows;
  const uint64_t header_and_desc =
      static_cast<uint64_t>(kPatasHeaderBytes) +
      (static_cast<uint64_t>(block_count) * kPatasDescriptorBytes);
  if (budget != kNoEncodeBudget && header_and_desc > budget) {
    return {};
  }
  std::vector<CandidateBlock> candidates(block_count);
  uint64_t running_bytes = header_and_desc;
  for (uint32_t block = 0; block < block_count; ++block) {
    const size_t start = static_cast<size_t>(block) * kPatasBlockRows;
    const uint32_t rows = static_cast<uint32_t>(
        std::min<size_t>(kPatasBlockRows, bits.size() - start));
    CandidateBlock& candidate = candidates[block];
    candidate.meta.reserve(static_cast<size_t>(rows) * 4U);
    candidate.payload.reserve(static_cast<size_t>(rows) * 8U);
    PatasHistory history;
    history.Reset();
    uint64_t previous = bits[start];
    history.Push(previous);
    uint32_t window_length = 0;
    uint32_t window_tz = 0;
    for (uint32_t local = 1; local < rows; ++local) {
      const uint64_t current = bits[start + local];
      const uint64_t xor_previous = current ^ previous;
      if (xor_previous == 0) {
        candidate.meta.push_back(static_cast<uint8_t>(kPatasRepeat));
        previous = current;
        history.Push(current);
        continue;
      }
      uint32_t best_rank = 1;
      uint32_t best_length = PatasPayloadBytes(xor_previous);
      uint32_t best_tz = PatasTrailingZeros(xor_previous);
      uint32_t best_age = 0;
      uint32_t best_cost = 3U + best_length;
      if (window_length != 0 && best_length == window_length &&
          best_tz == window_tz) {
        best_rank = 0;
        best_cost = 1U + window_length;
      }
      const uint32_t oldest = std::min<uint32_t>(local, kPatasMaxAge);
      for (uint32_t age = 1; age <= oldest; ++age) {
        const uint32_t position = local - age;
        if (!history.Holds(position)) {
          continue;
        }
        const uint64_t x = current ^ history.At(position);
        const uint32_t length = PatasPayloadBytes(x);
        if (length == 0) {
          continue;
        }
        const uint32_t cost = 4U + length;
        if (cost >= best_cost) {
          continue;
        }
        best_cost = cost;
        best_rank = 2;
        best_length = length;
        best_tz = PatasTrailingZeros(x);
        best_age = age;
      }
      if (best_rank == 2) {
        candidate.meta.push_back(static_cast<uint8_t>(kPatasHist));
        candidate.meta.push_back(static_cast<uint8_t>(best_length - 1U));
        candidate.meta.push_back(static_cast<uint8_t>(best_tz));
        candidate.meta.push_back(static_cast<uint8_t>(best_age));
        window_length = best_length;
        window_tz = best_tz;
      } else {
        if (best_rank == 0) {
          candidate.meta.push_back(static_cast<uint8_t>(kPatasWindow));
        } else {
          candidate.meta.push_back(static_cast<uint8_t>(kPatasPrev));
          candidate.meta.push_back(static_cast<uint8_t>(best_length - 1U));
          candidate.meta.push_back(static_cast<uint8_t>(best_tz));
          window_length = best_length;
          window_tz = best_tz;
        }
      }
      const uint64_t x = best_rank == 2
                             ? (current ^ history.At(local - best_age))
                             : xor_previous;
      for (uint32_t i = 0; i < best_length; ++i) {
        const uint32_t shift = best_tz + (i * 8U);
        candidate.payload.push_back(static_cast<uint8_t>((x >> shift) & 0xFFU));
      }
      previous = current;
      history.Push(current);
    }
    uint64_t first = 0;
    uint64_t minimum = 0;
    uint64_t maximum = 0;
    uint64_t sum = 0;
    bool numeric = false;
    if (!PatasComputeMetadata(bits.data() + start, rows, &first, &minimum,
                              &maximum, &sum, &numeric)) {
      return {};
    }
    candidate.flags = static_cast<uint8_t>(2U | (numeric ? 1U : 0U));
    candidate.first = first;
    candidate.minimum = minimum;
    candidate.maximum = maximum;
    candidate.sum = sum;
    running_bytes += candidate.meta.size() + candidate.payload.size();
    if (budget != kNoEncodeBudget && running_bytes > budget) {
      return {};
    }
  }
  uint64_t meta_total = 0;
  for (const CandidateBlock& candidate : candidates) {
    meta_total += candidate.meta.size();
  }
  uint64_t payload_total = 0;
  for (const CandidateBlock& candidate : candidates) {
    payload_total += candidate.payload.size();
  }
  const uint64_t region_size =
      static_cast<uint64_t>(kPatasHeaderBytes) +
      (static_cast<uint64_t>(block_count) * kPatasDescriptorBytes) +
      meta_total + payload_total;
  if (meta_total > UINT32_MAX || payload_total > UINT32_MAX ||
      region_size > UINT32_MAX) {
    return {};
  }
  EncodedCol encoded;
  encoded.scheme = Scheme::kPatas;
  encoded.param = block_count;
  encoded.buf.resize(static_cast<size_t>(region_size));
  auto put8 = [](char* p, uint8_t value) { *p = static_cast<char>(value); };
  auto put16 = [](char* p, uint16_t value) {
    const uint16_t be = htobe16(value);
    std::memcpy(p, &be, sizeof(be));
  };
  auto put32 = [](char* p, uint32_t value) {
    const uint32_t be = htobe32(value);
    std::memcpy(p, &be, sizeof(be));
  };
  auto put64 = [](char* p, uint64_t value) {
    const uint64_t be = htobe64(value);
    std::memcpy(p, &be, sizeof(be));
  };
  char* out = encoded.buf.data();
  put8(out, 0x50);
  put8(out + 1, 0x54);
  put8(out + 2, 1);
  put8(out + 3, static_cast<uint8_t>(kPatasBlockRows));
  put8(out + 4, 0);
  put16(out + 5, 0);
  put16(out + 7, static_cast<uint16_t>(block_count));
  put32(out + 9, 0);
  const uint64_t meta_base =
      static_cast<uint64_t>(kPatasHeaderBytes) +
      (static_cast<uint64_t>(block_count) * kPatasDescriptorBytes);
  uint64_t meta_cursor = meta_base;
  uint64_t payload_cursor = meta_base + meta_total;
  for (uint32_t block = 0; block < block_count; ++block) {
    const CandidateBlock& candidate = candidates[block];
    const uint32_t rows = static_cast<uint32_t>(std::min<size_t>(
        kPatasBlockRows,
        bits.size() - (static_cast<size_t>(block) * kPatasBlockRows)));
    char* descriptor = out + kPatasHeaderBytes +
                       (static_cast<size_t>(block) * kPatasDescriptorBytes);
    put8(descriptor, static_cast<uint8_t>(rows));
    put8(descriptor + 1, candidate.flags);
    put16(descriptor + 2, 0);
    put32(descriptor + 4, 0);
    put64(descriptor + 8, candidate.first);
    put64(descriptor + 16, candidate.minimum);
    put64(descriptor + 24, candidate.maximum);
    put64(descriptor + 32, candidate.sum);
    put32(descriptor + 40, static_cast<uint32_t>(meta_cursor));
    put32(descriptor + 44, static_cast<uint32_t>(candidate.meta.size()));
    put32(descriptor + 48, static_cast<uint32_t>(payload_cursor));
    put32(descriptor + 52, static_cast<uint32_t>(candidate.payload.size()));
    put64(descriptor + 56, 0);
    if (!candidate.meta.empty()) {
      std::memcpy(out + meta_cursor, candidate.meta.data(),
                  candidate.meta.size());
    }
    if (!candidate.payload.empty()) {
      std::memcpy(out + payload_cursor, candidate.payload.data(),
                  candidate.payload.size());
    }
    meta_cursor += candidate.meta.size();
    payload_cursor += candidate.payload.size();
  }
  if (encoded.buf.size() >= static_cast<size_t>(n) * 8U ||
      encoded.buf.size() > budget) {
    return {};
  }
#ifndef NDEBUG
  PatasRegion parsed;
  if (!ParsePatasRegion(encoded.buf.data(), n, block_count,
                        encoded.buf.data() + encoded.buf.size(), &parsed) ||
      !PatasMetadataMatches(parsed)) {
    return {};
  }
#endif
  return encoded;
}

EncodedCol EncPatasF64(const std::vector<uint64_t>& bits) {
  return EncPatasF64WithBudget(bits, kNoEncodeBudget);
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
    case PaxChunk::Scheme::kBp128:
      return 1.10;
    case PaxChunk::Scheme::kPfor:
    case PaxChunk::Scheme::kFastPfor:
    case PaxChunk::Scheme::kDeltaFastPfor:
      return 1.20;  // narrow packed scan + tiny exception patch
    case PaxChunk::Scheme::kEliasFano:
      return 2.29;  // 338K t/s
    case PaxChunk::Scheme::kConst:
      return 1.00;
    case PaxChunk::Scheme::kBitmap:
      return 1.50;
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kOpDict:
      return 1.30;
    case PaxChunk::Scheme::kRle:
    case PaxChunk::Scheme::kRleBp:
    case PaxChunk::Scheme::kOpRle:
    case PaxChunk::Scheme::kRleDict:
    case PaxChunk::Scheme::kRleDelta:
    case PaxChunk::Scheme::kRleIdx:
      return 3.00;  // run walk
    case PaxChunk::Scheme::kFreq:
    case PaxChunk::Scheme::kTopk:
      return 1.20;
    case PaxChunk::Scheme::kStreamVByte:
      return 1.12;
    case PaxChunk::Scheme::kDictX:
      return 1.60;
    case PaxChunk::Scheme::kArith:
    case PaxChunk::Scheme::kPla:
    case PaxChunk::Scheme::kMod:
    case PaxChunk::Scheme::kLane:
      return 1.20;
    case PaxChunk::Scheme::kSparse:
      return 1.60;
    case PaxChunk::Scheme::kDeltaFp:
      return 4.00;  // serial cumulative + unpack
    case PaxChunk::Scheme::kChimp128:
      return 3.00;
    case PaxChunk::Scheme::kFsst:
      return 2.00;  // string decode over small symbol table
    case PaxChunk::Scheme::kAlp:
      return 1.20;  // BitWeave-packed mantissa + one multiply per value
    case PaxChunk::Scheme::kAlpRdTans:
      return 3.00;
    case PaxChunk::Scheme::kPatas:
      return 1.80;
    case PaxChunk::Scheme::kFrontCode:
    case PaxChunk::Scheme::kTemplate:
    case PaxChunk::Scheme::kDStream:
      return 1.50;  // varchar-only schemes: the numeric pipeline never
                    // emits them, the cases pin the exhaustive switch
  }
  return 16.0;
}

namespace {
EncodedCol EncodeVarcharAdaptive(const std::vector<std::string_view>& sv,
                                 const AdaptiveEnv& env) {
  const bool kNoNewSchemes = env.no_new_schemes;
  EncodedCol best;
  best.scheme = Scheme::kPlain;
  // One exact-size allocation, then pointer writes: the per-string
  // length-prefix + payload loop ran through vector::insert twice per row.
  {
    size_t total = 0;
    for (const auto& s : sv) {
      total += 4 + s.size();
    }
    best.buf.resize(total);
    char* wp = best.buf.data();
    for (const auto& s : sv) {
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
    }
  }
  if (env.force_plain) {
    return best;
  }
  EncodedCol plain_cand = best;  // raw PLAIN, kept for FORCE_SCHEME
  bool all_same = !sv.empty();
  for (const auto& s : sv) {
    if (s != sv.front()) {
      all_same = false;
      break;
    }
  }
  std::vector<EncodedCol> candidates;  // priority order; strict '<' below
  candidates.reserve(8);
  if (all_same) {
    EncodedCol c;
    c.scheme = Scheme::kConst;
    AppendBE32(c.buf, static_cast<uint32_t>(sv.front().size()));
    c.buf.insert(c.buf.end(), sv.front().begin(), sv.front().end());
    candidates.push_back(std::move(c));
  } else {
    // Order-preserving dictionary first: byte-identical to kDict (same
    // header/code width/entry payload) but its sorted dictionary makes
    // every predicate -- equality AND range -- a code-window test, so at
    // an equal size it strictly dominates for native readers. opt-out
    // (kNoNewSchemes) keeps kDict, which stale cross-runtime readers know.
    if (!kNoNewSchemes) {
      candidates.push_back(EncOpDictStr(sv));
    }
    // Cascaded dictionary: inner-encoded code stream + flat or FSST pool
    // (BtrBlocks Dict+FSST). Wins whenever the codes or the string pool
    // compress below kDict's packed layout; the size check keeps it
    // honest when they do not.
    if (!kNoNewSchemes) {
      candidates.push_back(EncDictXStr(sv));
    }
    std::vector<std::string_view> dict;
    dict.reserve(sv.size());
    std::unordered_map<std::string_view, uint16_t> code;
    std::vector<uint64_t> codes;
    codes.reserve(sv.size());
    bool feasible = true;
    for (const auto& s : sv) {
      auto it = code.find(s);
      if (it == code.end()) {
        if (dict.size() >= 256) {
          feasible = false;
          break;
        }
        it = code.emplace(s, static_cast<uint16_t>(dict.size())).first;
        dict.push_back(s);
      }
      codes.push_back(it->second);
    }
    if (feasible) {
      const int cw = BitsNeeded(dict.size() - 1);
      EncodedCol d;
      d.scheme = Scheme::kDict;
      d.param = static_cast<uint32_t>(dict.size());
      AppendBE16(d.buf, static_cast<uint16_t>(dict.size()));
      AppendPackBits(d.buf, codes, cw);
      for (const auto& s : dict) {
        AppendBE32(d.buf, static_cast<uint32_t>(s.size()));
        d.buf.insert(d.buf.end(), s.begin(), s.end());
      }
      candidates.push_back(std::move(d));
    }
    // FSST: competitive when strings repeat long substrings (e.g. enum-like
    // or templated text). Costs a bit more to decode than DICT but often
    // wins on size for free-form text with shared suffixes/prefixes.
    if (!kNoNewSchemes) {
      candidates.push_back(EncFsstStr(sv));
      candidates.push_back(EncFrontCodeStr(sv));
      candidates.push_back(EncTemplateStr(sv));
      candidates.push_back(EncDStreamStr(sv));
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
    static const std::array<std::pair<const char*, Scheme>, 9> vmap = {{
        {"CONST", Scheme::kConst},
        {"DICT", Scheme::kDict},
        {"OPDICT", Scheme::kOpDict},
        {"FSST", Scheme::kFsst},
        {"FRONTCODE", Scheme::kFrontCode},
        {"PLAIN", Scheme::kPlain},
        {"DICTX", Scheme::kDictX},
        {"TEMPLATE", Scheme::kTemplate},
        {"DSTREAM", Scheme::kDStream},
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
    static constexpr auto kNumericOnlyNames = std::to_array<const char*>(
        {"RLE",      "FORBP",         "FOR_BP",    "FORBA",       "DELTAFP",
         "BITMAP",   "BITWEAVE",      "ELIASFANO", "BP128",       "PFOR",
         "FASTPFOR", "DELTAFASTPFOR", "ALP",       "RLEDICT",     "RLEBP",
         "RLE_BP",   "FREQ",          "TOPK",      "ARITH",       "SPARSE",
         "OPRLE",    "RLEDELTA",      "RLE_DELTA", "CHIMP128",    "ALPRDTANS",
         "PATAS",    "PLA",           "RLEIDX",    "STREAMVBYTE", "MOD",
         "LANE",     "LANES"});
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
    // String pipeline: CONST / DICT-VARCHAR (cap 256 codes) / FSST /
    // FRONT-CODE, smallest buffer wins, PLAIN as the fallback.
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
          {"BITMAP", Scheme::kBitmap},
          {"PLAIN", Scheme::kPlain},
          {"BITWEAVE", Scheme::kBitWeave},
          {"ELIASFANO", Scheme::kEliasFano},
          {"BP128", Scheme::kBp128},
          {"FSST", Scheme::kFsst},
          {"PFOR", Scheme::kPfor},
          {"FASTPFOR", Scheme::kFastPfor},
          {"DELTAFASTPFOR", Scheme::kDeltaFastPfor},
          {"ALP", Scheme::kAlp},
          {"RLEDICT", Scheme::kRleDict},
          {"RLEBP", Scheme::kRleBp},
          {"RLE_BP", Scheme::kRleBp},
          {"FREQ", Scheme::kFreq},
          {"TOPK", Scheme::kTopk},
          {"DICTX", Scheme::kDictX},
          {"ARITH", Scheme::kArith},
          {"SPARSE", Scheme::kSparse},
          {"OPRLE", Scheme::kOpRle},
          {"RLEDELTA", Scheme::kRleDelta},
          {"RLE_DELTA", Scheme::kRleDelta},
          {"CHIMP128", Scheme::kChimp128},
          {"ALPRDTANS", Scheme::kAlpRdTans},
          {"PATAS", Scheme::kPatas},
          {"PLA", Scheme::kPla},
          {"RLEIDX", Scheme::kRleIdx},
          {"STREAMVBYTE", Scheme::kStreamVByte},
          {"MOD", Scheme::kMod},
          {"LANE", Scheme::kLane},
          {"LANES", Scheme::kLane},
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
    candidates.reserve(48);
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
        // pushdown-capable: can answer range/count without full materialization
        if (s == Scheme::kEliasFano) {
          return 0.35;
        }
        // kOpDict answers EQ/range counts as a code-window scan.
        if (s == Scheme::kOpDict) {
          return 0.60;
        }
        // kRleDict folds the predicate per RUN once the dictionary pass
        // table is built.
        if (s == Scheme::kRleDict) {
          return 0.70;
        }
        if (s == Scheme::kRleBp) {
          return 0.65;
        }
        if (s == Scheme::kRleDelta) {
          return 0.60;
        }
        if (s == Scheme::kRleIdx) {
          return 0.45;
        }
        if (s == Scheme::kOpRle) {
          return 0.55;
        }
        if (s == Scheme::kFreq) {
          return 0.75;
        }
        if (s == Scheme::kTopk) {
          return 0.60;
        }
        if (s == Scheme::kBp128) {
          return 0.65;
        }
        if (s == Scheme::kDeltaFastPfor) {
          return 1.00;
        }
        if (s == Scheme::kChimp128) {
          return 0.35;
        }
        if (s == Scheme::kAlpRdTans) {
          return 0.40;
        }
        if (s == Scheme::kPatas) {
          return 0.50;
        }
        if (s == Scheme::kArith || s == Scheme::kLane || s == Scheme::kPla) {
          return 0.75;
        }
        if (s == Scheme::kSparse) {
          return 0.85;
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
        if (s == Scheme::kRleDict || s == Scheme::kOpRle ||
            s == Scheme::kRleBp || s == Scheme::kRleDelta) {
          return 0.90;
        }
        if (s == Scheme::kRleIdx) {
          return 0.80;
        }
        if (s == Scheme::kChimp128 || s == Scheme::kAlpRdTans) {
          return 0.40;
        }
        if (s == Scheme::kPatas) {
          return 0.50;
        }
        if (s == Scheme::kBp128 || s == Scheme::kDeltaFastPfor) {
          return 0.85;
        }
        if (s == Scheme::kFastPfor) {
          return 0.80;
        }
        if (s == Scheme::kArith || s == Scheme::kLane || s == Scheme::kPla) {
          return 0.80;
        }
        if (s == Scheme::kTopk) {
          return 0.60;
        }
        if (s == Scheme::kSparse) {
          return 0.70;
        }
        return 1.0;
      case AccessHint::kPointLookup:
        if (s == Scheme::kStreamVByte) {
          return 0.85;
        }
        if (s == Scheme::kRle || s == Scheme::kRleDict || s == Scheme::kOpRle) {
          return 1.50;  // poor random access
        }
        if (s == Scheme::kRleDelta) {
          return 1.35;
        }
        if (s == Scheme::kRleIdx) {
          return 0.95;
        }
        if (s == Scheme::kBp128) {
          return 1.10;
        }
        if (s == Scheme::kChimp128) {
          return 1.05;
        }
        if (s == Scheme::kAlpRdTans) {
          return 6.00;
        }
        if (s == Scheme::kPatas) {
          return 1.30;
        }
        if (s == Scheme::kLane) {
          return 1.05;
        }
        if (s == Scheme::kFastPfor) {
          return 2.20;
        }
        if (s == Scheme::kDeltaFastPfor) {
          return 3.00;
        }
        return 1.0;
      case AccessHint::kSortKey:
        if (s == Scheme::kEliasFano || s == Scheme::kRleBp ||
            s == Scheme::kRleDelta) {
          return 0.70;
        }
        if (s == Scheme::kRleIdx) {
          return 0.55;
        }
        if (s == Scheme::kBp128) {
          return 0.90;
        }
        return 1.0;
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
  // kAlp (ALP) and kAlpRdTans sizes are cross-checked here; kAlp is always
  // generated before kAlpRdTans.
  size_t alp_size = SIZE_MAX;
  auto consider = [&](EncodedCol cand) {
    if (cand.buf.empty()) {
      return;
    }
    if (!budgeted) {
      candidates.push_back(cand);
    }
    if (cand.scheme == Scheme::kAlp) {
      alp_size = cand.buf.size();
    }
    // ALPRDTANS enters the cost race only when it beats BOTH the PLAIN
    // baseline and plain ALP; at an equal or larger size ALP's cheaper
    // mantissa packing is the better buy.
    if (cand.scheme == Scheme::kAlpRdTans &&
        (cand.buf.size() >= plain_cand.buf.size() ||
         (alp_size != SIZE_MAX && cand.buf.size() >= alp_size))) {
      return;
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
  if (forced_scheme == nullptr) {
    if (all_same) {
      return EncConstI64(vals[0]);
    }
    if (!kNoNewSchemes && !is_double && vals.size() > 2) {
      const uint64_t step =
          static_cast<uint64_t>(vals[1]) - static_cast<uint64_t>(vals[0]);
      bool exact = step != 0;
      for (size_t i = 1; exact && i < vals.size(); ++i) {
        exact = static_cast<uint64_t>(vals[i]) -
                    static_cast<uint64_t>(vals[i - 1]) ==
                step;
      }
      if (exact) {
        EncodedCol arithmetic = EncArithI64(vals);
        if (!arithmetic.buf.empty()) {
          return arithmetic;
        }
      }
    }
  }
  const int distinct_hint =
      static_cast<int>(prof.is_i64 ? prof.xorset.size() : prof.distinct.size());
  if (forced_scheme != nullptr && forced_known &&
      (!kNoNewSchemes || static_cast<uint8_t>(forced_kind) < 8U)) {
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
      case Scheme::kBitmap:
        if (distinct_hint == 2) {
          direct = EncBitmap(vals);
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
      case Scheme::kEliasFano:
        if (!is_double && prof.mono && vals.size() > 1) {
          direct = EncEliasFanoI64(vals);
        }
        break;
      case Scheme::kPfor:
        if (!is_double && vals.size() > 1) {
          direct = EncPforI64(vals);
        }
        break;
      case Scheme::kFastPfor:
        if (!is_double && !vals.empty()) {
          direct = EncFastPforI64(vals);
        }
        break;
      case Scheme::kDeltaFastPfor:
        if (!is_double && !vals.empty()) {
          direct = EncDeltaFastPforI64(vals);
        }
        break;
      case Scheme::kAlp:
        if (is_double && vals.size() > 1) {
          direct = EncAlpF64(ubits);
        }
        break;
      case Scheme::kRleDict:
        if (distinct_hint <= 1024) {
          direct = EncRleDictI64(vals);
        }
        break;
      case Scheme::kRleBp:
        if (vals.size() > 1) {
          direct = EncRleBpI64(vals, kNoEncodeBudget, distinct_hint);
        }
        break;
      case Scheme::kFreq:
        if (vals.size() > 1) {
          direct = EncFreqI64(vals);
        }
        break;
      case Scheme::kTopk:
        if (!is_double && vals.size() > 1) {
          direct = EncTopKI64(vals);
        }
        break;
      case Scheme::kDictX:
        if (distinct_hint <= 1024) {
          direct = EncDictXI64(vals);
        }
        break;
      case Scheme::kArith:
        if (!is_double && vals.size() > 1) {
          direct = EncArithI64(vals);
        }
        break;
      case Scheme::kPla:
        if (!is_double && vals.size() > 1) {
          direct = EncPlaI64(vals);
        }
        break;
      case Scheme::kMod:
        if (!is_double && vals.size() > 1) {
          direct = EncModI64(vals);
        }
        break;
      case Scheme::kLane:
        if (!is_double && vals.size() > 1) {
          direct = EncLaneI64(vals);
        }
        break;
      case Scheme::kSparse:
        if (prof.has_null) {
          direct = EncSparseI64(vals, prof.null_bmp);
        }
        break;
      case Scheme::kOpDict:
        if (!is_double && distinct_hint <= 1024) {
          direct = EncOpDictI64(vals);
        }
        break;
      case Scheme::kOpRle:
        if (!is_double && distinct_hint <= 1024) {
          direct = EncOpRleI64(vals);
        }
        break;
      case Scheme::kRleIdx:
        if (!is_double && !vals.empty()) {
          direct = EncRleIdxI64(vals);
        }
        break;
      case Scheme::kStreamVByte:
        if (!is_double && !vals.empty()) {
          direct = EncStreamVByteI64(vals);
        }
        break;
      case Scheme::kBp128:
        if (!is_double && !vals.empty()) {
          direct = EncBp128I64(vals);
        }
        break;
      case Scheme::kRleDelta:
        if (!is_double && !vals.empty()) {
          direct = EncRleDeltaI64(vals);
        }
        break;
      case Scheme::kChimp128:
        if (is_double && !prof.has_null) {
          direct = EncChimp128F64(ubits);
        }
        break;
      case Scheme::kAlpRdTans:
        if (is_double && !prof.has_null) {
          direct = EncAlpRdTansF64(ubits);
        }
        break;
      case Scheme::kPatas:
        if (is_double && !prof.has_null) {
          direct = EncPatasF64(ubits);
        }
        break;
      case Scheme::kFsst:
      case Scheme::kFrontCode:
      case Scheme::kTemplate:
      case Scheme::kDStream:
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

  if (distinct_hint == 2) {
    consider(EncBitmap(vals, budget_for(Scheme::kBitmap)));
  }
  consider(EncRleI64(vals, budget_for(Scheme::kRle)));
  if (!kNoNewSchemes && vals.size() > 1) {
    consider(EncRleBpI64(vals, budget_for(Scheme::kRleBp), distinct_hint));
  }
  if (!kNoNewSchemes && !is_double && vals.size() > 1) {
    consider(EncRleIdxI64(vals, budget_for(Scheme::kRleIdx)));
  }
  if (!kNoNewSchemes && !is_double && !vals.empty()) {
    consider(EncStreamVByteI64(vals, budget_for(Scheme::kStreamVByte)));
  }
  const bool force_rle_delta = forced_scheme != nullptr &&
                               (std::strcmp(forced_scheme, "RLEDELTA") == 0 ||
                                std::strcmp(forced_scheme, "RLE_DELTA") == 0);
  if (!kNoNewSchemes && !is_double && !vals.empty()) {
    EncodedCol rle_delta = EncRleDeltaI64(vals, budget_for(Scheme::kRleDelta));
    if (force_rle_delta || RleDeltaAdaptiveApplicable(vals, rle_delta)) {
      consider(std::move(rle_delta));
    }
  }
  if (!kNoNewSchemes && distinct_hint <= 1024) {
    consider(EncRleDictI64(vals, budget_for(Scheme::kRleDict), distinct_hint));
  }
  if (distinct_hint <= 1024) {
    consider(EncDictI64(vals, budget_for(Scheme::kDict), distinct_hint));
  }
  if (!kNoNewSchemes && distinct_hint <= 1024) {
    consider(EncDictXI64(vals, budget_for(Scheme::kDictX), distinct_hint));
  }
  if (!kNoNewSchemes && vals.size() > 1) {
    consider(EncFreqI64(vals, budget_for(Scheme::kFreq)));
  }
  if (!kNoNewSchemes && !is_double && vals.size() > 1) {
    consider(EncTopKI64(vals, budget_for(Scheme::kTopk)));
  }
  if (!kNoNewSchemes && !is_double && vals.size() > 1) {
    consider(EncArithI64(vals, budget_for(Scheme::kArith)));
  }
  if (!kNoNewSchemes && !is_double && vals.size() > 1) {
    consider(EncPlaI64(vals, budget_for(Scheme::kPla)));
  }
  if (!kNoNewSchemes && !is_double && vals.size() > 1) {
    consider(EncModI64(vals, budget_for(Scheme::kMod)));
  }
  if (!kNoNewSchemes && !is_double && vals.size() > 1) {
    consider(EncLaneI64(vals, budget_for(Scheme::kLane)));
  }
  if (!kNoNewSchemes && prof.has_null) {
    consider(EncSparseI64(vals, prof.null_bmp, budget_for(Scheme::kSparse)));
  }
  if (!kNoNewSchemes && !is_double && distinct_hint <= 1024) {
    consider(EncOpDictI64(vals, budget_for(Scheme::kOpDict), distinct_hint));
  }
  if (!kNoNewSchemes && !is_double && distinct_hint <= 1024) {
    consider(EncOpRleI64(vals, budget_for(Scheme::kOpRle), distinct_hint));
  }
  if (!is_double && prof.mono) {
    consider(EncDeltaFp(vals, budget_for(Scheme::kDeltaFp)));
  }
  if (!bitweave_cand.buf.empty()) {
    consider(std::move(bitweave_cand));
  } else if (!kNoNewSchemes && !is_double) {
    consider(EncBitWeaveI64(vals, budget_for(Scheme::kBitWeave)));
  }
  if (!kNoNewSchemes && !is_double && !vals.empty()) {
    consider(EncBp128I64(vals, budget_for(Scheme::kBp128)));
  }
  if (!kNoNewSchemes && !is_double && vals.size() > 1) {
    consider(EncPforI64(vals, budget_for(Scheme::kPfor)));
  }
  if (!kNoNewSchemes && !is_double && !vals.empty()) {
    consider(EncFastPforI64(vals, budget_for(Scheme::kFastPfor)));
  }
  if (!kNoNewSchemes && !is_double && !vals.empty() &&
      !DeltaFastPforStationaryDeltas(vals)) {
    consider(EncDeltaFastPforI64(vals, budget_for(Scheme::kDeltaFastPfor)));
  }
  consider(EncForBA(vals, budget_for(Scheme::kForBp)));
  if (!kNoNewSchemes && prof.mono && vals.size() > 1 && !is_double) {
    consider(EncEliasFanoI64(vals, budget_for(Scheme::kEliasFano)));
  }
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
  bool alp_rd_tans_applicable = false;
  if (is_double && !prof.has_null && !kNoNewSchemes && distinct_hint > 256) {
    alp_rd_tans_applicable = true;
    size_t changed_bits = 0;
    size_t block_count = 0;
    for (size_t block = 0; block < ubits.size(); block += kAlpRdTansBlockRows) {
      const size_t end = std::min(ubits.size(), block + kAlpRdTansBlockRows);
      const uint64_t anchor = ubits[block];
      uint64_t changed = 0;
      for (size_t row = block; row < end; ++row) {
        const uint64_t raw = ubits[row];
        if ((raw & UINT64_C(0x7ff0000000000000)) ==
            UINT64_C(0x7ff0000000000000)) {
          alp_rd_tans_applicable = false;
          break;
        }
        changed |= raw ^ anchor;
      }
      if (!alp_rd_tans_applicable) {
        break;
      }
      changed_bits += static_cast<size_t>(__builtin_popcountll(changed));
      ++block_count;
    }
    if (alp_rd_tans_applicable && changed_bits >= 45U * block_count) {
      alp_rd_tans_applicable = false;
    }
  }
  if (is_double && !prof.has_null &&
      ((forced_known && forced_kind == Scheme::kAlpRdTans) ||
       alp_rd_tans_applicable)) {
    EncodedCol alp_rd_tans = EncAlpRdTansF64(ubits);
    if ((forced_known && forced_kind == Scheme::kAlpRdTans) ||
        (!alp_rd_tans.buf.empty() && alp_rd_tans.buf.size() >= 6 &&
         static_cast<uint8_t>(alp_rd_tans.buf[5]) <= 2)) {
      consider(std::move(alp_rd_tans));
    }
  }
  if (is_double && !prof.has_null && !kNoNewSchemes) {
    consider(EncPatasF64WithBudget(ubits, budget_for(Scheme::kPatas)));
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
    // A silently-ignored force is a measurement trap: the JS scheme driver
    // reads the actual enc byte out of every footer, but a C++ benchmark
    // that trusts the env label would profile the wrong encoder (BITMAP
    // needs exactly 2 distinct values, CONST all-equal, ...). Every path
    // that applied the force returned above, so reaching this point means
    // the name was unknown or the scheme infeasible -- warn once.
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
    case Scheme::kRleBp:
      encoded = EncRleBpI64(input);
      break;
    case Scheme::kRleIdx:
      encoded = EncRleIdxI64(input);
      break;
    case Scheme::kStreamVByte:
      encoded = EncStreamVByteI64(input);
      break;
    case Scheme::kRleDelta:
      encoded = EncRleDeltaI64(input);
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
    case Scheme::kRleDict: {
      std::unordered_set<int64_t> distinct(input.begin(), input.end());
      if (distinct.size() > UINT16_MAX) {
        return std::nullopt;
      }
      encoded = EncRleDictI64(input);
      break;
    }
    case Scheme::kOpRle: {
      std::unordered_set<int64_t> distinct(input.begin(), input.end());
      if (distinct.size() > UINT16_MAX) {
        return std::nullopt;
      }
      encoded = EncOpRleI64(input);
      break;
    }
    case Scheme::kDictX: {
      std::unordered_set<int64_t> distinct(input.begin(), input.end());
      if (distinct.size() > UINT16_MAX) {
        return std::nullopt;
      }
      encoded = EncDictXI64(input);
      break;
    }
    case Scheme::kFreq:
      encoded = EncFreqI64(input);
      break;
    case Scheme::kTopk:
      encoded = EncTopKI64(input);
      break;
    case Scheme::kArith:
      encoded = EncArithI64(input);
      break;
    case Scheme::kPla:
      encoded = EncPlaI64(input);
      break;
    case Scheme::kMod:
      encoded = EncModI64(input);
      break;
    case Scheme::kLane:
      encoded = EncLaneI64(input);
      break;
    case Scheme::kSparse:
      return std::nullopt;
    case Scheme::kDeltaFp:
      encoded = EncDeltaFp(input);
      break;
    case Scheme::kBitmap: {
      std::unordered_set<int64_t> distinct(input.begin(), input.end());
      if (distinct.size() != 2) {
        return std::nullopt;
      }
      encoded = EncBitmap(input);
      break;
    }
    case Scheme::kBitWeave:
      encoded = EncBitWeaveI64(input);
      break;
    case Scheme::kBp128:
      encoded = EncBp128I64(input);
      break;
    case Scheme::kEliasFano:
      encoded = EncEliasFanoI64(input);
      break;
    case Scheme::kPfor:
      encoded = EncPforI64(input);
      break;
    case Scheme::kFastPfor:
      encoded = EncFastPforI64(input);
      break;
    case Scheme::kDeltaFastPfor:
      encoded = EncDeltaFastPforI64(input);
      break;
    case Scheme::kChimp128:
    case Scheme::kAlpRdTans:
    case Scheme::kPatas:
    case Scheme::kAlp:
    case Scheme::kFsst:
    case Scheme::kFrontCode:
    case Scheme::kTemplate:
    case Scheme::kDStream:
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
    case Scheme::kAlpRdTans:
      encoded = EncAlpRdTansF64(input);
      break;
    case Scheme::kPatas:
      encoded = EncPatasF64(input);
      break;
    case Scheme::kAlp:
      encoded = EncAlpF64(input);
      break;
    default: {
      // Bit-pattern-compatible int64 codecs (kConst, kRle, kDict, kOpDict,
      // kForBp, kBitWeave, kFreq, kTopk, kRleX, kDictX, etc.) operate directly
      // on the 64-bit IEEE-754 representation; delegate to EncodeInt64Block and
      // tag the resulting block as kDoubleBits.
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
  EncodedCol encoded;
  switch (scheme) {
    case Scheme::kPlain:
      encoded.scheme = Scheme::kPlain;
      for (const std::string& value : values) {
        AppendBE32(encoded.buf, static_cast<uint32_t>(value.size()));
        encoded.buf.insert(encoded.buf.end(), value.begin(), value.end());
      }
      break;
    case Scheme::kConst: {
      for (size_t i = 1; i < values.size(); ++i) {
        if (values[i] != values[0]) {
          return std::nullopt;
        }
      }
      encoded.scheme = Scheme::kConst;
      AppendBE32(encoded.buf, static_cast<uint32_t>(values[0].size()));
      encoded.buf.insert(encoded.buf.end(), values[0].begin(), values[0].end());
      break;
    }
    case Scheme::kDict:
    case Scheme::kOpDict: {
      std::vector<std::string_view> views;
      views.reserve(values.size());
      for (const std::string& value : values) {
        views.push_back(value);
      }
      encoded = EncOpDictStr(views);
      if (!encoded.buf.empty()) {
        encoded.scheme = scheme;
      }
      break;
    }
    case Scheme::kFsst: {
      std::vector<std::string_view> views;
      views.reserve(values.size());
      for (const std::string& value : values) {
        views.push_back(value);
      }
      encoded = EncFsstStr(views);
      break;
    }
    case Scheme::kFrontCode: {
      std::vector<std::string_view> views;
      views.reserve(values.size());
      for (const std::string& value : values) {
        views.push_back(value);
      }
      encoded = EncFrontCodeStr(views);
      break;
    }
    case Scheme::kDictX: {
      std::vector<std::string_view> views;
      views.reserve(values.size());
      for (const std::string& value : values) {
        views.push_back(value);
      }
      encoded = EncDictXStr(views);
      break;
    }
    case Scheme::kTemplate: {
      std::vector<std::string_view> views;
      views.reserve(values.size());
      for (const std::string& value : values) {
        views.push_back(value);
      }
      encoded = EncTemplateStr(views);
      break;
    }
    case Scheme::kDStream: {
      std::vector<std::string_view> views;
      views.reserve(values.size());
      for (const std::string& value : values) {
        views.push_back(value);
      }
      encoded = EncDStreamStr(views);
      break;
    }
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

  if (block.scheme == Scheme::kRleDelta) {
    if (!DecodeRleDeltaAll(region, n, block.param, region_end, output.data())) {
      std::fill(output.begin(), output.begin() + n, 0);
    }
    return;
  }

  if (block.scheme == Scheme::kRleDict) {
    // [d u16][dict d x 8B][runs u32][{code cb B}{len u32}] x runs. Single
    // pass over the run table, filling dict[code] per run (clamped codes
    // decode as raw 0, rows past the run walk as 0 -- mirrors kRle above).
    if (region + 2 > region_end) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    const uint16_t d = ReadBE16(region);
    if (d == 0) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    const int cb = (BitsNeeded(d - 1) + 7) / 8;
    const char* dict = region + 2;
    const char* runs_hdr = dict + (static_cast<size_t>(d) * 8);
    if (runs_hdr + 4 > region_end) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    const uint32_t runs = ReadBE32(runs_hdr);
    if (runs_hdr + 4 +
            (static_cast<size_t>(runs) * (static_cast<size_t>(cb) + 4)) >
        region_end) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    uint32_t row = 0;
    const char* q = runs_hdr + 4;
    for (uint32_t run = 0; run < runs && row < n; ++run) {
      uint64_t code = 0;
      for (int b = 0; b < cb; ++b) {
        code = (code << 8) | static_cast<uint64_t>(static_cast<uint8_t>(q[b]));
      }
      const int64_t value =
          (code >= d) ? 0
                      : static_cast<int64_t>(
                            ReadBE64(dict + (static_cast<size_t>(code) * 8)));
      const uint32_t len = ReadBE32(q + cb);
      const auto end = static_cast<uint32_t>(
          std::min<uint64_t>(n, static_cast<uint64_t>(row) + len));
      std::fill(output.begin() + row, output.begin() + end, value);
      row = end;
      q += static_cast<size_t>(cb) + 4;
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

  if (block.scheme == Scheme::kPfor) {
    const auto avail = static_cast<size_t>(region_end - region);
    if (avail < 11) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    const auto base = static_cast<int64_t>(ReadBE64(region));
    const int width = static_cast<int>(static_cast<uint8_t>(region[8]));
    if (width > 64) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    const uint32_t exceptions = ReadBE16(region + 9);
    const char* packed = region + 11;
    // The packed plane is ceil(n*width/8) bytes and the exception table is
    // 10 bytes per entry. Bound BOTH against the region before unpacking:
    // a header-only check let a truncated packed plane be read out of bounds.
    const size_t packed_bytes =
        (static_cast<size_t>(n) * static_cast<size_t>(width) + 7) / 8;
    const size_t exception_bytes = static_cast<size_t>(exceptions) * 10;
    if (packed_bytes > avail - 11 ||
        exception_bytes > avail - 11 - packed_bytes) {
      std::fill(output.begin(), output.begin() + n, 0);
      return;
    }
    for (uint32_t i = 0; i < n; ++i) {
      const uint64_t offset = UnpackBitAt(
          packed, static_cast<uint64_t>(i) * static_cast<uint64_t>(width),
          width);
      output[i] = static_cast<int64_t>(static_cast<uint64_t>(base) + offset);
    }
    const char* exception = packed + packed_bytes;
    for (uint32_t i = 0; i < exceptions && exception + 10 <= region_end; ++i) {
      const uint32_t position = ReadBE16(exception);
      if (position < n) {
        output[position] = static_cast<int64_t>(ReadBE64(exception + 2));
      }
      exception += 10;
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
  } else if (block.scheme == Scheme::kFrontCode) {
    const uint32_t restart_every = block.param & 0x7FFFU;
    if (restart_every == 0 || region + 6 > region_end) {
      return false;
    }
    const uint16_t restart_count = ReadBE16(region);
    const uint32_t stream_length = ReadBE32(region + 2);
    const char* restart_table = region + 6;
    if (restart_table + (static_cast<size_t>(restart_count) * 4) > region_end) {
      return false;
    }
    const char* cursor =
        restart_table + (static_cast<size_t>(restart_count) * 4);
    const char* stream_end = cursor + stream_length;
    if (stream_end > region_end) {
      return false;
    }
    std::string current;
    for (uint32_t row = 0; row < block.row_count; ++row) {
      if (cursor + 4 > stream_end) {
        return false;
      }
      const uint16_t prefix_length = ReadBE16(cursor);
      const uint16_t suffix_length = ReadBE16(cursor + 2);
      cursor += 4;
      if (prefix_length > current.size() ||
          cursor + suffix_length > stream_end) {
        return false;
      }
      current.resize(prefix_length);
      current.append(cursor, suffix_length);
      cursor += suffix_length;
      match(row, current);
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
  switch (scheme) {
    case PaxChunk::Scheme::kFsst:
    case PaxChunk::Scheme::kFrontCode:
    case PaxChunk::Scheme::kTemplate:
    case PaxChunk::Scheme::kDStream:
      return true;
    default:
      return false;
  }
}

bool IsVarcharPaxScheme(PaxChunk::Scheme scheme) noexcept {
  switch (scheme) {
    case PaxChunk::Scheme::kPlain:
    case PaxChunk::Scheme::kConst:
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kOpDict:
    case PaxChunk::Scheme::kDictX:
    case PaxChunk::Scheme::kFsst:
    case PaxChunk::Scheme::kFrontCode:
    case PaxChunk::Scheme::kTemplate:
    case PaxChunk::Scheme::kDStream:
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
  if (scheme == PaxChunk::Scheme::kRleDelta) {
    return pax_detail::DecodeRleDeltaAll(region, n, param, region_end, output);
  }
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
  if (scheme == PaxChunk::Scheme::kFrontCode) {
    const uint32_t re = param & 0x7FFFU;
    if (re == 0 || region + 6 > region_end) {
      return false;
    }
    const uint32_t nrestart = ReadBE16(region);
    const uint32_t stream_len = ReadBE32(region + 2);
    const char* rtable = region + 6;
    if (rtable + (static_cast<size_t>(nrestart) * 4) > region_end) {
      return false;
    }
    const char* stream = rtable + (static_cast<size_t>(nrestart) * 4);
    if (stream + stream_len > region_end) {
      return false;
    }
    const char* send = stream + stream_len;
    std::string cur;
    auto cur_block = static_cast<uint32_t>(-1);
    const char* q = nullptr;
    for (uint32_t i = 0; i < n; ++i) {
      const uint32_t b = i / re;
      if (b != cur_block) {
        if (b >= nrestart) {
          return false;
        }
        const uint32_t ro = ReadBE32(rtable + (static_cast<size_t>(b) * 4));
        if (ro > stream_len) {
          return false;
        }
        q = stream + ro;
        cur.clear();
        cur_block = b;
      }
      if (q + 4 > send) {
        return false;
      }
      const uint32_t hdr = ReadBE32(q);
      const uint32_t plen = hdr >> 16;
      const uint32_t slen = hdr & 0xFFFFU;
      if (plen > cur.size() || slen > static_cast<uint64_t>(send - q) - 4U) {
        return false;
      }
      cur.resize(plen);
      cur.append(q + 4, slen);
      q += 4 + slen;
      emit(i, cur);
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
  if (scheme == PaxChunk::Scheme::kDStream) {
    DStreamRegion t;
    if (ParseDStreamRegion(region, n, param, region_end, &t)) {
      if (!lengths_only) {
        ReserveGeometric(*bytes_out, static_cast<size_t>(t.stream_len) * 2U);
      }
      const char* sp = t.stream;
      const char* const send = t.stream + t.stream_len;
      const char* ep = t.exc;
      uint32_t conf_rank = 0;
      uint32_t exc_rank = 0;
      for (uint32_t i = 0; i < n; ++i) {
        const bool is_null = nulls != nullptr && nulls[row_base + i] != 0;
        const bool conforms = DStreamConforms(t, i);
        if (!conforms) {
          if (exc_rank >= t.nexc || ep + 4 > region_end) {
            return false;
          }
          const uint32_t len = ReadBE32(ep);
          if (std::cmp_less(region_end - (ep + 4), len)) {
            return false;
          }
          if (!is_null) {
            if (!lengths_only && len != 0) {
              const auto* p = reinterpret_cast<const uint8_t*>(ep + 4);
              bytes_out->insert(bytes_out->end(), p, p + len);
            }
            *cursor_len += len;
          }
          (*ends_out)[row_base + i] = *cursor_len;
          ep += 4 + len;
          ++exc_rank;
          continue;
        }
        if (conf_rank >= t.nconf || sp + 1 > send) {
          return false;
        }
        const uint32_t clen = static_cast<uint8_t>(*sp++);
        if (std::cmp_less(send - sp, clen)) {
          return false;
        }
        if (!is_null) {
          const auto* codes = reinterpret_cast<const uint8_t*>(sp);
          uint32_t row_len = 0;
          for (uint32_t k = 0; k < clen; ++k) {
            const uint32_t c = codes[k];
            if (c == 0) {
              if (k + 1 >= clen) {
                return false;
              }
              if (!lengths_only) {
                bytes_out->push_back(codes[++k]);
              } else {
                ++k;
              }
              ++row_len;
            } else if (c <= t.nsym) {
              const uint8_t slen = t.sym_len[c - 1];
              if (!lengths_only && slen != 0) {
                const auto* p = reinterpret_cast<const uint8_t*>(t.sym[c - 1]);
                bytes_out->insert(bytes_out->end(), p, p + slen);
              }
              row_len += slen;
            } else {
              return false;
            }
          }
          *cursor_len += row_len;
        }
        (*ends_out)[row_base + i] = *cursor_len;
        sp += clen;
        ++conf_rank;
      }
      return true;
    }
  }
  if (scheme == PaxChunk::Scheme::kTemplate) {
    TemplateRegion t;
    if (ParseTemplateRegion(region, n, param, region_end, &t) &&
        t.nconf <= PaxChunk::kRowGroupSize) {
      std::array<std::array<int64_t, PaxChunk::kRowGroupSize>,
                 kTemplateMaxSegments>
          seg_vals{};
      for (uint32_t s = 0; s < t.nseg; ++s) {
        if (t.nconf > 0) {
          DecodeInt64RegionFast(t.seg[s], t.seg_end[s], t.seg_scheme[s],
                                t.seg_param[s], t.nconf, seg_vals[s].data());
        }
      }
      uint32_t fixed_len = t.lit_len[t.nseg];
      for (uint32_t s = 0; s < t.nseg; ++s) {
        fixed_len += t.lit_len[s] + t.widths[s];
      }
      if (!lengths_only) {
        ReserveGeometric(*bytes_out, static_cast<size_t>(t.nconf) * fixed_len);
      }
      const char* ep = t.exc;
      uint32_t conf_rank = 0;
      uint32_t exc_rank = 0;
      std::array<uint8_t, kTemplateMaxWidth> digits{};
      for (uint32_t i = 0; i < n; ++i) {
        const bool is_null = nulls != nullptr && nulls[row_base + i] != 0;
        const bool conforms = TemplateConforms(t, i);
        if (!conforms) {
          if (exc_rank >= t.nexc || ep + 4 > region_end) {
            return false;
          }
          const uint32_t len = ReadBE32(ep);
          if (std::cmp_less(region_end - (ep + 4), len)) {
            return false;
          }
          if (!is_null) {
            if (!lengths_only && len != 0) {
              const auto* p = reinterpret_cast<const uint8_t*>(ep + 4);
              bytes_out->insert(bytes_out->end(), p, p + len);
            }
            *cursor_len += len;
          }
          (*ends_out)[row_base + i] = *cursor_len;
          ep += 4 + len;
          ++exc_rank;
          continue;
        }
        if (conf_rank >= t.nconf) {
          return false;
        }
        if (!is_null) {
          if (!lengths_only) {
            for (uint32_t s = 0; s < t.nseg; ++s) {
              if (t.lit_len[s] != 0) {
                const auto* p = reinterpret_cast<const uint8_t*>(t.lit[s]);
                bytes_out->insert(bytes_out->end(), p, p + t.lit_len[s]);
              }
              auto u = static_cast<uint64_t>(seg_vals[s][conf_rank]);
              const uint32_t w = t.widths[s];
              for (uint32_t d = w; d > 0; --d) {
                digits[d - 1] = static_cast<uint8_t>('0' + (u % 10));
                u /= 10;
              }
              bytes_out->insert(bytes_out->end(), digits.data(),
                                digits.data() + w);
            }
            if (t.lit_len[t.nseg] != 0) {
              const auto* p = reinterpret_cast<const uint8_t*>(t.lit[t.nseg]);
              bytes_out->insert(bytes_out->end(), p, p + t.lit_len[t.nseg]);
            }
          }
          *cursor_len += fixed_len;
        }
        (*ends_out)[row_base + i] = *cursor_len;
        ++conf_rank;
      }
      return true;
    }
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
        env.forced_scheme == nullptr && !env.force_plain &&
        hint->scheme != PaxChunk::Scheme::kSparse) {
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
        case PaxChunk::Scheme::kPlain: {
          enc.scheme = PaxChunk::Scheme::kPlain;
          enc.buf.resize(raw_bytes);
          char* wp = enc.buf.data();
          for (const auto& s : sv) {
            const auto len = static_cast<uint32_t>(s.size());
            const uint32_t be = htobe32(len);
            std::memcpy(wp, &be, 4);
            wp += 4;
            if (len != 0) {
              std::memcpy(wp, s.data(), len);
            }
            wp += len;
          }
          break;
        }
        case PaxChunk::Scheme::kConst: {
          bool all_same = !sv.empty();
          for (const auto& s : sv) {
            if (s != sv.front()) {
              all_same = false;
              break;
            }
          }
          if (all_same) {
            enc.scheme = PaxChunk::Scheme::kConst;
            AppendBE32(enc.buf, static_cast<uint32_t>(sv.front().size()));
            enc.buf.insert(enc.buf.end(), sv.front().begin(), sv.front().end());
          }
          break;
        }
        case PaxChunk::Scheme::kDict:
        case PaxChunk::Scheme::kOpDict:
          enc = EncOpDictStr(sv);
          break;
        case PaxChunk::Scheme::kDictX:
          enc = EncDictXStr(sv);
          break;
        case PaxChunk::Scheme::kFsst:
          enc = EncFsstStr(sv);
          break;
        case PaxChunk::Scheme::kFrontCode:
          enc = EncFrontCodeStr(sv);
          break;
        case PaxChunk::Scheme::kTemplate:
          enc = EncTemplateStr(sv);
          break;
        case PaxChunk::Scheme::kDStream:
          enc = EncDStreamStr(sv);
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
    } else if (scheme == PaxChunk::Scheme::kRleBp) {
      pax_detail::RleBpRegion rle;
      if (!pax_detail::ParseRleBpRegion(region, row_count, param, region_end,
                                        &rle)) {
        return false;
      }
      uint32_t cur_row = 0;
      size_t j = ri;
      for (uint32_t run = 0; run < rle.runs && j < ri_end; ++run) {
        const uint32_t len = pax_detail::RleBpLengthAt(rle, run);
        const uint32_t run_end = cur_row + len;
        if (rows[j] - row_base < run_end) {
          const int64_t v = pax_detail::RleBpValueAt(rle, run);
          while (j < ri_end && rows[j] - row_base < run_end) {
            dst[j++] = v;
          }
        }
        cur_row = run_end;
      }
      if (j != ri_end) {
        return false;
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
    case PaxChunk::Scheme::kArith:
    case PaxChunk::Scheme::kLane:
    case PaxChunk::Scheme::kMod:
    case PaxChunk::Scheme::kBitmap:
    case PaxChunk::Scheme::kPfor:
    case PaxChunk::Scheme::kRleIdx:
    case PaxChunk::Scheme::kTopk:
    case PaxChunk::Scheme::kPla:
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
  const char* region_end = region + region_len;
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
    case PaxChunk::Scheme::kBitmap:
      return region_len >= 16U + ((static_cast<size_t>(n) + 7U) / 8U);
    case PaxChunk::Scheme::kPfor: {
      if (region_len < 11U) {
        return false;
      }
      const uint32_t w = static_cast<uint8_t>(region[8]);
      if (w > 64U) {
        return false;
      }
      const uint32_t nexc = pax_detail::ReadBE16(region + 9);
      const size_t pack_bytes =
          ((static_cast<size_t>(n) * static_cast<size_t>(w)) + 7U) / 8U;
      return region_len >= 11U + pack_bytes + (static_cast<size_t>(nexc) * 10U);
    }
    case PaxChunk::Scheme::kRleIdx: {
      pax_detail::RleIdxRegion parsed;
      return pax_detail::ParseRleIdxRegion(region, n, param, region_end,
                                           &parsed);
    }
    case PaxChunk::Scheme::kPla: {
      pax_detail::PlaRegion parsed;
      return pax_detail::ParsePlaRegion(region, n, param, region_end, &parsed);
    }
    case PaxChunk::Scheme::kMod: {
      pax_detail::ModRegion parsed;
      return pax_detail::ParseModRegion(region, n, param, region_end, &parsed);
    }
    case PaxChunk::Scheme::kLane: {
      pax_detail::LaneRegion parsed;
      return pax_detail::ParseLaneRegion(region, n, param, region_end, &parsed);
    }
    case PaxChunk::Scheme::kArith: {
      const size_t bmp_bytes = (static_cast<size_t>(n) + 7U) / 8U;
      if (region_len < 23U + bmp_bytes) {
        return false;
      }
      const auto ischeme = static_cast<uint8_t>(region[16]);
      const uint32_t nexc = pax_detail::ReadBE16(region + 21);
      return nexc == param && nexc <= n &&
             (nexc == 0U || pax_detail::InnerSchemeOk(ischeme));
    }
    case PaxChunk::Scheme::kTopk: {
      constexpr size_t kTopkHeader = 159U;
      const size_t nib_bytes = (static_cast<size_t>(n) + 1U) / 2U;
      if (region_len < kTopkHeader + nib_bytes) {
        return false;
      }
      const uint32_t d = pax_detail::ReadBE16(region);
      const uint32_t nexc = pax_detail::ReadBE16(region + 2);
      const auto ischeme = static_cast<uint8_t>(region[154]);
      return d > 0U && d <= 15U && nexc == param && nexc <= n &&
             (nexc == 0U || pax_detail::InnerSchemeOk(ischeme));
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
  if (scheme == PaxChunk::Scheme::kBitmap) {
    const auto tv = static_cast<int64_t>(pax_detail::ReadBE64(region));
    const auto fv = static_cast<int64_t>(pax_detail::ReadBE64(region + 8));
    const auto* bmp = reinterpret_cast<const uint8_t*>(region + 16);
    for (size_t i = 0; i < row_indices.size(); ++i) {
      const uint32_t r = row_indices[i];
      if (r >= n) {
        return false;
      }
      dst[i] = ((bmp[r >> 3U] & (0x80U >> (r & 7U))) != 0U) ? tv : fv;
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
  if (scheme == PaxChunk::Scheme::kFrontCode) {
    const uint32_t re = param & 0x7FFFU;
    if (re == 0U || region_len < 6U) {
      return false;
    }
    const uint32_t nrestart = pax_detail::ReadBE16(region);
    const uint32_t stream_len = pax_detail::ReadBE32(region + 2);
    const char* rtable = region + 6;
    if (static_cast<size_t>(region_end - rtable) <
        static_cast<size_t>(nrestart) * 4U) {
      return false;
    }
    const char* stream = rtable + (static_cast<size_t>(nrestart) * 4U);
    if (std::cmp_less(region_end - stream, stream_len)) {
      return false;
    }
    const char* send = stream + stream_len;
    if (!and_mode) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
    } else if ((n & 63U) != 0U) {
      mask_words[nwords - 1] &= (uint64_t{1} << (n & 63U)) - 1ULL;
    }
    std::string cur;
    uint32_t alive = 0;
    uint64_t decoded_bytes = 0;
    for (uint32_t b = 0; b * re < n; ++b) {
      const uint32_t blk_start = b * re;
      const uint32_t blk_end = std::min<uint32_t>(n, blk_start + re);
      if (and_mode) {
        bool blk_alive = false;
        for (uint32_t i = blk_start; i < blk_end;) {
          const uint32_t wi = i >> 6U;
          const uint32_t bi = i & 63U;
          const uint32_t take = std::min<uint32_t>(64U - bi, blk_end - i);
          const uint64_t sub_mask =
              (take == 64U) ? ~0ULL : (((uint64_t{1} << take) - 1ULL) << bi);
          if ((mask_words[wi] & sub_mask) != 0U) {
            blk_alive = true;
            break;
          }
          i += take;
        }
        if (!blk_alive) {
          continue;
        }
      }
      if (b >= nrestart) {
        return false;
      }
      const uint32_t ro =
          pax_detail::ReadBE32(rtable + (static_cast<size_t>(b) * 4U));
      if (ro > stream_len) {
        return false;
      }
      const char* q = stream + ro;
      cur.clear();
      for (uint32_t i = blk_start; i < blk_end; ++i) {
        if (q + 4 > send) {
          return false;
        }
        const uint32_t hdr = pax_detail::ReadBE32(q);
        const uint32_t plen = hdr >> 16;
        const uint32_t slen = hdr & 0xFFFFU;
        if (plen > cur.size() || slen > static_cast<uint64_t>(send - q) - 4U) {
          return false;
        }
        cur.resize(plen);
        cur.append(q + 4, slen);
        q += 4 + slen;
        const uint32_t wi = i >> 6U;
        const uint64_t bit = uint64_t{1} << (i & 63U);
        if (!and_mode) {
          decoded_bytes += cur.size();
          if (matches(cur)) {
            mask_words[wi] |= bit;
            ++alive;
          }
        } else if ((mask_words[wi] & bit) != 0U) {
          decoded_bytes += cur.size();
          if (matches(cur)) {
            ++alive;
          } else {
            mask_words[wi] &= ~bit;
          }
        }
      }
    }
    if (decompressed_bytes_out != nullptr) {
      *decompressed_bytes_out = decoded_bytes;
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
  if (scheme == PaxChunk::Scheme::kDictX) {
    if (region_len < 11U) {
      return false;
    }
    const uint32_t ncodes = pax_detail::ReadBE16(region);
    if (ncodes == 0U) {
      return false;
    }
    const auto inner_scheme_u8 = static_cast<uint8_t>(region[2]);
    const uint32_t inner_param = pax_detail::ReadBE32(region + 3);
    const uint32_t inner_len = pax_detail::ReadBE32(region + 7);
    const char* inner_reg = region + 11;
    if (!pax_detail::InnerSchemeOk(inner_scheme_u8) ||
        static_cast<size_t>(region_end - inner_reg) <
            static_cast<size_t>(inner_len) + 1U) {
      return false;
    }
    const char* pool_hdr = inner_reg + inner_len;
    const auto pool_scheme = static_cast<uint8_t>(pool_hdr[0]);
    const char* pool_ptr = pool_hdr + 1;
    std::vector<uint8_t> code_match(ncodes, 0);
    bool any_code_matches = false;
    uint64_t dict_bytes = 0;
    if (pool_scheme == 0U) {
      const char* p = pool_ptr;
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
    } else if (pool_scheme == static_cast<uint8_t>(PaxChunk::Scheme::kFsst)) {
      if (pool_ptr + 6 > region_end) {
        return false;
      }
      const uint16_t symbol_count = pax_detail::ReadBE16(pool_ptr);
      const uint32_t stream_len = pax_detail::ReadBE32(pool_ptr + 2);
      if (symbol_count > 256U) {
        return false;
      }
      const char* cur = pool_ptr + 6;
      std::array<std::string_view, 256> symbols{};
      for (uint16_t s = 0; s < symbol_count; ++s) {
        if (cur >= region_end) {
          return false;
        }
        const auto slen = static_cast<uint8_t>(*cur++);
        if (std::cmp_less(region_end - cur, slen)) {
          return false;
        }
        symbols[s] = std::string_view(cur, slen);
        cur += slen;
      }
      if (static_cast<size_t>(region_end - cur) <
          (static_cast<size_t>(ncodes) * 4U) + stream_len) {
        return false;
      }
      const char* offsets = cur;
      const char* stream = offsets + (static_cast<size_t>(ncodes) * 4U);
      std::string scratch;
      scratch.reserve(std::min<size_t>(max_needle_len + 8U, 256U));
      for (uint32_t c = 0; c < ncodes; ++c) {
        const uint32_t begin =
            pax_detail::ReadBE32(offsets + (static_cast<size_t>(c) * 4U));
        const uint32_t end =
            (c + 1U < ncodes)
                ? pax_detail::ReadBE32(offsets +
                                       ((static_cast<size_t>(c) + 1U) * 4U))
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
        dict_bytes += scratch.size();
        if (!too_long && matches(scratch)) {
          code_match[c] = 1;
          any_code_matches = true;
        }
      }
    } else {
      return false;
    }
    if (decompressed_bytes_out != nullptr) {
      *decompressed_bytes_out = dict_bytes;
    }
    const bool empty_matches = matches(std::string_view{});
    if (!any_code_matches && !empty_matches) {
      std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      return true;
    }
    std::array<int64_t, PaxChunk::kRowGroupSize> stack_codes{};
    std::vector<int64_t> heap_codes;
    int64_t* codes = stack_codes.data();
    if (n > PaxChunk::kRowGroupSize) {
      heap_codes.resize(n);
      codes = heap_codes.data();
    }
    if (!DecodePaxNativeNumericSubRegion(
            inner_reg, pool_hdr, static_cast<PaxChunk::Scheme>(inner_scheme_u8),
            inner_param, n, codes)) {
      return false;
    }
    uint32_t alive = 0;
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
        const auto code = static_cast<uint64_t>(codes[base_r + bi]);
        const bool ok =
            (code < ncodes) ? (code_match[code] != 0U) : empty_matches;
        if (ok) {
          out_w |= (uint64_t{1} << bi);
        }
      }
      mask_words[wi] = out_w;
      alive += static_cast<uint32_t>(std::popcount(out_w));
    }
    *alive_out = alive;
    return true;
  }
  if (scheme == PaxChunk::Scheme::kTemplate) {
    pax_detail::TemplateRegion t;
    if (pax_detail::ParseTemplateRegion(region, n, param, region_end, &t) &&
        t.nconf <= PaxChunk::kRowGroupSize) {
      uint32_t fixed_len = t.lit_len[t.nseg];
      for (uint32_t s = 0; s < t.nseg; ++s) {
        fixed_len += t.lit_len[s] + t.widths[s];
      }
      static constexpr std::array<uint64_t, 19> kPow10 = {
          1ULL,
          10ULL,
          100ULL,
          1000ULL,
          10000ULL,
          100000ULL,
          1000000ULL,
          10000000ULL,
          100000000ULL,
          1000000000ULL,
          10000000000ULL,
          100000000000ULL,
          1000000000000ULL,
          10000000000000ULL,
          100000000000000ULL,
          1000000000000000ULL,
          10000000000000000ULL,
          100000000000000000ULL,
          1000000000000000000ULL};
      std::vector<std::array<uint64_t, pax_detail::kTemplateMaxSegments>>
          tpl_needles;
      for (size_t k = 0; k < num_needles; ++k) {
        const std::string_view sv = needles[k];
        if (sv.size() != fixed_len) {
          continue;
        }
        size_t pos = 0;
        bool ok = true;
        std::array<uint64_t, pax_detail::kTemplateMaxSegments> parsed{};
        for (uint32_t s = 0; s < t.nseg; ++s) {
          if (t.lit_len[s] != 0U) {
            if (sv.substr(pos, t.lit_len[s]) !=
                std::string_view(t.lit[s], t.lit_len[s])) {
              ok = false;
              break;
            }
            pos += t.lit_len[s];
          }
          uint64_t val = 0;
          for (uint32_t d = 0; d < t.widths[s]; ++d) {
            const char ch = sv[pos + d];
            if (ch < '0' || ch > '9') {
              ok = false;
              break;
            }
            val = (val * 10ULL) + static_cast<uint64_t>(ch - '0');
          }
          if (!ok) {
            break;
          }
          parsed[s] = val;
          pos += t.widths[s];
        }
        if (ok && t.lit_len[t.nseg] != 0U) {
          if (sv.substr(pos, t.lit_len[t.nseg]) !=
              std::string_view(t.lit[t.nseg], t.lit_len[t.nseg])) {
            ok = false;
          }
        }
        if (ok) {
          tpl_needles.push_back(parsed);
        }
      }
      if (tpl_needles.empty() && t.nexc == 0U) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
        return true;
      }
      std::array<std::array<int64_t, PaxChunk::kRowGroupSize>,
                 pax_detail::kTemplateMaxSegments>
          seg_vals{};
      if (!tpl_needles.empty() && t.nconf > 0U) {
        for (uint32_t s = 0; s < t.nseg; ++s) {
          pax_detail::DecodeInt64RegionFast(t.seg[s], t.seg_end[s],
                                            t.seg_scheme[s], t.seg_param[s],
                                            t.nconf, seg_vals[s].data());
        }
      }
      if (!and_mode) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      } else if ((n & 63U) != 0U) {
        mask_words[nwords - 1] &= (uint64_t{1} << (n & 63U)) - 1ULL;
      }
      const char* ep = t.exc;
      uint32_t conf_rank = 0;
      uint32_t exc_rank = 0;
      uint32_t alive = 0;
      uint64_t decoded_bytes = 0;
      for (uint32_t i = 0; i < n; ++i) {
        const uint32_t wi = i >> 6U;
        const uint64_t bit = uint64_t{1} << (i & 63U);
        const bool row_alive = !and_mode || ((mask_words[wi] & bit) != 0U);
        if (!pax_detail::TemplateConforms(t, i)) {
          if (exc_rank >= t.nexc || ep + 4 > region_end) {
            return false;
          }
          const uint32_t len = pax_detail::ReadBE32(ep);
          if (std::cmp_less(region_end - (ep + 4), len)) {
            return false;
          }
          if (row_alive) {
            decoded_bytes += len;
            if (matches(std::string_view(ep + 4, len))) {
              mask_words[wi] |= bit;
              ++alive;
            } else if (and_mode) {
              mask_words[wi] &= ~bit;
            }
          }
          ep += 4 + len;
          ++exc_rank;
          continue;
        }
        if (conf_rank >= t.nconf) {
          return false;
        }
        if (row_alive) {
          bool hit = false;
          if (!tpl_needles.empty()) {
            for (const auto& tn : tpl_needles) {
              bool eq = true;
              for (uint32_t s = 0; s < t.nseg; ++s) {
                auto u = static_cast<uint64_t>(seg_vals[s][conf_rank]);
                if (t.widths[s] < kPow10.size()) {
                  u %= kPow10[t.widths[s]];
                }
                if (u != tn[s]) {
                  eq = false;
                  break;
                }
              }
              if (eq) {
                hit = true;
                break;
              }
            }
          }
          if (hit) {
            mask_words[wi] |= bit;
            ++alive;
          } else if (and_mode) {
            mask_words[wi] &= ~bit;
          }
        }
        ++conf_rank;
      }
      if (decompressed_bytes_out != nullptr) {
        *decompressed_bytes_out = decoded_bytes;
      }
      *alive_out = alive;
      return true;
    }
  }
  if (scheme == PaxChunk::Scheme::kDStream) {
    pax_detail::DStreamRegion t;
    if (pax_detail::ParseDStreamRegion(region, n, param, region_end, &t)) {
      if (!and_mode) {
        std::memset(mask_words, 0, nwords * sizeof(uint64_t));
      } else if ((n & 63U) != 0U) {
        mask_words[nwords - 1] &= (uint64_t{1} << (n & 63U)) - 1ULL;
      }
      const char* sp = t.stream;
      const char* const send = t.stream + t.stream_len;
      const char* ep = t.exc;
      uint32_t conf_rank = 0;
      uint32_t exc_rank = 0;
      uint32_t alive = 0;
      uint64_t decoded_bytes = 0;
      std::string scratch;
      scratch.reserve(std::min<size_t>(max_needle_len + 8U, 256U));
      for (uint32_t i = 0; i < n; ++i) {
        const uint32_t wi = i >> 6U;
        const uint64_t bit = uint64_t{1} << (i & 63U);
        const bool row_alive = !and_mode || ((mask_words[wi] & bit) != 0U);
        if (!pax_detail::DStreamConforms(t, i)) {
          if (exc_rank >= t.nexc || ep + 4 > region_end) {
            return false;
          }
          const uint32_t len = pax_detail::ReadBE32(ep);
          if (std::cmp_less(region_end - (ep + 4), len)) {
            return false;
          }
          if (row_alive) {
            decoded_bytes += len;
            if (matches(std::string_view(ep + 4, len))) {
              mask_words[wi] |= bit;
              ++alive;
            } else if (and_mode) {
              mask_words[wi] &= ~bit;
            }
          }
          ep += 4 + len;
          ++exc_rank;
          continue;
        }
        if (conf_rank >= t.nconf || sp + 1 > send) {
          return false;
        }
        const uint32_t clen = static_cast<uint8_t>(*sp++);
        if (std::cmp_less(send - sp, clen)) {
          return false;
        }
        if (row_alive) {
          scratch.clear();
          bool too_long = false;
          const auto* codes = reinterpret_cast<const uint8_t*>(sp);
          for (uint32_t k = 0; k < clen; ++k) {
            const uint32_t c = codes[k];
            if (c == 0U) {
              if (k + 1U >= clen) {
                return false;
              }
              const char ch = static_cast<char>(codes[++k]);
              if (scratch.size() >= max_needle_len) {
                too_long = true;
                break;
              }
              scratch.push_back(ch);
            } else if (c <= t.nsym) {
              const uint8_t slen = t.sym_len[c - 1U];
              if (scratch.size() + slen > max_needle_len) {
                too_long = true;
                break;
              }
              if (slen != 0U) {
                scratch.append(t.sym[c - 1U], slen);
              }
            } else {
              return false;
            }
          }
          decoded_bytes += scratch.size();
          if (!too_long && matches(scratch)) {
            mask_words[wi] |= bit;
            ++alive;
          } else if (and_mode) {
            mask_words[wi] &= ~bit;
          }
        }
        sp += clen;
        ++conf_rank;
      }
      if (decompressed_bytes_out != nullptr) {
        *decompressed_bytes_out = decoded_bytes;
      }
      *alive_out = alive;
      return true;
    }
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
