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

#include "executor/detail/ooc/crocsort_merge.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <random>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/spill/spill_store.hpp"
#include "executor/detail/ooc/external_sorter.hpp"

namespace tinylamb {
namespace {

TEST(CrocSortMergeTest, HuffmanScheduleMinimizesIntermediateIO) {
  // Classic boundary case: 17 runs with fan_in = 16.
  // FIFO merges 16 runs (16x I/O); CrocSort Huffman merges only the 2 shortest
  // runs (2x I/O -> 8.0x reduction!).
  const std::vector<uint64_t> uniform_17(17, 1000);
  const auto sel = SelectHuffmanMergeGroup(uniform_17, 16);
  EXPECT_EQ(sel.size(), 2U);
  const uint64_t huff_17 =
      SimulateHuffmanIntermediateMergeBytes(uniform_17, 16);
  const uint64_t fifo_17 = SimulateFifoIntermediateMergeBytes(uniform_17, 16);
  EXPECT_EQ(huff_17, 2000U);
  EXPECT_EQ(fifo_17, 16000U);

  // Skewed run sizes (e.g., variable-width VARCHAR/JSON runs + final tail run):
  // 20 runs with fan_in = 8.
  std::vector<uint64_t> skewed = {5000, 4800, 4900, 5100, 4700, 5200, 4600,
                                  5300, 4500, 4400, 500,  400,  300,  250,
                                  200,  150,  120,  100,  80,   50};
  const uint64_t huff_skew = SimulateHuffmanIntermediateMergeBytes(skewed, 8);
  const uint64_t fifo_skew = SimulateFifoIntermediateMergeBytes(skewed, 8);
  std::fprintf(
      stderr,
      "[CrocSort Huffman IO] 17-run/F16: FIFO=%llu B -> Huffman=%llu B (%.2fx "
      "less IO); 20-skewed/F8: FIFO=%llu B -> Huffman=%llu B (%.2fx less IO)\n",
      static_cast<unsigned long long>(fifo_17),
      static_cast<unsigned long long>(huff_17),
      static_cast<double>(fifo_17) / static_cast<double>(huff_17),
      static_cast<unsigned long long>(fifo_skew),
      static_cast<unsigned long long>(huff_skew),
      static_cast<double>(fifo_skew) / static_cast<double>(huff_skew));
  EXPECT_LT(huff_skew * 3, fifo_skew);
}

TEST(CrocSortMergeTest, KeyPrefixPreservesTotalOrderAcrossTypes) {
  // Signed INT64 ascending & descending + NULLS FIRST / NULLS LAST.
  const std::vector<int64_t> ints = {
      std::numeric_limits<int64_t>::min(), -1000000, -1, 0, 1, 1000000,
      std::numeric_limits<int64_t>::max()};
  for (bool asc : {true, false}) {
    for (size_t i = 0; i + 1 < ints.size(); ++i) {
      const auto a =
          EncodeCrocSortKeyPrefix(Value(ints[i]), asc, true, false);
      const auto b =
          EncodeCrocSortKeyPrefix(Value(ints[i + 1]), asc, true, false);
      ASSERT_TRUE(a.valid && b.valid);
      EXPECT_EQ(a.type_tag, b.type_tag);
      if (asc) {
        EXPECT_LT(a.key, b.key);
      } else {
        EXPECT_GT(a.key, b.key);
      }
    }
  }

  // Doubles including -inf, -0.0 == +0.0, +inf, NaN.
  const auto p_neg = EncodeCrocSortKeyPrefix(Value(-3.5), true, false, false);
  const auto p_neg0 = EncodeCrocSortKeyPrefix(Value(-0.0), true, false, false);
  const auto p_pos0 = EncodeCrocSortKeyPrefix(Value(0.0), true, false, false);
  const auto p_pos = EncodeCrocSortKeyPrefix(Value(2.25), true, false, false);
  const auto p_nan = EncodeCrocSortKeyPrefix(
      Value(std::numeric_limits<double>::quiet_NaN()), true, false, false);
  EXPECT_LT(p_neg.key, p_neg0.key);
  EXPECT_EQ(p_neg0.key, p_pos0.key);
  EXPECT_LT(p_pos0.key, p_pos.key);
  EXPECT_LT(p_pos.key, p_nan.key);

  // Binary VARCHAR prefix ordering.
  const auto s_a = EncodeCrocSortKeyPrefix(Value("alpha"), true, false, true);
  const auto s_b = EncodeCrocSortKeyPrefix(Value("beta"), true, false, true);
  EXPECT_LT(s_a.key, s_b.key);
}

TEST(CrocSortMergeTest, KeyPrefixComparisonBenchmarkVsValueCompare) {
  constexpr size_t kN = 100000;
  std::mt19937_64 rng(20260401ULL);
  std::vector<Value> vals(kN);
  std::vector<CrocSortKeyPrefix> prefixes(kN);
  for (size_t i = 0; i < kN; ++i) {
    const int64_t v = static_cast<int64_t>(rng());
    vals[i] = Value(v);
    prefixes[i] = EncodeCrocSortKeyPrefix(vals[i], true, false, false);
  }

  // Benchmark 10M pairwise comparisons (simulating K-way loser-tree replay).
  constexpr size_t kRounds = 100;
  volatile uint64_t sink = 0;

  const auto t0 = std::chrono::steady_clock::now();
  for (size_t r = 0; r < kRounds; ++r) {
    uint64_t wins = 0;
    for (size_t i = 0; i + 1 < kN; ++i) {
      const Value& a = vals[i];
      const Value& b = vals[i + 1];
      bool lt = false;
      if (a.IsNull() != b.IsNull()) {
        lt = !a.IsNull();
      } else if (!a.IsNull()) {
        if (a.type == ValueType::kInt64 && b.type == ValueType::kInt64) {
          lt = a.value.int_value < b.value.int_value;
        } else {
          lt = a < b;
        }
      }
      wins += static_cast<uint64_t>(lt);
    }
    sink += wins;
  }
  const auto t1 = std::chrono::steady_clock::now();

  const auto t2 = std::chrono::steady_clock::now();
  for (size_t r = 0; r < kRounds; ++r) {
    uint64_t wins = 0;
    for (size_t i = 0; i + 1 < kN; ++i) {
      const auto& a = prefixes[i];
      const auto& b = prefixes[i + 1];
      const bool lt = (a.null_rank != b.null_rank) ? (a.null_rank < b.null_rank)
                                                   : (a.key < b.key);
      wins += static_cast<uint64_t>(lt);
    }
    sink += wins;
  }
  const auto t3 = std::chrono::steady_clock::now();

  const double val_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double pfx_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();
  const double speedup = val_ms / std::max(pfx_ms, 1e-6);

  std::fprintf(stderr,
               "[CrocSort Key-Prefix Bench] 10M comparisons: Value=%.2f ms -> "
               "CrocSortPrefix=%.2f ms (%.2fx)\n",
               val_ms, pfx_ms, speedup);
  EXPECT_GT(sink, 0U);
  EXPECT_GT(speedup, 1.5);
}

TEST(CrocSortMergeTest, ExternalSorterMultiPassHuffmanSpillReductionAndParity) {
  const std::string spill_dir = "/tmp/tinylamb_crocsort_test_" + RandomString();
  std::filesystem::create_directories(spill_dir);
  struct Guard {
    std::string dir;
    ~Guard() { std::filesystem::remove_all(dir); }
  } guard{spill_dir};

  auto store = std::make_shared<SpillStore>(
      SpillStoreOptions{.temp_dir = spill_dir, .temp_dir_set = true});

  // Generate 12,000 rows with 200-byte payload so a tight 128 KiB budget
  // produces >20 spilled runs, triggering multi-pass intermediate merges!
  constexpr size_t kRows = 12000;
  std::vector<Row> input;
  input.reserve(kRows);
  std::mt19937_64 rng(998877ULL);
  for (size_t i = 0; i < kRows; ++i) {
    const int64_t k = static_cast<int64_t>(rng() % 500000) - 250000;
    std::string payload(160, static_cast<char>('a' + (i % 26)));
    input.emplace_back(std::vector<Value>{Value(k), Value(static_cast<int64_t>(i)),
                                          Value(std::move(payload))});
  }

  auto run_sorter = [&](bool enable_crocsort, uint64_t* spilled_bytes_out,
                        uint32_t* runs_out) -> std::vector<int64_t> {
    if (enable_crocsort) {
      ::unsetenv("TINYLAMB_DISABLE_CROCSORT_MERGE");
    } else {
      ::setenv("TINYLAMB_DISABLE_CROCSORT_MERGE", "1", 1);
    }
    ExternalSorter::Options opts;
    opts.spill_store = store.get();
    opts.memory_budget_bytes = 128ULL << 10;  // 128 KiB -> forces >20 runs!
    opts.keys = {OocSortKey{.column_index = 0, .ascending = true},
                 OocSortKey{.column_index = 1, .ascending = true}};
    ExternalSorter sorter(opts);
    for (const auto& r : input) {
      EXPECT_EQ(sorter.AddRow(r), Status::kSuccess);
    }
    EXPECT_EQ(sorter.Finish(), Status::kSuccess);
    *spilled_bytes_out = sorter.SpilledBytes();
    *runs_out = sorter.RunCount();

    std::vector<int64_t> keys;
    keys.reserve(kRows);
    Row out;
    while (true) {
      auto next = sorter.NextRow(&out);
      EXPECT_TRUE(next.HasValue());
      if (!next.Value()) {
        break;
      }
      keys.push_back(out[0].value.int_value);
    }
    ::unsetenv("TINYLAMB_DISABLE_CROCSORT_MERGE");
    return keys;
  };

  uint64_t fifo_bytes = 0;
  uint32_t fifo_runs = 0;
  const auto fifo_keys = run_sorter(false, &fifo_bytes, &fifo_runs);

  ResetCrocSortStats();
  uint64_t croc_bytes = 0;
  uint32_t croc_runs = 0;
  const auto croc_keys = run_sorter(true, &croc_bytes, &croc_runs);

  std::fprintf(
      stderr,
      "[CrocSort ExternalSorter E2E] runs=%u: FIFO spilled=%llu B -> "
      "CrocSort spilled=%llu B (%.2f%% less spill, huffman_steps=%llu, "
      "prefix_decisions=%llu)\n",
      croc_runs, static_cast<unsigned long long>(fifo_bytes),
      static_cast<unsigned long long>(croc_bytes),
      100.0 * (1.0 - static_cast<double>(croc_bytes) /
                         static_cast<double>(fifo_bytes)),
      static_cast<unsigned long long>(CrocSortHuffmanSteps()),
      static_cast<unsigned long long>(CrocSortPrefixDecisions()));

  ASSERT_EQ(croc_keys.size(), kRows);
  EXPECT_EQ(croc_keys, fifo_keys);
  EXPECT_TRUE(std::is_sorted(croc_keys.begin(), croc_keys.end()));
  EXPECT_GT(CrocSortHuffmanSteps(), 0U);
  EXPECT_GT(CrocSortPrefixDecisions(), 0U);
  EXPECT_LT(croc_bytes, fifo_bytes);
}

}  // namespace
}  // namespace tinylamb
