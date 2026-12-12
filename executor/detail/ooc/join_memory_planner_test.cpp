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

#include "executor/detail/ooc/join_memory_planner.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <random>
#include <vector>

namespace tinylamb {
namespace {

std::vector<AdaptiveExternalHashJoin::PairRow> MakeRows(size_t n,
                                                        uint64_t key_mod,
                                                        uint64_t seed) {
  std::mt19937_64 rng(seed);
  std::vector<AdaptiveExternalHashJoin::PairRow> rows(n);
  for (size_t i = 0; i < n; ++i) {
    rows[i].key = rng() % key_mod;
    rows[i].payload = static_cast<int64_t>(rng() % 1000);
  }
  return rows;
}

TEST(JoinMemoryPlannerTest, DynamicAssignmentBeatsEqualAndFcfs) {
  // 3 concurrent joins in a pipeline:
  // J0: large (10 MB), J1: medium (4 MB), J2: small (1 MB); total build = 15 MB.
  // Shared memory budget = 7 MB (47% of total build).
  std::vector<JoinMemoryDemand> demands = {
      {10ULL * 1024 * 1024, 512ULL * 1024, 1000000},
      {4ULL * 1024 * 1024, 512ULL * 1024, 1000000},
      {1ULL * 1024 * 1024, 512ULL * 1024, 1000000},
  };
  constexpr size_t kBudget = 7ULL * 1024 * 1024;

  const auto alloc = AssignConcurrentJoinMemory(demands, kBudget);
  ASSERT_EQ(alloc.assigned_bytes.size(), 3U);

  // J2 (1 MB) and J1 (4 MB) should both fit 100% in memory (zero probe spill!),
  // leaving 2 MB for J0.
  EXPECT_EQ(alloc.assigned_bytes[2], 1ULL * 1024 * 1024);
  EXPECT_EQ(alloc.assigned_bytes[1], 4ULL * 1024 * 1024);
  EXPECT_EQ(alloc.assigned_bytes[0], 2ULL * 1024 * 1024);

  // Compare expected probe spill against naive equal split (2.33 MB each):
  // Equal split: J2 fits (0 spill), J1 spills 41.7%, J0 spills 76.7% -> 1.18M.
  // Dynamic:     J2 fits (0 spill), J1 fits (0 spill), J0 spills 80% -> 0.80M.
  EXPECT_LT(alloc.expected_probe_spill, 850000.0);
}

TEST(JoinMemoryPlannerTest, MicrobenchmarkConcurrentExternalHashJoinPipeline) {
  // 3 concurrent joins in a pipeline:
  // J0: 200k build rows, J1: 80k build rows, J2: 20k build rows (total 300k).
  // Probe stream: 300k rows per join.
  // Shared memory budget: 50% of total build memory (150k rows * 48 B = 7.2 MB).
  const auto b0 = MakeRows(200000, 100000, 101);
  const auto b1 = MakeRows(80000, 40000, 102);
  const auto b2 = MakeRows(20000, 10000, 103);
  const auto p0 = MakeRows(300000, 100000, 201);
  const auto p1 = MakeRows(300000, 40000, 202);
  const auto p2 = MakeRows(300000, 10000, 203);

  constexpr size_t kRowBytes = 48;
  const std::vector<JoinMemoryDemand> demands = {
      {b0.size() * kRowBytes, 16384 * kRowBytes, p0.size()},
      {b1.size() * kRowBytes, 16384 * kRowBytes, p1.size()},
      {b2.size() * kRowBytes, 16384 * kRowBytes, p2.size()},
  };
  const size_t total_budget = 150000 * kRowBytes;

  // Baseline: classic GRACE external hash join (spills all partitions) with
  // equal static budget split.
  auto t0 = std::chrono::steady_clock::now();
  const auto g0 = AdaptiveExternalHashJoin::Execute(
      b0, p0, total_budget / 3, 32, /*adaptive_packing=*/false);
  const auto g1 = AdaptiveExternalHashJoin::Execute(
      b1, p1, total_budget / 3, 32, /*adaptive_packing=*/false);
  const auto g2 = AdaptiveExternalHashJoin::Execute(
      b2, p2, total_budget / 3, 32, /*adaptive_packing=*/false);
  auto t1 = std::chrono::steady_clock::now();

  // Candidate: Saving Private Hash Join (dynamic memory assignment + adaptive
  // multi-partition in-memory packing + zero-spill initial probe).
  const auto alloc = AssignConcurrentJoinMemory(demands, total_budget);
  const auto s0 = AdaptiveExternalHashJoin::Execute(
      b0, p0, alloc.assigned_bytes[0], 32, /*adaptive_packing=*/true);
  const auto s1 = AdaptiveExternalHashJoin::Execute(
      b1, p1, alloc.assigned_bytes[1], 32, /*adaptive_packing=*/true);
  const auto s2 = AdaptiveExternalHashJoin::Execute(
      b2, p2, alloc.assigned_bytes[2], 32, /*adaptive_packing=*/true);
  auto t2 = std::chrono::steady_clock::now();

  // Exact join output parity across all 3 joins.
  EXPECT_EQ(s0.matched_pairs, g0.matched_pairs);
  EXPECT_EQ(s0.payload_sum, g0.payload_sum);
  EXPECT_EQ(s1.matched_pairs, g1.matched_pairs);
  EXPECT_EQ(s1.payload_sum, g1.payload_sum);
  EXPECT_EQ(s2.matched_pairs, g2.matched_pairs);
  EXPECT_EQ(s2.payload_sum, g2.payload_sum);

  const size_t grace_spilled =
      g0.probe_rows_spilled + g1.probe_rows_spilled + g2.probe_rows_spilled;
  const size_t sphj_spilled =
      s0.probe_rows_spilled + s1.probe_rows_spilled + s2.probe_rows_spilled;
  const double grace_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double sphj_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count();

  std::printf(
      "[SavingPrivateHJBench] 3-join pipeline (budget=50%% build):\n"
      "  GRACE baseline : time=%.2f ms, probe_spilled=%zu rows, reprobe_batches=%zu\n"
      "  SavingPrivateHJ: time=%.2f ms, probe_spilled=%zu rows, reprobe_batches=%zu\n"
      "  Speedup=%.2fx, probe_spill_reduction=%.2fx\n",
      grace_ms, grace_spilled,
      g0.reprobe_batches + g1.reprobe_batches + g2.reprobe_batches, sphj_ms,
      sphj_spilled,
      s0.reprobe_batches + s1.reprobe_batches + s2.reprobe_batches,
      grace_ms / sphj_ms,
      static_cast<double>(grace_spilled) /
          static_cast<double>(std::max<size_t>(sphj_spilled, 1)));

  EXPECT_LT(sphj_spilled * 3, grace_spilled);
  EXPECT_LT(sphj_ms, grace_ms);
}

}  // namespace
}  // namespace tinylamb
