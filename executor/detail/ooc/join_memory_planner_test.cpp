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
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"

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
  using JoinStats = AdaptiveExternalHashJoin::Stats;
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
  ASSIGN_OR_ASSERT_FAIL(
      JoinStats, g0,
      AdaptiveExternalHashJoin::Execute(b0, p0, total_budget / 3, 32,
                                        /*adaptive_packing=*/false));
  ASSIGN_OR_ASSERT_FAIL(
      JoinStats, g1,
      AdaptiveExternalHashJoin::Execute(b1, p1, total_budget / 3, 32,
                                        /*adaptive_packing=*/false));
  ASSIGN_OR_ASSERT_FAIL(
      JoinStats, g2,
      AdaptiveExternalHashJoin::Execute(b2, p2, total_budget / 3, 32,
                                        /*adaptive_packing=*/false));
  auto t1 = std::chrono::steady_clock::now();

  // Candidate: Saving Private Hash Join (dynamic memory assignment + adaptive
  // multi-partition in-memory packing + zero-spill initial probe).
  const auto alloc = AssignConcurrentJoinMemory(demands, total_budget);
  ASSIGN_OR_ASSERT_FAIL(
      JoinStats, s0,
      AdaptiveExternalHashJoin::Execute(b0, p0, alloc.assigned_bytes[0], 32,
                                        /*adaptive_packing=*/true));
  ASSIGN_OR_ASSERT_FAIL(
      JoinStats, s1,
      AdaptiveExternalHashJoin::Execute(b1, p1, alloc.assigned_bytes[1], 32,
                                        /*adaptive_packing=*/true));
  ASSIGN_OR_ASSERT_FAIL(
      JoinStats, s2,
      AdaptiveExternalHashJoin::Execute(b2, p2, alloc.assigned_bytes[2], 32,
                                        /*adaptive_packing=*/true));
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

TEST(JoinMemoryPlannerTest, ExternalJoinPropagatesSpillWriteFailure) {
  const std::vector<AdaptiveExternalHashJoin::PairRow> rows{
      {.key = 1, .payload = 2}};
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit clear_failure(
      [&budget] { budget.SetTestSpillIoFailCountdown(0); });
  budget.SetTestSpillIoFailCountdown(1);

  const auto result = AdaptiveExternalHashJoin::Execute(
      rows, rows, 64, /*num_partitions=*/2, /*adaptive_packing=*/false);

  EXPECT_EQ(result.GetStatus().GetCode(), StatusCode::kIOError);
}

TEST(JoinMemoryPlannerTest, PipelineExecutorAssignsDynamicJoinMemoryEndToEnd) {
  // Build a real 2-join PipelineGraph (small build 128 KiB + large build 4 MiB)
  // under a tight 1 MiB QueryMemoryGrant and verify PipelineExecutor invokes
  // AssignConcurrentJoinMemory so the small build gets its full demand while
  // the large build gets the remaining grant.
  Schema left_sc("fact", {Column("k1", ValueType::kInt64),
                          Column("k2", ValueType::kInt64),
                          Column("v", ValueType::kInt64)});
  Schema d1_sc("d1", {Column("k", ValueType::kInt64)});
  Schema d2_sc("d2", {Column("k", ValueType::kInt64)});

  auto make_chunk_source = [](const std::vector<Row>& rows, std::string name) {
    DataChunk chunk;
    for (const Row& r : rows) {
      chunk.Append(r);
    }
    std::vector<DataChunk> chunks;
    if (!chunk.Empty()) {
      chunks.push_back(std::move(chunk));
    }
    return std::make_shared<ChunkVectorSource>(std::move(chunks),
                                               std::move(name));
  };

  constexpr int64_t kFactRows = 400;
  constexpr int64_t kD1Rows = 20;
  constexpr int64_t kD2Rows = 10;
  std::vector<Row> fact_rows;
  fact_rows.reserve(kFactRows);
  for (int64_t i = 0; i < kFactRows; ++i) {
    fact_rows.emplace_back(std::vector<Value>{Value(i % 50), Value(i % 20),
                                              Value(i)});
  }
  std::vector<Row> d1_rows;
  d1_rows.reserve(kD1Rows);
  for (int64_t k = 0; k < kD1Rows; ++k) {
    d1_rows.emplace_back(std::vector<Value>{Value(k)});
  }
  std::vector<Row> d2_rows;
  d2_rows.reserve(kD2Rows);
  for (int64_t k = 0; k < kD2Rows; ++k) {
    d2_rows.emplace_back(std::vector<Value>{Value(k)});
  }

  OocHashJoinSpec spec1;
  spec1.left_cols = {0};
  spec1.right_cols = {0};
  spec1.left_schema = left_sc;
  spec1.right_schema = d1_sc;
  spec1.kind = JoinKind::kInner;
  spec1.key_null_safe = {false};
  spec1.build_left = false;
  spec1.estimated_build_bytes = 4ULL << 20;  // Large build side (4 MiB)
  spec1.estimated_probe_rows = 400000;

  OocHashJoinSpec spec2;
  spec2.left_cols = {1};
  spec2.right_cols = {0};
  spec2.left_schema = left_sc + d1_sc;
  spec2.right_schema = d2_sc;
  spec2.kind = JoinKind::kInner;
  spec2.key_null_safe = {false};
  spec2.build_left = false;
  spec2.estimated_build_bytes = 128ULL << 10;  // Small build side (128 KiB)
  spec2.estimated_probe_rows = 400000;

  auto jctx1 = std::make_shared<OocHashJoinContext>(std::move(spec1));
  auto jctx2 = std::make_shared<OocHashJoinContext>(std::move(spec2));
  auto build1 = std::make_shared<OocHashBuildSink>(jctx1, "HashBuild1");
  auto build2 = std::make_shared<OocHashBuildSink>(jctx2, "HashBuild2");

  auto probe1 = std::make_shared<OocAdaptiveHashProbeSource>(
      jctx1, make_chunk_source(fact_rows, "Fact"),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "HashJoin1");
  auto probe2 = std::make_shared<OocAdaptiveHashProbeSource>(
      jctx2, std::move(probe1),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "HashJoin2");

  PipelineGraph graph;
  graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "HashBuild1",
      .source = make_chunk_source(d1_rows, "D1"),
      .operators = {},
      .sink = build1,
      .output_binding = nullptr,
  });
  graph.stages.push_back(PipelineStage{
      .id = 1,
      .name = "HashBuild2",
      .source = make_chunk_source(d2_rows, "D2"),
      .operators = {},
      .sink = build2,
      .output_binding = nullptr,
  });
  graph.stages.push_back(PipelineStage{
      .id = 2,
      .name = "Probe",
      .source = probe2,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  graph.output_schema = left_sc + d1_sc + d2_sc;
  graph.estimated_grant_bytes = 1ULL << 20;
  graph.min_grant_bytes = 128ULL << 10;

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(1ULL << 20, 128ULL << 10));
  PipelineExecutor exec(/*txn=*/nullptr, std::move(graph), std::move(grant));

  size_t total_rows = 0;
  int64_t sum_v = 0;
  DataChunk out;
  while (exec.NextBatch(&out) > 0) {
    for (size_t r = 0; r < out.Size(); ++r) {
      ++total_rows;
      sum_v += out.RowAt(r)[2].value.int_value;
    }
  }
  ASSERT_SUCCESS(exec.GetStatus());

  // Verify Saving Private Hash Join planned budgets were applied:
  // Small join (128 KiB) fits 100%, large join gets the rest of the 1 MiB grant.
  EXPECT_EQ(jctx2->planned_budget_bytes, 128ULL << 10);
  EXPECT_EQ(jctx1->planned_budget_bytes, (1ULL << 20) - (128ULL << 10));

  // Verify exact join output parity.
  size_t exp_rows = 0;
  int64_t exp_sum = 0;
  for (int64_t i = 0; i < 400; ++i) {
    if ((i % 50) < 20 && (i % 20) < 10) {
      ++exp_rows;
      exp_sum += i;
    }
  }
  EXPECT_EQ(total_rows, exp_rows);
  EXPECT_EQ(sum_v, exp_sum);
}

}  // namespace
}  // namespace tinylamb
