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

#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/test_util.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"

namespace tinylamb {
namespace {

std::shared_ptr<ChunkVectorSource> MakeChunkSource(const std::vector<Row>& rows,
                                                   std::string name) {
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
}

TEST(JoinMemoryPlannerTest, DynamicAssignmentBeatsEqualAndFcfs) {
  std::vector<JoinMemoryDemand> demands = {
      {10ULL * 1024 * 1024, 512ULL * 1024, 1000000},
      {4ULL * 1024 * 1024, 512ULL * 1024, 1000000},
      {1ULL * 1024 * 1024, 512ULL * 1024, 1000000},
  };
  constexpr size_t kBudget = 7ULL * 1024 * 1024;

  const auto alloc = AssignConcurrentJoinMemory(demands, kBudget);

  ASSERT_EQ(alloc.assigned_bytes.size(), 3U);
  EXPECT_EQ(alloc.assigned_bytes[2], 1ULL * 1024 * 1024);
  EXPECT_EQ(alloc.assigned_bytes[1], 4ULL * 1024 * 1024);
  EXPECT_EQ(alloc.assigned_bytes[0], 2ULL * 1024 * 1024);
  EXPECT_LT(alloc.expected_probe_spill, 850000.0);
}

TEST(JoinMemoryPlannerTest, SurplusBudgetIsDistributedAcrossJoins) {
  std::vector<JoinMemoryDemand> demands = {
      {128ULL << 10, 64ULL << 10, 100000},
      {64ULL << 10, 64ULL << 10, 100000},
  };
  constexpr size_t kBudget = 16ULL << 20;

  const auto alloc = AssignConcurrentJoinMemory(demands, kBudget);

  ASSERT_EQ(alloc.assigned_bytes.size(), 2U);
  EXPECT_EQ(alloc.assigned_bytes[0] + alloc.assigned_bytes[1], kBudget);
  EXPECT_GT(alloc.assigned_bytes[0], 128ULL << 10);
  EXPECT_GT(alloc.assigned_bytes[1], 64ULL << 10);
  EXPECT_GT(alloc.assigned_bytes[0], alloc.assigned_bytes[1]);
  EXPECT_DOUBLE_EQ(alloc.expected_probe_spill, 0.0);
}

TEST(JoinMemoryPlannerTest, OverflowingMinBytesSaturatesWithoutWrap) {
  constexpr size_t kHuge = (std::numeric_limits<size_t>::max() / 2) + 1024;
  std::vector<JoinMemoryDemand> demands = {
      {kHuge, kHuge, 10},
      {kHuge, kHuge, 10},
  };

  const auto alloc = AssignConcurrentJoinMemory(demands, 1ULL << 20);

  ASSERT_EQ(alloc.assigned_bytes.size(), 2U);
  EXPECT_EQ(alloc.assigned_bytes[0], kHuge);
  EXPECT_EQ(alloc.assigned_bytes[1], kHuge);
}

TEST(JoinMemoryPlannerTest, DefaultOffAndOptInEnvGating) {
  ScopedEnvVar enable_planner("TINYLAMB_ENABLE_JOIN_MEMORY_PLANNER", nullptr);
  ScopedEnvVar disable_planner("TINYLAMB_DISABLE_JOIN_MEMORY_PLANNER", nullptr);

  EXPECT_FALSE(JoinMemoryPlannerEnabled());

  enable_planner.Set("0");
  EXPECT_FALSE(JoinMemoryPlannerEnabled());

  enable_planner.Set("false");
  EXPECT_FALSE(JoinMemoryPlannerEnabled());

  enable_planner.Set("1");
  EXPECT_TRUE(JoinMemoryPlannerEnabled());

  disable_planner.Set("1");
  EXPECT_FALSE(JoinMemoryPlannerEnabled());

  disable_planner.Set("0");
  EXPECT_TRUE(JoinMemoryPlannerEnabled());
}

TEST(JoinMemoryPlannerTest, PipelineExecutorAssignsDynamicJoinMemoryEndToEnd) {
  Schema left_sc(
      "fact", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
               Column("v", ValueType::kInt64)});
  Schema d1_sc("d1", {Column("k", ValueType::kInt64)});
  Schema d2_sc("d2", {Column("k", ValueType::kInt64)});

  constexpr int64_t kFactRows = 400;
  constexpr int64_t kD1Rows = 20;
  constexpr int64_t kD2Rows = 10;
  std::vector<Row> fact_rows;
  fact_rows.reserve(kFactRows);
  for (int64_t i = 0; i < kFactRows; ++i) {
    fact_rows.emplace_back(
        std::vector<Value>{Value(i % 50), Value(i % 20), Value(i)});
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

  auto run_two_join = [&](bool opt_in, size_t est_build1, size_t est_build2,
                          size_t grant_bytes, bool add_downstream_sort,
                          size_t* out_budget1, size_t* out_budget2,
                          bool* out_spilled1, bool* out_spilled2,
                          size_t* out_rows, int64_t* out_sum) {
    ScopedEnvVar enable_planner("TINYLAMB_ENABLE_JOIN_MEMORY_PLANNER",
                                opt_in ? "1" : nullptr);
    ScopedEnvVar disable_planner("TINYLAMB_DISABLE_JOIN_MEMORY_PLANNER",
                                 nullptr);

    OocHashJoinSpec spec1;
    spec1.left_cols = {0};
    spec1.right_cols = {0};
    spec1.left_schema = left_sc;
    spec1.right_schema = d1_sc;
    spec1.kind = JoinKind::kInner;
    spec1.key_null_safe = {false};
    spec1.build_left = false;
    spec1.estimated_build_bytes = est_build1;
    spec1.estimated_probe_rows = 400000;

    OocHashJoinSpec spec2;
    spec2.left_cols = {1};
    spec2.right_cols = {0};
    spec2.left_schema = left_sc + d1_sc;
    spec2.right_schema = d2_sc;
    spec2.kind = JoinKind::kInner;
    spec2.key_null_safe = {false};
    spec2.build_left = false;
    spec2.estimated_build_bytes = est_build2;
    spec2.estimated_probe_rows = 400000;

    auto jctx1 = std::make_shared<OocHashJoinContext>(std::move(spec1));
    auto jctx2 = std::make_shared<OocHashJoinContext>(std::move(spec2));
    auto build1 = std::make_shared<OocHashBuildSink>(jctx1, "HashBuild1");
    auto build2 = std::make_shared<OocHashBuildSink>(jctx2, "HashBuild2");

    auto probe1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jctx1, MakeChunkSource(fact_rows, "Fact"),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "HashJoin1");
    auto probe2 = std::make_shared<OocAdaptiveHashProbeSource>(
        jctx2, std::move(probe1),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "HashJoin2");

    const Schema out_schema = left_sc + d1_sc + d2_sc;
    PipelineGraph graph;
    graph.stages.push_back(PipelineStage{
        .id = 0,
        .name = "HashBuild1",
        .source = MakeChunkSource(d1_rows, "D1"),
        .operators = {},
        .sink = build1,
        .output_binding = nullptr,
    });
    graph.stages.push_back(PipelineStage{
        .id = 1,
        .name = "HashBuild2",
        .source = MakeChunkSource(d2_rows, "D2"),
        .operators = {},
        .sink = build2,
        .output_binding = nullptr,
    });
    if (add_downstream_sort) {
      std::vector<OocSortSink::KeySpec> keys;
      keys.push_back(
          OocSortSink::KeySpec{.expression = {}, .column_slot = slot_t{2}});
      auto sort_sink = std::make_shared<OocSortSink>(
          std::move(keys), out_schema, std::nullopt, 0, "Sort");
      graph.stages.push_back(PipelineStage{
          .id = 2,
          .name = "ProbeAndSort",
          .source = probe2,
          .operators = {},
          .sink = std::move(sort_sink),
          .output_binding = nullptr,
      });
    } else {
      graph.stages.push_back(PipelineStage{
          .id = 2,
          .name = "Probe",
          .source = probe2,
          .operators = {},
          .sink = nullptr,
          .output_binding = nullptr,
      });
    }
    graph.output_schema = out_schema;
    graph.estimated_grant_bytes = grant_bytes;
    graph.min_grant_bytes = 128ULL << 10;

    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              grant_bytes, 128ULL << 10));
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
    *out_budget1 = jctx1->planned_budget_bytes;
    *out_budget2 = jctx2->planned_budget_bytes;
    *out_spilled1 = jctx1->spilled;
    *out_spilled2 = jctx2->spilled;
    *out_rows = total_rows;
    *out_sum = sum_v;
  };

  size_t exp_rows = 0;
  int64_t exp_sum = 0;
  for (int64_t i = 0; i < 400; ++i) {
    if ((i % 50) < 20 && (i % 20) < 10) {
      ++exp_rows;
      exp_sum += i;
    }
  }

  // 1. Default OFF: planner does not override OperatorBudgetBytes().
  size_t b1 = 0, b2 = 0, rows = 0;
  int64_t sum = 0;
  bool s1 = false, s2 = false;
  run_two_join(/*opt_in=*/false, 4ULL << 20, 128ULL << 10, 1ULL << 20, false,
               &b1, &b2, &s1, &s2, &rows, &sum);
  EXPECT_EQ(b1, 0U);
  EXPECT_EQ(b2, 0U);
  EXPECT_EQ(rows, exp_rows);
  EXPECT_EQ(sum, exp_sum);

  // 2. Opt-in under tight 1 MiB grant: small join gets 128 KiB, large gets
  // rest.
  run_two_join(/*opt_in=*/true, 4ULL << 20, 128ULL << 10, 1ULL << 20, false,
               &b1, &b2, &s1, &s2, &rows, &sum);
  EXPECT_EQ(b2, 128ULL << 10);
  EXPECT_EQ(b1, (1ULL << 20) - (128ULL << 10));
  EXPECT_EQ(rows, exp_rows);
  EXPECT_EQ(sum, exp_sum);

  // 3. Opt-in with underestimated build sizes and large grant: surplus is
  // distributed so neither join is capped to 64 KiB or forced to spill.
  run_two_join(/*opt_in=*/true, 64ULL << 10, 64ULL << 10, 8ULL << 20, false,
               &b1, &b2, &s1, &s2, &rows, &sum);
  EXPECT_EQ(b1 + b2, 8ULL << 20);
  EXPECT_FALSE(s1);
  EXPECT_FALSE(s2);
  EXPECT_EQ(rows, exp_rows);
  EXPECT_EQ(sum, exp_sum);

  // 4. Opt-in with unknown build size (0) skips static clamping.
  run_two_join(/*opt_in=*/true, 0, 128ULL << 10, 4ULL << 20, false, &b1, &b2,
               &s1, &s2, &rows, &sum);
  EXPECT_EQ(b1, 0U);
  EXPECT_EQ(b2, 0U);
  EXPECT_FALSE(s1);
  EXPECT_FALSE(s2);
  EXPECT_EQ(rows, exp_rows);
  EXPECT_EQ(sum, exp_sum);

  // 5. Opt-in with downstream non-join OocSortSink leaves 1/3 share unconsumed
  // by joins so downstream blocking sinks are not starved.
  run_two_join(/*opt_in=*/true, 4ULL << 20, 128ULL << 10, 3ULL << 20, true, &b1,
               &b2, &s1, &s2, &rows, &sum);
  EXPECT_EQ(b1 + b2, 2ULL << 20);
  EXPECT_EQ(rows, exp_rows);
  EXPECT_EQ(sum, exp_sum);
}

}  // namespace
}  // namespace tinylamb
