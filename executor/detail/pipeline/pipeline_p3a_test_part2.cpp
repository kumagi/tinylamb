/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/pipeline_p3a_test.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/rpt_transfer_graph.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/jit.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/query_expression.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/statement.hpp"
#include "expression/tier_c0.hpp"
#include "expression/unary_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/rpt_transfer_pass.hpp"
#include "plan/selection_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/sql_engine.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "table/lstable_bridge.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {
using namespace pipeline_p3a_test;
using namespace pipeline_tile_test;

void CheckGraceBloom(JoinKind kind, size_t workers, bool build_left,
                     bool deny_filter) {
  SCOPED_TRACE(testing::Message() << static_cast<int>(kind) << "/" << workers
                                  << "/" << build_left << "/" << deny_filter);
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(16U << 20));
  PipelineContext ctx(nullptr, std::move(grant), workers);
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  OocHashJoinSpec spec;
  spec.left_cols = spec.right_cols = {0};
  spec.left_schema = spec.right_schema = schema;
  spec.kind = kind;
  spec.build_left = build_left;
  spec.dynamic_filter = true;
  auto jc = std::make_shared<OocHashJoinContext>(spec);
  OocHashBuildSink build(jc);
  OocQueryScope scope(&ctx.ooc_metrics);
  ASSERT_SUCCESS(build.Init(&ctx, workers));
  for (int64_t k = -4; k < 0; ++k) {
    DataChunk initial(schema);
    initial.Append(Row({Value(k)}));
    ASSERT_SUCCESS(TestConsumeChunk(
        build, &ctx, static_cast<size_t>(k + 4) % workers, initial));
  }
  // In a multi-worker build, worker zero has a complete filter, worker one
  // may lack one and the remaining workers transition during Combine.
  if (workers > 1) ASSERT_SUCCESS(build.OnSpillRequested(&ctx, 0));
  const auto held =
      deny_filter ? ctx.grant.GrantedBytes() - ctx.grant.UsedBytes() : 0;
  ASSERT_TRUE(ctx.grant.TryConsume(held));
  ASSERT_SUCCESS(build.OnSpillRequested(&ctx, workers > 1 ? 1 : 0));
  ctx.grant.ReleaseConsumed(held);
  constexpr int64_t kLate = int64_t{1} << 42;
  DataChunk late(schema);
  late.Append(Row({Value(kLate)}));
  late.Append(Row({Value(-4)}));
  late.Append(Row({Value()}));
  ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, late));
  ASSERT_SUCCESS(build.Combine(&ctx));
  ASSERT_TRUE(build.Finalize(&ctx).HasValue());
  ASSERT_TRUE(jc->spilled);
  // A parallel build writes several segments for the same bucket.
  // Compare the logical sizes against the sealed store, not row estimates.
  uint64_t count = 0, total = 0, maximum = 0;
  for (const auto& bucket : jc->build_buckets) {
    uint64_t bytes = 0;
    for (auto id : bucket.segment_ids) {
      ASSIGN_OR_ASSERT_FAIL(uint64_t, size, ctx.spill_store.SegmentSize(id));
      bytes += size;
    }
    if (bytes) ++count;
    total += bytes;
    maximum = std::max(maximum, bytes);
  }
  const auto stats = ctx.ooc_metrics.Snapshot();
  EXPECT_EQ(stats.partition_count, count);
  EXPECT_EQ(stats.partition_bytes, total);
  EXPECT_EQ(stats.max_partition_bytes, maximum);
  EXPECT_GT(maximum, 0U);
  const bool filter =
      !deny_filter && (kind == JoinKind::kInner || kind == JoinKind::kSemi);
  if (filter) {
    EXPECT_NE(jc->dynamic_filter_description.find("grace_bloom"),
              std::string::npos);
    EXPECT_GT(ctx.grant.UsedBytes(), 0U);
  } else {
    EXPECT_EQ(jc->dynamic_filter_description, "skipped=build_spilled");
  }

  // All misses lie inside the build min/max. Bloom false positives must
  // still pass through the equality test in the partition.
  constexpr int64_t kMisses = 2048;
  constexpr int64_t kNull = std::numeric_limits<int64_t>::min();
  DataChunk input(schema);
  for (int64_t k = 0; k < kMisses; ++k) input.Append(Row({Value(k)}));
  for (int64_t k = -4; k < 0; ++k) input.Append(Row({Value(k)}));
  input.Append(Row({Value(kLate)}));
  input.Append(Row({Value()}));
  auto source =
      MakeTestTileSource(std::vector<DataChunk>{std::move(input)}, "Probe");
  OocAdaptiveHashProbeSource probe(jc, source, {});
  if (workers == 1) {
    ASSERT_SUCCESS(probe.Open(&ctx));
  } else {
    ASSERT_TRUE(probe.SupportsParallelPull());
    ASSERT_SUCCESS(probe.OpenParallel(&ctx, workers));
  }
  DataChunk output;
  std::vector<int64_t> actual;
  for (size_t worker = 0; worker < workers; ++worker) {
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(
          bool, more,
          workers == 1
              ? TestNextChunk(probe, &ctx, &output, 63)
              : TestNextChunkParallel(probe, &ctx, worker, &output, 63));
      if (!more) break;
      for (size_t i = 0; i < output.Size(); ++i) {
        const auto row = output.RowAt(i);
        const auto key = row[0].IsNull() ? kNull : row[0].AsInt64();
        actual.push_back(key);
        if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter) {
          EXPECT_EQ(row[1], key == kNull || (key >= 0 && key < kMisses)
                                ? Value()
                                : row[0]);
        }
      }
    }
  }

  std::vector<int64_t> expected;
  if (kind != JoinKind::kAnti) {
    expected = {-4, -3, -2, -1, kLate};
    if (kind != JoinKind::kSemi) expected.push_back(-4);
  }
  if (kind == JoinKind::kLeftOuter || kind == JoinKind::kAnti) {
    expected.push_back(kNull);
    for (int64_t k = 0; k < kMisses; ++k) expected.push_back(k);
  }
  std::ranges::sort(expected);
  std::ranges::sort(actual);
  EXPECT_EQ(actual, expected);
  if (filter) {
    // Dropping just the NULL probe is not evidence of membership filtering.
    EXPECT_GT(jc->probe_stats.dynamic_filter_rejected, 1U);
    EXPECT_LE(jc->probe_stats.dynamic_filter_rejected,
              static_cast<size_t>(kMisses) + 1);
  } else {
    EXPECT_EQ(jc->probe_stats.dynamic_filter_rejected, 0U);
  }
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, GraceBloomReleasesSaturatedFilterBeforeProbe) {
  OpBudgetOverrideGuard small(64U << 10);
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(8U << 20));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  OocHashJoinSpec spec;
  spec.left_cols = spec.right_cols = {0};
  spec.left_schema = spec.right_schema = schema;
  spec.kind = JoinKind::kInner;
  spec.dynamic_filter = true;
  auto jc = std::make_shared<OocHashJoinContext>(spec);
  OocHashBuildSink build(jc);
  ASSERT_SUCCESS(build.Init(&ctx, 1));
  DataChunk input(schema);
  input.Append(Row({Value(0)}));
  ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, input));
  ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
  ASSERT_NE(jc->grace_bloom.words, nullptr);

  for (int64_t i = 0; i < 16; ++i) {
    input.Reset();
    for (int64_t j = 0; j < 1024; ++j)
      input.Append(Row({Value(i * 1024 + j + 1)}));
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, input));
  }
  ASSERT_SUCCESS(build.Combine(&ctx));
  ASSERT_TRUE(build.Finalize(&ctx).HasValue());

  EXPECT_EQ(jc->grace_bloom.words, nullptr);
  EXPECT_EQ(jc->dynamic_filter_description, "skipped=build_spilled");
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, GraceBloomCoversEveryBuildInput) {
  for (size_t workers : {1U, 4U}) {
    CheckGraceBloom(JoinKind::kInner, workers, false, false);
    CheckGraceBloom(JoinKind::kInner, workers, true, false);
    CheckGraceBloom(JoinKind::kSemi, workers, false, false);
  }
}

TEST(PipelineP3aTest, GraceBloomRequiresCompleteFilterAndDiscardableProbeRows) {
  for (size_t workers : {1U, 4U}) {
    CheckGraceBloom(JoinKind::kInner, workers, false, true);
    CheckGraceBloom(JoinKind::kLeftOuter, workers, false, false);
    CheckGraceBloom(JoinKind::kAnti, workers, false, false);
  }
}

TEST(PipelineP3aTest, FullOuterKeepsLeftPositionsThroughTupleSpill) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  DataChunk left(schema), right(schema);
  left.Append(Row({Value(2)}), RowPosition(7, 0));
  left.Append(Row({Value(3)}), RowPosition(7, 1));
  left.Append(Row({Value(2)}), RowPosition(7, 2));
  left.Append(Row({Value()}), RowPosition(7, 3));
  right.Append(Row({Value(2)}), RowPosition(9, 0));
  right.Append(Row({Value(4)}), RowPosition(9, 1));
  for (bool build_left : {true, false})
    for (size_t dop : {8U, 1U})
      for (bool spill : {true, false}) {
        SCOPED_TRACE(testing::Message()
                     << build_left << "/" << dop << "/" << spill);
        QueryMemoryCoordinator coordinator(nullptr);
        ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                              coordinator.AcquireGrant(8U << 20));
        PipelineContext ctx(nullptr, std::move(grant), dop);
        OocHashJoinSpec spec;
        spec.left_cols = spec.right_cols = {0};
        spec.left_schema = spec.right_schema = schema;
        spec.kind = JoinKind::kFullOuter;
        spec.build_left = build_left;
        auto jc = std::make_shared<OocHashJoinContext>(spec);
        OocHashBuildSink build(jc);
        ASSERT_SUCCESS(build.Init(&ctx, dop));
        auto batch = build_left ? left : right;
        for (uint32_t i = 0; i < batch.PhysicalSize(); ++i) {
          batch.SetSelection(std::array<uint32_t, 1>{
              static_cast<uint32_t>(batch.PhysicalSize() - 1 - i)});
          ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, i % dop, batch));
        }
        if (spill) ASSERT_SUCCESS(build.OnSpillRequested(&ctx, 0));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_TRUE(build.Finalize(&ctx).HasValue());
        ASSERT_EQ(jc->spilled, spill);
        if (!spill) {
          ASSERT_TRUE(jc->tuple_index_ready);
          ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
          ASSERT_EQ(jc->BuildRowCount(), batch.PhysicalSize());
        }
        auto source = MakeTestTileSource(
            std::vector<DataChunk>{build_left ? right : left}, "Probe");
        OocAdaptiveHashProbeSource probe(jc, source, {});
        ASSERT_SUCCESS(probe.Open(&ctx));
        DataChunk output;
        std::array<unsigned, 5> seen{};
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(probe, &ctx, &output, 2));
          if (!more) break;
          for (size_t i = 0; i < output.Size(); ++i) {
            const auto row = output.RowAt(i);
            const auto pos = output.PositionAt(i);
            if (row[1] == Value(4)) {
              EXPECT_TRUE(row[0].IsNull());
              EXPECT_FALSE(pos.IsValid());
              ++seen.back();
              continue;
            }
            ASSERT_EQ(pos.page_id, 7U) << row;
            ASSERT_LT(pos.slot, left.Size());
            EXPECT_EQ(row[0], left.RowAt(pos.slot)[0]);
            EXPECT_EQ(row[1], row[0] == Value(2) ? Value(2) : Value());
            ++seen[pos.slot];
          }
        }

        EXPECT_EQ(seen, (std::array<unsigned, 5>{1, 1, 1, 1, 1}));
        EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      }
}

TEST(PipelineP3aTest, FullOuterKeepsLeftPositionsAfterRecursivePartition) {
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(8U << 20));
  PipelineContext ctx(nullptr, std::move(grant), 8);
  OocQueryScope scope(&ctx.ooc_metrics, &ctx.grant);
  OocHashJoinSpec spec;
  spec.left_cols = spec.right_cols = {0};
  spec.left_schema = Schema(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  spec.right_schema = Schema("r", {Column("k", ValueType::kInt64)});
  spec.kind = JoinKind::kFullOuter;
  spec.build_left = true;
  auto jc = std::make_shared<OocHashJoinContext>(spec);
  OocHashBuildSink build(jc);
  DataChunk left(spec.left_schema), right(spec.right_schema);
  constexpr size_t kRows = 600;
  for (size_t i = 0; i < kRows; ++i) {
    left.Append(Row({Value(static_cast<int64_t>(i % 2 ? 10 : 1000 + i)),
                     Value(std::string(150, 'x'))}),
                RowPosition(7, i));
  }
  right.Append(Row({Value(10)}), RowPosition(9, 0));

  ASSERT_SUCCESS(build.Init(&ctx, 8));
  ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, left));
  ASSERT_SUCCESS(build.OnSpillRequested(&ctx, 0));
  ASSERT_SUCCESS(build.Combine(&ctx));
  ASSERT_TRUE(build.Finalize(&ctx).HasValue());
  ASSERT_TRUE(jc->spilled);
  jc->planned_budget_bytes = 64U << 10;
  auto source = MakeTestTileSource(std::vector<DataChunk>{right}, "Probe");
  OocAdaptiveHashProbeSource probe(jc, source, {});
  ASSERT_SUCCESS(probe.Open(&ctx));
  DataChunk output;
  std::array<bool, kRows> seen{};
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(probe, &ctx, &output, 63));
    if (!more) break;
    for (size_t i = 0; i < output.Size(); ++i) {
      const auto pos = output.PositionAt(i);
      ASSERT_EQ(pos.page_id, 7U);
      ASSERT_LT(pos.slot, kRows);
      EXPECT_FALSE(seen[pos.slot]);
      seen[pos.slot] = true;
      EXPECT_EQ(output.RowAt(i)[0], left.RowAt(pos.slot)[0]);
      EXPECT_EQ(output.RowAt(i)[2], pos.slot % 2 ? Value(10) : Value());
    }
  }

  EXPECT_EQ(std::count(seen.begin(), seen.end(), true), kRows);
  EXPECT_GT(ctx.Snapshot().ooc.spill_repartition_bytes, 0U);
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, FullOuterKeepsLeftPositionsWhenTupleWorkersDemote) {
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(8U << 20));
  PipelineContext ctx(nullptr, std::move(grant), 2);
  OocHashJoinSpec spec;
  spec.left_cols = spec.right_cols = {0};
  spec.left_schema = spec.right_schema =
      Schema("t", {Column("k", ValueType::kInt64)});
  spec.kind = JoinKind::kFullOuter;
  spec.build_left = true;
  auto jc = std::make_shared<OocHashJoinContext>(spec);
  jc->planned_budget_bytes = 96U << 10;
  OocHashBuildSink build(jc);
  DataChunk batch(spec.left_schema);
  batch.Append(Row({Value(2)}), RowPosition(7, 4));
  batch.Append(Row({Value(3)}));

  ASSERT_SUCCESS(build.Init(&ctx, 2));
  ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, batch));
  // Exercise the mixed-representation merge by forcing row intake for
  // the other worker. No threads run while the option changes.
  jc->spec.dynamic_filter = true;
  ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 1, batch));
  ASSERT_SUCCESS(build.Combine(&ctx));

  ASSERT_EQ(jc->build_positions.size(), 4U);
  for (size_t i = 0; i < 4; ++i) {
    EXPECT_EQ(jc->build_positions[i], batch.PositionAt(i % 2));
  }
  ASSERT_TRUE(build.Finalize(&ctx).HasValue());
  EXPECT_FALSE(jc->tuple_index_ready);
  EXPECT_FALSE(jc->spilled);
  ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
  EXPECT_EQ(jc->BuildRowCount(), 4U);
  jc->ReleaseResidentMemory();
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, OocHashJoinCoversAllKindsSpillAndSkewFallback) {
  OpBudgetOverrideGuard guard(64ULL << 10);

  Schema left_s("l", {Column("lk", ValueType::kInt64),
                      Column("lv", ValueType::kVarChar)});
  Schema right_s("r", {Column("rk", ValueType::kInt64),
                       Column("rv", ValueType::kVarChar)});

  auto run_join = [&](JoinKind kind, std::vector<Row> left_rows,
                      std::vector<Row> right_rows, bool build_left = false) {
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = left_s;
    spec.right_schema = right_s;
    spec.kind = kind;
    spec.build_left = build_left;

    auto join_ctx = std::make_shared<OocHashJoinContext>(std::move(spec));
    if (!build_left) {
      std::swap(left_rows, right_rows);
    }
    auto build_src = std::make_shared<RowVectorSource>(std::move(left_rows));
    auto probe_src = std::make_shared<RowVectorSource>(std::move(right_rows));

    auto build_sink = std::make_shared<OocHashBuildSink>(join_ctx);
    auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
        join_ctx, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{});

    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = left_s + right_s;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Build",
        .source = build_src,
        .operators = {},
        .sink = build_sink,
        .output_binding = nullptr,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Probe",
        .source = probe,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    std::vector<Row> res = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    const auto stats = exec.Metrics().ooc;
    if (stats.partition_count) {
      std::ostringstream profile;
      exec.Dump(profile, 0);
      for (const auto& report : {exec.ExplainPipeline(), profile.str()}) {
        EXPECT_NE(report.find(" max_partition_bytes=" +
                              std::to_string(stats.max_partition_bytes)),
                  std::string::npos);
        const auto stage = report.find("stage_io[0]{");
        EXPECT_NE(stage, std::string::npos);
        EXPECT_LT(report.find(" partition_count=", stage),
                  report.find('}', stage));
      }
    }
    return std::make_pair(std::move(res), exec.Metrics());
  };

  // Build > 64 KiB + skewed key 10 (480 duplicates in build & 1 in probe).
  const std::string pad(150, 'J');
  std::vector<Row> heavy_build;
  for (int i = 0; i < 600; ++i) {
    // 80% key=10 (triggers <20% shrink -> chunked skew fallback!), 20% unique
    const int64_t k = (i % 5 != 0) ? 10 : (1000 + i);
    heavy_build.push_back(Row({Value(k), Value(std::string(pad))}));
  }
  std::vector<Row> probe_rows{
      Row({Value(int64_t{10}), Value("p10")}),
      Row({Value(int64_t{1000}), Value("p1000")}),
      Row({Value(int64_t{99999}), Value("punmatched")}),
      Row({Value(), Value("pnull")}),
  };

  // Inner join: 480 matches on key=10 + 1 match on 1000 = 481 rows.
  auto [inner_res, inner_metrics] =
      run_join(JoinKind::kInner, probe_rows, heavy_build);
  EXPECT_EQ(inner_res.size(), 481U);
  EXPECT_GT(inner_metrics.ooc.spill_bytes, 0U);
  EXPECT_GT(inner_metrics.ooc.partition_count, 1U);
  EXPECT_GT(inner_metrics.ooc.max_partition_bytes,
            inner_metrics.ooc.min_partition_bytes);
  EXPECT_GT(inner_metrics.ooc.skew_fallbacks, 0U);

  // LeftOuter preserves unmatched 99999 & NULL probe rows too -> 483 rows.
  auto [lo_res, lo_m] = run_join(JoinKind::kLeftOuter, probe_rows, heavy_build);
  EXPECT_EQ(lo_res.size(), 483U);

  // Semi emits matched probe keys once -> key=10 & key=1000 = 2 rows.
  auto [semi_res, semi_m] = run_join(JoinKind::kSemi, probe_rows, heavy_build);
  EXPECT_EQ(semi_res.size(), 2U);

  // Anti emits unmatched probe keys -> key=99999 & NULL = 2 rows.
  auto [anti_res, anti_m] = run_join(JoinKind::kAnti, probe_rows, heavy_build);
  EXPECT_EQ(anti_res.size(), 2U);

  // NullAwareAnti without NULL in build -> drops NULL probe, keeps 99999 (1
  // row).
  auto [nanti_no_null, n1] =
      run_join(JoinKind::kNullAwareAnti, probe_rows, heavy_build);
  ASSERT_EQ(nanti_no_null.size(), 1U);
  EXPECT_EQ(nanti_no_null[0][0].AsInt64(), 99999);

  // NullAwareAnti with NULL in build -> empties all rows.
  std::vector<Row> build_with_null = heavy_build;
  build_with_null.push_back(Row({Value(), Value("bnull")}));
  auto [nanti_with_null, n2] =
      run_join(JoinKind::kNullAwareAnti, probe_rows, build_with_null);
  EXPECT_TRUE(nanti_with_null.empty());

  // RightOuter & FullOuter on spilled build (plus build_left=true check).
  std::vector<Row> ro_build{
      Row({Value(int64_t{1}), Value("b1")}),
      Row({Value(int64_t{2}), Value("b2")}),
  };
  ro_build.reserve(602);
  for (int i = 0; i < 600; ++i) {
    ro_build.push_back(Row({Value(int64_t{100 + i}), Value(std::string(pad))}));
  }
  auto [ro_res, ro_m] =
      run_join(JoinKind::kRightOuter,
               std::vector<Row>{Row({Value(int64_t{1}), Value("p1")}),
                                Row({Value(int64_t{888}), Value("pmiss")})},
               ro_build);
  EXPECT_EQ(ro_res.size(), 602U);

  // FullOuter on spilled skewed build: 480 matches (k=10) + 1 match (k=1000) +
  // 2 unmatched probe (99999, NULL) + 119 unmatched build = 602 rows.
  auto [fo_res, fo_m] = run_join(JoinKind::kFullOuter, probe_rows, heavy_build);
  EXPECT_EQ(fo_res.size(), 602U);

  // build_left=true check on spilled build: left has heavy_build (600), right
  // has probe_rows (4) -> Inner 481, RightOuter preserves 2 unmatched probe =
  // 483.
  auto [bl_inner, bl_m] =
      run_join(JoinKind::kInner, heavy_build, probe_rows, /*build_left=*/true);
  EXPECT_EQ(bl_inner.size(), 481U);
  auto [bl_ro, bl_ro_m] = run_join(JoinKind::kRightOuter, heavy_build,
                                   probe_rows, /*build_left=*/true);
  EXPECT_EQ(bl_ro.size(), 483U);
  auto [bl_lo, bl_lo_m] = run_join(JoinKind::kLeftOuter, heavy_build,
                                   probe_rows, /*build_left=*/true);
  EXPECT_EQ(bl_lo.size(), 600U);
}

// RAII: points TINYLAMB_TEMP at a directory this test controls, so spill
// segment files land (or must not land) where the test can count them
// (T4131; mirrors executor/grouped_aggregate_test.cpp's ScopedTempDir).
class
    ScopedSpillTempDir {  // NOLINT(cppcoreguidelines-special-member-functions)
 public:
  explicit ScopedSpillTempDir(std::filesystem::path path)
      : path_(std::move(path)) {
    const char* previous = ::tinylamb::platform::GetEnv("TINYLAMB_TEMP");
    if (previous != nullptr) {
      previous_ = previous;
      had_previous_ = true;
    }
    ::tinylamb::platform::SetEnv("TINYLAMB_TEMP", path_.c_str(), 1);
  }
  ~ScopedSpillTempDir() {
    if (had_previous_) {
      ::tinylamb::platform::SetEnv("TINYLAMB_TEMP", previous_.c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_TEMP");
    }
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }
  ScopedSpillTempDir(const ScopedSpillTempDir&) = delete;
  ScopedSpillTempDir& operator=(const ScopedSpillTempDir&) = delete;
  [[nodiscard]] const std::filesystem::path& path() const { return path_; }

 private:
  std::filesystem::path path_;
  std::string previous_;
  bool had_previous_{false};
};

TEST(PipelineP3aTest, SpilledFaultInjectionPropagatesCleanlyWithoutLeaks) {
  // T4131: pin the name's promise. The failed sort must leave no spill
  // segment files behind once the sink and executor are gone -- the
  // file-count analog of SpillStoreTest.InjectedIoFailureRollsBackWithout
  // LeakingBlocks' live_segments == 0 assertions.
  const ScopedSpillTempDir temp_dir(std::filesystem::temp_directory_path() /
                                    ("tinylamb_p3a_leak_" + RandomString()));
  std::filesystem::create_directories(temp_dir.path());
  OpBudgetOverrideGuard guard(64ULL << 10);
  ProcessMemoryBudget::Global().SetTestTempLimitBytes(2ULL *
                                                      SpillStore::kBlockSize);

  Schema schema("s", {Column("k", ValueType::kInt64),
                      Column("pad", ValueType::kVarChar)});
  std::vector<Row> input;
  input.reserve(1500);
  const std::string pad(256, 'F');
  for (int i = 0; i < 1500; ++i) {
    input.push_back(Row({Value(int64_t{1500 - i}), Value(std::string(pad))}));
  }
  auto sort_sink = std::make_shared<OocSortSink>(
      std::vector<OocSortSink::KeySpec>{
          OocSortSink::KeySpec{.expression = ColumnValueExp("k")}},
      schema);
  PipelineGraph g;
  g.output_schema = schema;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "FaultSort",
      .source = std::make_shared<RowVectorSource>(std::move(input)),
      .operators = {},
      .sink = sort_sink,
      .output_binding = nullptr,
  });
  {
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kNoSpace);
    sort_sink.reset();
  }
  std::error_code ec;
  size_t leftover_files = 0;
  for (std::filesystem::directory_iterator it(temp_dir.path(), ec), end;
       it != end; it.increment(ec)) {
    ++leftover_files;
  }
  EXPECT_EQ(leftover_files, 0U)
      << "failed spilled sort leaked segment files into " << temp_dir.path();
}

TEST(PipelineP3aTest,
     ResidentHashJoinAndGroupAggManageGuardsAndZeroMaxRowsCleanly) {
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
  // non-copyable by design
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } mb_guard(&mb);
  mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);

  Schema schema("t", {Column("k", ValueType::kInt64),
                      Column("pad", ValueType::kVarChar)});
  const std::string pad(128, 'G');

  // 1) Resident HashBuild transfers guard + build memory to Probe until EOF
  // (B1).
  {
    QueryMemoryCoordinator coord(&mb);
    auto grant_or = coord.AcquireGrant(4ULL << 20, 4ULL << 20);
    ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
    auto grant = grant_or.MoveValue();
    PipelineContext pctx(nullptr, std::move(grant), 1);

    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = schema;
    spec.right_schema = schema;
    spec.kind = JoinKind::kInner;
    auto join_ctx = std::make_shared<OocHashJoinContext>(std::move(spec));

    std::vector<Row> build_rows;
    std::vector<Row> probe_rows;
    probe_rows.reserve(64);
    for (int64_t i = 0; i < 64; ++i) {
      build_rows.push_back(Row({Value(i), Value(std::string(pad))}));
      probe_rows.push_back(Row({Value(i), Value(std::string(pad))}));
    }

    OocHashBuildSink build_sink(join_ctx);
    ASSERT_EQ(build_sink.Init(&pctx, 1), Status::kSuccess);
    DataChunk bchunk;
    bchunk.Reserve(64);
    for (const Row& r : build_rows) {
      bchunk.Append(r);
    }
    ASSERT_EQ(TestConsumeChunk(build_sink, &pctx, 0, bchunk), Status::kSuccess);
    ASSERT_TRUE(build_sink.Finalize(&pctx).HasValue());

    // Build rows and hash index are still resident: guard & charge survive!
    EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 1U);
    EXPECT_GT(pctx.grant.UsedBytes(), 0U);

    OocAdaptiveHashProbeSource probe_src(
        join_ctx, std::make_shared<RowVectorSource>(std::move(probe_rows)), {});
    ASSERT_EQ(probe_src.Open(&pctx), Status::kSuccess);
    EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 1U);
    EXPECT_GT(pctx.grant.UsedBytes(), 0U);

    size_t total_out = 0;
    while (true) {
      DataChunk out;
      auto has_or = TestNextChunk(probe_src, &pctx, &out, 16);
      ASSERT_TRUE(has_or.HasValue()) << has_or.GetStatus();
      if (!has_or.Value()) {
        break;
      }
      total_out += out.Size();
    }
    EXPECT_EQ(total_out, 64U);
    EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 0U);
    EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
  }

  // 2) TryConsumeExactRowCount releases consumer_guard_ and agg_table_ (C9),
  //    and spilled GroupAggLeafSource handles max_rows == 0 + post-spill grant
  //    (C3, C4, C11, B13).
  {
    QueryMemoryCoordinator coord(&mb);
    auto grant_or = coord.AcquireGrant(2ULL << 20, 2ULL << 20);
    ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
    auto grant = grant_or.MoveValue();
    PipelineContext pctx(nullptr, std::move(grant), 1);

    auto cnt_star = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp(ColumnName("*")));
    OocGroupAggSink exact_sink(
        schema, {}, std::vector<const AggregateExpression*>{cnt_star.get()},
        Schema("out", {Column("cnt", ValueType::kInt64)}));
    ASSERT_EQ(exact_sink.Init(&pctx, 1), Status::kSuccess);
    EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 1U);
    auto exact_src_or = exact_sink.TryConsumeExactRowCount(&pctx, 123);
    ASSERT_TRUE(exact_src_or.HasValue());
    ASSERT_NE(exact_src_or.Value(), nullptr);
    EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 0U);
    EXPECT_EQ(pctx.grant.UsedBytes(), 0U);

    // Spilled GroupAgg with post-spill groups and max_rows==0 probe.
    OpBudgetOverrideGuard tight(16ULL << 10);
    auto cnt_v = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                       ColumnValueExp("k"));
    OocGroupAggSink spill_sink(
        schema, {ColumnValueExp("k")},
        std::vector<const AggregateExpression*>{cnt_v.get()},
        Schema("gout", {Column("k", ValueType::kInt64),
                        Column("cnt", ValueType::kInt64)}));
    ASSERT_EQ(spill_sink.Init(&pctx, 1), Status::kSuccess);
    DataChunk chunk;
    chunk.Reserve(500);
    for (int64_t i = 0; i < 500; ++i) {
      chunk.Append(Row({Value(i % 250), Value(std::string(pad))}));
    }
    ASSERT_EQ(TestConsumeChunk(spill_sink, &pctx, 0, chunk), Status::kSuccess);
    auto leaf_src_or = spill_sink.Finalize(&pctx);
    ASSERT_TRUE(leaf_src_or.HasValue()) << leaf_src_or.GetStatus();
    auto leaf_src = leaf_src_or.MoveValue();

    EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 1U);
    DataChunk zero_out;
    auto zero_res = TestNextChunk(*leaf_src, &pctx, &zero_out, 0);
    ASSERT_TRUE(zero_res.HasValue());
    EXPECT_FALSE(zero_res.Value());

    size_t total_groups = 0;
    while (true) {
      DataChunk batch;
      auto res = TestNextChunk(*leaf_src, &pctx, &batch, 32);
      ASSERT_TRUE(res.HasValue()) << res.GetStatus();
      if (!res.Value()) {
        break;
      }
      EXPECT_LE(pctx.grant.UsedBytes(), pctx.grant.GrantedBytes());
      total_groups += batch.Size();
    }
    EXPECT_EQ(total_groups, 250U);
    EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 0U);
    EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, GrantRequestFollowsTheConfiguredQueryBudget) {
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
  // non-copyable by design
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } mb_guard(&mb);

  // A working set above the old fixed 64 MiB request cap may now ask for
  // what the estimate is; the coordinator's per-query ceiling bounds the
  // request and the reservation itself is still arbitrated at grant time.
  const size_t est = size_t{240} << 20;
  mb.ResetForTest(size_t{1} << 30, 0, 0, false);
  const size_t ceiling = QueryMemoryCoordinator::Global().MaxGrantFromEnv();
  ASSERT_GT(ceiling, size_t{64} << 20);
  EXPECT_EQ(PipelineGrantRequestBytes(est), est);
  EXPECT_EQ(PipelineGrantRequestBytes(std::numeric_limits<size_t>::max()),
            ceiling);
  // The request floor is unchanged.
  EXPECT_EQ(PipelineGrantRequestBytes(size_t{1} << 10), size_t{256} << 10);

  // TINYLAMB_QUERY_MEMORY_BYTES tightens the request downward too.
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
  // non-copyable by design
  struct QueryMemGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    QueryMemGuard() {
      platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES",
                       std::to_string(size_t{16} << 20).c_str());
    }
    ~QueryMemGuard() { platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES"); }
  } env_guard;
  EXPECT_EQ(PipelineGrantRequestBytes(est), size_t{16} << 20);
}

TEST(PipelineP3aTest, UnlimitedGrantOperatorBudgetStaysAQueryPoolSlice) {
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    explicit ResetGuard(ProcessMemoryBudget* b) : budget(b) {}
    ~ResetGuard() { budget->ResetForTest(0); }
    ProcessMemoryBudget* budget;
  } mb_guard(&mb);
  OpBudgetOverrideGuard no_override(0);

  mb.ResetForTest(size_t{1} << 30, 0, 0, false);
  const size_t pool_max = mb.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  ASSERT_GT(pool_max, 0U);

  // An unlimited grant must not hand a single operator the whole pool: ADR
  // 0004 #5 requires the pool to be shared among buffering sinks (and across
  // concurrent queries). A default-constructed grant has zero active
  // consumers, so the slice is pool_max / (4 * max(1, 0)) = pool_max / 4.
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, /*dop_in=*/4);
  ASSERT_TRUE(ctx.grant.Unlimited());
  EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 0U);
  EXPECT_EQ(ctx.OperatorBudgetBytes(), pool_max / 4);
  EXPECT_EQ(ctx.OperatorBudgetBytes(size_t{1} << 20),
            std::max(pool_max / 4, size_t{1} << 20));
}

TEST(PipelineP3aTest, ZeroRowRequestsPreserveUnreadSourceRows) {
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  const Row first({Value(11)});
  const Row second({Value(12)});
  RowVectorSource rows({first, second});
  DataChunk chunk;
  chunk.Append(first);
  chunk.Append(second);
  TileVectorSource chunks(MakeTestTiles({chunk}), "chunks");
  auto store = std::make_unique<SpillableStore>(SpillableStore::Options{
      .spill_store = &ctx.spill_store, .force_spill = true});
  ASSERT_SUCCESS(store->AppendChunk(chunk));
  SpillableStoreSource spilled(std::move(store));

  for (PipelineSource* source : {static_cast<PipelineSource*>(&rows),
                                 static_cast<PipelineSource*>(&chunks),
                                 static_cast<PipelineSource*>(&spilled)}) {
    ASSERT_SUCCESS(source->Open(&ctx));
    DataChunk output;
    ASSERT_SUCCESS_AND_EQ(TestNextChunk(*source, &ctx, &output, 0), false);
    EXPECT_TRUE(output.Empty());
    ASSERT_SUCCESS_AND_EQ(TestNextChunk(*source, &ctx, &output, 1), true);
    ASSERT_EQ(output.Size(), 1U);
    EXPECT_EQ(output.RowAt(0), first);
    ASSERT_SUCCESS_AND_EQ(TestNextChunk(*source, &ctx, &output, 0), false);
    EXPECT_TRUE(output.Empty());
    ASSERT_SUCCESS_AND_EQ(TestNextChunk(*source, &ctx, &output,
                                        std::numeric_limits<size_t>::max()),
                          true);
    ASSERT_EQ(output.Size(), 1U);
    EXPECT_EQ(output.RowAt(0), second);
    ASSERT_SUCCESS_AND_EQ(TestNextChunk(*source, &ctx, &output, 1), false);
  }
}

TEST(PipelineP3aTest, ChunkVectorSourcePartialPathPreservesColumnMetadata) {
  // A chunk wider than max_rows takes the row-wise Append path instead of the
  // whole-chunk move; column metadata (collation, unsigned) must survive it
  // the same way it does on the move path.
  DataChunk chunk;
  chunk.Append(Row({Value(std::string("Alpha")).WithCollation(2),
                    Value(int64_t{7}).WithUnsigned()}),
               RowPosition(1, 0));
  chunk.Append(Row({Value(std::string("beta")).WithCollation(2),
                    Value(int64_t{8}).WithUnsigned()}),
               RowPosition(2, 0));
  chunk.Append(Row({Value(std::string("Gamma")).WithCollation(2),
                    Value(int64_t{9}).WithUnsigned()}),
               RowPosition(3, 0));
  ASSERT_EQ(chunk.ColumnAt(0).ColumnCollation(), Collation::kCaseInsensitive);
  ASSERT_TRUE(chunk.ColumnAt(1).IsUnsigned());

  TileVectorSource source(MakeTestTiles({std::move(chunk)}), "Meta");
  DataChunk out;
  size_t total = 0;
  for (;;) {
    auto has = TestNextChunk(source, nullptr, &out, 2);
    ASSERT_TRUE(has.HasValue()) << has.GetStatus();
    if (!has.Value()) {
      break;
    }
    ASSERT_FALSE(out.Empty());
    EXPECT_EQ(out.ColumnAt(0).ColumnCollation(), Collation::kCaseInsensitive);
    EXPECT_TRUE(out.ColumnAt(1).IsUnsigned());
    for (size_t r = 0; r < out.Size(); ++r) {
      EXPECT_EQ(out.ColumnAt(0).ValueAt(r).Collation(),
                static_cast<uint8_t>(Collation::kCaseInsensitive));
    }
    total += out.Size();
  }
  EXPECT_EQ(total, 3U);
}

TEST(PipelineP3aTest, FailedHashBuildTransitionRetainsRowsAndByteCount) {
  OpBudgetOverrideGuard guard(4ULL << 20);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  OocHashJoinSpec spec;
  spec.build_left = true;
  spec.left_schema = spec.right_schema = schema;
  spec.left_cols = spec.right_cols = {0};
  auto join = std::make_shared<OocHashJoinContext>(spec);
  OocHashBuildSink build(join);
  ASSERT_EQ(build.Init(&ctx, 1), Status::kSuccess);
  DataChunk resident, incoming;
  size_t expected_bytes = 0;
  for (int i = 0; i < 5; ++i) {
    // Deterministic incompressible payload so Zstd outer framing still emits
    // multiple SpillStore writes and trips SetTestSpillIoFailCountdown(2).
    std::string payload(180000, '\0');
    uint64_t rng =
        0x9E3779B97F4A7C15ULL + static_cast<uint64_t>(i) * 1315423911ULL;
    for (size_t off = 0; off < payload.size(); off += sizeof(uint64_t)) {
      rng ^= rng << 13U;
      rng ^= rng >> 7U;
      rng ^= rng << 17U;
      std::memcpy(payload.data() + off, &rng, sizeof(uint64_t));
    }
    Row row({Value(i), Value(std::move(payload))});
    expected_bytes += EstimateRowMemoryBytes(row) + sizeof(RowPosition);
    (i < 4 ? resident : incoming).Append(row);
  }
  ASSERT_EQ(TestConsumeChunk(build, &ctx, 0, resident), Status::kSuccess);
  auto& budget = ProcessMemoryBudget::Global();
  budget.SetTestAlwaysSpill(true);
  budget.SetTestSpillIoFailCountdown(2);
  const Status io_error = TestConsumeChunk(build, &ctx, 0, incoming);
  budget.SetTestSpillIoFailCountdown(0);
  ASSERT_EQ(io_error, Status::kIOError);
  EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
  EXPECT_EQ(join->total_build_bytes, 0U);
  ASSERT_TRUE(join->build_tile);
  ASSERT_EQ(join->build_tile->Size(), 4U);
  for (uint32_t i = 0; i < 4; ++i) {
    EXPECT_EQ(join->build_tile->RowAt(i), resident.RowAt(i));
  }
  // A failed handoff must be retried even after forced pressure ends.
  budget.SetTestAlwaysSpill(false);
  ASSERT_EQ(TestConsumeChunk(build, &ctx, 0, incoming), Status::kSuccess);
  ASSERT_TRUE(build.Finalize(&ctx).HasValue());
  EXPECT_EQ(join->build_total_rows, 5U);
  EXPECT_EQ(join->total_build_bytes, expected_bytes);
}

TEST(PipelineP3aTest, GraceProbeRetriesPartitionAndSliceReads) {
  OpBudgetOverrideGuard guard(64ULL << 10);
  auto& budget = ProcessMemoryBudget::Global();
  budget.SetTestAlwaysSpill(true);
  Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  OocHashJoinSpec spec;
  spec.kind = JoinKind::kInner;
  spec.build_left = true;
  spec.left_schema = spec.right_schema = schema;
  spec.left_cols = spec.right_cols = {0};
  constexpr int count = 25;
  for (const int fault : {1, 3, 7, 12, 18, 30, 50, 70}) {
    SCOPED_TRACE(fault);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    auto join = std::make_shared<OocHashJoinContext>(spec);
    OocHashBuildSink build(join);
    ASSERT_EQ(build.Init(&ctx, 1), Status::kSuccess);
    DataChunk chunk;
    std::vector<Row> expected;
    for (int i = 0; i < count; ++i) {
      Row row(
          {Value(i % 2), Value(std::to_string(i) + std::string(6000, 'x'))});
      expected.push_back(row);
      chunk.Append(row);
    }
    ASSERT_EQ(TestConsumeChunk(build, &ctx, 0, chunk), Status::kSuccess);
    ASSERT_TRUE(build.Finalize(&ctx).HasValue());
    auto probe_rows = std::make_shared<RowVectorSource>(std::vector<Row>{
        Row({Value(0), Value("p")}), Row({Value(1), Value("q")})});
    OocAdaptiveHashProbeSource source(join, probe_rows, {});
    ASSERT_EQ(source.Open(&ctx), Status::kSuccess);
    budget.SetTestSpillIoFailCountdown(fault);
    std::vector<std::string> found;
    bool saw_error = false;
    for (;;) {
      DataChunk out;
      auto next = TestNextChunk(source, &ctx, &out, 4);
      if (!next.HasValue()) {
        ASSERT_EQ(next.GetStatus(), Status::kIOError);
        ASSERT_FALSE(saw_error);
        saw_error = true;
        budget.SetTestSpillIoFailCountdown(0);
        continue;
      }
      if (!next.Value()) {
        break;
      }
      for (size_t i = 0; i < out.Size(); ++i) {
        const Row row = out.RowAt(i);
        ASSERT_EQ(row.Count(), 4U);
        EXPECT_EQ(row[0], row[2]);
        found.emplace_back(row[1].AsStringView());
      }
    }
    budget.SetTestSpillIoFailCountdown(0);
    ASSERT_EQ(found.size(), expected.size());
    for (const auto& row : expected) {
      EXPECT_EQ(std::ranges::count(found, row[1].AsStringView()), 1);
    }
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
  }
}

TEST(PipelineP3aTest, SpilledHashProbeRejectsMissingContext) {
  auto join = std::make_shared<OocHashJoinContext>(OocHashJoinSpec{});
  join->spilled = true;
  OocAdaptiveHashProbeSource source(join, nullptr, {});
  EXPECT_EQ(source.Open(nullptr).GetCode(), StatusCode::kInvalidArgument);
  DataChunk out;
  const auto next = TestNextChunk(source, nullptr, &out, 1);
  ASSERT_FALSE(next.HasValue());
  EXPECT_EQ(next.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(PipelineP3aTest, ExplainRendersLazyPlanTextOnceDumpDoesNot) {
  std::atomic<int> renders{0};
  PipelineGraph graph;
  graph.plan_explain_producer = [&] {
    ++renders;
    return std::string("Lazy test plan");
  };
  const PipelineExecutor executor(nullptr, std::move(graph));
  EXPECT_EQ(renders.load(), 0);
  auto explained_async = std::async(std::launch::async, [&] {
    std::ostringstream out;
    executor.Explain(out, 0);
    return out.str();
  });
  std::ostringstream explained;
  executor.Explain(explained, 0);
  EXPECT_EQ(explained.str(), "Lazy test plan");
  EXPECT_EQ(explained_async.get(), "Lazy test plan");
  std::ostringstream dumped;
  executor.Dump(dumped, 0);
  EXPECT_FALSE(dumped.str().starts_with("Lazy test plan\n"));
  EXPECT_EQ(renders.load(), 1);
}

TEST(PipelineP3aTest, ComputedGroupKeysShareLambScalarAndReplaySelections) {
  const Schema input("t", {Column("k", ValueType::kInt64)});
  const Schema output("o", {Column("key", ValueType::kDouble),
                            Column("rows", ValueType::kInt64)});
  auto key = FunctionCallExp("iferror",
                             {FunctionCallExp("sqrt", {ColumnValueExp("k")}),
                              ConstantValueExp(Value(9.0))});
  for (bool selected : {false, true}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
    OocGroupAggSink sink(input, {key},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kCount, Expression())},
                         output);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(input);
    for (size_t i = 0; i < kDefaultVectorSize / 4; ++i) {
      for (const auto& value : {Value(4), Value(), Value(-1), Value(81)})
        chunk.Append(Row({value}));
    }
    if (selected) chunk.SetSelection(std::array<uint32_t, 4>{2, 0, 1, 2});

    constexpr size_t batches = 20;
    for (size_t i = 0; i < batches; ++i) {
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(source->Open(&ctx));
    std::unordered_map<int, int64_t> counts;
    for (;;) {
      DataChunk result;
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            TestNextChunk(*source, &ctx, &result, 2));
      if (!got) break;
      for (size_t i = 0; i < result.Size(); ++i) {
        const auto row = result.RowAt(i);
        const int id =
            row[0].IsNull() ? -1 : static_cast<int>(row[0].AsDouble());
        ASSERT_TRUE(counts.emplace(id, row[1].AsInt64()).second);
      }
    }

    const int64_t unit = batches * (selected ? 1 : kDefaultVectorSize / 4);
    ASSERT_EQ(counts.size(), 3U);
    EXPECT_EQ(counts.at(-1), unit);
    EXPECT_EQ(counts.at(2), unit);
    EXPECT_EQ(counts.at(9), 2 * unit);
    if (!selected && JitInt64Kernels::Available() && StageEvalEnabled() &&
        !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
        JitEarlyPromotionRows() <= batches * kDefaultVectorSize &&
        !ctx.grant.SpillRequested()) {
      std::ostringstream plan;
      sink.DumpExplain(plan, 0);
      const std::string text = plan.str();
      EXPECT_TRUE(text.find("jit_group_key_batches=") != std::string::npos ||
                  text.find("fused_map_group_agg_batches=") !=
                      std::string::npos)
          << text;
    }
  }
}

TEST(PipelineP3aTest, CompactMergeReturnsOnlyUnusedSumReservations) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble)});
  constexpr int64_t groups = 4096;
  constexpr size_t workers = 8;
  for (bool promote_all : {false, true}) {
    SCOPED_TRACE(promote_all);
    QueryMemoryCoordinator coordinator(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coordinator.AcquireGrant(32U << 20));
    PipelineContext ctx(nullptr, std::move(grant), workers);
    OocGroupAggSink sink(schema, {ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kSum, ColumnValueExp("v"))},
                         schema);
    ASSERT_SUCCESS(sink.Init(&ctx, workers));
    ASSERT_EQ(sink.WorkerCount(), workers);
    for (size_t worker = 0; worker < workers; ++worker) {
      DataChunk input(schema);
      for (int64_t k = 0; k < groups; ++k) {
        const bool exact = promote_all || k % 64 == 0;
        if (exact) input.Append(Row({Value(k), Value(1e20)}));
        input.Append(Row({Value(k), Value(1.0)}));
        if (exact) input.Append(Row({Value(k), Value(-1e20)}));
        if (input.Size() >= 1000 || k + 1 == groups) {
          ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, worker, input));
          input.Reset(schema, 1024);
        }
      }
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));

    // The permutation, output and a merge partition need more than the
    // remaining credit. Only the run with mostly inline sums can return
    // enough unused reservation. Both runs must retain every exact sum.
    const size_t available = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes();
    constexpr size_t room = 512U << 10;
    ASSERT_GT(available, room);
    ASSERT_TRUE(ctx.grant.TryConsume(available - room));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ctx.grant.ReleaseConsumed(available - room);

    std::ostringstream plan;
    sink.DumpExplain(plan, 0);
    EXPECT_EQ(plan.str().find("compact_merge_width=") != std::string::npos,
              !promote_all)
        << plan.str();
    ASSERT_SUCCESS(source->Open(&ctx));
    std::vector<bool> seen(groups);
    for (;;) {
      DataChunk result;
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            TestNextChunk(*source, &ctx, &result, 113));
      if (!got) break;
      for (size_t r = 0; r < result.Size(); ++r) {
        const Row row = result.RowAt(r);
        const auto key = row[0].AsInt64();
        ASSERT_GE(key, 0);
        ASSERT_LT(key, groups);
        EXPECT_FALSE(seen[key]);
        seen[key] = true;
        EXPECT_EQ(row[1], Value(static_cast<double>(workers)));
      }
    }
    EXPECT_EQ(std::ranges::count(seen, true), groups);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, CompactMergeAccountsForWideExactSumHeadroom) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble)});
  constexpr int64_t groups = 4096;
  constexpr size_t workers = 8;
  for (const size_t room_kib :
       {size_t{0}, size_t{256}, size_t{512}, size_t{768}, size_t{1024},
        size_t{1536}, size_t{2048}}) {
    SCOPED_TRACE(room_kib);
    QueryMemoryCoordinator coordinator(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coordinator.AcquireGrant(32U << 20));
    PipelineContext ctx(nullptr, std::move(grant), workers);
    OocGroupAggSink sink(schema, {ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kSum, ColumnValueExp("v"))},
                         schema);
    ASSERT_SUCCESS(sink.Init(&ctx, workers));
    for (size_t worker = 0; worker < workers; ++worker) {
      DataChunk input(schema);
      for (int64_t k = 0; k < groups; ++k) {
        input.Append(Row({Value(k), Value(1e20)}));
        input.Append(Row({Value(k), Value(1.0)}));
        input.Append(Row({Value(k), Value(-1e20)}));
        if (input.Size() >= 1000 || k + 1 == groups) {
          ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, worker, input));
          input.Reset(schema, 1024);
        }
      }
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));

    const size_t available = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes();
    const size_t room = room_kib << 10;
    ASSERT_GT(available, room);
    ASSERT_TRUE(ctx.grant.TryConsume(available - room));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ctx.grant.ReleaseConsumed(available - room);

    ASSERT_SUCCESS(source->Open(&ctx));
    std::vector<bool> seen(groups);
    for (;;) {
      DataChunk result;
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            TestNextChunk(*source, &ctx, &result, 257));
      if (!got) break;
      for (size_t r = 0; r < result.Size(); ++r) {
        const Row row = result.RowAt(r);
        const auto key = row[0].AsInt64();
        ASSERT_GE(key, 0);
        ASSERT_LT(key, groups);
        EXPECT_FALSE(seen[key]);
        seen[key] = true;
        EXPECT_EQ(row[1], Value(static_cast<double>(workers)));
      }
    }
    EXPECT_EQ(std::ranges::count(seen, true), groups);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, ParallelCompactMergePreservesPrivateAndSharedGroups) {
  enum class Keys {
    kDisjoint,
    kMixed,
    kShared,
    kStrings,
    kTightPrivate,
    kInterleaved,
    kTightShared,
    kConstrained
  };
  struct Totals {
    int64_t rows{}, present{}, sum{};
  };
  for (auto mode : {Keys::kDisjoint, Keys::kMixed, Keys::kShared,
                    Keys::kStrings, Keys::kTightPrivate, Keys::kInterleaved,
                    Keys::kTightShared, Keys::kConstrained}) {
    SCOPED_TRACE(static_cast<int>(mode));
    const bool constrained = mode == Keys::kConstrained;
    const bool interleaved = mode == Keys::kInterleaved;
    const bool tight = interleaved || mode == Keys::kTightPrivate ||
                       mode == Keys::kTightShared;
    const bool disjoint =
        mode == Keys::kDisjoint || mode == Keys::kTightPrivate;
    // A constrained donor must exceed both all workers' unused refill credit
    // and the hash-index memory freed from non-adopted workers at Finalize
    // (90112 stays just below the 131072-bucket 0.7 load-factor cliff).
    const int64_t groups = constrained ? 90112 : tight ? 16384 : 1536;
    const auto type =
        mode == Keys::kStrings ? ValueType::kVarChar : ValueType::kInt64;
    const Schema schema("t",
                        {Column("k", type), Column("v", ValueType::kInt64)});
    const Schema output("g",
                        {Column("k", type), Column("rows", ValueType::kInt64),
                         Column("present", ValueType::kInt64),
                         Column("total", ValueType::kInt64)});
    QueryMemoryCoordinator coordinator(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coordinator.AcquireGrant(64U << 20));
    PipelineContext ctx(nullptr, std::move(grant), 4);
    OocGroupAggSink sink(
        schema, {ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kCount, Expression()),
            AggregateExpressionExp(AggregationType::kCount,
                                   ColumnValueExp("v")),
            AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        output);
    ASSERT_SUCCESS(sink.Init(&ctx, 4));
    ASSERT_EQ(sink.WorkerCount(), 4U);

    // Four explicit worker slots guarantee >4096 partial groups even when
    // every key overlaps. Strings cover both inline and arena-backed keys.
    std::unordered_map<std::string, Totals> expected;
    for (int64_t worker : {3, 1, 0, 2}) {
      DataChunk input(schema);
      for (int64_t i = 0; i < groups + 1025; ++i) {
        const auto local = i < groups ? i : 7;  // One hot group per range.
        // With release_worker_hash_index + dynamic-wave streaming radix merge,
        // share 1/3 of each worker's keys pairwise across {0,1} and {2,3} in
        // kConstrained so the deduplicated shared body plus permutation still
        // exceeds the freed hash-index and refill credit, while each donor's
        // remaining 2/3 private keys force a mid-donor spill in serial merge.
        const bool shared =
            mode == Keys::kShared || mode == Keys::kTightShared ||
            (!disjoint && local < (constrained ? groups / 3 : 64));
        // Identical worker ranges, but only the first 64 keys (including
        // NULL) are shared. Hash collisions must preserve all other keys.
        const int64_t owner =
            shared ? (constrained ? (worker & ~int64_t{1}) : 0) : worker;
        const auto id = interleaved ? local * 4 + (shared ? 0 : worker)
                                    : local + owner * (groups + 512);
        Value key;
        if (local != 1 || (disjoint && worker != 0)) {
          if (mode == Keys::kStrings)
            key = Value((id % 2 ? "long-key-with-shared-prefix-" : "") +
                        std::to_string(id));
          else
            key = Value(id * 16 - 32768);
        }
        auto& totals = expected[key.AsString()];
        ++totals.rows;
        Value value;
        if (local % 31 != 0 && (i + worker) % 5 != 0) {
          const auto v = (i * 13 + worker * 11) % 101 - 50;
          value = Value(v);
          ++totals.present;
          totals.sum += v;
        }
        input.Append(Row({key, value}));
        if (input.Size() == 503 || i == groups + 1024) {
          ASSERT_SUCCESS(
              TestConsumeChunk(sink, &ctx, static_cast<size_t>(worker), input));
          input.Reset(schema, 503);
        }
      }
    }

    ASSERT_SUCCESS(sink.Combine(&ctx));
    // Pin the remaining grant only after all partial groups are live.
    // The first rejected insertion must be included in the spilled suffix.
    // Leave enough for the permutation and output but not a second
    // full set of groups. Shared keys must retire the scratch reservation
    // before the serial merge, private ranges can publish directly.
    const size_t available = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes();
    const size_t room = (interleaved ? 6U : 5U) << 20;
    if (tight) {
      ASSERT_GT(available, room);
    }
    const size_t pinned = constrained ? available
                          : tight     ? available - room
                                      : 0;
    ASSERT_TRUE(ctx.grant.TryConsume(pinned));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ctx.grant.ReleaseConsumed(pinned);
    if (interleaved) {
      // A full second table exceeds this grant. Skipping proven singletons
      // admits all 16 (4 * DOP) merge partitions in one wave.
      std::ostringstream plan;
      sink.DumpExplain(plan, 0);
      EXPECT_NE(plan.str().find("compact_merge_width=16"), std::string::npos)
          << plan.str();
      EXPECT_NE(plan.str().find("write_plan=reserved_range"), std::string::npos)
          << plan.str();
    }
    if (mode == Keys::kTightPrivate || interleaved) {
      EXPECT_EQ(ctx.spill_store.Stats().bytes_written, 0U);
    }
    if (constrained)
      EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    else {
      ASSERT_EQ(sink.OutputGroupsSnapshot(), expected.size());
      EXPECT_GT(ctx.grant.UsedBytes(), 0U);
    }
    ASSERT_SUCCESS(source->Open(&ctx));
    for (;;) {
      DataChunk result;
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            TestNextChunk(*source, &ctx, &result, 113));
      if (!got) break;
      ASSERT_FALSE(result.Empty());
      for (size_t r = 0; r < result.Size(); ++r) {
        const Row row = result.RowAt(r);
        const auto key = row[0].AsString();
        const auto it = expected.find(key);
        ASSERT_NE(it, expected.end()) << "unexpected or repeated key " << key;
        const auto& totals = it->second;
        EXPECT_EQ(row[1], Value(totals.rows)) << key;
        EXPECT_EQ(row[2], Value(totals.present)) << key;
        EXPECT_EQ(row[3], totals.present ? Value(totals.sum) : Value()) << key;
        expected.erase(it);
      }
    }
    EXPECT_TRUE(expected.empty());
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, NonCombinableGroupAggFinalizeChargesFinishedOutput) {
  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit guard([&mb] { mb.ResetForTest(0); });
  mb.ResetForTest(64ULL << 20, 64ULL << 20, 64ULL << 20, false);
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(2ULL << 20, 2ULL << 20);
  ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  PipelineContext pctx(nullptr, grant_or.MoveValue(), 1);
  const Schema in_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  const Schema out_schema("out", {Column("k", ValueType::kInt64),
                                  Column("s", ValueType::kVarChar)});
  auto str_agg = std::make_shared<AggregateExpression>(
      AggregationType::kStringAgg, ColumnValueExp("v"));
  OocGroupAggSink sink(in_schema, {ColumnValueExp("k")},
                       std::vector<const AggregateExpression*>{str_agg.get()},
                       out_schema);
  ASSERT_EQ(sink.Init(&pctx, 1), Status::kSuccess);
  DataChunk chunk;
  for (int64_t i = 0; i < 40; ++i) {
    chunk.Append(Row({Value(i % 10), Value(std::string(2048, 'z'))}));
  }
  ASSERT_EQ(TestConsumeChunk(sink, &pctx, 0, chunk), Status::kSuccess);

  auto src_or = sink.Finalize(&pctx);

  ASSERT_TRUE(src_or.HasValue()) << src_or.GetStatus();
  EXPECT_GT(pctx.grant.UsedBytes(), 0U);
  src_or.Value().reset();
  EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, HashProbeThenAggregateExplainAndParityAllJoinKinds) {
  auto db_or = Database::Create("probe_agg_" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  auto txn = db->BeginContext();

  const Schema left_s(
      "", {Column("lk", ValueType::kInt64), Column("grp", ValueType::kInt64),
           Column("lv", ValueType::kInt64)});
  const Schema right_s(
      "", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});

  const std::vector<Row> left_rows{
      Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{5})}),
      Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{7})}),
      Row({Value(int64_t{2}), Value(int64_t{20}), Value(int64_t{3})}),
      Row({Value(int64_t{3}), Value(int64_t{20}), Value(int64_t{9})}),
      Row({Value(int64_t{99}), Value(int64_t{30}), Value(int64_t{11})}),
      Row({Value(), Value(int64_t{40}), Value(int64_t{13})}),
  };
  const std::vector<Row> right_rows{
      Row({Value(int64_t{1}), Value(int64_t{100})}),
      Row({Value(int64_t{1}), Value(int64_t{200})}),
      Row({Value(int64_t{2}), Value(int64_t{50})}),
      Row({Value(), Value(int64_t{999})}),
  };

  auto normalize = [](const std::vector<Row>& rows) {
    std::vector<std::string> out;
    out.reserve(rows.size());
    for (const Row& r : rows) {
      std::ostringstream oss;
      oss << r;
      out.push_back(oss.str());
    }
    std::ranges::sort(out);
    return out;
  };

  auto verify_plan = [&](const Plan& plan, bool expect_aggregate,
                         bool expect_empty_result = false) {
    PipelineLoweringOptions explain_opts;
    explain_opts.capture_explain = true;
    auto exec_or = PipelineLowering::LowerToExecutor(plan, txn, explain_opts);
    ASSERT_TRUE(exec_or.HasValue()) << exec_or.GetStatus();
    auto exec = exec_or.MoveValue();

    std::ostringstream explain_out;
    exec->Explain(explain_out, 0);
    if (expect_aggregate) {
      EXPECT_NE(explain_out.str().find("Aggregate strategy="),
                std::string::npos)
          << explain_out.str();
    }
    if (expect_empty_result) {
      EXPECT_NE(explain_out.str().find("EmptyResult"), std::string::npos)
          << explain_out.str();
    }

    auto pipeline_rows = DrainExecutor(exec.get());
    ASSERT_EQ(exec->GetStatus(), Status::kSuccess) << exec->GetStatus();

    auto legacy_exec = plan->EmitExecutor(txn);
    auto legacy_rows = DrainExecutor(legacy_exec.get());
    ASSERT_EQ(legacy_exec->GetStatus(), Status::kSuccess)
        << legacy_exec->GetStatus();

    EXPECT_EQ(normalize(pipeline_rows), normalize(legacy_rows))
        << explain_out.str();
  };

  for (JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSemi,
                        JoinKind::kAnti}) {
    auto lplan = std::make_shared<ValuesPlan>(left_s, left_rows);
    auto rplan = std::make_shared<ValuesPlan>(right_s, right_rows);
    auto join = std::make_shared<ProductPlan>(
        lplan, std::vector<ColumnName>{ColumnName("lk")}, rplan,
        std::vector<ColumnName>{ColumnName("rk")}, kind);

    std::vector<NamedExpression> aggs{
        NamedExpression("cnt", AggregateExpressionExp(AggregationType::kCount,
                                                      ColumnValueExp("lv"))),
        NamedExpression("sum_lv", AggregateExpressionExp(AggregationType::kSum,
                                                         ColumnValueExp("lv"))),
    };
    if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter) {
      aggs.emplace_back("sum_rv", AggregateExpressionExp(AggregationType::kSum,
                                                         ColumnValueExp("rv")));
    }
    auto grouped = std::make_shared<HashAggregatePlan>(
        join, AggregatePayload{
                  .group_keys = {NamedExpression("grp", ColumnValueExp("grp"))},
                  .aggregates = aggs,
              });
    verify_plan(grouped, /*expect_aggregate=*/true);

    auto scalar = std::make_shared<HashAggregatePlan>(
        join, AggregatePayload{.group_keys = {}, .aggregates = aggs});
    verify_plan(scalar, /*expect_aggregate=*/true);
  }

  // INNER with build_left = true (left smaller than right).
  {
    const std::vector<Row> small_left{
        Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{5})}),
        Row({Value(int64_t{2}), Value(int64_t{20}), Value(int64_t{3})}),
    };
    std::vector<Row> big_right = right_rows;
    for (int64_t i = 0; i < 10; ++i) {
      big_right.push_back(Row({Value(int64_t{1}), Value(i * 10)}));
    }
    auto lplan = std::make_shared<ValuesPlan>(left_s, small_left);
    auto rplan = std::make_shared<ValuesPlan>(right_s, big_right);
    auto join = std::make_shared<ProductPlan>(
        lplan, std::vector<ColumnName>{ColumnName("lk")}, rplan,
        std::vector<ColumnName>{ColumnName("rk")}, JoinKind::kInner);
    auto grouped = std::make_shared<HashAggregatePlan>(
        join, AggregatePayload{
                  .group_keys = {NamedExpression("grp", ColumnValueExp("grp"))},
                  .aggregates = {
                      NamedExpression("sum_rv", AggregateExpressionExp(
                                                    AggregationType::kSum,
                                                    ColumnValueExp("rv"))),
                  },
              });
    verify_plan(grouped, /*expect_aggregate=*/true);
  }

  // Residual predicate + rename + pre-agg filter + projection + HAVING.
  {
    auto lplan = std::make_shared<ValuesPlan>(left_s, left_rows);
    auto rplan = std::make_shared<ValuesPlan>(right_s, right_rows);
    auto join = std::make_shared<ProductPlan>(
        lplan, std::vector<ColumnName>{ColumnName("lk")}, rplan,
        std::vector<ColumnName>{ColumnName("rk")}, JoinKind::kLeftOuter);
    join->SetJoinNotes(
        {false},
        BinaryExpressionExp(ColumnValueExp("rv"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{60}))));
    auto renamed = std::make_shared<RelationRenamePlan>(join, "j", "l");
    auto filtered = std::make_shared<SelectionPlan>(
        renamed,
        BinaryExpressionExp(ColumnValueExp("lv"),
                            BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(int64_t{5}))),
        renamed->GetStats());
    auto projected = std::make_shared<ProjectionPlan>(
        filtered, std::vector<NamedExpression>{
                      NamedExpression("grp", ColumnValueExp("grp")),
                      NamedExpression("lv", ColumnValueExp("lv")),
                      NamedExpression("rv", ColumnValueExp("rv")),
                  });
    auto grouped = std::make_shared<HashAggregatePlan>(
        projected,
        AggregatePayload{
            .group_keys = {NamedExpression("grp", ColumnValueExp("grp"))},
            .aggregates = {
                NamedExpression("cnt",
                                AggregateExpressionExp(AggregationType::kCount,
                                                       ColumnValueExp("lv"))),
                NamedExpression("sum_rv",
                                AggregateExpressionExp(AggregationType::kSum,
                                                       ColumnValueExp("rv"))),
            },
            .having = BinaryExpressionExp(ColumnValueExp("cnt"),
                                          BinaryOperation::kGreaterThanEquals,
                                          ConstantValueExp(Value(int64_t{1}))),
        });
    verify_plan(grouped, /*expect_aggregate=*/true);
  }

  // Empty build and empty probe.
  {
    auto empty_l = std::make_shared<ValuesPlan>(left_s, std::vector<Row>{});
    auto empty_r = std::make_shared<ValuesPlan>(right_s, std::vector<Row>{});
    auto full_l = std::make_shared<ValuesPlan>(left_s, left_rows);
    auto full_r = std::make_shared<ValuesPlan>(right_s, right_rows);
    for (JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                          JoinKind::kSemi, JoinKind::kAnti}) {
      auto j_empty_build = std::make_shared<ProductPlan>(
          full_l, std::vector<ColumnName>{ColumnName("lk")}, empty_r,
          std::vector<ColumnName>{ColumnName("rk")}, kind);
      auto j_empty_probe = std::make_shared<ProductPlan>(
          empty_l, std::vector<ColumnName>{ColumnName("lk")}, full_r,
          std::vector<ColumnName>{ColumnName("rk")}, kind);
      for (const auto& [j, expect_aggregate] :
           std::vector<std::pair<Plan, bool>>{
               {Plan(j_empty_build), true},
               {Plan(j_empty_probe), kind != JoinKind::kLeftOuter},
           }) {
        auto scalar = std::make_shared<HashAggregatePlan>(
            j, AggregatePayload{
                   .group_keys = {},
                   .aggregates = {NamedExpression(
                       "cnt", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("lv")))},
               });
        const bool join_empty = j.get() == j_empty_probe.get() ||
                                kind == JoinKind::kInner ||
                                kind == JoinKind::kSemi;
        verify_plan(scalar, expect_aggregate);
        auto grouped = std::make_shared<HashAggregatePlan>(
            j,
            AggregatePayload{
                .group_keys = {NamedExpression("grp", ColumnValueExp("grp"))},
                .aggregates = {NamedExpression(
                    "cnt", AggregateExpressionExp(AggregationType::kCount,
                                                  ColumnValueExp("lv")))},
            });
        // R4a folds grouped aggregates over proven-empty joins to EmptyResult;
        // scalar aggregates still emit 1 row, and LEFT/ANTI keep non-empty L.
        verify_plan(grouped, expect_aggregate && !join_empty,
                    /*expect_empty_result=*/join_empty);
      }
    }
  }
}

TEST(PipelineP3aTest, HashProbeThenAggregateParallelDop4Parity) {
  auto db_or = Database::Create("probe_agg_dop4_" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  auto txn = db->BeginContext();

  const Schema left_s(
      "", {Column("lk", ValueType::kInt64), Column("grp", ValueType::kInt64),
           Column("lv", ValueType::kInt64)});
  const Schema right_s(
      "", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});

  std::vector<Row> left_rows;
  left_rows.reserve(4000);
  for (int64_t i = 0; i < 4000; ++i) {
    Value key = (i % 17 == 0) ? Value() : Value(i % 80);
    left_rows.push_back(Row({std::move(key), Value(i % 16), Value(i)}));
  }
  std::vector<Row> right_rows;
  right_rows.reserve(100);
  for (int64_t i = 0; i < 60; ++i) {
    right_rows.push_back(Row({Value(i), Value(i * 3)}));
  }
  right_rows.push_back(Row({Value(), Value(int64_t{777})}));

  auto normalize = [](const std::vector<Row>& rows) {
    std::vector<std::string> out;
    out.reserve(rows.size());
    for (const Row& r : rows) {
      std::ostringstream oss;
      oss << r;
      out.push_back(oss.str());
    }
    std::ranges::sort(out);
    return out;
  };

  for (JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSemi,
                        JoinKind::kAnti}) {
    auto lplan = std::make_shared<ValuesPlan>(left_s, left_rows);
    auto rplan = std::make_shared<ValuesPlan>(right_s, right_rows);
    auto join = std::make_shared<ProductPlan>(
        lplan, std::vector<ColumnName>{ColumnName("lk")}, rplan,
        std::vector<ColumnName>{ColumnName("rk")}, kind);
    std::vector<NamedExpression> aggs{
        NamedExpression("cnt", AggregateExpressionExp(AggregationType::kCount,
                                                      ColumnValueExp("lv"))),
        NamedExpression("sum_lv", AggregateExpressionExp(AggregationType::kSum,
                                                         ColumnValueExp("lv"))),
    };
    auto grouped = std::make_shared<HashAggregatePlan>(
        join, AggregatePayload{
                  .group_keys = {NamedExpression("grp", ColumnValueExp("grp"))},
                  .aggregates = aggs,
              });

    PipelineLoweringOptions explain_opts;
    explain_opts.capture_explain = true;
    auto graph_or = PipelineLowering::Lower(grouped, txn, explain_opts);
    ASSERT_TRUE(graph_or.HasValue()) << graph_or.GetStatus();
    PipelineGraph graph = graph_or.MoveValue();
    graph.requested_dop = 4;
    PipelineExecutor exec(&txn, std::move(graph));
    auto pipeline_rows = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess) << exec.GetStatus();
    EXPECT_GT(exec.Metrics().effective_dop, 1U);

    auto legacy_exec = grouped->EmitExecutor(txn);
    auto legacy_rows = DrainExecutor(legacy_exec.get());
    ASSERT_EQ(legacy_exec->GetStatus(), Status::kSuccess);
    EXPECT_EQ(normalize(pipeline_rows), normalize(legacy_rows));
  }
}

TEST(PipelineP3aTest, HashProbeThenAggregateAlwaysSpillFallbackParity) {
  auto db_or = Database::Create("probe_agg_spill_" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  auto txn = db->BeginContext();

  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit guard([&mb] { mb.SetTestAlwaysSpill(false); });
  mb.SetTestAlwaysSpill(true);
  OpBudgetOverrideGuard op_guard(64ULL << 10);

  const Schema left_s(
      "", {Column("lk", ValueType::kInt64), Column("grp", ValueType::kInt64),
           Column("lv", ValueType::kInt64)});
  const Schema right_s(
      "", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});

  std::vector<Row> left_rows;
  left_rows.reserve(600);
  for (int64_t i = 0; i < 600; ++i) {
    Value key = (i % 19 == 0) ? Value() : Value(i % 50);
    left_rows.push_back(Row({std::move(key), Value(i % 10), Value(i + 1)}));
  }
  std::vector<Row> right_rows;
  right_rows.reserve(200);
  for (int64_t i = 0; i < 40; ++i) {
    right_rows.push_back(Row({Value(i), Value(i * 5)}));
    if (i % 4 == 0) {
      right_rows.push_back(Row({Value(i), Value(i * 7)}));
    }
  }
  right_rows.push_back(Row({Value(), Value(int64_t{42})}));

  auto normalize = [](const std::vector<Row>& rows) {
    std::vector<std::string> out;
    out.reserve(rows.size());
    for (const Row& r : rows) {
      std::ostringstream oss;
      oss << r;
      out.push_back(oss.str());
    }
    std::ranges::sort(out);
    return out;
  };

  for (JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSemi,
                        JoinKind::kAnti}) {
    auto lplan = std::make_shared<ValuesPlan>(left_s, left_rows);
    auto rplan = std::make_shared<ValuesPlan>(right_s, right_rows);
    auto join = std::make_shared<ProductPlan>(
        lplan, std::vector<ColumnName>{ColumnName("lk")}, rplan,
        std::vector<ColumnName>{ColumnName("rk")}, kind);
    std::vector<NamedExpression> aggs{
        NamedExpression("cnt", AggregateExpressionExp(AggregationType::kCount,
                                                      ColumnValueExp("lv"))),
        NamedExpression("sum_lv", AggregateExpressionExp(AggregationType::kSum,
                                                         ColumnValueExp("lv"))),
    };
    if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter) {
      aggs.emplace_back("sum_rv", AggregateExpressionExp(AggregationType::kSum,
                                                         ColumnValueExp("rv")));
    }
    auto grouped = std::make_shared<HashAggregatePlan>(
        join, AggregatePayload{
                  .group_keys = {NamedExpression("grp", ColumnValueExp("grp"))},
                  .aggregates = aggs,
              });

    PipelineLoweringOptions explain_opts;
    explain_opts.capture_explain = true;
    auto graph_or = PipelineLowering::Lower(grouped, txn, explain_opts);
    ASSERT_TRUE(graph_or.HasValue()) << graph_or.GetStatus();
    PipelineGraph graph = graph_or.MoveValue();
    graph.requested_dop = 4;
    PipelineExecutor exec(&txn, std::move(graph));
    auto pipeline_rows = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess) << exec.GetStatus();
    EXPECT_GT(exec.Metrics().ooc.spill_bytes, 0U);
    std::ostringstream dump_out;
    exec.Dump(dump_out, 0);
    EXPECT_NE(dump_out.str().find("Aggregate strategy="), std::string::npos)
        << dump_out.str();
    EXPECT_NE(dump_out.str().find("HashJoin"), std::string::npos)
        << dump_out.str();

    auto legacy_exec = grouped->EmitExecutor(txn);
    auto legacy_rows = DrainExecutor(legacy_exec.get());
    ASSERT_EQ(legacy_exec->GetStatus(), Status::kSuccess);
    EXPECT_EQ(normalize(pipeline_rows), normalize(legacy_rows));
  }
}

TEST(PipelineP3aTest,
     HashProbeThenAggregateC4LeftJoinNullVarcharDop32AndSpill) {
  auto db_or = Database::Create("probe_agg_c4_" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  auto txn = db->BeginContext();

  const Schema posts_s("posts", {Column("id", ValueType::kInt64),
                                 Column("view_count", ValueType::kInt64),
                                 Column("creation_yr", ValueType::kInt64),
                                 Column("tags", ValueType::kVarChar)});
  const Schema tags_s("tags", {Column("tid", ValueType::kInt64),
                               Column("tag_name", ValueType::kVarChar),
                               Column("tag_count", ValueType::kInt64)});

  std::vector<Row> posts_rows;
  posts_rows.reserve(6000);
  int64_t expected_cnt = 0;
  int64_t expected_sum = 0;
  constexpr int64_t kSqlTagDupes = 50;
  for (int64_t i = 1; i <= 6000; ++i) {
    const int64_t yr = 2008 + (i % 18);
    const int64_t views = (i * 17) % 10000;
    Value tag;
    if (i % 13 == 0) {
      tag = Value();  // NULL
    } else if (i % 4 == 0) {
      tag = Value("sql");
    } else {
      tag = Value("tag-" + std::to_string(i % 60));
    }
    const bool keep_filter = (tag.IsNull() || tag.AsStringView() == "sql") &&
                             yr >= 2010 && yr <= 2018;
    if (keep_filter) {
      posts_rows.push_back(Row({Value(i), Value(views), Value(yr), tag}));
      if (tag.IsNull()) {
        expected_cnt += 1;
        expected_sum += views;
      } else {
        expected_cnt += kSqlTagDupes;
        expected_sum += kSqlTagDupes * views;
      }
    }
  }

  std::vector<Row> tags_rows;
  tags_rows.reserve(200);
  for (int64_t i = 1; i <= 200; ++i) {
    std::string tname = (i % 4 == 0) ? "sql" : ("tag-" + std::to_string(i));
    tags_rows.push_back(
        Row({Value(i), Value(std::move(tname)), Value(i * 10)}));
  }

  auto run_case = [&](size_t requested_dop, size_t budget_override,
                      size_t grant_limit_bytes) {
    ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
    const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
    std::optional<OpBudgetOverrideGuard> op_guard;
    if (budget_override > 0) {
      op_guard.emplace(budget_override);
    }
    if (grant_limit_bytes > 0) {
      mb.ResetForTest(grant_limit_bytes * 2, grant_limit_bytes * 2,
                      grant_limit_bytes * 2, false);
    }

    auto lplan = std::make_shared<ValuesPlan>(posts_s, posts_rows);
    auto rplan = std::make_shared<ValuesPlan>(tags_s, tags_rows);
    auto join = std::make_shared<ProductPlan>(
        lplan, std::vector<ColumnName>{ColumnName("tags")}, rplan,
        std::vector<ColumnName>{ColumnName("tag_name")}, JoinKind::kLeftOuter);
    auto agg = std::make_shared<HashAggregatePlan>(
        join, AggregatePayload{
                  .group_keys = {},
                  .aggregates = {
                      NamedExpression(
                          "n", AggregateExpressionExp(AggregationType::kCount,
                                                      ColumnValueExp("*"))),
                      NamedExpression("v", AggregateExpressionExp(
                                               AggregationType::kSum,
                                               ColumnValueExp("view_count"))),
                  },
              });

    auto graph_or = PipelineLowering::Lower(agg, txn);
    ASSERT_TRUE(graph_or.HasValue()) << graph_or.GetStatus();
    PipelineGraph graph = graph_or.MoveValue();
    graph.requested_dop = requested_dop;

    std::optional<QueryMemoryGrant> pre_grant;
    if (grant_limit_bytes > 0) {
      QueryMemoryCoordinator coord(&mb);
      auto g_or = coord.AcquireGrant(grant_limit_bytes, grant_limit_bytes);
      ASSERT_TRUE(g_or.HasValue()) << g_or.GetStatus();
      pre_grant.emplace(g_or.MoveValue());
    }
    PipelineExecutor exec(&txn, std::move(graph), std::move(pre_grant));
    auto out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess)
        << "dop=" << requested_dop << " budget=" << budget_override
        << " grant=" << grant_limit_bytes << " err=" << exec.GetStatus();
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0][0].AsInt64(), expected_cnt);
    EXPECT_EQ(out[0][1].AsInt64(), expected_sum);
  };

  // In-memory 32-thread parallel probe+agg.
  run_case(/*requested_dop=*/32, /*budget_override=*/0,
           /*grant_limit_bytes=*/0);
  // Spilled build with 32-thread build + tight memory grant.
  run_case(/*requested_dop=*/32, /*budget_override=*/64ULL << 10,
           /*grant_limit_bytes=*/1ULL << 20);
}

TEST(PipelineP3aTest,
     HashProbeThenAggregateTpchQ10ShapeDop32AndTightGrantSpill) {
  auto db_or = Database::Create("probe_agg_q10_" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  auto txn = db->BeginContext();

  // Shape of TPC-H Q10: (customer JOIN nation JOIN orders) JOIN lineitem
  // followed by wide GROUP BY + SUM(l_extendedprice * (1 - l_discount))
  // under 32 threads and tight memory grant forcing both build spill and
  // group-agg spill.
  const Schema cust_ord_s("", {Column("o_orderkey", ValueType::kInt64),
                               Column("c_custkey", ValueType::kInt64),
                               Column("c_name", ValueType::kVarChar),
                               Column("c_acctbal", ValueType::kDouble),
                               Column("n_name", ValueType::kVarChar),
                               Column("c_address", ValueType::kVarChar),
                               Column("c_phone", ValueType::kVarChar),
                               Column("c_comment", ValueType::kVarChar)});
  const Schema line_s("", {Column("l_orderkey", ValueType::kInt64),
                           Column("l_extendedprice", ValueType::kDouble),
                           Column("l_discount", ValueType::kDouble)});

  std::vector<Row> co_rows;
  co_rows.reserve(24000);
  const std::string addr(80, 'A');
  const std::string comment(120, 'C');
  for (int64_t i = 1; i <= 24000; ++i) {
    const int64_t ck = (i % 6000) + 1;
    co_rows.push_back(Row({
        Value(i),
        Value(ck),
        Value("Customer#" + std::to_string(ck)),
        Value(static_cast<double>(ck) * 1.5),
        Value("NATION-" + std::to_string(ck % 25)),
        Value(addr + std::to_string(ck)),
        Value("10-200-300-" + std::to_string(ck)),
        Value(comment + std::to_string(ck)),
    }));
  }

  std::vector<Row> line_rows;
  line_rows.reserve(24000);
  for (int64_t i = 1; i <= 24000; ++i) {
    const int64_t ok = (i % 24000) + 1;
    line_rows.push_back(Row(
        {Value(ok), Value(static_cast<double>(i % 1000) + 1.0), Value(0.05)}));
  }

  auto build_plan = [&]() {
    auto lplan = std::make_shared<ValuesPlan>(line_s, line_rows);
    auto rplan = std::make_shared<ValuesPlan>(cust_ord_s, co_rows);
    auto join = std::make_shared<ProductPlan>(
        lplan, std::vector<ColumnName>{ColumnName("l_orderkey")}, rplan,
        std::vector<ColumnName>{ColumnName("o_orderkey")}, JoinKind::kInner);
    Expression rev_expr = BinaryExpressionExp(
        ColumnValueExp("l_extendedprice"), BinaryOperation::kMultiply,
        BinaryExpressionExp(ConstantValueExp(Value(1.0)),
                            BinaryOperation::kSubtract,
                            ColumnValueExp("l_discount")));
    return std::make_shared<HashAggregatePlan>(
        join, AggregatePayload{
                  .group_keys = {
                      NamedExpression("c_custkey", ColumnValueExp("c_custkey")),
                      NamedExpression("c_name", ColumnValueExp("c_name")),
                      NamedExpression("c_acctbal", ColumnValueExp("c_acctbal")),
                      NamedExpression("c_phone", ColumnValueExp("c_phone")),
                      NamedExpression("n_name", ColumnValueExp("n_name")),
                      NamedExpression("c_address", ColumnValueExp("c_address")),
                      NamedExpression("c_comment", ColumnValueExp("c_comment")),
                  },
                  .aggregates = {
                      NamedExpression("revenue", AggregateExpressionExp(
                                                     AggregationType::kSum,
                                                     std::move(rev_expr))),
                  },
              });
  };

  auto grouped = build_plan();
  auto legacy_exec = grouped->EmitExecutor(txn);
  auto legacy_rows = DrainExecutor(legacy_exec.get());
  ASSERT_EQ(legacy_exec->GetStatus(), Status::kSuccess);

  auto normalize = [](const std::vector<Row>& rows) {
    std::vector<std::string> out;
    out.reserve(rows.size());
    for (const Row& r : rows) {
      std::ostringstream oss;
      for (size_t i = 0; i + 1 < r.Count(); ++i) {
        if (i > 0) {
          oss << '|';
        }
        oss << r[i];
      }
      oss << '|'
          << static_cast<int64_t>(
                 std::llround(r[r.Count() - 1].AsDouble() * 100.0));
      out.push_back(oss.str());
    }
    std::ranges::sort(out);
    return out;
  };
  const auto expected = normalize(legacy_rows);

  // Tight grant + 32 threads (no op_guard): forces OocHashBuildSink spill at
  // dop=32 AND Grace probe alongside OocGroupAggSink
  // spill.
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
  const size_t grant_bytes = 2ULL << 20;
  mb.ResetForTest(grant_bytes * 2, grant_bytes * 2, grant_bytes * 2, false);

  auto graph_or = PipelineLowering::Lower(grouped, txn);
  ASSERT_TRUE(graph_or.HasValue()) << graph_or.GetStatus();
  PipelineGraph graph = graph_or.MoveValue();
  graph.requested_dop = 32;

  QueryMemoryCoordinator coord(&mb);
  auto g_or = coord.AcquireGrant(grant_bytes, grant_bytes);
  ASSERT_TRUE(g_or.HasValue()) << g_or.GetStatus();
  PipelineExecutor exec(&txn, std::move(graph), g_or.MoveValue());
  auto pipeline_rows = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus(), Status::kSuccess) << exec.GetStatus();
  EXPECT_GE(exec.Metrics().effective_dop, 16U);
  EXPECT_GT(exec.Metrics().ooc.spill_bytes, 0U);
  EXPECT_EQ(normalize(pipeline_rows), expected);
}

TEST(PipelineP3aTest,
     HashBuildSink32WorkersTightGrantSpillDoesNotExhaustGrant) {
  ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
  const ScopeExit mb_guard([&mb] { mb.ResetForTest(0); });
  const size_t grant_bytes = 2ULL << 20;
  mb.ResetForTest(grant_bytes * 2, grant_bytes * 2, grant_bytes * 2, false);

  Schema s("",
           {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  const std::string pad(2048, 'X');
  std::vector<Row> rows;
  rows.reserve(40000);
  for (int64_t i = 0; i < 40000; ++i) {
    rows.push_back(Row({Value(i), Value(std::string(pad))}));
  }

  OocHashJoinSpec spec;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.left_schema = s;
  spec.right_schema = s;
  spec.kind = JoinKind::kInner;
  auto join_ctx = std::make_shared<OocHashJoinContext>(std::move(spec));

  PipelineGraph g;
  g.output_schema = s + s;
  g.requested_dop = 32;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Build32",
      .source = std::make_shared<RowVectorSource>(std::move(rows)),
      .operators = {},
      .sink = std::make_shared<OocHashBuildSink>(join_ctx),
      .output_binding = nullptr,
  });
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Probe",
      .source = std::make_shared<OocAdaptiveHashProbeSource>(
          join_ctx,
          std::make_shared<RowVectorSource>(
              std::vector<Row>{Row({Value(int64_t{42}), Value("p")})}),
          std::vector<std::shared_ptr<PipelineOperator>>{}),
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });

  QueryMemoryCoordinator coord(&mb);
  auto g_or = coord.AcquireGrant(grant_bytes, grant_bytes);
  ASSERT_TRUE(g_or.HasValue()) << g_or.GetStatus();
  PipelineExecutor exec(nullptr, std::move(g), g_or.MoveValue());
  auto out = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus(), Status::kSuccess) << exec.GetStatus();
  EXPECT_EQ(exec.Metrics().effective_dop, 32U);
  ASSERT_EQ(out.size(), 1U);
  EXPECT_EQ(out[0][0].AsInt64(), 42);
}

TEST(PipelineP3aTest, SubqueryCacheIsGrantAccountedAndEvictsLru) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("subq_cache_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto txn = db->BeginReadOnlyContext();
  const Schema outer_schema("t", {Column("k", ValueType::kInt64)});
  const Schema out_schema("o", {Column("v", ValueType::kVarChar)});
  const Schema sub_schema("s", {Column("v", ValueType::kVarChar)});
  constexpr size_t kPayloadBytes = size_t{20} << 10;
  const std::vector<int64_t> keys{1, 2, 1, 3, 1, 2};

  auto run_with_grant = [&](size_t grant_bytes, size_t* calls_out,
                            uint64_t* hits_out,
                            StatusCode expected_status = StatusCode::kSuccess) {
    auto stmt = std::make_shared<SelectStatement>();
    auto binding = std::make_shared<PipelineCall>();
    binding->root = 1;
    binding->outer_width = 1;
    binding->cacheable = true;
    binding->captures.push_back({0, ColumnName("t", "k")});
    auto calls = std::make_shared<PipelineCalls>();
    calls->Add(stmt,
               PipelineCalls::Entry{.binding = binding, .target = nullptr});

    size_t executed = 0;
    PipelineGraph g;
    g.output_schema = out_schema;
    g.subquery_executor.calls = calls;
    g.subquery_executor.execute = [&](TransactionContext&,
                                      const SelectStatement&,
                                      const relational_detail::Scope* outer)
        -> StatusOr<relational_detail::Relation> {
      ++executed;
      const int64_t k = (*outer->row)[0].AsInt64();
      relational_detail::Relation rel;
      rel.schema = sub_schema;
      rel.rows.push_back(
          Row({Value(std::string(kPayloadBytes, static_cast<char>('a' + k)))}));
      return rel;
    };
    std::vector<Row> input_rows;
    input_rows.reserve(keys.size());
    for (int64_t k : keys) input_rows.push_back(Row({Value(k)}));
    auto proj = std::make_shared<ProjectOp>(
        std::vector<NamedExpression>{{"v", QueryExpressionExp(stmt)}},
        outer_schema);
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Root",
        .source = std::make_shared<RowVectorSource>(std::move(input_rows)),
        .operators = {std::move(proj)},
        .sink = nullptr,
        .output_binding = nullptr,
    });

    auto& budget = ProcessMemoryBudget::Global();
    budget.ResetForTest(size_t{4} << 20, 0, 0, false);
    const ScopeExit restore([&] {
      budget.ApplyConfigForTest(ProcessMemoryBudget::ComputeConfigFromEnv(),
                                true);
    });
    QueryMemoryCoordinator coord(&budget);
    auto grant_or = coord.AcquireGrant(grant_bytes, grant_bytes, 50);
    ASSERT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
    {
      PipelineExecutor exec(&txn, std::move(g), grant_or.MoveValue());
      const auto rows = DrainExecutor(&exec);
      ASSERT_EQ(exec.GetStatus().GetCode(), expected_status)
          << exec.GetStatus();
      if (expected_status == StatusCode::kSuccess) {
        ASSERT_EQ(rows.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
          ASSERT_EQ(rows[i][0].type, ValueType::kVarChar);
          EXPECT_EQ(rows[i][0].value.varchar_value.size(), kPayloadBytes);
          EXPECT_EQ(rows[i][0].value.varchar_value.front(),
                    static_cast<char>('a' + keys[i]));
        }
      }
      *hits_out = exec.Metrics().subquery_cache_hits;
    }
    *calls_out = executed;
    EXPECT_EQ(budget.QueryUsed(), 0U);
  };

  // Generous grant (cap = 256 KiB): all 3 distinct 20 KiB entries fit.
  size_t calls = 0;
  uint64_t hits = 0;
  run_with_grant(size_t{1} << 20, &calls, &hits);
  EXPECT_EQ(calls, 3U);
  EXPECT_EQ(hits, 3U);

  // 48 KiB grant fits at most 2 of the 20 KiB entries. Sequence {1,2,1,3,1,2}
  // hits 1 twice under LRU (evicting 2 on 3), whereas FIFO would only hit once.
  run_with_grant(size_t{48} << 10, &calls, &hits);
  EXPECT_EQ(calls, 4U);
  EXPECT_EQ(hits, 2U);

  // Grant sized for one ExecuteCall out.values row succeeds while skipping
  // cache insertion (base cache entry metadata exceeds remaining bytes).
  const size_t one_row_grant =
      std::max<size_t>(sizeof(Value), 32) + kPayloadBytes + 64;
  run_with_grant(one_row_grant, &calls, &hits);
  EXPECT_EQ(calls, 6U);
  EXPECT_EQ(hits, 0U);

  // Tiny grant below one ExecuteCall row fails with kMemoryLimitExceeded.
  run_with_grant(128, &calls, &hits, StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(hits, 0U);

  ASSERT_SUCCESS(txn.Abort());
}

TEST(PipelineP3aTest, ParallelTableScanAppliesUncoveredPeeksOnLSTableFastPath) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("ptss_peek_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema("peek_t", {Column("k", ValueType::kInt64),
                                 Column("s", ValueType::kVarChar)});
  {
    auto w = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(w, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, w.GetTable("peek_t"));
    for (int64_t i = 0; i < 200; ++i) {
      Value k = (i % 10 == 9) ? Value() : Value(i % 10);
      const char* s = (i % 20 == 2 || i % 10 == 3) ? "keep" : "drop";
      ASSERT_SUCCESS(
          tbl->Insert(w.txn_, Row({std::move(k), Value(s)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ro.GetTable("peek_t"));
  const Schema projected("peek_t", {Column("s", ValueType::kVarChar)});
  const std::vector<slot_t> slots{1};
  auto drain = [&](ParallelTableScanSource& scan, size_t batch_size) {
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    EXPECT_SUCCESS(scan.Open(&ctx));
    std::vector<Row> rows;
    DataChunk batch;
    for (;;) {
      auto more = TestNextChunk(scan, &ctx, &batch, batch_size);
      EXPECT_SUCCESS(more.GetStatus());
      if (!more.HasValue() || !more.Value()) break;
      EXPECT_LE(batch.Size(), batch_size);
      for (size_t r = 0; r < batch.Size(); ++r) rows.push_back(batch.RowAt(r));
    }
    return rows;
  };

  // Unprojected k = 2 without row_filter_ (direct LSTable filter path).
  ParallelTableScanSource eq_scan(
      tbl.get(), projected, slots,
      {IntegerPeekCompare{0, BinaryOperation::kEquals, 2}});
  const auto eq_rows = drain(eq_scan, 7);
  EXPECT_EQ(eq_rows.size(), 20U);

  // Unprojected k != 2 must still reject NULLs (200 - 20(k=2) - 20(NULL)).
  ParallelTableScanSource ne_scan(
      tbl.get(), projected, slots,
      {IntegerPeekCompare{0, BinaryOperation::kNotEquals, 2}});
  const auto ne_rows = drain(ne_scan, 13);
  EXPECT_EQ(ne_rows.size(), 160U);

  // Unprojected k = 2 combined with a VARCHAR RF (decode-loop fallback path).
  StringRuntimeFilterBuilder srf_builder(false);
  srf_builder.Observe("keep");
  ParallelTableScanSource rf_scan(
      tbl.get(), projected, slots,
      {IntegerPeekCompare{0, BinaryOperation::kEquals, 2}});
  ASSERT_TRUE(
      rf_scan.AttachRuntimeFilter(srf_builder.Build(), 0, ValueType::kVarChar));
  const auto rf_rows = drain(rf_scan, 7);
  ASSERT_EQ(rf_rows.size(), 10U);
  for (const Row& row : rf_rows) {
    EXPECT_EQ(row, Row({Value("keep")}));
  }

  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest,
     OocTransferFilterBuildSinkSizesBloomFromEstNdvAndHandlesStaleStats) {
  struct CaptureFilterSource final : PipelineSource {
    Status Open(PipelineContext* /*ctx*/) override { return Status::kSuccess; }
    StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& /*arena*/,
                            TileView* /*out*/, size_t /*max_rows*/) override {
      return false;
    }
    bool AttachRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
        ValueType /*type*/) override {
      single_[column] = group;
      return true;
    }
    bool AttachCompositeRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group,
        const std::vector<slot_t>& /*columns*/,
        const std::vector<ValueType>& /*types*/,
        const std::vector<bool>& /*ci*/) override {
      composite_ = group;
      return true;
    }
    [[nodiscard]] std::string Describe() const override { return "Capture"; }
    std::map<slot_t, std::shared_ptr<const RuntimeFilterGroup>> single_;
    std::shared_ptr<const RuntimeFilterGroup> composite_;
  };

  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{4} << 20, size_t{64} << 10));
  PipelineContext ctx(nullptr, std::move(grant), 2);

  // Unknown NDV uses the full budget-bounded per-column cap.
  {
    const size_t expected_cap =
        ClampRptBloomBudgetBytes(ctx.OperatorBudgetBytes() / 2 / 3 / 2);
    OocTransferFilterBuildSink unknown_sink(
        {0, 1}, {ValueType::kInt64, ValueType::kVarChar});
    ASSERT_SUCCESS(unknown_sink.Init(&ctx, 2));
    EXPECT_EQ(unknown_sink.BloomMaxBytes(0), expected_cap);
    EXPECT_EQ(unknown_sink.BloomMaxBytes(1), expected_cap);
    EXPECT_EQ(unknown_sink.TupleBloomMaxBytes(), expected_cap);
  }

  // Low est_ndv sizes blooms far below the 256 KiB cap while preserving zero
  // false negatives across multi-worker demotion + MergeOr.
  auto low_target = std::make_shared<CaptureFilterSource>();
  {
    OocTransferFilterBuildSink low_sink(
        {0, 1}, {ValueType::kInt64, ValueType::kVarChar}, "RptLowNdv",
        {100, 100}, 200);
    low_sink.AddTarget(low_target, {0, 1});
    ASSERT_SUCCESS(low_sink.Init(&ctx, 2));
    EXPECT_EQ(low_sink.BloomMaxBytes(0), size_t{256});
    EXPECT_EQ(low_sink.BloomMaxBytes(1), size_t{256});
    EXPECT_EQ(low_sink.TupleBloomMaxBytes(), size_t{512});

    DataChunk w0(schema, 128);
    for (int64_t i = 0; i < 60; ++i) {
      w0.Append(Row({Value(i), Value("k_" + std::to_string(i))}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(low_sink, &ctx, 0, w0));
    ASSERT_SUCCESS(low_sink.OnSpillRequested(&ctx, 0));

    DataChunk w1(schema, 128);
    for (int64_t i = 60; i < 100; ++i) {
      w1.Append(Row({Value(i), Value("K_" + std::to_string(i))}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(low_sink, &ctx, 1, w1));
    ASSERT_SUCCESS(low_sink.Combine(&ctx));
    ASSERT_TRUE(low_sink.Finalize(&ctx).HasValue());
  }
  ASSERT_TRUE(low_target->single_.contains(0));
  ASSERT_TRUE(low_target->single_.contains(1));
  for (int64_t i = 0; i < 100; ++i) {
    EXPECT_FALSE(low_target->single_[0]->Reject(i));
    EXPECT_FALSE(
        low_target->single_[1]->RejectString("k_" + std::to_string(i)));
  }

  // Stale-low est_ndv (16) with 2,000 distinct rows saturates & disables the
  // bloom safely (zero false negatives; INT64 falls back to MinMax).
  auto stale_target = std::make_shared<CaptureFilterSource>();
  {
    OocTransferFilterBuildSink stale_sink(
        {0, 1}, {ValueType::kInt64, ValueType::kVarChar}, "RptStaleNdv",
        {16, 16}, 16);
    stale_sink.AddTarget(stale_target, {0, 1});
    ASSERT_SUCCESS(stale_sink.Init(&ctx, 1));
    EXPECT_EQ(stale_sink.BloomMaxBytes(0), size_t{64});
    EXPECT_EQ(stale_sink.BloomMaxBytes(1), size_t{64});

    DataChunk chunk(schema, 1024);
    for (int64_t i = 0; i < 2000; ++i) {
      chunk.Append(Row({Value(i), Value("s_" + std::to_string(i))}));
      if (chunk.Size() == 1000) {
        ASSERT_SUCCESS(TestConsumeChunk(stale_sink, &ctx, 0, chunk));
        if (i == 999) {
          ASSERT_SUCCESS(stale_sink.OnSpillRequested(&ctx, 0));
        }
        chunk.Reset();
      }
    }
    ASSERT_SUCCESS(stale_sink.Combine(&ctx));
    ASSERT_TRUE(stale_sink.Finalize(&ctx).HasValue());
  }
  if (auto it = stale_target->single_.find(0);
      it != stale_target->single_.end()) {
    EXPECT_FALSE(it->second->IsInlineBlockedBloom());
    for (int64_t i = 0; i < 2000; ++i) {
      EXPECT_FALSE(it->second->Reject(i));
    }
  }
  EXPECT_FALSE(stale_target->single_.contains(1));
}

TEST(PipelineP3aTest,
     OocTransferFilterBuildSinkUnifiedBloomCapAndBudgetBounds) {
  EXPECT_EQ(RptGraphSolveOptions{}.bloom_budget_bytes, kMaxRptBloomBytes);
  EXPECT_EQ(RptTransferOptions{}.bloom_budget_bytes, kMaxRptBloomBytes);
  EXPECT_EQ(kMinRptBloomBytes, BlockedBloomRuntimeFilter::kSplitBlockBytes);
  EXPECT_EQ(ClampRptBloomBudgetBytes(0), 0U);
  EXPECT_EQ(ClampRptBloomBudgetBytes(kMinRptBloomBytes - 1), 0U);
  EXPECT_EQ(ClampRptBloomBudgetBytes(kMinRptBloomBytes), kMinRptBloomBytes);
  EXPECT_EQ(ClampRptBloomBudgetBytes(127), kMinRptBloomBytes);
  EXPECT_EQ(ClampRptBloomBudgetBytes(128), 128U);
  EXPECT_EQ(ClampRptBloomBudgetBytes(size_t{3} << 20), size_t{2} << 20);
  EXPECT_EQ(ClampRptBloomBudgetBytes(size_t{1} << 30), kMaxRptBloomBytes);
  EXPECT_EQ(ClampRptBloomBudgetBytes(std::numeric_limits<size_t>::max()),
            kMaxRptBloomBytes);

  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, roomy_grant,
                        coord.AcquireGrant(size_t{64} << 20));
  PipelineContext roomy_ctx(nullptr, std::move(roomy_grant), 2);
  OocTransferFilterBuildSink roomy_sink_1t(
      {0}, {ValueType::kInt64}, "RptRoomy1T", {3'000'000}, 3'000'000);
  ASSERT_SUCCESS(roomy_sink_1t.Init(&roomy_ctx, 1));
  EXPECT_EQ(roomy_sink_1t.BloomMaxBytes(0), kMaxRptBloomBytes);

  OocTransferFilterBuildSink roomy_sink({0}, {ValueType::kInt64}, "RptRoomy",
                                        {3'000'000}, 3'000'000);
  ASSERT_SUCCESS(roomy_sink.Init(&roomy_ctx, 2));

  EXPECT_GT(roomy_sink.BloomMaxBytes(0), size_t{256} << 10);
  EXPECT_EQ(roomy_sink.BloomMaxBytes(0), kMaxRptBloomBytes / 2);

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, mid_grant,
                        coord.AcquireGrant(size_t{4} << 20));
  PipelineContext mid_ctx(nullptr, std::move(mid_grant), 2);
  OocTransferFilterBuildSink mid_sink({0}, {ValueType::kInt64}, "RptMid",
                                      {1'000'000}, 1'000'000);
  ASSERT_SUCCESS(mid_sink.Init(&mid_ctx, 2));

  EXPECT_EQ(mid_sink.BloomMaxBytes(0), size_t{1} << 20);

  OocTransferFilterBuildSink mid_sat_sink({0}, {ValueType::kInt64}, "RptMidSat",
                                          {5'000'000}, 5'000'000);
  ASSERT_SUCCESS(mid_sat_sink.Init(&mid_ctx, 2));

  EXPECT_EQ(mid_sat_sink.BloomMaxBytes(0), 0U);

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny_grant,
                        coord.AcquireGrant(size_t{128}));
  PipelineContext tiny_ctx(nullptr, std::move(tiny_grant), 4);
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  struct CaptureFilterSource final : PipelineSource {
    Status Open(PipelineContext* /*ctx*/) override { return Status::kSuccess; }
    StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& /*arena*/,
                            TileView* /*out*/, size_t /*max_rows*/) override {
      return false;
    }
    bool AttachRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
        ValueType /*type*/) override {
      single[column] = group;
      return true;
    }
    [[nodiscard]] std::string Describe() const override { return "Capture"; }
    std::map<slot_t, std::shared_ptr<const RuntimeFilterGroup>> single;
  };
  auto target = std::make_shared<CaptureFilterSource>();
  {
    OocTransferFilterBuildSink tiny_sink({0}, {ValueType::kInt64}, "RptTiny",
                                         {1'000'000}, 1'000'000);
    tiny_sink.AddTarget(target, {0});
    ASSERT_SUCCESS(tiny_sink.Init(&tiny_ctx, 4));
    EXPECT_EQ(tiny_sink.BloomMaxBytes(0), 0U);

    DataChunk chunk(schema, 64);
    for (int64_t i = 0; i < 64; ++i) {
      chunk.Append(Row({Value(i * 10)}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(tiny_sink, &tiny_ctx, 0, chunk));
    ASSERT_SUCCESS(tiny_sink.Combine(&tiny_ctx));
    ASSERT_TRUE(tiny_sink.Finalize(&tiny_ctx).HasValue());
  }
  if (auto it = target->single.find(0); it != target->single.end()) {
    EXPECT_FALSE(it->second->Has(RuntimeFilterKind::kBloom));
    for (int64_t i = 0; i < 64; ++i) {
      EXPECT_FALSE(it->second->Reject(i * 10));
    }
  }
  target.reset();
  EXPECT_EQ(tiny_ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest,
     OocTransferFilterBuildSinkParallelFinalizeBitParityAndZeroLeak) {
  struct CaptureFilterSource final : PipelineSource {
    Status Open(PipelineContext* /*ctx*/) override { return Status::kSuccess; }
    StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& /*arena*/,
                            TileView* /*out*/, size_t /*max_rows*/) override {
      return false;
    }
    bool AttachRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
        ValueType /*type*/) override {
      single[column] = group;
      return true;
    }
    bool AttachCompositeRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group,
        const std::vector<slot_t>& /*columns*/,
        const std::vector<ValueType>& /*types*/,
        const std::vector<bool>& /*ci*/) override {
      composite = group;
      return true;
    }
    [[nodiscard]] std::string Describe() const override { return "Capture"; }
    std::map<slot_t, std::shared_ptr<const RuntimeFilterGroup>> single;
    std::shared_ptr<const RuntimeFilterGroup> composite;
  };
  struct Snapshot {
    bool has_single{false};
    bool has_bounds{false};
    bool has_dense{false};
    bool is_inline_bloom{false};
    int64_t lo{0};
    int64_t hi{0};
    size_t distinct{0};
    std::vector<uint64_t> dense_words;
    std::vector<uint64_t> bloom_words;
    std::vector<uint64_t> str_bloom_words;
    std::vector<uint64_t> tuple_bloom_words;
    std::string desc;
  };

  const auto run_build =
      [&](const Schema& schema, const std::vector<ValueType>& types,
          const std::vector<Row>& rows, size_t workers, bool skew_to_w0,
          size_t grant_bytes, const std::vector<size_t>& est_ndv,
          const std::vector<size_t>& spill_workers,
          const auto& verify_rf) -> Snapshot {
    Snapshot snap;
    QueryMemoryCoordinator coord(nullptr);
    auto grant_or = coord.AcquireGrant(grant_bytes);
    EXPECT_TRUE(grant_or.HasValue());
    if (!grant_or.HasValue()) {
      return snap;
    }
    OocQueryMetrics metrics;
    PipelineContext ctx(nullptr, std::move(grant_or.Value()), workers);
    OocQueryScope scope(&metrics, &ctx.grant);
    auto target = std::make_shared<CaptureFilterSource>();
    {
      std::vector<slot_t> slots(types.size());
      for (size_t i = 0; i < types.size(); ++i) {
        slots[i] = static_cast<slot_t>(i);
      }
      const size_t src_est = est_ndv.empty() ? rows.size() : 0;
      OocTransferFilterBuildSink sink(slots, types, "RptParTest", est_ndv,
                                      src_est);
      sink.AddTarget(target, slots);
      EXPECT_SUCCESS(sink.Init(&ctx, workers));

      constexpr size_t kChunk = 512;
      for (size_t off = 0, ci = 0; off < rows.size(); off += kChunk, ++ci) {
        const size_t take = std::min(kChunk, rows.size() - off);
        DataChunk chunk(schema, take);
        for (size_t j = 0; j < take; ++j) {
          chunk.Append(rows[off + j]);
        }
        const size_t wid = skew_to_w0 ? 0 : (ci % workers);
        EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, wid, chunk));
        if (ci == workers * 4) {
          for (const size_t sw : spill_workers) {
            if (sw < workers) {
              EXPECT_SUCCESS(sink.OnSpillRequested(&ctx, sw));
            }
          }
        }
      }
      for (const size_t sw : spill_workers) {
        if (sw < workers) {
          EXPECT_SUCCESS(sink.OnSpillRequested(&ctx, sw));
        }
      }

      EXPECT_SUCCESS(sink.Combine(&ctx));
      auto done = sink.Finalize(&ctx);
      EXPECT_TRUE(done.HasValue()) << done.GetStatus().GetMessage();
      snap.desc = sink.FilterDescription();
    }
    verify_rf(target->single, target->composite);
    if (auto it = target->single.find(0); it != target->single.end()) {
      const auto& rf = *it->second;
      snap.has_single = true;
      snap.has_bounds = rf.has_bounds();
      snap.has_dense = rf.has_dense_bits();
      snap.is_inline_bloom = rf.IsInlineBlockedBloom();
      snap.lo = rf.Lo();
      snap.hi = rf.Hi();
      snap.distinct = rf.DistinctKeys();
      if (rf.has_dense_bits()) {
        snap.dense_words.assign(
            rf.dense_bits_data(),
            rf.dense_bits_data() + rf.dense_bits_word_count());
      }
      if (rf.IsInlineBlockedBloom() && rf.BlockedBloomWords() != nullptr) {
        const size_t nw = static_cast<size_t>(rf.BlockedBloomMask()) + 1;
        snap.bloom_words.assign(rf.BlockedBloomWords(),
                                rf.BlockedBloomWords() + nw);
      }
      const auto sw = rf.StringBlockedBloomWords();
      snap.str_bloom_words.assign(sw.begin(), sw.end());
    }
    if (target->composite != nullptr) {
      const auto tw = target->composite->StringBlockedBloomWords();
      snap.tuple_bloom_words.assign(tw.begin(), tw.end());
    }
    target.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    return snap;
  };

  constexpr size_t kRows = 20000;
  constexpr size_t kGrant = size_t{64} << 20;

  // Dense INT64 with duplicates and NULLs.
  {
    const Schema sc("t", {Column("k", ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      if (i % 17 == 0) {
        rows.push_back(Row({Value()}));
      } else {
        rows.push_back(Row({Value(static_cast<int64_t>((i % 15000) * 3))}));
      }
    }
    auto check = [](const auto& single, const auto&) {
      ASSERT_TRUE(single.contains(0));
      for (size_t i = 0; i < kRows; ++i) {
        if (i % 17 != 0) {
          ASSERT_FALSE(
              single.at(0)->Reject(static_cast<int64_t>((i % 15000) * 3)));
        }
      }
    };

    const Snapshot s1 = run_build(sc, {ValueType::kInt64}, rows, 1, false,
                                  kGrant, {}, {}, check);
    const Snapshot s8 = run_build(sc, {ValueType::kInt64}, rows, 8, false,
                                  kGrant, {}, {}, check);
    const Snapshot skew = run_build(sc, {ValueType::kInt64}, rows, 4, true,
                                    kGrant, {}, {}, check);

    EXPECT_TRUE(s1.has_dense);
    EXPECT_EQ(s8.has_dense, s1.has_dense);
    EXPECT_EQ(s8.lo, s1.lo);
    EXPECT_EQ(s8.hi, s1.hi);
    EXPECT_EQ(s8.distinct, s1.distinct);
    EXPECT_EQ(s8.dense_words, s1.dense_words);
    EXPECT_EQ(skew.dense_words, s1.dense_words);
  }

  // Sparse wide-span INT64 (exceeds dense bitmap, hits blocked Bloom path).
  {
    const Schema sc("t", {Column("k", ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      if (i % 23 == 0) {
        rows.push_back(Row({Value()}));
      } else {
        rows.push_back(Row(
            {Value(static_cast<int64_t>(i % 18000) * 100'000'000LL - 500LL)}));
      }
    }
    auto check = [](const auto& single, const auto&) {
      ASSERT_TRUE(single.contains(0));
      for (size_t i = 0; i < kRows; ++i) {
        if (i % 23 != 0) {
          ASSERT_FALSE(single.at(0)->Reject(
              static_cast<int64_t>(i % 18000) * 100'000'000LL - 500LL));
        }
      }
    };

    const Snapshot s1 = run_build(sc, {ValueType::kInt64}, rows, 1, false,
                                  kGrant, {}, {}, check);
    const Snapshot s8 = run_build(sc, {ValueType::kInt64}, rows, 8, false,
                                  kGrant, {}, {}, check);

    EXPECT_TRUE(s1.is_inline_bloom);
    EXPECT_FALSE(s1.bloom_words.empty());
    EXPECT_EQ(s8.bloom_words, s1.bloom_words);
    EXPECT_EQ(s8.lo, s1.lo);
    EXPECT_EQ(s8.hi, s1.hi);
  }

  // DOUBLE with -0.0/+0.0 folding, NaN exclusion, infinities, and NULLs.
  {
    const Schema sc("t", {Column("d", ValueType::kDouble)});
    std::vector<Row> rows;
    rows.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      if (i == 0) {
        rows.push_back(Row({Value(-0.0)}));
      } else if (i == 1) {
        rows.push_back(Row({Value(std::numeric_limits<double>::quiet_NaN())}));
      } else if (i == 2) {
        rows.push_back(Row({Value(std::numeric_limits<double>::infinity())}));
      } else if (i == 3) {
        rows.push_back(Row({Value(-std::numeric_limits<double>::infinity())}));
      } else if (i % 31 == 0) {
        rows.push_back(Row({Value()}));
      } else {
        rows.push_back(
            Row({Value(static_cast<double>(i % 16000) * 0.25 - 2000.0)}));
      }
    }
    auto check = [](const auto& single, const auto&) {
      ASSERT_TRUE(single.contains(0));
      EXPECT_FALSE(single.at(0)->has_bounds());
      EXPECT_FALSE(single.at(0)->Reject(int64_t{0}));
    };

    const Snapshot s1 = run_build(sc, {ValueType::kDouble}, rows, 1, false,
                                  kGrant, {}, {}, check);
    const Snapshot s8 = run_build(sc, {ValueType::kDouble}, rows, 8, false,
                                  kGrant, {}, {}, check);

    EXPECT_TRUE(s1.is_inline_bloom);
    EXPECT_FALSE(s1.bloom_words.empty());
    EXPECT_EQ(s8.bloom_words, s1.bloom_words);
  }

  // VARCHAR (> 15 bytes, mixed ASCII case) with duplicates and NULLs.
  {
    const Schema sc("t", {Column("s", ValueType::kVarChar)});
    std::vector<Row> rows;
    rows.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      if (i % 29 == 0) {
        rows.push_back(Row({Value()}));
      } else {
        const std::string prefix = (i % 2 == 0) ? "KeyItem_" : "KEYITEM_";
        rows.push_back(Row({Value(prefix + std::to_string(10000000 + i))}));
      }
    }
    auto check = [](const auto& single, const auto&) {
      ASSERT_TRUE(single.contains(0));
      for (size_t i = 0; i < kRows; ++i) {
        if (i % 29 != 0) {
          ASSERT_FALSE(single.at(0)->RejectString(
              "keyitem_" + std::to_string(10000000 + i)));
        }
      }
    };

    const Snapshot s1 = run_build(sc, {ValueType::kVarChar}, rows, 1, false,
                                  kGrant, {}, {}, check);
    const Snapshot s8 = run_build(sc, {ValueType::kVarChar}, rows, 8, false,
                                  kGrant, {}, {}, check);

    EXPECT_FALSE(s1.str_bloom_words.empty());
    EXPECT_EQ(s8.str_bloom_words, s1.str_bloom_words);
  }

  // Composite (INT64, INT64) above kMaxExactStringKeys builds tuple Bloom.
  {
    const Schema sc(
        "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      if (i % 37 == 0) {
        rows.push_back(Row({Value(static_cast<int64_t>(i)), Value()}));
      } else {
        rows.push_back(Row({Value(static_cast<int64_t>(i)),
                            Value(static_cast<int64_t>(i * 3 + 1))}));
      }
    }
    auto check = [](const auto&, const auto& comp) {
      ASSERT_NE(comp, nullptr);
      std::string buf;
      for (size_t i = 0; i < kRows; ++i) {
        if (i % 37 != 0) {
          buf.clear();
          AppendTupleKeyInt64(&buf, static_cast<int64_t>(i));
          AppendTupleKeyInt64(&buf, static_cast<int64_t>(i * 3 + 1));
          ASSERT_FALSE(comp->RejectString(buf));
        }
      }
    };

    const Snapshot s1 = run_build(sc, {ValueType::kInt64, ValueType::kInt64},
                                  rows, 1, false, kGrant, {}, {}, check);
    const Snapshot s8 = run_build(sc, {ValueType::kInt64, ValueType::kInt64},
                                  rows, 8, false, kGrant, {}, {}, check);

    EXPECT_FALSE(s1.tuple_bloom_words.empty());
    EXPECT_EQ(s8.tuple_bloom_words, s1.tuple_bloom_words);
  }

  // Large (>= 512 KiB) multi-worker spilled Bloom merge + non-spilled exact
  // workers exercises parallel striped OR-merge and parallel extra-key insert.
  {
    const Schema sc("t", {Column("k", ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(40000);
    for (size_t i = 0; i < 40000; ++i) {
      rows.push_back(Row({Value(static_cast<int64_t>(i) * 13 + 7)}));
    }
    auto ref = BlockedBloomRuntimeFilter::CreateBudgeted(
        300000, kMaxRptBloomBytes, nullptr, /*split_block=*/false);
    ASSERT_NE(ref, nullptr);
    for (size_t i = 0; i < 40000; ++i) {
      ref->Insert(static_cast<int64_t>(i) * 13 + 7);
    }
    auto check = [](const auto& single, const auto&) {
      ASSERT_TRUE(single.contains(0));
      for (size_t i = 0; i < 40000; ++i) {
        ASSERT_FALSE(single.at(0)->Reject(static_cast<int64_t>(i) * 13 + 7));
      }
    };

    const Snapshot s4 = run_build(sc, {ValueType::kInt64}, rows, 4, false,
                                  kGrant, {300000}, {0, 2}, check);

    EXPECT_TRUE(s4.is_inline_bloom);
    EXPECT_GE(s4.bloom_words.size(), size_t{64} << 10);
    EXPECT_TRUE(std::ranges::equal(s4.bloom_words, ref->Blocks()));
  }

  // Tight-budget parallel Finalize falls back cleanly when radix scratch does
  // not fit, keeping zero false negatives and zero leaked grant bytes.
  {
    const Schema sc("t", {Column("k", ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      rows.push_back(Row({Value(static_cast<int64_t>(i) * 100'000'000LL)}));
    }
    auto check = [](const auto& single, const auto&) {
      ASSERT_TRUE(single.contains(0));
      for (size_t i = 0; i < kRows; ++i) {
        ASSERT_FALSE(
            single.at(0)->Reject(static_cast<int64_t>(i) * 100'000'000LL));
      }
    };

    (void)run_build(sc, {ValueType::kInt64}, rows, 4, false, size_t{256} << 10,
                    {}, {}, check);
  }
}

TEST(PipelineP3aTest, R4aSingletonReduceSkipsGroupingAndPreservesSemantics) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  auto lower_agg =
      [&](std::vector<Row> rows, bool grouped, bool ordered,
          Expression having = {},
          Expression agg_arg = {}) -> std::pair<std::string, std::vector<Row>> {
    auto values = std::make_shared<ValuesPlan>(schema, std::move(rows));
    std::vector<NamedExpression> groups;
    if (grouped) {
      groups.emplace_back("k", ColumnValueExp(ColumnName("t", "k")));
    }
    std::vector<NamedExpression> aggs;
    aggs.emplace_back("cnt_all", AggregateExpressionExp(AggregationType::kCount,
                                                        Expression()));
    Expression col_x =
        agg_arg ? std::move(agg_arg) : ColumnValueExp(ColumnName("t", "x"));
    aggs.emplace_back("cnt_x",
                      AggregateExpressionExp(AggregationType::kCount, col_x));
    aggs.emplace_back("sum_x",
                      AggregateExpressionExp(AggregationType::kSum, col_x));
    AggregatePayload payload;
    payload.group_keys = std::move(groups);
    payload.aggregates = std::move(aggs);
    payload.having = std::move(having);
    Plan agg;
    if (ordered) {
      agg = std::make_shared<StreamAggregatePlan>(values, std::move(payload));
    } else {
      agg = std::make_shared<HashAggregatePlan>(values, std::move(payload));
    }
    std::string db_name = "r4a_db_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext txn = db->BeginContext();
    PipelineLoweringOptions explain_opts;
    explain_opts.capture_explain = true;
    ASSIGN_OR_ASSERT_FAIL(
        Executor, exec,
        PipelineLowering::LowerToExecutor(agg, txn, explain_opts));
    std::vector<Row> out;
    DataChunk batch(agg->GetSchema(), 16);
    while (exec->NextBatch(&batch, 16) > 0) {
      for (size_t r = 0; r < batch.Size(); ++r) {
        out.push_back(batch.RowAt(r));
      }
      batch.Reset();
    }
    EXPECT_SUCCESS(exec->GetStatus());
    std::ostringstream oss;
    exec->Explain(oss, 0);
    EXPECT_SUCCESS(txn.Abort());
    return {oss.str(), std::move(out)};
  };

  // 1-row grouped agg with NULL column: COUNT(*)=1, COUNT(NULL)=0,
  // SUM(NULL)=NULL, uses singleton_reduce and skips AggregateOrder even when
  // ordered=true.
  {
    auto [explain, out] =
        lower_agg({Row({Value(int64_t{7}), Value()})}, /*grouped=*/true,
                  /*ordered=*/true);
    EXPECT_NE(explain.find("singleton_reduce"), std::string::npos) << explain;
    EXPECT_EQ(explain.find("AggregateOrder"), std::string::npos) << explain;
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0], Row({Value(int64_t{7}), Value(int64_t{1}),
                           Value(int64_t{0}), Value()}));
  }

  // 0-row grouped agg emits 0 rows (even with HAVING true).
  {
    auto [explain, out] = lower_agg({}, /*grouped=*/true, /*ordered=*/true,
                                    ConstantValueExp(Value(true)));
    EXPECT_EQ(out.size(), 0U);
    EXPECT_EQ(explain.find("AggregateOrder"), std::string::npos) << explain;
  }

  // 0-row global agg emits 1 row: COUNT(*)=0, COUNT(x)=0, SUM(x)=NULL;
  // HAVING false drops that row.
  {
    auto [explain, out] = lower_agg({}, /*grouped=*/false, /*ordered=*/false);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0], Row({Value(int64_t{0}), Value(int64_t{0}), Value()}));
    (void)explain;
  }
  {
    auto [explain, out] = lower_agg({}, /*grouped=*/false, /*ordered=*/false,
                                    ConstantValueExp(Value(false)));
    EXPECT_EQ(out.size(), 0U);
    (void)explain;
  }

  // 1-row grouped agg with HAVING false drops the row.
  {
    auto [explain, out] = lower_agg(
        {Row({Value(int64_t{7}), Value(int64_t{5})})},
        /*grouped=*/true, /*ordered=*/false, ConstantValueExp(Value(false)));
    EXPECT_NE(explain.find("singleton_reduce"), std::string::npos) << explain;
    EXPECT_EQ(out.size(), 0U);
  }

  // 2-row grouped agg must NOT use singleton_reduce.
  {
    auto [explain, out] =
        lower_agg({Row({Value(int64_t{1}), Value(int64_t{10})}),
                   Row({Value(int64_t{2}), Value(int64_t{20})})},
                  /*grouped=*/true, /*ordered=*/false);
    EXPECT_EQ(explain.find("singleton_reduce"), std::string::npos) << explain;
    EXPECT_EQ(out.size(), 2U);
  }

  // Error semantics preserved: 1-row grouped agg with 1/0 must return an error.
  {
    auto values = std::make_shared<ValuesPlan>(
        schema, std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{0})})});
    std::vector<NamedExpression> groups;
    groups.emplace_back("k", ColumnValueExp(ColumnName("t", "k")));
    std::vector<NamedExpression> aggs;
    aggs.emplace_back(
        "bad", AggregateExpressionExp(
                   AggregationType::kSum,
                   BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                       BinaryOperation::kDivide,
                                       ColumnValueExp(ColumnName("t", "x")))));
    AggregatePayload payload;
    payload.group_keys = std::move(groups);
    payload.aggregates = std::move(aggs);
    auto agg = std::make_shared<HashAggregatePlan>(values, std::move(payload));
    std::string db_name = "r4a_err_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext txn = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(agg, txn));
    DataChunk batch(agg->GetSchema(), 16);
    while (exec->NextBatch(&batch, 16) > 0) {
      batch.Reset();
    }
    EXPECT_FALSE(exec->GetStatus().ok());
    EXPECT_SUCCESS(txn.Abort());
  }
}

TEST(PipelineP3aTest,
     K8SurrogateDimIdCoversInnerLeftOuterCiDupesBudgetAndZeroLeak) {
  const Schema fact_sc(
      "f", {Column("dk", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema dim_sc("d", {Column("k", ValueType::kInt64),
                            Column("region", ValueType::kVarChar)});

  auto run_join_agg =
      [&](JoinKind kind, std::vector<Row> fact_rows, std::vector<Row> dim_rows,
          bool ci, size_t max_distinct = 65536,
          size_t l2_budget = size_t{256} << 10,
          size_t* out_surrogate_rows = nullptr,
          const std::function<void(
              const OocHashJoinContext::SurrogateDimTable*)>& inspect_table =
              nullptr) -> std::vector<Row> {
    Schema dsc = dim_sc;
    if (ci) {
      Column rc("region", ValueType::kVarChar);
      rc.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
      dsc = Schema("d", {Column("k", ValueType::kInt64), std::move(rc)});
    }
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = fact_sc;
    spec.right_schema = dsc;
    spec.kind = kind;
    spec.build_left = false;
    OocHashJoinSpec::SurrogateDimSpec sspec;
    sspec.build_cols = {1};
    sspec.collations = {ci ? Collation::kCaseInsensitive : Collation::kNone};
    sspec.max_distinct = max_distinct;
    sspec.l2_budget_bytes = l2_budget;
    sspec.allow_null_pad_slot =
        (kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter);
    spec.surrogate_dim_spec = std::move(sspec);
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));

    QueryMemoryCoordinator coord(nullptr);
    auto grant_or = coord.AcquireGrant(size_t{8} << 20, size_t{64} << 10);
    EXPECT_TRUE(grant_or.HasValue());
    PipelineContext ctx(nullptr, grant_or.MoveValue(), 1);
    std::vector<Row> result;
    {
      OocHashBuildSink build(jc);
      EXPECT_SUCCESS(build.Init(&ctx, 1));
      DataChunk dchunk(dsc, 1024);
      for (const Row& r : dim_rows) {
        dchunk.Append(r);
        if (dchunk.Size() == 1024) {
          EXPECT_SUCCESS(TestConsumeChunk(build, &ctx, 0, dchunk));
          dchunk.Reset();
        }
      }
      if (!dchunk.Empty()) {
        EXPECT_SUCCESS(TestConsumeChunk(build, &ctx, 0, dchunk));
      }
      EXPECT_SUCCESS(build.Combine(&ctx));
      auto done_or = build.Finalize(&ctx);
      EXPECT_TRUE(done_or.HasValue());
      if (inspect_table != nullptr) {
        inspect_table(jc->surrogate_dim.get());
      }

      DataChunk fchunk(fact_sc, 1024);
      std::vector<Row> fchunks_rows = std::move(fact_rows);
      auto probe_src =
          std::make_shared<RowVectorSource>(std::move(fchunks_rows), "Fact");
      auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
          jc, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{},
          "Probe");
      probe->EnableSurrogateIdEmission(true);
      EXPECT_SUCCESS(probe->Open(&ctx));

      const Schema join_sc(
          "j", {Column("dk", ValueType::kInt64), Column("v", ValueType::kInt64),
                Column("k", ValueType::kInt64), dsc.GetColumn(1)});
      const Schema agg_sc("a",
                          {dsc.GetColumn(1), Column("s", ValueType::kInt64),
                           Column("c", ValueType::kInt64)});
      OocGroupAggSink agg(
          join_sc, {ColumnValueExp(ColumnName("j", "region"))},
          {AggregateExpressionExp(AggregationType::kBitOr,
                                  ColumnValueExp(ColumnName("j", "v"))),
           AggregateExpressionExp(AggregationType::kCount, Expression())},
          agg_sc, "K8Agg");
      agg.SetSurrogateDimSource(jc, probe);
      EXPECT_SUCCESS(agg.Init(&ctx, 1));
      EXPECT_FALSE(agg.CompactCapableForTest());

      DataChunk batch(join_sc, 256);
      while (true) {
        auto has = TestNextChunk(*probe, &ctx, &batch, 256);
        EXPECT_TRUE(has.HasValue());
        if (!has.HasValue() || !has.Value()) break;
        const auto sids = probe->LastBatchSurrogateIds(0);
        if (jc->surrogate_dim != nullptr) {
          EXPECT_EQ(sids.size(), batch.Size());
          for (size_t r = 0; r < sids.size(); ++r) {
            EXPECT_LT(sids[r], jc->surrogate_dim->DomainSize());
            if (batch.ColumnAt(3).ValueAt(batch.MapRowIndex(r)).IsNull() &&
                jc->surrogate_dim->has_null_pad) {
              EXPECT_EQ(sids[r], jc->surrogate_dim->null_pad_id);
            }
          }
        }
        EXPECT_SUCCESS(TestConsumeChunk(agg, &ctx, 0, batch));
        batch.Reset();
      }
      EXPECT_SUCCESS(agg.Combine(&ctx));
      auto out_src_or = agg.Finalize(&ctx);
      EXPECT_TRUE(out_src_or.HasValue());
      if (out_surrogate_rows != nullptr) {
        *out_surrogate_rows = agg.SurrogateFastRows();
      }
      auto out_src = out_src_or.MoveValue();
      EXPECT_SUCCESS(out_src->Open(&ctx));
      DataChunk obatch(agg_sc, 64);
      while (true) {
        auto has = TestNextChunk(*out_src, &ctx, &obatch, 64);
        EXPECT_TRUE(has.HasValue());
        if (!has.HasValue() || !has.Value()) break;
        for (size_t r = 0; r < obatch.Size(); ++r) {
          result.push_back(obatch.RowAt(r));
        }
        obatch.Reset();
      }
    }
    jc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    std::ranges::sort(result, [](const Row& a, const Row& b) {
      if (a[0].IsNull() != b[0].IsNull()) return !a[0].IsNull();
      if (a[0].IsNull()) return false;
      return a[0].value.varchar_value < b[0].value.varchar_value;
    });
    return result;
  };

  // 1. INNER join with duplicate dim region strings (u8, shared surrogate ID).
  {
    uint64_t fast_rows = 0;
    const auto out = run_join_agg(
        JoinKind::kInner,
        {Row({Value(int64_t{1}), Value(int64_t{10})}),
         Row({Value(int64_t{2}), Value(int64_t{20})}),
         Row({Value(int64_t{3}), Value(int64_t{5})}),
         Row({Value(int64_t{99}), Value(int64_t{100})})},
        {Row({Value(int64_t{1}), Value("east")}),
         Row({Value(int64_t{2}), Value("east")}),
         Row({Value(int64_t{3}), Value("west")})},
        /*ci=*/false, 65536, size_t{256} << 10, &fast_rows,
        [](const OocHashJoinContext::SurrogateDimTable* tbl) {
          ASSERT_NE(tbl, nullptr);
          EXPECT_EQ(tbl->width,
                    OocHashJoinContext::SurrogateDimTable::Width::kU8);
          EXPECT_FALSE(tbl->has_null_pad);
          EXPECT_EQ(tbl->distinct_count, 2U);
          EXPECT_EQ(tbl->IdForBuildRow(0), tbl->IdForBuildRow(1));
          EXPECT_NE(tbl->IdForBuildRow(0), tbl->IdForBuildRow(2));
        });
    EXPECT_EQ(fast_rows, 3U);
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(out[0],
              Row({Value("east"), Value(int64_t{30}), Value(int64_t{2})}));
    EXPECT_EQ(out[1],
              Row({Value("west"), Value(int64_t{5}), Value(int64_t{1})}));
  }

  // 2. LEFT OUTER join: unmatched probe rows map to reserved ID D (NULL pad),
  //    coalescing with any real NULL dim row cleanly.
  {
    uint64_t fast_rows = 0;
    const auto out =
        run_join_agg(JoinKind::kLeftOuter,
                     {Row({Value(int64_t{1}), Value(int64_t{10})}),
                      Row({Value(int64_t{2}), Value(int64_t{7})}),
                      Row({Value(int64_t{99}), Value(int64_t{100})})},
                     {Row({Value(int64_t{1}), Value("north")}),
                      Row({Value(int64_t{2}), Value()})},
                     /*ci=*/false, 65536, size_t{256} << 10, &fast_rows,
                     [](const OocHashJoinContext::SurrogateDimTable* tbl) {
                       ASSERT_NE(tbl, nullptr);
                       EXPECT_TRUE(tbl->has_null_pad);
                       EXPECT_EQ(tbl->distinct_count, 1U);
                       EXPECT_EQ(tbl->null_pad_id, 1U);
                       EXPECT_EQ(tbl->IdForBuildRow(1), tbl->null_pad_id);
                     });
    EXPECT_EQ(fast_rows, 3U);
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(out[0],
              Row({Value("north"), Value(int64_t{10}), Value(int64_t{1})}));
    EXPECT_EQ(out[1], Row({Value(), Value(int64_t{103}), Value(int64_t{2})}));
  }

  // 3. und:ci collation folds "Alpha" and "alpha" to one surrogate ID.
  {
    uint64_t fast_rows = 0;
    const auto out =
        run_join_agg(JoinKind::kInner,
                     {Row({Value(int64_t{1}), Value(int64_t{3})}),
                      Row({Value(int64_t{2}), Value(int64_t{4})})},
                     {Row({Value(int64_t{1}), Value("Alpha")}),
                      Row({Value(int64_t{2}), Value("alpha")})},
                     /*ci=*/true, 65536, size_t{256} << 10, &fast_rows);
    EXPECT_EQ(fast_rows, 2U);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0][1], Value(int64_t{7}));
    EXPECT_EQ(out[0][2], Value(int64_t{2}));
  }

  // 3b. Composite (ci_col, cs_col): only ci_col folds; cs_col stays binary.
  {
    Column ci_col("ci_region", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Column cs_col("cs_code", ValueType::kVarChar);
    const Schema comp_dim_sc("d",
                             {Column("k", ValueType::kInt64), ci_col, cs_col});
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = fact_sc;
    spec.right_schema = comp_dim_sc;
    spec.kind = JoinKind::kInner;
    spec.build_left = false;
    spec.surrogate_dim_spec = OocHashJoinSpec::SurrogateDimSpec{
        .build_cols = {1, 2},
        .collations = {Collation::kCaseInsensitive, Collation::kNone},
        .max_distinct = 65536,
        .l2_budget_bytes = size_t{256} << 10,
        .allow_null_pad_slot = false};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{8} << 20, size_t{64} << 10));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    std::vector<Row> result;
    {
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      DataChunk dchunk(comp_dim_sc, 16);
      dchunk.Append(Row({Value(int64_t{1}), Value("Alpha"), Value("Ab")}));
      dchunk.Append(Row({Value(int64_t{2}), Value("alpha"), Value("Ab")}));
      dchunk.Append(Row({Value(int64_t{3}), Value("alpha"), Value("ab")}));
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, dchunk));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      ASSERT_NE(jc->surrogate_dim, nullptr);
      EXPECT_EQ(jc->surrogate_dim->distinct_count, 2U);
      EXPECT_EQ(jc->surrogate_dim->IdForBuildRow(0),
                jc->surrogate_dim->IdForBuildRow(1));
      EXPECT_NE(jc->surrogate_dim->IdForBuildRow(1),
                jc->surrogate_dim->IdForBuildRow(2));

      auto probe_src = std::make_shared<RowVectorSource>(
          std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                           Row({Value(int64_t{2}), Value(int64_t{20})}),
                           Row({Value(int64_t{3}), Value(int64_t{30})})},
          "Fact");
      auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
          jc, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{},
          "Probe");
      probe->EnableSurrogateIdEmission(true);
      ASSERT_SUCCESS(probe->Open(&ctx));
      const Schema join_sc(
          "j", {Column("dk", ValueType::kInt64), Column("v", ValueType::kInt64),
                Column("k", ValueType::kInt64), ci_col, cs_col});
      const Schema agg_sc("a",
                          {ci_col, cs_col, Column("s", ValueType::kInt64)});
      OocGroupAggSink agg(
          join_sc,
          {ColumnValueExp(ColumnName("j", "ci_region")),
           ColumnValueExp(ColumnName("j", "cs_code"))},
          {AggregateExpressionExp(AggregationType::kBitOr,
                                  ColumnValueExp(ColumnName("j", "v")))},
          agg_sc, "CompAgg");
      agg.SetSurrogateDimSource(jc, probe);
      ASSERT_SUCCESS(agg.Init(&ctx, 1));
      EXPECT_FALSE(agg.CompactCapableForTest());
      DataChunk batch(join_sc, 16);
      while (true) {
        auto has = TestNextChunk(*probe, &ctx, &batch, 16);
        ASSERT_TRUE(has.HasValue());
        if (!has.Value()) break;
        ASSERT_SUCCESS(TestConsumeChunk(agg, &ctx, 0, batch));
        batch.Reset();
      }
      ASSERT_SUCCESS(agg.Combine(&ctx));
      EXPECT_EQ(agg.SurrogateFastRows(), 3U);
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                            agg.Finalize(&ctx));
      ASSERT_SUCCESS(out_src->Open(&ctx));
      DataChunk obatch(agg_sc, 16);
      while (true) {
        auto has = TestNextChunk(*out_src, &ctx, &obatch, 16);
        ASSERT_TRUE(has.HasValue());
        if (!has.Value()) break;
        for (size_t r = 0; r < obatch.Size(); ++r) {
          result.push_back(obatch.RowAt(r));
        }
        obatch.Reset();
      }
    }
    jc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    std::ranges::sort(result, [](const Row& a, const Row& b) {
      return a[1].value.varchar_value < b[1].value.varchar_value;
    });
    ASSERT_EQ(result.size(), 2U);
    EXPECT_EQ(result[0][1], Value("Ab"));
    EXPECT_EQ(result[0][2], Value(int64_t{30}));
    EXPECT_EQ(result[1][1], Value("ab"));
    EXPECT_EQ(result[1][2], Value(int64_t{30}));
  }

  // 4. L2 budget cap & max_distinct cap gracefully fall back (0 fast rows)
  //    with exact parity and zero leaked grant bytes.
  {
    uint64_t fast_rows = 0;
    const auto out = run_join_agg(JoinKind::kInner,
                                  {Row({Value(int64_t{1}), Value(int64_t{1})}),
                                   Row({Value(int64_t{2}), Value(int64_t{2})}),
                                   Row({Value(int64_t{3}), Value(int64_t{3})})},
                                  {Row({Value(int64_t{1}), Value("a")}),
                                   Row({Value(int64_t{2}), Value("b")}),
                                   Row({Value(int64_t{3}), Value("c")})},
                                  /*ci=*/false, /*max_distinct=*/2,
                                  size_t{256} << 10, &fast_rows);
    EXPECT_EQ(fast_rows, 0U);
    ASSERT_EQ(out.size(), 3U);
  }
  {
    uint64_t fast_rows = 0;
    const auto out = run_join_agg(
        JoinKind::kInner,
        {Row({Value(int64_t{1}), Value(int64_t{1})}),
         Row({Value(int64_t{2}), Value(int64_t{2})})},
        {Row({Value(int64_t{1}), Value("very_long_dim_string_0")}),
         Row({Value(int64_t{2}), Value("very_long_dim_string_1")})},
        /*ci=*/false, /*max_distinct=*/65536, /*l2_budget=*/64, &fast_rows);
    EXPECT_EQ(fast_rows, 0U);
    ASSERT_EQ(out.size(), 2U);
  }

  // 5. kU16 width (> 255 distinct dim values) and direct width/null_pad check.
  {
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = fact_sc;
    spec.right_schema = dim_sc;
    spec.kind = JoinKind::kLeftOuter;
    spec.surrogate_dim_spec =
        OocHashJoinSpec::SurrogateDimSpec{.build_cols = {1},
                                          .collations = {Collation::kNone},
                                          .max_distinct = 65536,
                                          .l2_budget_bytes = size_t{256} << 10,
                                          .allow_null_pad_slot = true};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{8} << 20, size_t{64} << 10));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    {
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      DataChunk dchunk(dim_sc, 512);
      for (int64_t i = 0; i < 300; ++i) {
        dchunk.Append(Row({Value(i), Value("r_" + std::to_string(i))}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, dchunk));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      ASSERT_NE(jc->surrogate_dim, nullptr);
      EXPECT_EQ(jc->surrogate_dim->distinct_count, 300U);
      EXPECT_TRUE(jc->surrogate_dim->has_null_pad);
      EXPECT_EQ(jc->surrogate_dim->null_pad_id, 300U);
      EXPECT_EQ(jc->surrogate_dim->width,
                OocHashJoinContext::SurrogateDimTable::Width::kU16);
      EXPECT_EQ(jc->surrogate_dim->IdForBuildRow(0), 0U);
      EXPECT_EQ(jc->surrogate_dim->IdForBuildRow(299), 299U);
    }
    jc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 6. Build-preserved RIGHT OUTER (build_left=false) reserves no null_pad_id.
  {
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = fact_sc;
    spec.right_schema = dim_sc;
    spec.kind = JoinKind::kRightOuter;
    spec.build_left = false;
    spec.surrogate_dim_spec =
        OocHashJoinSpec::SurrogateDimSpec{.build_cols = {1},
                                          .collations = {Collation::kNone},
                                          .max_distinct = 65536,
                                          .l2_budget_bytes = size_t{256} << 10,
                                          .allow_null_pad_slot = false};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{8} << 20, size_t{64} << 10));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    {
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      DataChunk dchunk(dim_sc, 8);
      dchunk.Append(Row({Value(int64_t{1}), Value("east")}));
      dchunk.Append(Row({Value(int64_t{2}), Value("west")}));
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, dchunk));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      ASSERT_NE(jc->surrogate_dim, nullptr);
      EXPECT_FALSE(jc->surrogate_dim->has_null_pad);
      EXPECT_EQ(jc->surrogate_dim->distinct_count, 2U);
      EXPECT_EQ(jc->surrogate_dim->DomainSize(), 2U);
    }
    jc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 7. Compact-capable SUM keeps CompactState AND uses K8 surrogate IDs
  //    (including LEFT OUTER null-pad slot and mid-stream spill release).
  for (bool spill_mid_stream : {false, true}) {
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = fact_sc;
    spec.right_schema = dim_sc;
    spec.kind = JoinKind::kLeftOuter;
    spec.surrogate_dim_spec =
        OocHashJoinSpec::SurrogateDimSpec{.build_cols = {1},
                                          .collations = {Collation::kNone},
                                          .max_distinct = 65536,
                                          .l2_budget_bytes = size_t{256} << 10,
                                          .allow_null_pad_slot = true};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{8} << 20, size_t{64} << 10));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    {
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      DataChunk dchunk(dim_sc, 8);
      dchunk.Append(Row({Value(int64_t{1}), Value("east")}));
      dchunk.Append(Row({Value(int64_t{2}), Value("west")}));
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, dchunk));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());

      auto probe_src = std::make_shared<RowVectorSource>(
          std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                           Row({Value(int64_t{2}), Value(int64_t{20})}),
                           Row({Value(int64_t{9}), Value(int64_t{5})}),
                           Row({Value(int64_t{1}), Value(int64_t{7})}),
                           Row({Value(int64_t{2}), Value(int64_t{3})}),
                           Row({Value(int64_t{8}), Value(int64_t{11})})},
          "Fact");
      auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
          jc, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{},
          "Probe");
      probe->EnableSurrogateIdEmission(true);
      ASSERT_SUCCESS(probe->Open(&ctx));
      const Schema join_sc(
          "j", {Column("dk", ValueType::kInt64), Column("v", ValueType::kInt64),
                Column("k", ValueType::kInt64),
                Column("region", ValueType::kVarChar)});
      const Schema agg_sc("a", {Column("region", ValueType::kVarChar),
                                Column("s", ValueType::kInt64)});
      OocGroupAggSink agg(
          join_sc, {ColumnValueExp(ColumnName("j", "region"))},
          {AggregateExpressionExp(AggregationType::kSum,
                                  ColumnValueExp(ColumnName("j", "v")))},
          agg_sc, "CompactSum");
      agg.SetSurrogateDimSource(jc, probe);
      ASSERT_SUCCESS(agg.Init(&ctx, 1));
      EXPECT_TRUE(agg.CompactCapableForTest());
      DataChunk batch(join_sc, 3);
      size_t batches = 0;
      while (true) {
        auto has = TestNextChunk(*probe, &ctx, &batch, 3);
        ASSERT_TRUE(has.HasValue());
        if (!has.Value()) break;
        ASSERT_SUCCESS(TestConsumeChunk(agg, &ctx, 0, batch));
        batch.Reset();
        if (spill_mid_stream && ++batches == 1) {
          ASSERT_SUCCESS(agg.OnSpillRequested(&ctx));
        }
      }
      ASSERT_SUCCESS(agg.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                            agg.Finalize(&ctx));
      ASSERT_SUCCESS(out_src->Open(&ctx));
      std::map<std::optional<std::string>, int64_t> got;
      DataChunk out_chunk;
      while (true) {
        auto has = TestNextChunk(*out_src, &ctx, &out_chunk, 16);
        ASSERT_TRUE(has.HasValue());
        if (!has.Value()) break;
        for (size_t r = 0; r < out_chunk.Size(); ++r) {
          const Row row = out_chunk.RowAt(r);
          const std::optional<std::string> key =
              row[0].IsNull()
                  ? std::nullopt
                  : std::optional<std::string>(row[0].value.varchar_value);
          got[key] = row[1].AsInt64();
        }
        out_chunk.Reset();
      }
      using Expected = std::map<std::optional<std::string>, int64_t>;
      EXPECT_EQ(got,
                (Expected{{std::nullopt, 16}, {"east", 17}, {"west", 23}}));
      EXPECT_EQ(agg.SurrogateFastRows(), spill_mid_stream ? 3U : 6U);
      EXPECT_EQ(agg.SurrogateGroupsCreated(), 3U);
    }
    jc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 8. Mid-tile spill_prefix (flushed == true) inside insert_missing_key hands
  //    [idx + 1, active_rows) cleanly to the L11 loop without losing or
  //    double-counting rows, and leaks zero grant bytes.
  {
    constexpr int64_t kDims = 256;
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = fact_sc;
    spec.right_schema = dim_sc;
    spec.kind = JoinKind::kInner;
    spec.surrogate_dim_spec =
        OocHashJoinSpec::SurrogateDimSpec{.build_cols = {1},
                                          .collations = {Collation::kNone},
                                          .max_distinct = 65536,
                                          .l2_budget_bytes = size_t{1} << 20,
                                          .allow_null_pad_slot = false};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, build_grant,
        coord.AcquireGrant(size_t{8} << 20, size_t{64} << 10));
    PipelineContext build_ctx(nullptr, std::move(build_grant), 1);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, agg_grant,
        coord.AcquireGrant(size_t{128} << 10, size_t{128} << 10));
    PipelineContext agg_ctx(nullptr, std::move(agg_grant), 1);
    auto make_region = [](int64_t i) {
      return "r_" + std::to_string(i) + "_" + std::string(1024, 'x');
    };
    {
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&build_ctx, 1));
      DataChunk dchunk(dim_sc, kDims);
      for (int64_t i = 0; i < kDims; ++i) {
        dchunk.Append(Row({Value(i), Value(make_region(i))}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(build, &build_ctx, 0, dchunk));
      ASSERT_SUCCESS(build.Combine(&build_ctx));
      ASSERT_TRUE(build.Finalize(&build_ctx).HasValue());
      ASSERT_NE(jc->surrogate_dim, nullptr);

      std::vector<Row> frows;
      frows.reserve(static_cast<size_t>(kDims) * 2);
      for (int pass = 0; pass < 2; ++pass) {
        for (int64_t i = 0; i < kDims; ++i) {
          frows.push_back(Row({Value(i), Value(i + 1 + pass * 10)}));
        }
      }
      auto probe_src =
          std::make_shared<RowVectorSource>(std::move(frows), "Fact");
      auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
          jc, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{},
          "Probe");
      probe->EnableSurrogateIdEmission(true);
      ASSERT_SUCCESS(probe->Open(&build_ctx));
      const Schema join_sc(
          "j", {Column("dk", ValueType::kInt64), Column("v", ValueType::kInt64),
                Column("k", ValueType::kInt64),
                Column("region", ValueType::kVarChar)});
      const Schema agg_sc("a", {Column("region", ValueType::kVarChar),
                                Column("s", ValueType::kInt64)});
      OocGroupAggSink agg(
          join_sc, {ColumnValueExp(ColumnName("j", "region"))},
          {AggregateExpressionExp(AggregationType::kSum,
                                  ColumnValueExp(ColumnName("j", "v")))},
          agg_sc, "K8MidTileFlush");
      agg.SetSurrogateDimSource(jc, probe);
      ASSERT_SUCCESS(agg.Init(&agg_ctx, 1));
      EXPECT_TRUE(agg.CompactCapableForTest());

      DataChunk batch(join_sc, 512);
      size_t batches = 0;
      while (true) {
        auto has = TestNextChunk(*probe, &build_ctx, &batch, 512);
        ASSERT_TRUE(has.HasValue());
        if (!has.Value()) break;
        ++batches;
        ASSERT_SUCCESS(TestConsumeChunk(agg, &agg_ctx, 0, batch));
        batch.Reset();
      }
      ASSERT_SUCCESS(agg.Combine(&agg_ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                            agg.Finalize(&agg_ctx));
      ASSERT_SUCCESS(out_src->Open(&agg_ctx));
      std::map<std::string, int64_t> got;
      DataChunk out_chunk;
      while (true) {
        auto has = TestNextChunk(*out_src, &agg_ctx, &out_chunk, 256);
        ASSERT_TRUE(has.HasValue());
        if (!has.Value()) break;
        for (size_t r = 0; r < out_chunk.Size(); ++r) {
          const Row row = out_chunk.RowAt(r);
          got[std::string(row[0].value.varchar_value)] = row[1].AsInt64();
        }
        out_chunk.Reset();
      }

      EXPECT_EQ(batches, 1U);
      EXPECT_GT(agg.SurrogateFastRows(), 0U);
      EXPECT_LT(agg.SurrogateFastRows(), static_cast<uint64_t>(kDims * 2));
      ASSERT_EQ(got.size(), static_cast<size_t>(kDims));
      for (int64_t i = 0; i < kDims; ++i) {
        EXPECT_EQ(got[make_region(i)], 2 * (i + 1) + 10);
      }
    }
    jc.reset();
    EXPECT_EQ(agg_ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(build_ctx.grant.UsedBytes(), 0U);
  }

  // 9. DemoteCompactToAggTable() releases surrogate state cleanly on an
  //    und:ci VARCHAR key with compact-capable SUM (and zero leaked grant).
  {
    Column ci_col("region", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema ci_dim_sc("d", {Column("k", ValueType::kInt64), ci_col});
    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = fact_sc;
    spec.right_schema = ci_dim_sc;
    spec.kind = JoinKind::kInner;
    spec.surrogate_dim_spec = OocHashJoinSpec::SurrogateDimSpec{
        .build_cols = {1},
        .collations = {Collation::kCaseInsensitive},
        .max_distinct = 65536,
        .l2_budget_bytes = size_t{256} << 10,
        .allow_null_pad_slot = false};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{8} << 20, size_t{64} << 10));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    {
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      constexpr uint8_t kCi = static_cast<uint8_t>(Collation::kCaseInsensitive);
      DataChunk dchunk(ci_dim_sc, 4);
      dchunk.Append(Row({Value(int64_t{1}), Value("East").WithCollation(kCi)}));
      dchunk.Append(Row({Value(int64_t{2}), Value("east").WithCollation(kCi)}));
      dchunk.Append(Row({Value(int64_t{3}), Value("West").WithCollation(kCi)}));
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, dchunk));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      ASSERT_NE(jc->surrogate_dim, nullptr);

      auto probe_src = std::make_shared<RowVectorSource>(
          std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                           Row({Value(int64_t{2}), Value(int64_t{20})}),
                           Row({Value(int64_t{3}), Value(int64_t{5})})},
          "Fact");
      auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
          jc, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{},
          "Probe");
      probe->EnableSurrogateIdEmission(true);
      ASSERT_SUCCESS(probe->Open(&ctx));
      const Schema join_sc(
          "j", {Column("dk", ValueType::kInt64), Column("v", ValueType::kInt64),
                Column("k", ValueType::kInt64), ci_col});
      const Schema agg_sc("a", {ci_col, Column("s", ValueType::kInt64)});
      OocGroupAggSink agg(
          join_sc, {ColumnValueExp(ColumnName("j", "region"))},
          {AggregateExpressionExp(AggregationType::kSum,
                                  ColumnValueExp(ColumnName("j", "v")))},
          agg_sc, "K8CiDemote");
      agg.SetSurrogateDimSource(jc, probe);
      ASSERT_SUCCESS(agg.Init(&ctx, 1));
      EXPECT_TRUE(agg.CompactCapableForTest());

      DataChunk batch(join_sc, 16);
      while (true) {
        auto has = TestNextChunk(*probe, &ctx, &batch, 16);
        ASSERT_TRUE(has.HasValue());
        if (!has.Value()) break;
        ASSERT_SUCCESS(TestConsumeChunk(agg, &ctx, 0, batch));
        batch.Reset();
      }
      ASSERT_SUCCESS(agg.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                            agg.Finalize(&ctx));
      ASSERT_SUCCESS(out_src->Open(&ctx));
      std::vector<int64_t> sums;
      DataChunk out_chunk;
      while (true) {
        auto has = TestNextChunk(*out_src, &ctx, &out_chunk, 16);
        ASSERT_TRUE(has.HasValue());
        if (!has.Value()) break;
        for (size_t r = 0; r < out_chunk.Size(); ++r) {
          sums.push_back(out_chunk.RowAt(r)[1].AsInt64());
        }
        out_chunk.Reset();
      }
      std::ranges::sort(sums);

      EXPECT_EQ(sums, (std::vector<int64_t>{5, 30}));
      EXPECT_EQ(agg.SurrogateFastRows(), 0U);
    }
    jc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 10. Real SQL E2E: compact-capable JOIN ... GROUP BY on a non-unique
  //     build-side attribute (TryWireGroupJoinFuse declines,
  //     TryWireSurrogateDim fires) reports surrogate_dim_rows= in
  //     EXPLAIN ANALYZE and returns exact results.
  {
    const std::string prefix = "p3a_k8_sql_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    const ScopeExit cleanup([&]() { db->DeleteAll(); });
    auto run_sql = [&](TransactionContext& tx,
                       const std::string& sql) -> StatusOr<std::vector<Row>> {
      SqlEngine eng(*db);
      ASSIGN_OR_RETURN(Executor, exec, eng.Prepare(tx, sql));
      std::vector<Row> out;
      Row row;
      RowPosition pos;
      while (exec->Next(&row, &pos)) out.push_back(std::move(row));
      RETURN_IF_FAIL(exec->GetStatus());
      return out;
    };
    {
      TransactionContext tx = db->BeginContext();
      ASSERT_SUCCESS(run_sql(tx, "CREATE TABLE k8_dim(k INT64, region STRING);")
                         .GetStatus());
      ASSERT_SUCCESS(
          run_sql(tx, "CREATE TABLE k8_fact(dk INT64, v INT64);").GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, dim, db->GetTable(tx, "k8_dim"));
      ASSERT_SUCCESS(
          dim.Insert(tx.txn_, Row({Value(int64_t{1}), Value("east")}))
              .GetStatus());
      ASSERT_SUCCESS(
          dim.Insert(tx.txn_, Row({Value(int64_t{2}), Value("east")}))
              .GetStatus());
      ASSERT_SUCCESS(
          dim.Insert(tx.txn_, Row({Value(int64_t{3}), Value("west")}))
              .GetStatus());
      ASSERT_SUCCESS(
          dim.Insert(tx.txn_, Row({Value(int64_t{4}), Value("north")}))
              .GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, fact, db->GetTable(tx, "k8_fact"));
      for (int64_t i = 0; i < 200; ++i) {
        ASSERT_SUCCESS(
            fact.Insert(tx.txn_, Row({Value((i % 4) + 1), Value(int64_t{3})}))
                .GetStatus());
      }
      ASSERT_SUCCESS(tx.PreCommit());
    }
    {
      TransactionContext tx = db->BeginContext();
      ASSERT_SUCCESS(run_sql(tx, "ANALYZE;").GetStatus());
      ASSERT_SUCCESS(tx.PreCommit());
    }

    const std::string q =
        "SELECT d.region, SUM(f.v), COUNT(*) FROM k8_fact f "
        "JOIN k8_dim d ON f.dk = d.k GROUP BY d.region ORDER BY d.region;";
    const std::string q_cross =
        "SELECT d.region, SUM(f.v + d.k), COUNT(*) FROM k8_fact f "
        "JOIN k8_dim d ON f.dk = d.k GROUP BY d.region ORDER BY d.region;";
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ex_rows,
                          run_sql(ro, "EXPLAIN ANALYZE " + q));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, got, run_sql(ro, q));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ex_cross_rows,
                          run_sql(ro, "EXPLAIN ANALYZE " + q_cross));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, got_cross, run_sql(ro, q_cross));
    EXPECT_SUCCESS(ro.Abort());
    std::string explain;
    for (const Row& r : ex_rows) {
      explain += std::string(r[0].AsStringView()) + "\n";
    }
    std::string explain_cross;
    for (const Row& r : ex_cross_rows) {
      explain_cross += std::string(r[0].AsStringView()) + "\n";
    }

    // With columnar PartialAggMode, `q` pre-aggregates 200->4 rows before the
    // join and still applies SurrogateDim on the outer FINAL agg; `q_cross`
    // references both sides in SUM(f.v + d.k) so SurrogateDim runs over all
    // 200 joined rows directly.
    EXPECT_NE(explain.find("surrogate_dim_rows=4"), std::string::npos)
        << explain;
    EXPECT_NE(explain_cross.find("surrogate_dim_rows=200"), std::string::npos)
        << explain_cross;
    ASSERT_EQ(got.size(), 3U);
    EXPECT_EQ(got[0],
              Row({Value("east"), Value(int64_t{300}), Value(int64_t{100})}));
    EXPECT_EQ(got[1],
              Row({Value("north"), Value(int64_t{150}), Value(int64_t{50})}));
    EXPECT_EQ(got[2],
              Row({Value("west"), Value(int64_t{150}), Value(int64_t{50})}));
    ASSERT_EQ(got_cross.size(), 3U);
    EXPECT_EQ(got_cross[0],
              Row({Value("east"), Value(int64_t{450}), Value(int64_t{100})}));
    EXPECT_EQ(got_cross[1],
              Row({Value("north"), Value(int64_t{350}), Value(int64_t{50})}));
    EXPECT_EQ(got_cross[2],
              Row({Value("west"), Value(int64_t{300}), Value(int64_t{50})}));
  }
}

TEST(PipelineP3aTest,
     OocTransferFilterBuildSinkExtendedTypesAndZeroFalseNegatives) {
  struct CaptureFilterSource final : PipelineSource {
    Status Open(PipelineContext* /*ctx*/) override { return Status::kSuccess; }
    StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& /*arena*/,
                            TileView* /*out*/, size_t /*max_rows*/) override {
      return false;
    }
    bool AttachRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
        ValueType /*type*/) override {
      single_[column] = group;
      return true;
    }
    bool AttachCompositeRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group,
        const std::vector<slot_t>& /*columns*/,
        const std::vector<ValueType>& /*types*/,
        const std::vector<bool>& /*ci*/) override {
      composite_ = group;
      return true;
    }
    [[nodiscard]] std::string Describe() const override { return "Capture"; }
    std::map<slot_t, std::shared_ptr<const RuntimeFilterGroup>> single_;
    std::shared_ptr<const RuntimeFilterGroup> composite_;
  };

  EXPECT_FALSE(IsTransferableKeyType(Column("n", ValueType::kNumeric)));
  EXPECT_FALSE(SupportsTransferKeyType(Column("n", ValueType::kNumeric)));
  EXPECT_TRUE(SupportsTransferKeyType(Column("tm", ValueType::kTime)));

  const std::string db_name = "rpt_ext_rf_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });

  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema(
      "ext_t",
      {Column("id", ValueType::kInt64), Column("d", ValueType::kDouble),
       Column("b", ValueType::kBytes), ci_col,
       Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("num", ValueType::kNumeric)});

  const double pos_zero = 0.0;
  const double neg_zero = -0.0;
  const double pos_inf = std::numeric_limits<double>::infinity();
  const double neg_inf = -std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const std::string b0("a\0b", 3);
  const std::string b1("AbC", 3);
  const std::string b2("abc", 3);
  const std::string b3("a\0c", 3);
  const Value ts0 = Value::Timestamp({100, 5, 0});
  const Value ts1 = Value::Timestamp({200, 9, 0});
  const Value dt0 = Value::Datetime({300, 1, 0});
  const Value dt1 = Value::Datetime({400, 2, 0});
  const Value tm0 = Value::TimeFromNanos(1'000'000);
  const Value tm1 = Value::TimeFromNanos(9'000'000);
  const Value iv0 = Value::Interval({1, 2, 3});
  const Value iv1 = Value::Interval({4, 5, 6});
  const Value num0 = Value::Numeric(Numeric128::FromInt64(10));
  const Value num1 = Value::Numeric(Numeric128::FromInt64(20));

  const std::vector<Row> probe_rows{
      Row({Value(int64_t{0}), Value(pos_zero), Value::Bytes(b0), Value("Alpha"),
           ts0, dt0, tm0, iv0, num0}),
      Row({Value(int64_t{1}), Value(neg_zero), Value::Bytes(b1), Value("alpha"),
           ts0, dt1, tm0, iv1, num1}),
      Row({Value(int64_t{2}), Value(-2.5), Value::Bytes(b2), Value("BETA"), ts1,
           dt0, tm1, iv0, num0}),
      Row({Value(int64_t{3}), Value(pos_inf), Value::Bytes(b3), Value("gamma"),
           ts1, dt1, tm1, iv1, num1}),
      Row({Value(int64_t{4}), Value(nan), Value::Bytes("z"), Value("delta"),
           Value::Timestamp({500, 0, 0}), Value::Datetime({500, 0, 0}),
           Value::TimeFromNanos(5'000'000), Value::Interval({7, 8, 9}),
           Value::Numeric(Numeric128::FromInt64(30))}),
      Row({Value(int64_t{5}), Value(1.5), Value::Bytes("miss"), Value("miss"),
           Value::Timestamp({600, 0, 0}), Value::Datetime({600, 0, 0}),
           Value::TimeFromNanos(6'000'000), Value::Interval({9, 9, 9}),
           Value::Numeric(Numeric128::FromInt64(40))}),
      Row({Value(int64_t{6}), Value(neg_inf), Value::Bytes("miss2"),
           Value("miss2"), Value::Timestamp({700, 0, 0}),
           Value::Datetime({700, 0, 0}), Value::TimeFromNanos(7'000'000),
           Value::Interval({8, 8, 8}),
           Value::Numeric(Numeric128::FromInt64(50))}),
      Row({Value(int64_t{7}), Value(), Value(), Value(), Value(), Value(),
           Value(), Value(), Value()}),
  };
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(w, schema));
    for (const Row& row : probe_rows) {
      ASSERT_SUCCESS(table.Insert(w.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(ro, "ext_t"));

  struct BuildResult {
    std::vector<int64_t> ids;
    bool has_rf{false};
    bool rejects_all{false};
    bool has_string_filter{false};
    bool string_case_insensitive{false};
    bool has_bounds{false};
    bool has_minmax{false};
    size_t targets_attached{0};
  };

  auto run_col = [&](slot_t col, ValueType vt,
                     const std::vector<Value>& build_vals,
                     bool force_spill) -> BuildResult {
    BuildResult res;
    QueryMemoryCoordinator coordinator(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coordinator.AcquireGrant(size_t{16} << 20));
    PipelineContext ctx(&ro, std::move(grant), 2);
    {
      auto scan = std::make_shared<ParallelTableScanSource>(&table, schema);
      auto capture = std::make_shared<CaptureFilterSource>();
      {
        const Schema bschema("b", {Column("k", vt)});
        OocTransferFilterBuildSink sink({0}, {vt}, "RptExtTest", {0},
                                        build_vals.size());
        sink.AddTarget(scan, {col});
        sink.AddTarget(capture, {col});
        EXPECT_SUCCESS(sink.Init(&ctx, 2));
        if (!build_vals.empty()) {
          const size_t split =
              force_spill ? (build_vals.size() + 1) / 2 : build_vals.size();
          DataChunk w0(bschema, split);
          for (size_t i = 0; i < split; ++i) {
            w0.Append(Row({build_vals[i]}));
          }
          EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, w0));
          if (force_spill) {
            EXPECT_SUCCESS(sink.OnSpillRequested(&ctx, 0));
          }
          if (split < build_vals.size()) {
            DataChunk w1(bschema, build_vals.size() - split);
            for (size_t i = split; i < build_vals.size(); ++i) {
              w1.Append(Row({build_vals[i]}));
            }
            EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 1, w1));
          }
        }
        EXPECT_SUCCESS(sink.Combine(&ctx));
        auto fin = sink.Finalize(&ctx);
        EXPECT_TRUE(fin.HasValue()) << fin.GetStatus();
        res.targets_attached = sink.TargetsAttached();
      }
      if (auto it = capture->single_.find(col);
          it != capture->single_.end() && it->second != nullptr) {
        const auto& rf = *it->second;
        res.has_rf = true;
        res.rejects_all = rf.RejectsAll();
        res.has_string_filter = rf.HasStringFilter();
        res.string_case_insensitive = rf.StringCaseInsensitive();
        res.has_bounds = rf.has_bounds();
        res.has_minmax = rf.Has(RuntimeFilterKind::kMinMax);
      }
      EXPECT_SUCCESS(scan->Open(&ctx));
      DataChunk out;
      for (;;) {
        auto more = TestNextChunk(*scan, &ctx, &out, 1024);
        EXPECT_SUCCESS(more.GetStatus());
        if (!more.HasValue() || !more.Value()) break;
        for (size_t i = 0; i < out.Size(); ++i) {
          res.ids.push_back(out.RowAt(i)[0].value.int_value);
        }
      }
      std::sort(res.ids.begin(), res.ids.end());
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    return res;
  };

  auto expect_contains = [](const std::vector<int64_t>& actual,
                            const std::vector<int64_t>& required,
                            const char* label) {
    for (int64_t id : required) {
      EXPECT_NE(std::find(actual.begin(), actual.end(), id), actual.end())
          << label << " missing id=" << id;
    }
  };

  // kDouble: bloom-only (no MinMax/bounds), -0.0 == +0.0, NaN passthrough.
  for (bool spill : {false, true}) {
    const auto r = run_col(
        1, ValueType::kDouble,
        {Value(pos_zero), Value(-2.5), Value(pos_inf), Value(nan), Value()},
        spill);
    ASSERT_TRUE(r.has_rf);
    EXPECT_FALSE(r.rejects_all);
    EXPECT_FALSE(r.has_string_filter);
    EXPECT_FALSE(r.has_bounds);
    EXPECT_FALSE(r.has_minmax);
    EXPECT_EQ(r.targets_attached, 2U);
    expect_contains(r.ids, {0, 1, 2, 3, 4},
                    spill ? "double_spill" : "double_exact");
    EXPECT_EQ(std::find(r.ids.begin(), r.ids.end(), 7), r.ids.end());
  }
  {
    const auto all_nan = run_col(1, ValueType::kDouble, {Value(nan)}, false);
    EXPECT_FALSE(all_nan.has_rf);
    EXPECT_EQ(all_nan.targets_attached, 0U);
    EXPECT_EQ(all_nan.ids, (std::vector<int64_t>{0, 1, 2, 3, 4, 5, 6, 7}));
  }
  {
    const auto empty = run_col(1, ValueType::kDouble, {}, false);
    ASSERT_TRUE(empty.has_rf);
    EXPECT_TRUE(empty.rejects_all);
    EXPECT_EQ(empty.ids, (std::vector<int64_t>{}));
  }

  // kBytes: case-sensitive and embedded '\0' preserved.
  for (bool spill : {false, true}) {
    const auto r =
        run_col(2, ValueType::kBytes,
                {Value::Bytes(b0), Value::Bytes(b1), Value()}, spill);
    ASSERT_TRUE(r.has_rf);
    EXPECT_TRUE(r.has_string_filter);
    EXPECT_FALSE(r.string_case_insensitive);
    EXPECT_EQ(r.targets_attached, 2U);
    if (!spill) {
      EXPECT_EQ(r.ids, (std::vector<int64_t>{0, 1}));
    } else {
      expect_contains(r.ids, {0, 1}, "bytes_spill");
      EXPECT_EQ(std::find(r.ids.begin(), r.ids.end(), 7), r.ids.end());
    }
  }

  // kVarChar (und:ci): case-insensitive on both exact and bloom-overflow paths.
  for (bool spill : {false, true}) {
    const auto r =
        run_col(3, ValueType::kVarChar, {Value("alpha"), Value()}, spill);
    ASSERT_TRUE(r.has_rf);
    EXPECT_TRUE(r.has_string_filter);
    EXPECT_TRUE(r.string_case_insensitive);
    EXPECT_EQ(r.targets_attached, 2U);
    if (!spill) {
      EXPECT_EQ(r.ids, (std::vector<int64_t>{0, 1}));
    } else {
      expect_contains(r.ids, {0, 1}, "varchar_ci_spill");
      EXPECT_EQ(std::find(r.ids.begin(), r.ids.end(), 7), r.ids.end());
    }
  }

  // TIMESTAMP, DATETIME, TIME, INTERVAL.
  for (bool spill : {false, true}) {
    const auto ts = run_col(4, ValueType::kTimestamp, {ts0, Value()}, spill);
    ASSERT_TRUE(ts.has_rf);
    EXPECT_FALSE(ts.string_case_insensitive);
    if (!spill) {
      EXPECT_EQ(ts.ids, (std::vector<int64_t>{0, 1}));
    } else {
      expect_contains(ts.ids, {0, 1}, "ts_spill");
    }

    const auto dt = run_col(5, ValueType::kDatetime, {dt0, Value()}, spill);
    ASSERT_TRUE(dt.has_rf);
    EXPECT_FALSE(dt.string_case_insensitive);
    if (!spill) {
      EXPECT_EQ(dt.ids, (std::vector<int64_t>{0, 2}));
    } else {
      expect_contains(dt.ids, {0, 2}, "dt_spill");
    }

    const auto tm = run_col(6, ValueType::kTime, {tm0, Value()}, spill);
    ASSERT_TRUE(tm.has_rf);
    if (!spill) {
      EXPECT_EQ(tm.ids, (std::vector<int64_t>{0, 1}));
    } else {
      expect_contains(tm.ids, {0, 1}, "tm_spill");
    }

    const auto iv = run_col(7, ValueType::kInterval, {iv0, Value()}, spill);
    ASSERT_TRUE(iv.has_rf);
    EXPECT_FALSE(iv.string_case_insensitive);
    if (!spill) {
      EXPECT_EQ(iv.ids, (std::vector<int64_t>{0, 2}));
    } else {
      expect_contains(iv.ids, {0, 2}, "iv_spill");
    }
  }

  // kNumeric stays excluded from sink publishing and scan attachment.
  {
    const auto num = run_col(8, ValueType::kNumeric, {num0, num1}, false);
    EXPECT_FALSE(num.has_rf);
    EXPECT_EQ(num.targets_attached, 0U);
    EXPECT_EQ(num.ids, (std::vector<int64_t>{0, 1, 2, 3, 4, 5, 6, 7}));
  }

  // Extended types must keep composite tuple tracking disabled.
  {
    QueryMemoryCoordinator coordinator(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coordinator.AcquireGrant(size_t{16} << 20));
    PipelineContext ctx(&ro, std::move(grant), 1);
    auto capture = std::make_shared<CaptureFilterSource>();
    {
      const Schema bschema("bc", {Column("id", ValueType::kInt64),
                                  Column("b", ValueType::kBytes)});
      OocTransferFilterBuildSink sink({0, 1},
                                      {ValueType::kInt64, ValueType::kBytes},
                                      "RptExtComposite", {0, 0}, 2);
      sink.AddTarget(capture, {0, 2});
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      DataChunk chunk(bschema, 2);
      chunk.Append(Row({Value(int64_t{0}), Value::Bytes(b0)}));
      chunk.Append(Row({Value(int64_t{1}), Value::Bytes(b1)}));
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSERT_TRUE(sink.Finalize(&ctx).HasValue());
    }
    EXPECT_NE(capture->single_[0], nullptr);
    EXPECT_NE(capture->single_[2], nullptr);
    EXPECT_EQ(capture->composite_, nullptr);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest,
     K11GroupJoinFuseCoversInnerOuterPermCollationFallbackParallelHaving) {
  auto make_rows_src = [](std::vector<Row> rows, Schema sc) {
    struct VecSrc final : PipelineSource {
      VecSrc(std::vector<Row> r, Schema s)
          : rows_(std::move(r)), schema_(std::move(s)) {}
      Status Open(PipelineContext*) override {
        idx_ = 0;
        return Status::kSuccess;
      }
      StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                              size_t max_rows) override {
        if (idx_ >= rows_.size()) return false;
        out->Reset();
        const size_t take = std::min(max_rows, rows_.size() - idx_);
        DataChunk tmp;
        for (size_t i = 0; i < take; ++i) {
          tmp.Append(rows_[idx_++]);
        }
        RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
        return true;
      }
      [[nodiscard]] bool SupportsParallelPull() const noexcept override {
        return true;
      }
      Status OpenParallel(PipelineContext*, size_t wc) override {
        wc_ = std::max<size_t>(1, wc);
        next_.assign(wc_, 0);
        for (size_t w = 0; w < wc_; ++w) next_[w] = w;
        return Status::kSuccess;
      }
      StatusOr<bool> NextTileParallel(PipelineContext*, size_t wid,
                                      TileArena& arena, TileView* out,
                                      size_t max_rows) override {
        if (wid >= next_.size() || next_[wid] >= rows_.size()) return false;
        out->Reset();
        DataChunk tmp;
        size_t emitted = 0;
        while (emitted < max_rows && next_[wid] < rows_.size()) {
          tmp.Append(rows_[next_[wid]]);
          next_[wid] += wc_;
          ++emitted;
        }
        if (emitted == 0) return false;
        RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
        return true;
      }
      [[nodiscard]] std::string Describe() const override { return "VecSrc"; }
      std::vector<Row> rows_;
      Schema schema_;
      size_t idx_{0};
      size_t wc_{1};
      std::vector<size_t> next_;
    };
    return std::make_shared<VecSrc>(std::move(rows), std::move(sc));
  };

  auto run_case =
      [&](JoinKind kind, bool build_left, const Schema& left_sc,
          const Schema& right_sc, const std::vector<slot_t>& lcols,
          const std::vector<slot_t>& rcols, const std::vector<Row>& left_rows,
          const std::vector<Row>& right_rows,
          const std::vector<Expression>& group_keys,
          const std::vector<slot_t>& build_key_cols,
          const std::vector<Expression>& aggs, const Schema& agg_sc,
          size_t workers, size_t grant_limit, const Expression& having,
          uint64_t* fast_rows, size_t* groups_emitted) -> std::vector<Row> {
    std::vector<Row> result;
    QueryMemoryCoordinator coord(nullptr);
    auto grant_or = coord.AcquireGrant(grant_limit,
                                       std::min(grant_limit, size_t{64} << 10));
    EXPECT_TRUE(grant_or.HasValue());
    PipelineContext ctx(nullptr, std::move(grant_or.Value()), workers);
    {
      OocHashJoinSpec spec;
      spec.left_cols = lcols;
      spec.right_cols = rcols;
      spec.left_schema = left_sc;
      spec.right_schema = right_sc;
      spec.kind = kind;
      spec.build_left = build_left;
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      const Schema& build_sc = build_left ? left_sc : right_sc;
      const auto& build_rows = build_left ? left_rows : right_rows;
      const Schema& probe_sc = build_left ? right_sc : left_sc;
      const auto& probe_rows = build_left ? right_rows : left_rows;
      {
        OocHashBuildSink build(jc);
        EXPECT_SUCCESS(build.Init(&ctx, 1));
        DataChunk bchunk(build_sc, std::max<size_t>(1, build_rows.size()));
        for (const Row& r : build_rows) bchunk.Append(r);
        if (!build_rows.empty()) {
          EXPECT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
        }
        EXPECT_SUCCESS(build.Combine(&ctx));
        EXPECT_TRUE(build.Finalize(&ctx).HasValue());
      }
      auto psrc = make_rows_src(probe_rows, probe_sc);
      auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
          jc, psrc, std::vector<std::shared_ptr<PipelineOperator>>{},
          "K11Probe");
      probe->EnableBuildRowIdEmission(true);
      std::vector<Column> joined_cols;
      for (size_t i = 0; i < left_sc.ColumnCount(); ++i)
        joined_cols.push_back(left_sc.GetColumn(i));
      for (size_t i = 0; i < right_sc.ColumnCount(); ++i)
        joined_cols.push_back(right_sc.GetColumn(i));
      const Schema joined_sc("j", joined_cols);
      const bool allow_null_pad =
          kind == JoinKind::kFullOuter ||
          (kind == JoinKind::kLeftOuter && !build_left) ||
          (kind == JoinKind::kRightOuter && build_left);
      OocGroupAggSink agg(joined_sc, group_keys, aggs, agg_sc, "K11Agg");
      if (having) agg.SetHavingPredicate(having);
      agg.SetGroupJoinSource(jc, probe, build_key_cols,
                             kind == JoinKind::kInner, allow_null_pad);
      EXPECT_SUCCESS(agg.Init(&ctx, workers));
      if (workers > 1) {
        EXPECT_SUCCESS(probe->OpenParallel(&ctx, workers));
        const Status pst = RunParallelTasks(workers, [&](size_t wid) {
          DataChunk batch(joined_sc, 64);
          while (true) {
            auto has = TestNextChunkParallel(*probe, &ctx, wid, &batch, 64);
            EXPECT_TRUE(has.HasValue());
            if (!has.HasValue() || !has.Value()) break;
            EXPECT_SUCCESS(TestConsumeChunk(agg, &ctx, wid, batch));
            batch.Reset();
          }
        });
        EXPECT_SUCCESS(pst);
      } else {
        EXPECT_SUCCESS(probe->Open(&ctx));
        DataChunk batch(joined_sc, 64);
        while (true) {
          auto has = TestNextChunk(*probe, &ctx, &batch, 64);
          EXPECT_TRUE(has.HasValue());
          if (!has.HasValue() || !has.Value()) break;
          EXPECT_SUCCESS(TestConsumeChunk(agg, &ctx, 0, batch));
          batch.Reset();
        }
      }
      EXPECT_SUCCESS(agg.Combine(&ctx));
      auto out_or = agg.Finalize(&ctx);
      EXPECT_TRUE(out_or.HasValue());
      if (fast_rows) *fast_rows = agg.GroupJoinFastRows();
      if (groups_emitted) *groups_emitted = agg.GroupJoinGroupsEmitted();
      auto out_src = out_or.MoveValue();
      EXPECT_SUCCESS(out_src->Open(&ctx));
      DataChunk obatch(agg_sc, 64);
      while (true) {
        auto has = TestNextChunk(*out_src, &ctx, &obatch, 64);
        EXPECT_TRUE(has.HasValue());
        if (!has.HasValue() || !has.Value()) break;
        for (size_t r = 0; r < obatch.Size(); ++r) {
          result.push_back(obatch.RowAt(r));
        }
        obatch.Reset();
      }
      probe.reset();
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    return result;
  };

  const Schema dim_sc("d", {Column("id", ValueType::kInt64)});
  const Schema fact_sc(
      "f", {Column("did", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema agg_sc(
      "a",
      {Column("id", ValueType::kInt64), Column("cnt_star", ValueType::kInt64),
       Column("cnt_v", ValueType::kInt64), Column("sum_v", ValueType::kInt64)});
  const std::vector<Expression> agg_exprs{
      AggregateExpressionExp(AggregationType::kCount, nullptr),
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("v")),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))};
  const std::vector<Row> dim_rows{Row({Value(int64_t{1})}),
                                  Row({Value(int64_t{2})}),
                                  Row({Value(int64_t{3})})};
  const std::vector<Row> fact_rows{Row({Value(int64_t{1}), Value(int64_t{10})}),
                                   Row({Value(int64_t{1}), Value(int64_t{20})}),
                                   Row({Value(int64_t{2}), Value(int64_t{5})})};

  // 1. INNER join: unmatched build row 3 excluded.
  {
    uint64_t fast = 0;
    size_t emitted = 0;
    auto out =
        run_case(JoinKind::kInner, true, dim_sc, fact_sc, {0}, {0}, dim_rows,
                 fact_rows, {ColumnValueExp("id")}, {0}, agg_exprs, agg_sc, 1,
                 size_t{8} << 20, nullptr, &fast, &emitted);
    EXPECT_EQ(fast, 3U);
    EXPECT_EQ(emitted, 2U);
    std::ranges::sort(out, [](const Row& a, const Row& b) {
      return a[0].value.int_value < b[0].value.int_value;
    });
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(out[0], Row({Value(int64_t{1}), Value(int64_t{2}),
                           Value(int64_t{2}), Value(int64_t{30})}));
    EXPECT_EQ(out[1], Row({Value(int64_t{2}), Value(int64_t{1}),
                           Value(int64_t{1}), Value(int64_t{5})}));
  }

  // 2. Build-preserved LEFT OUTER: unmatched build row 3 emits COUNT(*)=1,
  //    COUNT(v)=0, SUM(v)=NULL.
  {
    uint64_t fast = 0;
    size_t emitted = 0;
    auto out =
        run_case(JoinKind::kLeftOuter, true, dim_sc, fact_sc, {0}, {0},
                 dim_rows, fact_rows, {ColumnValueExp("id")}, {0}, agg_exprs,
                 agg_sc, 1, size_t{8} << 20, nullptr, &fast, &emitted);
    EXPECT_EQ(fast, 4U);
    EXPECT_EQ(emitted, 3U);
    std::ranges::sort(out, [](const Row& a, const Row& b) {
      return a[0].value.int_value < b[0].value.int_value;
    });
    ASSERT_EQ(out.size(), 3U);
    EXPECT_EQ(out[2], Row({Value(int64_t{3}), Value(int64_t{1}),
                           Value(int64_t{0}), Value()}));
  }

  // 3. Key permutation (k2, k1) over (k1, k2) + per-column collation
  //    (und:ci vs binary).
  {
    Column ci_col("k1", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema cd_sc("cd", {ci_col, Column("k2", ValueType::kVarChar)});
    Column pci_col("p1", ValueType::kVarChar);
    pci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema cf_sc("cf", {pci_col, Column("p2", ValueType::kVarChar),
                              Column("v", ValueType::kInt64)});
    const Schema ca_sc("ca", {Column("k2", ValueType::kVarChar),
                              Column("k1", ValueType::kVarChar),
                              Column("s", ValueType::kInt64)});
    auto ci_val = [](const char* s) {
      Value v(s);
      v.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
      return v;
    };
    uint64_t fast = 0;
    size_t emitted = 0;
    auto out = run_case(
        JoinKind::kInner, true, cd_sc, cf_sc, {0, 1}, {0, 1},
        {Row({ci_val("East"), Value("Ab")}),
         Row({ci_val("East"), Value("ab")})},
        {Row({ci_val("east"), Value("Ab"), Value(int64_t{10})}),
         Row({ci_val("EAST"), Value("Ab"), Value(int64_t{20})}),
         Row({ci_val("east"), Value("ab"), Value(int64_t{30})})},
        {ColumnValueExp("k2"), ColumnValueExp("k1")}, {1, 0},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        ca_sc, 1, size_t{8} << 20, nullptr, &fast, &emitted);
    std::ranges::sort(out, [](const Row& a, const Row& b) {
      return a[0].value.varchar_value < b[0].value.varchar_value;
    });
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(out[0][0], Value("Ab"));
    EXPECT_EQ(out[0][1].value.varchar_value, "East");
    EXPECT_EQ(out[0][2], Value(int64_t{30}));
    EXPECT_EQ(out[1][0], Value("ab"));
    EXPECT_EQ(out[1][1].value.varchar_value, "East");
    EXPECT_EQ(out[1][2], Value(int64_t{30}));
    EXPECT_EQ(fast, 3U);
    EXPECT_EQ(emitted, 2U);
  }
  {
    const Schema cd_sc("cd", {Column("k1", ValueType::kInt64),
                              Column("k2", ValueType::kVarChar)});
    const Schema cf_sc("cf", {Column("p1", ValueType::kInt64),
                              Column("p2", ValueType::kVarChar),
                              Column("v", ValueType::kInt64)});
    const Schema ca_sc("ca", {Column("k2", ValueType::kVarChar),
                              Column("k1", ValueType::kInt64),
                              Column("s", ValueType::kInt64)});
    uint64_t fast = 0;
    size_t emitted = 0;
    auto out = run_case(
        JoinKind::kInner, true, cd_sc, cf_sc, {0, 1}, {0, 1},
        {Row({Value(int64_t{1}), Value("Ab")}),
         Row({Value(int64_t{1}), Value("ab")})},
        {Row({Value(int64_t{1}), Value("Ab"), Value(int64_t{10})}),
         Row({Value(int64_t{1}), Value("Ab"), Value(int64_t{20})}),
         Row({Value(int64_t{1}), Value("ab"), Value(int64_t{30})})},
        {ColumnValueExp("k2"), ColumnValueExp("k1")}, {1, 0},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        ca_sc, 1, size_t{8} << 20, nullptr, &fast, &emitted);
    EXPECT_EQ(fast, 3U);
    EXPECT_EQ(emitted, 2U);
    std::ranges::sort(out, [](const Row& a, const Row& b) {
      return a[0].value.varchar_value < b[0].value.varchar_value;
    });
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(out[0][0], Value("Ab"));
    EXPECT_EQ(out[0][1], Value(int64_t{1}));
    EXPECT_EQ(out[0][2], Value(int64_t{30}));
    EXPECT_EQ(out[1][0], Value("ab"));
    EXPECT_EQ(out[1][1], Value(int64_t{1}));
    EXPECT_EQ(out[1][2], Value(int64_t{30}));
  }

  // 4. Non-unique build key falls back cleanly.
  {
    uint64_t fast = 0;
    auto out = run_case(JoinKind::kInner, true, dim_sc, fact_sc, {0}, {0},
                        {Row({Value(int64_t{1})}), Row({Value(int64_t{1})})},
                        {Row({Value(int64_t{1}), Value(int64_t{7})})},
                        {ColumnValueExp("id")}, {0}, agg_exprs, agg_sc, 1,
                        size_t{8} << 20, nullptr, &fast, nullptr);
    EXPECT_EQ(fast, 0U);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0][1], Value(int64_t{2}));
    EXPECT_EQ(out[0][3], Value(int64_t{14}));
  }

  // 5. Tight grant forces clean fallback with zero leaks.
  {
    uint64_t fast = 0;
    std::vector<Row> many_dim;
    for (int64_t i = 0; i < 512; ++i) many_dim.push_back(Row({Value(i)}));
    auto out =
        run_case(JoinKind::kInner, true, dim_sc, fact_sc, {0}, {0}, many_dim,
                 fact_rows, {ColumnValueExp("id")}, {0}, agg_exprs, agg_sc, 1,
                 size_t{4} << 10, nullptr, &fast, nullptr);
    EXPECT_EQ(fast, 0U);
    ASSERT_EQ(out.size(), 2U);
  }

  // 6. Parallel Combine (2 workers).
  {
    uint64_t fast = 0;
    size_t emitted = 0;
    auto out =
        run_case(JoinKind::kInner, true, dim_sc, fact_sc, {0}, {0}, dim_rows,
                 {Row({Value(int64_t{1}), Value(int64_t{10})}),
                  Row({Value(int64_t{1}), Value(int64_t{20})}),
                  Row({Value(int64_t{2}), Value(int64_t{5})}),
                  Row({Value(int64_t{2}), Value(int64_t{15})})},
                 {ColumnValueExp("id")}, {0}, agg_exprs, agg_sc, 2,
                 size_t{8} << 20, nullptr, &fast, &emitted);
    EXPECT_EQ(fast, 4U);
    EXPECT_EQ(emitted, 2U);
    std::ranges::sort(out, [](const Row& a, const Row& b) {
      return a[0].value.int_value < b[0].value.int_value;
    });
    ASSERT_EQ(out.size(), 2U);
    EXPECT_EQ(out[0][3], Value(int64_t{30}));
    EXPECT_EQ(out[1][3], Value(int64_t{20}));
  }

  // 7. HAVING post-finalize filtering.
  {
    uint64_t fast = 0;
    size_t emitted = 0;
    const Expression having = BinaryExpressionExp(
        ColumnValueExp("cnt_star"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{2})));
    auto out =
        run_case(JoinKind::kInner, true, dim_sc, fact_sc, {0}, {0}, dim_rows,
                 fact_rows, {ColumnValueExp("id")}, {0}, agg_exprs, agg_sc, 1,
                 size_t{8} << 20, having, &fast, &emitted);
    EXPECT_EQ(fast, 3U);
    EXPECT_EQ(emitted, 1U);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0][0], Value(int64_t{1}));
  }

  // 8. Probe-preserved LEFT OUTER (build_left=false): sentinel B stays distinct
  //    from [0, B), and build_has_null_key fails closed.
  {
    uint64_t fast = 0;
    auto out = run_case(JoinKind::kLeftOuter, false, fact_sc, dim_sc, {0}, {0},
                        {Row({Value(int64_t{1}), Value(int64_t{10})}),
                         Row({Value(int64_t{99}), Value(int64_t{100})}),
                         Row({Value(), Value(int64_t{50})})},
                        dim_rows, {ColumnValueExp("id")}, {0}, agg_exprs,
                        agg_sc, 1, size_t{8} << 20, nullptr, &fast, nullptr);
    EXPECT_EQ(fast, 3U);
    ASSERT_EQ(out.size(), 2U);
    bool saw_null = false;
    bool saw_one = false;
    for (const Row& r : out) {
      if (r[0].IsNull()) {
        saw_null = true;
        EXPECT_EQ(r[1], Value(int64_t{2}));
        EXPECT_EQ(r[3], Value(int64_t{150}));
      } else {
        saw_one = true;
        EXPECT_EQ(r[0], Value(int64_t{1}));
        EXPECT_EQ(r[3], Value(int64_t{10}));
      }
    }
    EXPECT_TRUE(saw_null);
    EXPECT_TRUE(saw_one);
  }
  {
    uint64_t fast = 0;
    auto out = run_case(JoinKind::kLeftOuter, false, fact_sc, dim_sc, {0}, {0},
                        {Row({Value(int64_t{99}), Value(int64_t{100})})},
                        {Row({Value(int64_t{1})}), Row({Value()})},
                        {ColumnValueExp("id")}, {0}, agg_exprs, agg_sc, 1,
                        size_t{8} << 20, nullptr, &fast, nullptr);
    EXPECT_EQ(fast, 0U);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_TRUE(out[0][0].IsNull());
    EXPECT_EQ(out[0][3], Value(int64_t{100}));
  }

  // 9. Build-preserved LEFT OUTER with duplicate NULL build keys fails closed
  //    and merges into a single NULL group.
  {
    uint64_t fast = 0;
    auto out = run_case(JoinKind::kLeftOuter, true, dim_sc, fact_sc, {0}, {0},
                        {Row({Value()}), Row({Value()})},
                        {Row({Value(int64_t{1}), Value(int64_t{10})})},
                        {ColumnValueExp("id")}, {0}, agg_exprs, agg_sc, 1,
                        size_t{8} << 20, nullptr, &fast, nullptr);
    EXPECT_EQ(fast, 0U);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_TRUE(out[0][0].IsNull());
    EXPECT_EQ(out[0][1], Value(int64_t{2}));
    EXPECT_EQ(out[0][2], Value(int64_t{0}));
    EXPECT_TRUE(out[0][3].IsNull());
  }

  // 10. Composite (INT64, DOUBLE) build with -0.0 and +0.0 fails closed on
  //     uniqueness and merges into one group.
  {
    const Schema dd_sc("dd", {Column("k1", ValueType::kInt64),
                              Column("k2", ValueType::kDouble)});
    const Schema ff_sc("ff", {Column("p1", ValueType::kInt64),
                              Column("p2", ValueType::kDouble),
                              Column("v", ValueType::kInt64)});
    const Schema da_sc(
        "da",
        {Column("k1", ValueType::kInt64), Column("k2", ValueType::kDouble),
         Column("cnt", ValueType::kInt64), Column("s", ValueType::kInt64)});
    uint64_t fast = 0;
    auto out = run_case(
        JoinKind::kInner, true, dd_sc, ff_sc, {0, 1}, {0, 1},
        {Row({Value(int64_t{1}), Value(-0.0)}),
         Row({Value(int64_t{1}), Value(0.0)})},
        {Row({Value(int64_t{1}), Value(0.0), Value(int64_t{10})})},
        {ColumnValueExp("k1"), ColumnValueExp("k2")}, {0, 1},
        {AggregateExpressionExp(AggregationType::kCount, nullptr),
         AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        da_sc, 1, size_t{8} << 20, nullptr, &fast, nullptr);
    EXPECT_EQ(fast, 0U);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0][0], Value(int64_t{1}));
    EXPECT_EQ(out[0][1].value.double_value, 0.0);
    EXPECT_EQ(out[0][2], Value(int64_t{2}));
    EXPECT_EQ(out[0][3], Value(int64_t{20}));
  }
}

TEST(PipelineP3aTest,
     ParallelScanBindOutputColumnsSplitsReadAndEmitWithRowFilter) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("scan_emit_split_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("f", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t i = 0; i < 120; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i), Value(i % 25), Value(1000 + i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  const Expression pred =
      BinaryExpressionExp(ColumnValueExp("f"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10})));
  const auto rf_v = RuntimeFilterBuilder::FromKeys({1015, 1020, 1040, 1005});
  ASSERT_NE(rf_v, nullptr);

  auto run = [&](bool with_rf, bool compacted) {
    SCOPED_TRACE(testing::Message()
                 << "with_rf=" << with_rf << " compacted=" << compacted);
    auto ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
    auto compiled =
        relational_detail::CompileScanFilter({pred}, schema, nullptr,
                                             /*compile_residual=*/false);
    auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
    ParallelTableScanSource scan(&tbl, schema, std::nullopt, {});
    scan.SetRowFilter({pred}, std::move(compiled), std::move(programs));

    ASSERT_TRUE(scan.BindOutputColumns({0, 2}, 3));
    if (with_rf) {
      // Emit slot 1 maps to read slot 2 (`v`), not read slot 1 (`f`).
      ASSERT_TRUE(scan.AttachRuntimeFilter(rf_v, 1, ValueType::kInt64));
    }
    std::ostringstream exp;
    scan.DumpExplain(exp, 0);
    EXPECT_NE(exp.str().find("emit_columns=2"), std::string::npos) << exp.str();

    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::vector<std::pair<int64_t, int64_t>> got;
    DataChunk batch;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(scan, &ctx, &batch, 17));
      if (!more) break;
      ASSERT_EQ(batch.ColumnCount(), 2U);
      for (size_t r = 0; r < batch.Size(); ++r) {
        const Row row = batch.RowAt(r);
        got.emplace_back(row[0].value.int_value, row[1].value.int_value);
      }
    }
    std::ranges::sort(got);

    std::vector<std::pair<int64_t, int64_t>> expected;
    for (int64_t i = 0; i < 120; ++i) {
      if ((i % 25) <= 10) continue;
      const int64_t v = 1000 + i;
      if (with_rf && v != 1015 && v != 1020 && v != 1040) continue;
      expected.emplace_back(i, v);
    }
    EXPECT_EQ(got, expected);
    ASSERT_SUCCESS(ro.Abort());
  };

  run(false, false);
  run(true, false);
  {
    auto ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
    auto compiled =
        relational_detail::CompileScanFilter({pred}, schema, nullptr, false);
    ParallelTableScanSource guarded_hint(&tbl, schema, std::nullopt, {});
    guarded_hint.SetRowFilter({pred}, compiled, {});
    guarded_hint.SetSearchIndexHint(0, "q", true);
    EXPECT_FALSE(guarded_hint.BindOutputColumns({0, 2}, 3));

    ParallelTableScanSource guarded_fence(&tbl, schema, std::nullopt, {});
    guarded_fence.SetRowFilter({pred}, std::move(compiled), {});
    auto fence = std::make_shared<SharedTopKFence>(
        std::vector<OocSortKey>{
            {.column_index = 0, .ascending = true, .nulls_first = true}},
        1, 5, false);
    guarded_fence.SetTopKFence(fence, 0, true, true, ValueType::kInt64);
    EXPECT_FALSE(guarded_fence.BindOutputColumns({0, 2}, 3));
    ASSERT_SUCCESS(ro.Abort());
  }
  {
    auto c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "t"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  run(false, true);
  run(true, true);
}

TEST(PipelineP3aTest,
     ParallelSearchIndexScanIgnoresPostSnapshotCommittedInsertWithIntent) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("search_mvcc_scan_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema("t", {Column("id", ValueType::kInt64),
                            Column("body", ValueType::kVarChar)});
  {
    TransactionContext w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, schema).HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "t"));
    ASSERT_TRUE(tbl.Insert(w.txn_, Row({Value(int64_t{1}), Value("needle")}))
                    .HasValue());
    ASSERT_SUCCESS(db->CreateIndex(
        w, "t", IndexSchema("si_body", {1}, {}, IndexMode::kSearchBigram)));
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext t0 = db->BeginContext();
  TransactionContext t1 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t1_tbl, db->GetTable(t1, "t"));
  const RowPosition t1_pos =
      t1_tbl.Insert(t1.txn_, Row({Value(int64_t{2}), Value("needle")}))
          .MoveValue();
  ASSERT_SUCCESS(t1.PreCommit());

  ASSERT_TRUE(t0.txn_.TryAddWriteSet(t1_pos));
  ASSIGN_OR_ASSERT_FAIL(Table, t0_tbl, db->GetTable(t0, "t"));
  ASSERT_FALSE(t0.txn_.IndexKeysMayBeStale(t0_tbl.GetSearchIndex(0).Root()));
  ParallelTableScanSource src(&t0_tbl, schema, std::nullopt, {});
  src.SetSearchIndexHint(0, "needle", /*exact=*/true);
  PipelineContext ctx(&t0, QueryMemoryGrant{});
  ASSERT_SUCCESS(src.Open(&ctx));
  std::vector<int64_t> ids;
  DataChunk chunk;
  for (;;) {
    auto next = TestNextChunk(src, &ctx, &chunk, kDefaultVectorSize);
    ASSERT_TRUE(next.HasValue()) << next.GetStatus();
    if (!next.HasValue() || !next.Value()) {
      break;
    }
    for (size_t r = 0; r < chunk.Size(); ++r) {
      ids.push_back(chunk.RowAt(r)[0].AsInt64());
    }
    chunk.Reset();
  }

  EXPECT_EQ(ids, (std::vector<int64_t>{1}));
  ASSERT_SUCCESS(t0.Abort());
}

TEST(PipelineP3aTest,
     ParallelScanPackedJitFilterStaysActiveWithIntRuntimeFilter) {
  if (!StageEvalEnabled() || !JitInt64Kernels::Available() ||
      platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
    GTEST_SKIP();
  }
  const ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "4");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("packed_rf_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t i = 0; i < 512; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i), Value(i % 64)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "t"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  const Expression pred =
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10})));
  std::vector<int64_t> keys;
  for (int64_t i = 0; i < 512; i += 7) keys.push_back(i);
  const auto rf = RuntimeFilterBuilder::FromKeys(keys);
  ASSERT_NE(rf, nullptr);

  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  auto compiled = relational_detail::CompileScanFilter(
      {pred}, schema, nullptr, /*compile_residual=*/false);
  ParallelTableScanSource scan(&tbl, schema, std::nullopt, {});
  scan.SetRowFilter({pred}, std::move(compiled), {});
  ASSERT_TRUE(scan.AttachRuntimeFilter(rf, 0, ValueType::kInt64));
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  ASSERT_SUCCESS(scan.Open(&ctx));
  std::vector<int64_t> got;
  DataChunk batch;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(scan, &ctx, &batch, 128));
    if (!more) break;
    for (size_t r = 0; r < batch.Size(); ++r) {
      got.push_back(batch.RowAt(r)[0].value.int_value);
    }
  }
  std::ranges::sort(got);

  std::vector<int64_t> expected;
  for (int64_t i = 0; i < 512; i += 7) {
    if ((i % 64) > 10) expected.push_back(i);
  }
  EXPECT_EQ(got, expected);
  const uint64_t packed_batches = ctx.lamb_for_jit_batches.load() +
                                  ctx.lamb_dict_jit_batches.load() +
                                  ctx.lamb_rle_jit_batches.load();
  EXPECT_GT(packed_batches, 0U);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest,
     ProjectOpSingleOutputStageInputGuardsFallbackAndCachedOperatorChain) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema in_schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Expression sum = BinaryExpressionExp(
      ColumnValueExp("t.a"), BinaryOperation::kAdd, ColumnValueExp("t.b"));
  const bool jit_on = JitInt64Kernels::Available() &&
                      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  const auto dump_dir = std::filesystem::temp_directory_path() /
                        ("tl_jit_guard_" + RandomString());
  const ScopeExit rm_dump([&] {
    std::error_code ec;
    std::filesystem::remove_all(dump_dir, ec);
  });
  auto count_stage_ll = [&]() {
    size_t n = 0;
    std::error_code ec;
    if (!std::filesystem::exists(dump_dir, ec)) return n;
    for (const auto& e : std::filesystem::directory_iterator(dump_dir, ec)) {
      const std::string name = e.path().filename().string();
      if (name.ends_with(".ll") && !name.ends_with(".pre.ll") &&
          name.find("tinylamb_scalar_stage") != std::string::npos) {
        ++n;
      }
    }
    return n;
  };
  const ScopedEnvVar dump_env("TINYLAMB_JIT_DUMP_DIR",
                              jit_on ? dump_dir.string().c_str() : nullptr);
  if (jit_on) {
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  }
  auto proj = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{{"s", sum}}, in_schema);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_SUCCESS(proj->Open(&ctx));
  if (jit_on) {
    EXPECT_EQ(count_stage_ll(), 0U);
  }

  // B7 lazy compilation routes dense SIMD batches with count < 64 to Tier C0
  // without compiling an LLVM module; use 64-row batches to trigger both
  // EnsureVariant compilations (E2b guarded, then unguarded fallback).
  DataChunk bounded(in_schema, 64);
  for (int64_t i = 0; i < 64; ++i) {
    bounded.Append(Row({Value(i), Value(i * 2)}));
  }
  ASSERT_TRUE(bounded.ZoneMapAt(0).EnvelopeTrusted());
  ASSERT_TRUE(bounded.ZoneMapAt(1).EnvelopeTrusted());
  DataChunk out;
  bool exhausted = false;
  ASSERT_SUCCESS(TestProcessChunk(*proj, &ctx, bounded, &out, &exhausted));
  ASSERT_EQ(out.Size(), 64U);
  for (int64_t i = 0; i < 64; ++i) {
    EXPECT_EQ(out.RowAt(static_cast<size_t>(i))[0], Value(i * 3));
  }
  const size_t after_bounded = count_stage_ll();
  if (jit_on) {
    EXPECT_EQ(after_bounded, 1U);
  }

  DataChunk wider(in_schema, 64);
  wider.Append(Row({Value(int64_t{1000}), Value(int64_t{2000})}));
  wider.Append(Row({Value(int64_t{-500}), Value(int64_t{250})}));
  for (int i = 2; i < 64; ++i) {
    wider.Append(Row({Value(int64_t{1000}), Value(int64_t{2000})}));
  }
  out.Reset();
  ASSERT_SUCCESS(TestProcessChunk(*proj, &ctx, wider, &out, &exhausted));
  ASSERT_EQ(out.Size(), 64U);
  EXPECT_EQ(out.RowAt(0)[0], Value(int64_t{3000}));
  EXPECT_EQ(out.RowAt(1)[0], Value(int64_t{-250}));
  for (size_t i = 2; i < 64U; ++i) {
    EXPECT_EQ(out.RowAt(i)[0], Value(int64_t{3000}));
  }
  if (jit_on) {
    // Out-of-envelope batch falls back from the E2b guarded kernel to a
    // distinct unguarded kernel.
    EXPECT_EQ(count_stage_ll(), 2U);
  }

  DataChunk overflow(in_schema, 2);
  overflow.Append(Row({Value(INT64_MAX), Value(int64_t{1})}));
  out.Reset();
  EXPECT_FALSE(TestProcessChunk(*proj, &ctx, overflow, &out, &exhausted).ok());

  const Expression keep = BinaryExpressionExp(
      ColumnValueExp("t.a"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{5})));
  auto filter = std::make_shared<FilterOp>(keep, in_schema);
  ASSERT_SUCCESS(filter->Open(&ctx));
  const std::vector<std::shared_ptr<PipelineOperator>> ops{filter, proj};
  std::optional<JitBatchKernel> cached_kernel;
  DataChunk scratch;
  for (int64_t base : {int64_t{0}, int64_t{10}, int64_t{20}}) {
    DataChunk cur(in_schema, 8);
    for (int64_t i = 0; i < 8; ++i) {
      cur.Append(Row({Value(base + i), Value(int64_t{1})}));
    }
    exhausted = false;
    ASSERT_SUCCESS(TestApplyOperatorChain(&ctx, ops, &cur, &scratch, &exhausted,
                                          true, &cached_kernel));
    EXPECT_TRUE(cached_kernel.has_value());
    size_t expected_rows = 0;
    for (int64_t i = 0; i < 8; ++i) {
      if (base + i >= 5) {
        EXPECT_EQ(cur.RowAt(expected_rows)[0], Value(base + i + 1));
        ++expected_rows;
      }
    }
    EXPECT_EQ(cur.Size(), expected_rows);
  }
}

TEST(PipelineP3aTest, SelectiveTypedScanStagesColumnarWithZeroRowConversions) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("sel_stage_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
            Column("tag", ValueType::kVarChar)});
  constexpr int64_t kRows = 2500;
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({Value(i), Value(i % 20),
                                             Value("long_payload_value_" +
                                                   std::to_string(i))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10}))));
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  auto compiled = relational_detail::CompileScanFilter(
      {pred}, schema, nullptr, /*compile_residual=*/false);
  ParallelTableScanSource scan(&tbl, schema, std::nullopt, {});
  scan.SetRowFilter({pred}, std::move(compiled), {});
  ASSERT_TRUE(scan.BindOutputColumns({0, 2}, 3));
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  ASSERT_SUCCESS(scan.Open(&ctx));
  OocQueryMetrics metrics;
  std::vector<std::pair<int64_t, std::string>> got;
  {
    OocQueryScope scope(&metrics);
    // First attempt with a 64-byte grant-billed arena must fail without losing
    // the rows staged in the worker-owned pending TileBuilder.
    QueryMemoryCoordinator tiny_coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny_grant,
                          tiny_coord.AcquireGrant(64, 64, 50));
    TileArena tiny_arena(&tiny_grant, TileArenaBilling::kGrantOrGlobal, 64);
    TileView tile;
    const auto failed = scan.NextTile(&ctx, tiny_arena, &tile, 1024);
    EXPECT_FALSE(failed.HasValue());
    EXPECT_EQ(failed.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    tiny_arena.ReleaseAll();
    TileArena wire = MakePipelineWireArena();
    for (;;) {
      wire.Reset();
      tile.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, wire, &tile, 64));
      if (!more) break;
      ASSERT_EQ(tile.ColumnCount(), 2U);
      const TileColumnView& ids = tile.Col(0);
      const TileColumnView& tags = tile.Col(1);
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        const uint32_t pr = tile.MapRow(r);
        got.emplace_back(
            tile_detail::ReadIntPhysical(ids, pr),
            std::string(tile_detail::ReadSlicePhysical(tags, pr).View()));
      }
    }
    EXPECT_GT(wire.CapacityBytes(), 0U);
  }
  std::ranges::sort(got);

  std::vector<std::pair<int64_t, std::string>> expected;
  for (int64_t i = 0; i < kRows; ++i) {
    if ((i % 20) == 3 && i > 10) {
      expected.emplace_back(i, "long_payload_value_" + std::to_string(i));
    }
  }
  EXPECT_EQ(metrics.row_conversions.load(), 0U);
  EXPECT_EQ(got, expected);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, LSTableSimpleFilterVarcharRfDictBoundsAndConstCode) {
  const std::string db_name = "b4_lstable_rf_bounds_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  const Schema schema("b4_t", {Column("k", ValueType::kVarChar)});
  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(tx, schema));

  ParallelTableScanSource scan(&table, schema);
  StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
  sb.Observe("east");
  const auto rf = sb.Build(/*allow_reject_all=*/true);
  ASSERT_NE(rf, nullptr);
  ASSERT_TRUE(scan.AttachRuntimeFilter(rf, 0, ValueType::kVarChar));

  LSTableColumnDictionary narrow_dict;
  narrow_dict.active = true;
  narrow_dict.entries = {"east", "west", "north"};
  const std::array<uint8_t, 4> codes{0, 1, 0, 2};
  std::vector<uint32_t> sel;

  // 1. Valid narrow-dict block selects exact matching rows.
  {
    LSTablePageBlock blk;
    blk.columns.resize(1);
    LSTableColumnBlock& cb = blk.columns[0];
    cb.type = ValueType::kVarChar;
    cb.dict = &narrow_dict;
    cb.dict_codes = codes;

    EXPECT_TRUE(scan.TryFilterLSTableBlockSimpleForTest(blk, 0, 4, &sel));
    EXPECT_EQ(sel, (std::vector<uint32_t>{0, 2}));
  }

  // 2. Short narrow-dict buffer fails closed even if varchar_ends is populated.
  {
    LSTablePageBlock blk;
    blk.columns.resize(1);
    LSTableColumnBlock& cb = blk.columns[0];
    cb.type = ValueType::kVarChar;
    cb.dict = &narrow_dict;
    cb.dict_codes = std::span<const uint8_t>(codes.data(), 2);
    cb.varchar_bytes = {'e', 'a', 's', 't'};
    cb.varchar_ends = {1, 2, 3, 4};

    EXPECT_FALSE(scan.TryFilterLSTableBlockSimpleForTest(blk, 0, 4, &sel));
  }

  // 3. Short wide-dict block fails closed when both dict_codes and
  //    wide_code_count are smaller than r0 + take.
  {
    LSTableColumnDictionary wide_dict;
    wide_dict.active = false;
    wide_dict.wide_code_bytes = 2;
    wide_dict.entries = {"east", "west"};
    wide_dict.wide_codes = {0, 0, 1, 0};

    LSTablePageBlock blk;
    blk.columns.resize(1);
    LSTableColumnBlock& cb = blk.columns[0];
    cb.type = ValueType::kVarChar;
    cb.dict = &wide_dict;
    cb.wide_code_begin = 0;
    cb.wide_code_count = 2;

    EXPECT_FALSE(scan.TryFilterLSTableBlockSimpleForTest(blk, 0, 4, &sel));
  }

  // 4. Valid is_const_code narrow-dict block succeeds without dict_codes.
  {
    LSTablePageBlock blk;
    blk.columns.resize(1);
    LSTableColumnBlock& cb = blk.columns[0];
    cb.type = ValueType::kVarChar;
    cb.dict = &narrow_dict;
    cb.is_const_code = true;
    cb.const_code = 0;

    EXPECT_TRUE(scan.TryFilterLSTableBlockSimpleForTest(blk, 0, 3, &sel));
    EXPECT_EQ(sel, (std::vector<uint32_t>{0, 1, 2}));

    cb.const_code = 1;
    EXPECT_TRUE(scan.TryFilterLSTableBlockSimpleForTest(blk, 0, 3, &sel));
    EXPECT_TRUE(sel.empty());
  }

  ASSERT_SUCCESS(tx.Abort());
}

TEST(PipelineP3aTest, DictCodeJoinDirectRemapCollationCorruptionAndSqlE2E) {
  auto make_dict_tile = [](const std::vector<std::string>& dict_entries,
                           const std::vector<std::optional<uint32_t>>& codes,
                           const std::vector<int64_t>& vals, uint8_t code_bytes,
                           uint64_t dict_id, uint64_t dict_gen, Collation coll,
                           std::vector<uint32_t> sel = {}) -> TileView {
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    const uint32_t n = static_cast<uint32_t>(codes.size());
    EXPECT_EQ(vals.size(), n);

    auto slices_or =
        arena.AllocTypedPadded<StringSlice>(dict_entries.size(), false);
    CHECK(slices_or.HasValue());
    StringSlice* dict_slices = slices_or.Value();
    for (size_t i = 0; i < dict_entries.size(); ++i) {
      if (dict_entries[i].size() <= StringSlice::kInlineLimit) {
        dict_slices[i] = StringSlice::MakeInline(dict_entries[i]);
      } else {
        auto stored = arena.StoreSlice(dict_entries[i]);
        CHECK(stored.HasValue());
        dict_slices[i] = stored.Value();
      }
    }

    uint64_t* null_bm = nullptr;
    uint32_t null_count = 0;
    for (const auto& c : codes) {
      if (!c.has_value()) {
        ++null_count;
      }
    }
    if (null_count > 0) {
      auto bm_or = arena.AllocNullBitmap(n, /*zero_init=*/true);
      CHECK(bm_or.HasValue());
      null_bm = bm_or.Value();
    }

    auto raw_codes_or =
        arena.AllocPadded(static_cast<size_t>(n) * code_bytes, true);
    CHECK(raw_codes_or.HasValue());
    void* raw_codes = raw_codes_or.Value();
    for (uint32_t r = 0; r < n; ++r) {
      if (!codes[r].has_value()) {
        tile_detail::SetNullBit(null_bm, r);
        continue;
      }
      if (code_bytes == 1) {
        static_cast<uint8_t*>(raw_codes)[r] = static_cast<uint8_t>(*codes[r]);
      } else if (code_bytes == 2) {
        static_cast<uint16_t*>(raw_codes)[r] = static_cast<uint16_t>(*codes[r]);
      } else {
        static_cast<uint32_t*>(raw_codes)[r] = *codes[r];
      }
    }

    TileColumnView kcol;
    kcol.data = raw_codes;
    kcol.null_bm = null_bm;
    kcol.phys_rows = n;
    kcol.null_count = null_count;
    kcol.logical_type = ValueType::kVarChar;
    kcol.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
    kcol.encoding = TileEncoding::kDict;
    kcol.collation = coll;
    kcol.repr = ReprFacts{
        .alias_set = ReprFacts::kUnknownAliasSet,
        .alignment = static_cast<uint32_t>(kTileAlignBytes),
        .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
        .slice_zero_padded = true,
    };
    kcol.meta.dict = TileDictMeta{
        .values = dict_slices,
        .dict_size = static_cast<uint32_t>(dict_entries.size()),
        .code_bytes = code_bytes,
        .ordered = false,
        .dict_id = dict_id,
        .gen = dict_gen,
    };

    auto i64_or = arena.AllocTypedPadded<int64_t>(n, false);
    CHECK(i64_or.HasValue());
    int64_t* i64_data = i64_or.Value();
    for (uint32_t r = 0; r < n; ++r) {
      i64_data[r] = vals[r];
    }
    TileColumnView vcol;
    vcol.data = i64_data;
    vcol.phys_rows = n;
    vcol.logical_type = ValueType::kInt64;
    vcol.phys_type = PhysType{.kind = PhysTypeKind::kI64};
    vcol.encoding = TileEncoding::kFlat;
    vcol.repr = kcol.repr;

    TileView tile;
    tile.SetColumns(n, {kcol, vcol});
    if (!sel.empty()) {
      auto sel_or = arena.AllocTypedPadded<uint32_t>(sel.size(), false);
      CHECK(sel_or.HasValue());
      std::copy(sel.begin(), sel.end(), sel_or.Value());
      tile.SetSelection(sel_or.Value(), static_cast<uint32_t>(sel.size()));
    }
    auto pin_or = arena.FreezeToPin();
    CHECK(pin_or.HasValue());
    if (pin_or.Value()) {
      tile.AddPin(pin_or.MoveValue());
    }
    return tile;
  };

  auto run_join = [&](const Schema& bschema, const Schema& pschema,
                      JoinKind kind, std::vector<TileView> build_tiles,
                      std::vector<TileView> probe_tiles, size_t workers,
                      size_t max_rows, std::string* explain_out,
                      Status* status_out = nullptr) -> std::vector<Row> {
    QueryMemoryCoordinator coord(nullptr);
    auto grant_or = coord.AcquireGrant(32U << 20);
    CHECK(grant_or.HasValue());
    PipelineContext ctx(nullptr, grant_or.MoveValue(), workers);
    OocQueryScope scope(&ctx.ooc_metrics);

    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = pschema;
    spec.right_schema = bschema;
    spec.kind = kind;
    spec.build_left = false;
    spec.estimated_probe_rows = 2048;

    auto jc = std::make_shared<OocHashJoinContext>(spec);
    auto probe_src = std::make_shared<TileVectorSource>(std::move(probe_tiles));
    OocAdaptiveHashProbeSource probe(jc, probe_src, {});
    OocHashBuildSink build(jc);
    CHECK(build.Init(&ctx, workers).ok());
    for (size_t i = 0; i < build_tiles.size(); ++i) {
      CHECK(build.ConsumeTile(&ctx, i % workers, build_tiles[i]).ok());
    }
    CHECK(build.Combine(&ctx).ok());
    CHECK(build.Finalize(&ctx).HasValue());

    std::vector<Row> out;
    Status final_st = Status::kSuccess;
    if (workers > 1 && probe.SupportsParallelPull()) {
      CHECK(probe.OpenParallel(&ctx, workers).ok());
      std::vector<std::vector<Row>> parts(workers);
      std::vector<Status> sts(workers, Status::kSuccess);
      CHECK(RunParallelTasks(workers, [&](size_t wid) {
              TileArena arena = MakePipelineWireArena();
              TileView tile;
              while (true) {
                arena.Reset();
                tile.Reset();
                auto r =
                    probe.NextTileParallel(&ctx, wid, arena, &tile, max_rows);
                if (!r.HasValue()) {
                  sts[wid] = r.GetStatus();
                  return;
                }
                if (!r.Value()) return;
                for (uint32_t i = 0; i < tile.Size(); ++i) {
                  parts[wid].push_back(tile.RowAt(i));
                }
              }
            }).ok());
      for (size_t w = 0; w < workers; ++w) {
        if (!sts[w].ok() && final_st.ok()) final_st = sts[w];
        for (Row& r : parts[w]) out.push_back(std::move(r));
      }
    } else {
      CHECK(probe.Open(&ctx).ok());
      TileArena arena = MakePipelineWireArena();
      TileView tile;
      while (true) {
        arena.Reset();
        tile.Reset();
        auto r = probe.NextTile(&ctx, arena, &tile, max_rows);
        if (!r.HasValue()) {
          final_st = r.GetStatus();
          break;
        }
        if (!r.Value()) break;
        for (uint32_t i = 0; i < tile.Size(); ++i) {
          out.push_back(tile.RowAt(i));
        }
      }
    }
    if (explain_out != nullptr) {
      std::ostringstream oss;
      probe.DumpExplain(oss, 0);
      *explain_out = oss.str();
    }
    if (status_out != nullptr) {
      *status_out = final_st;
    } else {
      EXPECT_SUCCESS(final_st);
    }
    return out;
  };

  auto sort_rows = [](std::vector<Row> rows) {
    std::vector<std::string> lines;
    lines.reserve(rows.size());
    for (const Row& r : rows) {
      std::ostringstream oss;
      for (size_t c = 0; c < r.Count(); ++c) {
        if (c > 0) oss << "|";
        if (r[c].IsNull()) {
          oss << "<NULL>";
        } else {
          oss << r[c];
        }
      }
      lines.push_back(oss.str());
    }
    std::ranges::sort(lines);
    return lines;
  };

  const Schema schema(
      "t", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});

  // 1. kDirectCodeCompare (shared dict_id/gen, duplicates, NULLs, selection,
  // small max_rows chain resume, serial + parallel, INNER/LEFT/FULL/SEMI/ANTI).
  const std::vector<std::string> shared_dict = {
      "alpha", "beta", "long_dictionary_entry_gamma", "delta", "unmatched"};
  const uint64_t shared_id = NextTileDictId();
  for (const size_t workers : {size_t{1}, size_t{2}}) {
    for (const JoinKind kind :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kFullOuter,
          JoinKind::kSemi, JoinKind::kAnti, JoinKind::kNullAwareAnti}) {
      std::vector<std::optional<uint32_t>> b_codes = {0, 0, 1, 2, 2, 2, 3};
      std::vector<int64_t> b_vals = {10, 11, 20, 30, 31, 32, 40};
      if (kind != JoinKind::kNullAwareAnti) {
        b_codes.push_back(std::nullopt);
        b_vals.push_back(99);
      }
      std::vector<std::optional<uint32_t>> p_codes;
      std::vector<int64_t> p_vals;
      for (int i = 0; i < 64; ++i) {
        if (i % 7 == 0) {
          p_codes.push_back(std::nullopt);
        } else {
          p_codes.push_back(static_cast<uint32_t>(i % shared_dict.size()));
        }
        p_vals.push_back(100 + i);
      }
      std::vector<uint32_t> sel;
      for (uint32_t i = 0; i < p_codes.size(); i += 2) {
        sel.push_back(i);
      }

      std::vector<TileView> btiles;
      btiles.push_back(make_dict_tile(shared_dict, b_codes, b_vals, 1,
                                      shared_id, 1, Collation::kNone));
      std::vector<TileView> ptiles;
      ptiles.push_back(make_dict_tile(shared_dict, p_codes, p_vals, 1,
                                      shared_id, 1, Collation::kNone, sel));
      ptiles.push_back(make_dict_tile(shared_dict, p_codes, p_vals, 1,
                                      shared_id, 1, Collation::kNone));

      std::string explain;
      const auto got =
          run_join(schema, schema, kind, std::move(btiles), std::move(ptiles),
                   workers, /*max_rows=*/5, &explain);

      EXPECT_NE(explain.find("dict_join_batches="), std::string::npos)
          << explain;
      EXPECT_NE(explain.find("dict_join_direct="), std::string::npos)
          << explain;

      std::vector<Row> expected;
      std::vector<bool> b_hit(b_codes.size(), false);
      auto eval_probe = [&](const std::vector<uint32_t>& idxs) {
        for (const uint32_t pi : idxs) {
          const auto pc = p_codes[pi];
          const Value pk = pc ? Value(std::string(shared_dict[*pc])) : Value();
          const Value pv(p_vals[pi]);
          std::vector<size_t> matches;
          if (pc.has_value()) {
            for (size_t bi = 0; bi < b_codes.size(); ++bi) {
              if (b_codes[bi].has_value() && *b_codes[bi] == *pc) {
                matches.push_back(bi);
              }
            }
          }
          if (kind == JoinKind::kSemi) {
            if (!matches.empty()) expected.push_back(Row({pk, pv}));
          } else if (kind == JoinKind::kAnti) {
            if (matches.empty()) expected.push_back(Row({pk, pv}));
          } else if (kind == JoinKind::kNullAwareAnti) {
            if (pc.has_value() && matches.empty()) {
              expected.push_back(Row({pk, pv}));
            }
          } else if (!matches.empty()) {
            for (const size_t bi : matches) {
              b_hit[bi] = true;
              expected.push_back(
                  Row({pk, pv, Value(std::string(shared_dict[*b_codes[bi]])),
                       Value(b_vals[bi])}));
            }
          } else if (kind == JoinKind::kLeftOuter ||
                     kind == JoinKind::kFullOuter) {
            expected.push_back(Row({pk, pv, Value(), Value()}));
          }
        }
      };
      eval_probe(sel);
      std::vector<uint32_t> all_idx(p_codes.size());
      std::iota(all_idx.begin(), all_idx.end(), 0U);
      eval_probe(all_idx);
      if (kind == JoinKind::kFullOuter) {
        for (size_t bi = 0; bi < b_codes.size(); ++bi) {
          if (!b_hit[bi]) {
            const Value bk = b_codes[bi]
                                 ? Value(std::string(shared_dict[*b_codes[bi]]))
                                 : Value();
            expected.push_back(Row({Value(), Value(), bk, Value(b_vals[bi])}));
          }
        }
      }
      EXPECT_EQ(sort_rows(got), sort_rows(expected))
          << "workers=" << workers << " kind=" << static_cast<int>(kind);
    }
  }

  // 2. kBuildCodeRemap (distinct dict_ids, u16 codes, cross-tile cache hit +
  // trailing kFlat tile for kPartialFrozen mixed-tile safety).
  {
    const std::vector<std::string> b_dict = {"east", "west", "north"};
    const std::vector<std::string> p_dict = {"miss_0", "north", "east",
                                             "miss_1", "west"};
    const uint64_t b_id = NextTileDictId();
    const uint64_t p_id = NextTileDictId();
    std::vector<TileView> btiles = {make_dict_tile(
        b_dict, {0, 1, 2, 0}, {1, 2, 3, 4}, 1, b_id, 1, Collation::kNone)};
    std::vector<std::optional<uint32_t>> p_codes;
    std::vector<int64_t> p_vals;
    for (int i = 0; i < 40; ++i) {
      p_codes.push_back(i % 6 == 0
                            ? std::nullopt
                            : std::optional<uint32_t>(i % p_dict.size()));
      p_vals.push_back(i);
    }
    DataChunk flat_chunk(schema);
    flat_chunk.Append(Row({Value("east"), Value(int64_t{900})}));
    flat_chunk.Append(Row({Value("miss_flat"), Value(int64_t{901})}));
    std::vector<TileView> ptiles = {
        make_dict_tile(p_dict, p_codes, p_vals, /*code_bytes=*/2, p_id, 1,
                       Collation::kNone),
        make_dict_tile(p_dict, p_codes, p_vals, /*code_bytes=*/2, p_id, 1,
                       Collation::kNone),
        MakeTestTiles({flat_chunk}).front()};

    std::string explain;
    const auto got =
        run_join(schema, schema, JoinKind::kLeftOuter, std::move(btiles),
                 std::move(ptiles), /*workers=*/2, /*max_rows=*/13, &explain);

    EXPECT_NE(explain.find("dict_join_batches="), std::string::npos) << explain;
    EXPECT_EQ(explain.find("dict_join_direct="), std::string::npos) << explain;
    size_t east_hits = 0;
    for (const Row& r : got) {
      if (!r[0].IsNull() && r[0].value.varchar_value == "east" &&
          r[1].value.int_value == 900) {
        ++east_hits;
      }
    }
    EXPECT_EQ(east_hits, 2U);
    EXPECT_GT(got.size(), 80U);
  }

  // 3a. und:ci many-to-one remap (collision-free build dict {"alpha","beta"}).
  {
    Column ci_k("k", ValueType::kVarChar);
    ci_k.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema ci_schema("tci", {ci_k, Column("v", ValueType::kInt64)});
    const std::vector<std::string> b_dict = {"alpha", "beta"};
    const std::vector<std::string> p_dict = {"ALPHA", "Alpha", "beta", "gamma"};
    std::vector<TileView> btiles = {
        make_dict_tile(b_dict, {0, 1}, {10, 20}, 1, NextTileDictId(), 1,
                       Collation::kCaseInsensitive)};
    std::vector<TileView> ptiles = {
        make_dict_tile(p_dict, {0, 1, 2, 3, std::nullopt}, {1, 2, 3, 4, 5}, 1,
                       NextTileDictId(), 1, Collation::kCaseInsensitive)};

    std::string explain;
    const auto got =
        run_join(ci_schema, ci_schema, JoinKind::kInner, std::move(btiles),
                 std::move(ptiles), 1, 32, &explain);

    EXPECT_NE(explain.find("dict_join_batches="), std::string::npos) << explain;
    EXPECT_EQ(explain.find("dict_join_direct="), std::string::npos) << explain;
    EXPECT_EQ(got.size(), 3U);
  }

  // 3b. und:ci colliding build dict {"a", "A"} on uncollated build fails closed
  // cleanly to normal CI probe without dropping matches.
  {
    const std::vector<std::string> b_dict = {"a", "A"};
    const std::vector<std::string> p_dict = {"a", "A", "z"};
    std::vector<TileView> btiles = {make_dict_tile(
        b_dict, {0, 1}, {10, 20}, 1, NextTileDictId(), 1, Collation::kNone)};
    std::vector<TileView> ptiles = {
        make_dict_tile(p_dict, {0, 1, 2}, {1, 2, 3}, 1, NextTileDictId(), 1,
                       Collation::kCaseInsensitive)};

    std::string explain;
    const auto got =
        run_join(schema, schema, JoinKind::kInner, std::move(btiles),
                 std::move(ptiles), 1, 32, &explain);

    EXPECT_EQ(explain.find("dict_join_batches="), std::string::npos) << explain;
    EXPECT_EQ(got.size(), 4U);
  }

  // 4. Out-of-bounds probe dict code returns Status::kCorrupt.
  {
    const std::vector<std::string> dict = {"ok"};
    std::vector<TileView> btiles = {make_dict_tile(
        dict, {0}, {1}, 1, NextTileDictId(), 1, Collation::kNone)};
    std::vector<TileView> ptiles = {make_dict_tile(
        dict, {1}, {2}, 1, NextTileDictId(), 1, Collation::kNone)};

    Status st = Status::kSuccess;
    (void)run_join(schema, schema, JoinKind::kInner, std::move(btiles),
                   std::move(ptiles), 1, 32, nullptr, &st);

    EXPECT_EQ(st.GetCode(), StatusCode::kCorrupt);
  }

  // 5. Real-SQL E2E on compacted TlcsFile (kNarrowDict) firing C7 dict join.
  {
    const std::string db_name = "c7_dict_join_e2e_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    const ScopeExit cleanup([&]() { db->DeleteAll(); });
    auto exec_sql = [&](TransactionContext& tx,
                        const std::string& sql) -> StatusOr<std::vector<Row>> {
      SqlEngine eng(*db);
      ASSIGN_OR_RETURN(Executor, exec, eng.Prepare(tx, sql));
      std::vector<Row> out;
      Row row;
      RowPosition pos;
      while (exec->Next(&row, &pos)) {
        out.push_back(std::move(row));
      }
      RETURN_IF_FAIL(exec->GetStatus());
      return out;
    };
    {
      TransactionContext tx = db->BeginContext();
      ASSERT_SUCCESS(
          exec_sql(tx, "CREATE TABLE c7_dim(code STRING, weight INT64);")
              .GetStatus());
      ASSERT_SUCCESS(
          exec_sql(tx, "CREATE TABLE c7_fact(code STRING, amt INT64);")
              .GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Table, dim, db->GetTable(tx, "c7_dim"));
      ASSIGN_OR_ASSERT_FAIL(Table, fact, db->GetTable(tx, "c7_fact"));
      for (int i = 0; i < 12; ++i) {
        ASSERT_SUCCESS(
            dim.Insert(tx.txn_, Row({Value("cat_" + std::to_string(i)),
                                     Value(int64_t{(i + 1) * 10})}))
                .GetStatus());
      }
      ASSERT_SUCCESS(
          dim.Insert(tx.txn_, Row({Value(), Value(int64_t{999})})).GetStatus());
      for (int row_id = 0; row_id < 1600; ++row_id) {
        Value code = (row_id % 19 == 0)
                         ? Value()
                         : Value("cat_" + std::to_string(row_id % 16));
        ASSERT_SUCCESS(
            fact.Insert(tx.txn_, Row({std::move(code), Value(int64_t{row_id})}))
                .GetStatus());
      }
      ASSERT_SUCCESS(tx.PreCommit());
    }
    // Reference both join inputs in SUM(f.amt + d.weight) so the inner join
    // probes c7_fact's TLCS dictionary codes directly instead of
    // pre-aggregating c7_fact 100x via EagerAgg before the join.
    const std::string q_inner =
        "SELECT d.code, COUNT(*), SUM(f.amt + d.weight) "
        "FROM c7_fact f JOIN c7_dim d ON f.code = d.code "
        "GROUP BY d.code ORDER BY d.code;";
    const std::string q_left =
        "SELECT f.code, COUNT(*), SUM(COALESCE(d.weight, 0)) "
        "FROM c7_fact f LEFT JOIN c7_dim d ON f.code = d.code "
        "GROUP BY f.code ORDER BY f.code;";
    std::vector<Row> heap_inner;
    std::vector<Row> heap_left;
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r1, exec_sql(tx, q_inner));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r2, exec_sql(tx, q_left));
      heap_inner = std::move(r1);
      heap_left = std::move(r2);
      ASSERT_SUCCESS(tx.Abort());
    }
    {
      TransactionContext c = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(c, "c7_dim"));
      ASSERT_SUCCESS(db->CompactTableToTlcs(c, "c7_fact"));
      ASSERT_SUCCESS(c.PreCommit());
    }
    db.reset();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(db_name));
    db = std::move(reopened);
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, tlcs_left, exec_sql(tx, q_left));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, tlcs_inner,
                            exec_sql(tx, q_inner));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, exp_left,
                            exec_sql(tx, "EXPLAIN ANALYZE " + q_left));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, exp_inner,
                            exec_sql(tx, "EXPLAIN ANALYZE " + q_inner));
      ASSERT_SUCCESS(tx.Abort());

      EXPECT_EQ(sort_rows(tlcs_inner), sort_rows(heap_inner));
      EXPECT_EQ(sort_rows(tlcs_left), sort_rows(heap_left));
      auto join_plan = [](const std::vector<Row>& rows) {
        std::string plan;
        for (const Row& r : rows) {
          if (r.Count() > 0 && r[0].type == ValueType::kVarChar) {
            plan += r[0].value.varchar_value;
            plan += "\n";
          }
        }
        return plan;
      };
      const std::string plan_left = join_plan(exp_left);
      const std::string plan_inner = join_plan(exp_inner);
      EXPECT_NE(plan_left.find("dict_join_batches="), std::string::npos)
          << plan_left;
      EXPECT_NE(plan_inner.find("dict_join_batches="), std::string::npos)
          << plan_inner;
    }
  }

  // 6a. Oversized !single_source_dict strings (> 64 KiB cap) bail cleanly
  //     without allocating a dict index or leaking grant bytes.
  {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(32U << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocQueryScope scope(&ctx.ooc_metrics);

    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = schema;
    spec.right_schema = schema;
    spec.kind = JoinKind::kInner;
    spec.build_left = false;
    spec.estimated_probe_rows = 2048;

    auto jc = std::make_shared<OocHashJoinContext>(spec);
    std::vector<std::string> big_keys;
    DataChunk build_chunk(schema);
    for (int i = 0; i < 10; ++i) {
      big_keys.push_back(std::string(8192, static_cast<char>('a' + i)));
      build_chunk.Append(
          Row({Value(std::string(big_keys.back())), Value(int64_t{i})}));
    }
    const std::vector<std::string> p_dict = {big_keys[0], big_keys[5]};
    std::vector<TileView> ptiles = {make_dict_tile(
        p_dict, {0, 1}, {100, 200}, 1, NextTileDictId(), 1, Collation::kNone)};

    {
      auto probe_src = std::make_shared<TileVectorSource>(std::move(ptiles));
      OocAdaptiveHashProbeSource probe(jc, probe_src, {});
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      ASSERT_SUCCESS(
          build.ConsumeTile(&ctx, 0, MakeTestTiles({build_chunk}).front()));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());

      EXPECT_FALSE(jc->spilled);
      EXPECT_EQ(jc->dict_join_index, nullptr);

      ASSERT_SUCCESS(probe.Open(&ctx));
      TileArena arena = MakePipelineWireArena();
      TileView tile;
      std::vector<Row> got;
      while (true) {
        arena.Reset();
        tile.Reset();
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              probe.NextTile(&ctx, arena, &tile, 16));
        if (!more) break;
        for (uint32_t i = 0; i < tile.Size(); ++i) {
          got.push_back(tile.RowAt(i));
        }
      }
      std::ostringstream exp;
      probe.DumpExplain(exp, 0);

      EXPECT_EQ(exp.str().find("dict_join_batches="), std::string::npos)
          << exp.str();
      ASSERT_EQ(got.size(), 2U);
    }
    jc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 6b. Tight budget bails cleanly before building dict_join_index on a
  //     resident build, with exact fallback parity and zero leaked grant bytes.
  {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(32U << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocQueryScope scope(&ctx.ooc_metrics);

    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = schema;
    spec.right_schema = schema;
    spec.kind = JoinKind::kInner;
    spec.build_left = false;
    spec.estimated_probe_rows = 2048;

    auto jc = std::make_shared<OocHashJoinContext>(spec);
    jc->planned_budget_bytes = size_t{36} << 10;
    std::vector<std::string> keys;
    DataChunk build_chunk(schema);
    for (int i = 0; i < 40; ++i) {
      keys.push_back("k_" + std::to_string(i) + "_" + std::string(550, 'z'));
      build_chunk.Append(
          Row({Value(std::string(keys.back())), Value(int64_t{i})}));
    }
    const std::vector<std::string> p_dict = {keys[0], keys[1]};
    std::vector<TileView> ptiles = {make_dict_tile(
        p_dict, {0, 1}, {10, 20}, 1, NextTileDictId(), 1, Collation::kNone)};

    {
      auto probe_src = std::make_shared<TileVectorSource>(std::move(ptiles));
      OocAdaptiveHashProbeSource probe(jc, probe_src, {});
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      ASSERT_SUCCESS(
          build.ConsumeTile(&ctx, 0, MakeTestTiles({build_chunk}).front()));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());

      EXPECT_FALSE(jc->spilled);
      EXPECT_EQ(jc->dict_join_index, nullptr);

      ASSERT_SUCCESS(probe.Open(&ctx));
      TileArena arena = MakePipelineWireArena();
      TileView tile;
      std::vector<Row> got;
      while (true) {
        arena.Reset();
        tile.Reset();
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              probe.NextTile(&ctx, arena, &tile, 16));
        if (!more) break;
        for (uint32_t i = 0; i < tile.Size(); ++i) {
          got.push_back(tile.RowAt(i));
        }
      }

      ASSERT_EQ(got.size(), 2U);
    }
    jc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 7. Weighted probe (HighMultiplicity) encodes cleanly on a fresh row
  //    (*ccur == kNil, out->Empty()) and disables encoding on mid-chain resume
  //    (*ccur != kNil) without over-counting multiplicity.
  for (const bool resume_mid_chain : {false, true}) {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(32U << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocQueryScope scope(&ctx.ooc_metrics);

    OocHashJoinSpec spec;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.left_schema = schema;
    spec.right_schema = schema;
    spec.kind = JoinKind::kInner;
    spec.build_left = false;
    spec.estimated_probe_rows = 2048;
    spec.repeat = HighRepeat{.rows = {}, .matches = {}, .axis = 0};

    const std::vector<std::string> wdict = {"alpha", "beta"};
    const uint64_t w_id = NextTileDictId();
    TileView btile = make_dict_tile(wdict, {0, 0, 0, 1, 1}, {1, 2, 3, 4, 5}, 1,
                                    w_id, 1, Collation::kNone);
    TileView ptile =
        make_dict_tile(wdict, {0, 1}, {100, 200}, 1, w_id, 1, Collation::kNone);

    auto jc = std::make_shared<OocHashJoinContext>(spec);
    {
      auto probe_src =
          std::make_shared<TileVectorSource>(std::vector<TileView>{ptile});
      OocAdaptiveHashProbeSource probe(jc, probe_src, {});
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      ASSERT_SUCCESS(build.ConsumeTile(&ctx, 0, btile));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      ASSERT_NE(jc->dict_join_index, nullptr);

      ASSERT_TRUE(probe.BindOutputColumns({0, 1}, 4));
      ASSERT_SUCCESS(probe.Open(&ctx));
      ASSIGN_OR_ASSERT_FAIL(bool, mult_ok, probe.PrepareMultiplicity(&ctx));
      ASSERT_TRUE(mult_ok);

      TileArena arena = MakePipelineWireArena();
      TileView tile;
      std::map<std::string, uint64_t> counts;
      if (resume_mid_chain) {
        // Consume 1 of 3 matches for "alpha", leaving *ccur != kNil.
        ASSIGN_OR_ASSERT_FAIL(bool, first,
                              probe.NextTile(&ctx, arena, &tile, 1));
        ASSERT_TRUE(first);
        ASSERT_EQ(tile.Size(), 1U);
        counts[std::string(tile.RowAt(0)[0].value.varchar_value)] += 1;

        PipelineWeights weights;
        arena.Reset();
        tile.Reset();
        ASSIGN_OR_ASSERT_FAIL(
            bool, resumed,
            probe.PullTile(&ctx, std::nullopt, arena, &tile, 16, &weights));
        ASSERT_TRUE(resumed);
        EXPECT_EQ(weights.size, 0U);
        for (uint32_t i = 0; i < tile.Size(); ++i) {
          counts[std::string(tile.RowAt(i)[0].value.varchar_value)] += 1;
        }
      }
      while (true) {
        PipelineWeights weights;
        arena.Reset();
        tile.Reset();
        ASSIGN_OR_ASSERT_FAIL(
            bool, more,
            probe.PullTile(&ctx, std::nullopt, arena, &tile, 16, &weights));
        if (!more) break;
        if (!resume_mid_chain) {
          ASSERT_EQ(weights.size, tile.Size());
        }
        for (uint32_t i = 0; i < tile.Size(); ++i) {
          const uint32_t w = weights.size > 0 ? weights.values[i] : 1U;
          counts[std::string(tile.RowAt(i)[0].value.varchar_value)] += w;
        }
      }

      std::ostringstream exp;
      probe.DumpExplain(exp, 0);
      EXPECT_NE(exp.str().find("dict_join_batches="), std::string::npos)
          << exp.str();
      EXPECT_NE(exp.str().find("dict_join_direct="), std::string::npos)
          << exp.str();
      EXPECT_EQ(counts,
                (std::map<std::string, uint64_t>{{"alpha", 3}, {"beta", 2}}));
    }
    jc.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, DictGroupByOneAndTwoKeyCrossTileNullsSpillAndSqlE2E) {
  auto make_dict_col =
      [](TileArena& arena, const std::vector<std::string>& dict,
         const std::vector<int>& codes, uint64_t dict_id, uint64_t dict_gen,
         Collation coll = Collation::kNone) -> TileColumnView {
    const uint32_t dsz = static_cast<uint32_t>(dict.size());
    auto* slices = arena.AllocTypedPadded<StringSlice>(dsz, false).Value();
    for (uint32_t i = 0; i < dsz; ++i) {
      slices[i] = arena.StoreSlice(dict[i]).Value();
    }
    const uint32_t n = static_cast<uint32_t>(codes.size());
    auto* code_buf = arena.AllocTypedPadded<uint8_t>(n, false).Value();
    uint64_t* null_bm = nullptr;
    uint32_t null_cnt = 0;
    for (uint32_t i = 0; i < n; ++i) {
      if (codes[i] < 0) {
        if (null_bm == nullptr) {
          null_bm = arena.AllocNullBitmap(n, true).Value();
        }
        tile_detail::SetNullBit(null_bm, i);
        code_buf[i] = 0;
        ++null_cnt;
      } else {
        code_buf[i] = static_cast<uint8_t>(codes[i]);
      }
    }
    TileColumnView cv;
    cv.data = code_buf;
    cv.null_bm = null_bm;
    cv.phys_rows = n;
    cv.null_count = null_cnt;
    cv.logical_type = ValueType::kVarChar;
    cv.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
    cv.encoding = TileEncoding::kDict;
    cv.collation = coll;
    cv.meta.dict = TileDictMeta{
        .values = slices,
        .dict_size = dsz,
        .code_bytes = 1,
        .ordered = false,
        .dict_id = dict_id,
        .gen = dict_gen,
    };
    return cv;
  };
  auto make_i64_col = [](TileArena& arena,
                         const std::vector<int64_t>& vals) -> TileColumnView {
    const uint32_t n = static_cast<uint32_t>(vals.size());
    auto* buf = arena.AllocTypedPadded<int64_t>(n, false).Value();
    std::memcpy(buf, vals.data(), n * sizeof(int64_t));
    TileColumnView cv;
    cv.data = buf;
    cv.phys_rows = n;
    cv.logical_type = ValueType::kInt64;
    cv.phys_type = PhysType{.kind = PhysTypeKind::kI64};
    cv.encoding = TileEncoding::kFlat;
    return cv;
  };
  auto row_key_str = [](const Row& r) {
    std::ostringstream oss;
    for (size_t c = 0; c < r.Count(); ++c) {
      if (c > 0) oss << "|";
      oss << r[c];
    }
    return oss.str();
  };
  auto sort_rows = [&](std::vector<Row> rows) {
    std::ranges::sort(rows, [&](const Row& a, const Row& b) {
      return row_key_str(a) < row_key_str(b);
    });
    return rows;
  };

  // 1. 1-key kDict GROUP BY: cross-tile reuse + second dict with duplicate
  //    entries, >7B arena strings, NULLs, and selection vector.
  {
    const Schema in_sc("g1_in", {Column("k", ValueType::kVarChar),
                                 Column("v", ValueType::kInt64)});
    const Schema out_sc("g1_out", {Column("k", ValueType::kVarChar),
                                   Column("cnt", ValueType::kInt64),
                                   Column("s", ValueType::kInt64)});
    auto cnt_e = AggregateExpressionExp(AggregationType::kCount, nullptr);
    auto sum_e =
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
    std::vector<const AggregateExpression*> aggs{
        &cnt_e->AsAggregateExpression(), &sum_e->AsAggregateExpression()};

    OocGroupAggSink sink(in_sc, {ColumnValueExp("k")}, aggs, out_sc);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    TileArena a1(nullptr, TileArenaBilling::kExternallyAccounted);
    const std::vector<std::string> d1{"alpha", "long_arena_string_key_1", "z"};
    const uint64_t did1 = NextTileDictId();
    TileView t1;
    t1.SetColumns(6, {make_dict_col(a1, d1, {0, 1, -1, 0, 2, 1}, did1, 1),
                      make_i64_col(a1, {10, 20, 30, 40, 50, 60})});
    TileView t2;
    t2.SetColumns(4, {make_dict_col(a1, d1, {1, 0, -1, 0}, did1, 1),
                      make_i64_col(a1, {7, 8, 9, 10})});
    // Different dict with duplicate entries ("alpha" at 0 and 2) + selection.
    const std::vector<std::string> d2{"alpha", "long_arena_string_key_1",
                                      "alpha", "fresh_key_extra_long"};
    const uint64_t did2 = NextTileDictId();
    TileView t3;
    t3.SetColumns(5, {make_dict_col(a1, d2, {2, 3, 0, 1, -1}, did2, 1),
                      make_i64_col(a1, {100, 200, 300, 400, 500})});
    std::array<uint32_t, 4> sel{0, 1, 2, 4};  // skips row 3 (code 1, v=400)
    t3.SetSelection(sel.data(), static_cast<uint32_t>(sel.size()));

    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, t1));
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, t2));
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, t3));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<Row> got;
    DataChunk batch;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &batch, 64));
      if (!more) break;
      for (size_t r = 0; r < batch.Size(); ++r) got.push_back(batch.RowAt(r));
    }
    std::ostringstream exp;
    sink.DumpExplain(exp, 0);

    EXPECT_NE(exp.str().find("dict_groupby_rows=14"), std::string::npos)
        << exp.str();
    const std::vector<Row> expected{
        Row({Value(), Value(int64_t{3}), Value(int64_t{539})}),
        Row({Value(std::string("alpha")), Value(int64_t{6}),
             Value(int64_t{468})}),
        Row({Value(std::string("fresh_key_extra_long")), Value(int64_t{1}),
             Value(int64_t{200})}),
        Row({Value(std::string("long_arena_string_key_1")), Value(int64_t{3}),
             Value(int64_t{87})}),
        Row({Value(std::string("z")), Value(int64_t{1}), Value(int64_t{50})}),
    };
    EXPECT_EQ(sort_rows(got), sort_rows(expected));
  }

  // 2. 2-key kDict GROUP BY (TPC-H Q1 shape) + NULLs + cross-tile reuse.
  {
    const Schema in_sc("g2_in", {Column("flag", ValueType::kVarChar),
                                 Column("st", ValueType::kVarChar),
                                 Column("v", ValueType::kInt64)});
    const Schema out_sc(
        "g2_out",
        {Column("flag", ValueType::kVarChar), Column("st", ValueType::kVarChar),
         Column("cnt", ValueType::kInt64), Column("s", ValueType::kInt64)});
    auto cnt_e = AggregateExpressionExp(AggregationType::kCount, nullptr);
    auto sum_e =
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
    std::vector<const AggregateExpression*> aggs{
        &cnt_e->AsAggregateExpression(), &sum_e->AsAggregateExpression()};

    OocGroupAggSink sink(in_sc, {ColumnValueExp("flag"), ColumnValueExp("st")},
                         aggs, out_sc);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    TileArena a(nullptr, TileArenaBilling::kExternallyAccounted);
    const std::vector<std::string> df{"A", "N", "R"};
    const std::vector<std::string> ds{"F", "O"};
    const uint64_t df_id = NextTileDictId();
    const uint64_t ds_id = NextTileDictId();
    TileView t1;
    t1.SetColumns(6, {make_dict_col(a, df, {0, 1, 1, -1, 2, 0}, df_id, 1),
                      make_dict_col(a, ds, {0, 1, 0, 1, 0, -1}, ds_id, 1),
                      make_i64_col(a, {1, 2, 3, 4, 5, 6})});
    TileView t2;
    t2.SetColumns(3, {make_dict_col(a, df, {0, -1, 1}, df_id, 1),
                      make_dict_col(a, ds, {0, 1, 1}, ds_id, 1),
                      make_i64_col(a, {10, 20, 30})});

    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, t1));
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, t2));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<Row> got;
    DataChunk batch;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &batch, 64));
      if (!more) break;
      for (size_t r = 0; r < batch.Size(); ++r) got.push_back(batch.RowAt(r));
    }
    std::ostringstream exp;
    sink.DumpExplain(exp, 0);

    EXPECT_NE(exp.str().find("dict_groupby_rows=9"), std::string::npos)
        << exp.str();
    const std::vector<Row> expected{
        Row({Value(), Value(std::string("O")), Value(int64_t{2}),
             Value(int64_t{24})}),
        Row({Value(std::string("A")), Value(), Value(int64_t{1}),
             Value(int64_t{6})}),
        Row({Value(std::string("A")), Value(std::string("F")),
             Value(int64_t{2}), Value(int64_t{11})}),
        Row({Value(std::string("N")), Value(std::string("F")),
             Value(int64_t{1}), Value(int64_t{3})}),
        Row({Value(std::string("N")), Value(std::string("O")),
             Value(int64_t{2}), Value(int64_t{32})}),
        Row({Value(std::string("R")), Value(std::string("F")),
             Value(int64_t{1}), Value(int64_t{5})}),
    };
    EXPECT_EQ(sort_rows(got), sort_rows(expected));
  }

  // 3. Corrupt out-of-range dict code fails closed with kCorrupt.
  {
    const Schema in_sc("g_bad_in", {Column("k", ValueType::kVarChar),
                                    Column("v", ValueType::kInt64)});
    const Schema out_sc("g_bad_out", {Column("k", ValueType::kVarChar),
                                      Column("cnt", ValueType::kInt64)});
    auto cnt_e = AggregateExpressionExp(AggregationType::kCount, nullptr);
    std::vector<const AggregateExpression*> aggs{
        &cnt_e->AsAggregateExpression()};

    OocGroupAggSink sink(in_sc, {ColumnValueExp("k")}, aggs, out_sc);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    TileArena a(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView bad;
    bad.SetColumns(
        2, {make_dict_col(a, {"ok0", "ok1"}, {0, 99}, NextTileDictId(), 1),
            make_i64_col(a, {1, 2})});

    const Status st = sink.ConsumeTile(&ctx, 0, bad);

    EXPECT_EQ(st.GetCode(), StatusCode::kCorrupt);
  }

  // 4. Forced mid-tile spill invalidates dict cache and stays exact.
  {
    const Schema in_sc("g_sp_in", {Column("k", ValueType::kVarChar),
                                   Column("v", ValueType::kInt64)});
    const Schema out_sc("g_sp_out", {Column("k", ValueType::kVarChar),
                                     Column("cnt", ValueType::kInt64),
                                     Column("s", ValueType::kInt64)});
    auto cnt_e = AggregateExpressionExp(AggregationType::kCount, nullptr);
    auto sum_e =
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
    std::vector<const AggregateExpression*> aggs{
        &cnt_e->AsAggregateExpression(), &sum_e->AsAggregateExpression()};

    const ScopeExit reset_knobs(
        []() noexcept { ProcessMemoryBudget::Global().ResetTestKnobs(); });
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(size_t{4} << 10);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);

    OocGroupAggSink sink(in_sc, {ColumnValueExp("k")}, aggs, out_sc);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    TileArena a(nullptr, TileArenaBilling::kExternallyAccounted);
    std::vector<std::string> dict;
    dict.reserve(40);
    for (int i = 0; i < 40; ++i) {
      dict.push_back("spill_dict_key_padding_" + std::to_string(i));
    }
    std::vector<int> codes;
    std::vector<int64_t> vals;
    for (int r = 0; r < 200; ++r) {
      codes.push_back(r % 40);
      vals.push_back(r + 1);
    }
    TileView tile;
    tile.SetColumns(200, {make_dict_col(a, dict, codes, NextTileDictId(), 1),
                          make_i64_col(a, vals)});

    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<Row> got;
    DataChunk batch;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &batch, 64));
      if (!more) break;
      for (size_t r = 0; r < batch.Size(); ++r) got.push_back(batch.RowAt(r));
    }

    EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    ASSERT_EQ(got.size(), 40U);
    int64_t total_cnt = 0;
    int64_t total_sum = 0;
    for (const Row& r : got) {
      EXPECT_EQ(r[1], Value(int64_t{5}));
      total_cnt += r[1].value.int_value;
      total_sum += r[2].value.int_value;
    }
    EXPECT_EQ(total_cnt, 200);
    EXPECT_EQ(total_sum, 20100);
  }

  // 5. Real-SQL E2E over TLCS/LSTableStore: 1-key and 2-key (Q1-shape) GROUP BY
  //    fire dict_groupby_rows=, and und:ci collation still folds accurately.
  {
    const std::string db_name = "c11_dict_gb_sql_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    const ScopeExit cleanup([&] {
      if (db != nullptr) db->DeleteAll();
    });
    auto exec_sql = [&](TransactionContext& tx,
                        const std::string& sql) -> StatusOr<std::vector<Row>> {
      ASSIGN_OR_RETURN(QueryResult, res, SqlEngine(*db).Execute(tx, sql));
      std::vector<Row> rows = res.Collect();
      RETURN_IF_FAIL(res.GetStatus());
      return rows;
    };
    {
      TransactionContext tx = db->BeginContext();
      Column ci_col("ci_tag", ValueType::kVarChar);
      ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
      const Schema sc("c11_lines", {Column("flag", ValueType::kVarChar),
                                    Column("status", ValueType::kVarChar),
                                    ci_col, Column("amt", ValueType::kInt64)});
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
      static constexpr std::array<const char*, 3> kFlags{"A", "N", "R"};
      static constexpr std::array<const char*, 2> kStatuses{"F", "O"};
      static constexpr std::array<const char*, 4> kCiTags{"Red", "RED", "blue",
                                                          "BLUE"};
      for (int i = 0; i < 600; ++i) {
        Value f = (i % 50 == 0) ? Value() : Value(std::string(kFlags[i % 3]));
        Value s =
            (i % 75 == 0) ? Value() : Value(std::string(kStatuses[i % 2]));
        Value ci = Value(std::string(kCiTags[i % 4]));
        ASSERT_SUCCESS(
            tbl.Insert(tx.txn_, Row({std::move(f), std::move(s), std::move(ci),
                                     Value(int64_t{i + 1})}))
                .GetStatus());
      }
      ASSERT_SUCCESS(tx.PreCommit());
    }

    const std::string q1 =
        "SELECT flag, COUNT(*), SUM(amt) FROM c11_lines GROUP BY flag;";
    const std::string q2 =
        "SELECT flag, status, COUNT(*), SUM(amt) FROM c11_lines "
        "GROUP BY flag, status;";
    const std::string q_ci =
        "SELECT LOWER(ci_tag), COUNT(*), SUM(amt) FROM c11_lines "
        "GROUP BY ci_tag;";
    std::vector<Row> heap1;
    std::vector<Row> heap2;
    std::vector<Row> heap_ci;
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r1, exec_sql(tx, q1));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r2, exec_sql(tx, q2));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rci, exec_sql(tx, q_ci));
      heap1 = std::move(r1);
      heap2 = std::move(r2);
      heap_ci = std::move(rci);
      ASSERT_SUCCESS(tx.Abort());
    }
    {
      TransactionContext c = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(c, "c11_lines"));
      ASSERT_SUCCESS(c.PreCommit());
    }
    db.reset();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(db_name));
    db = std::move(reopened);
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r1, exec_sql(tx, q1));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r2, exec_sql(tx, q2));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rci, exec_sql(tx, q_ci));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, e1,
                            exec_sql(tx, "EXPLAIN ANALYZE " + q1));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, e2,
                            exec_sql(tx, "EXPLAIN ANALYZE " + q2));
      ASSERT_SUCCESS(tx.Abort());

      EXPECT_EQ(sort_rows(r1), sort_rows(heap1));
      EXPECT_EQ(sort_rows(r2), sort_rows(heap2));
      EXPECT_EQ(sort_rows(rci), sort_rows(heap_ci));
      ASSERT_EQ(rci.size(), 2U);
      auto join_plan = [](const std::vector<Row>& rows) {
        std::string plan;
        for (const Row& r : rows) {
          if (r.Count() > 0 && r[0].type == ValueType::kVarChar) {
            plan += r[0].value.varchar_value;
            plan += "\n";
          }
        }
        return plan;
      };
      const std::string p1 = join_plan(e1);
      const std::string p2 = join_plan(e2);
      EXPECT_NE(p1.find("dict_groupby_rows="), std::string::npos) << p1;
      EXPECT_NE(p2.find("dict_groupby_rows="), std::string::npos) << p2;
    }
  }
}

TEST(PipelineP3aTest, FastLanesPackedScanFilterAlignedUnalignedTailAndSqlE2E) {
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "4");
  ScopedEnvVar encoding("TINYLAMB_FORCE_SCHEME", "FOR_BP");
  ScopedEnvVar mapping("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "16777216");
  const std::string db_name = "fastlanes_scan_e2e_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) db->DeleteAll();
  });
  const Schema schema(
      "fl_t", {Column("k", ValueType::kInt64), Column("b", ValueType::kInt64),
               Column("v", ValueType::kInt64)});
  // 2 full 1024-value FastLanes tiles + 452-row scalar tail, mixing pow2 and
  // non-pow2 FOR_BP bit widths plus NULLs.
  constexpr int64_t kRows = 2500;
  std::vector<Row> heap_filtered;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      const bool k_null = (i % 61 == 0);
      const bool b_null = (i % 97 == 0);
      const int64_t k = 1000 + ((i * 73) % 500);
      const int64_t b = -200 + ((i * 37) % 1000);
      const Row row({k_null ? Value() : Value(k), b_null ? Value() : Value(b),
                     Value(i + 1)});
      ASSERT_SUCCESS(table.Insert(tx.txn_, row).GetStatus());
      if (!k_null && !b_null && (k + b) > 1400) {
        heap_filtered.push_back(row);
      }
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "fl_t"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "fl_t"));
  const auto store =
      GetOrBuildLSTableStore(reader.txn_, table, true, nullptr, false);
  ASSERT_NE(store, nullptr);
  ASSERT_EQ(store->blocks.size(), 1U);
  const auto& kcol = store->blocks[0].columns[0];
  const auto& bcol = store->blocks[0].columns[1];
  const auto v0 = FindPaxPackedView(kcol.pax_native_bytes, 0);
  const auto v1 = FindPaxPackedView(kcol.pax_native_bytes, 1024);
  const auto v2 = FindPaxPackedView(kcol.pax_native_bytes, 2048);
  const auto bv0 = FindPaxPackedView(bcol.pax_native_bytes, 0);
  ASSERT_TRUE(v0 && v1 && v2 && bv0);
  EXPECT_TRUE(v0->fastlanes);
  EXPECT_TRUE(v1->fastlanes);
  EXPECT_FALSE(v2->fastlanes);
  EXPECT_TRUE(bv0->fastlanes);

  using enum BinaryOperation;
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("k"), kAdd, ColumnValueExp("b")),
      kGreaterThan, ConstantValueExp(Value(int64_t{1400})));

  for (const size_t batch_rows : {size_t{37}, size_t{1024}}) {
    auto filter = relational_detail::CompileScanFilter(
        {pred}, schema, nullptr, /*compile_residual=*/false);
    PipelineContext ctx(&reader, QueryMemoryGrant{});
    ParallelTableScanSource scan(&table, schema);
    scan.SetRowFilter({pred}, std::move(filter), {});
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::vector<Row> got;
    DataChunk batch;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunk(scan, &ctx, &batch, batch_rows));
      if (!more) break;
      for (size_t r = 0; r < batch.Size(); ++r) {
        got.push_back(batch.RowAt(r));
      }
    }

    EXPECT_EQ(got, heap_filtered) << "batch_rows=" << batch_rows;
    if (StageEvalEnabled() && JitInt64Kernels::Available()) {
      EXPECT_GT(ctx.lamb_for_jit_batches.load(), 0U)
          << "batch_rows=" << batch_rows;
    }
  }

  // Real-SQL E2E through SqlEngine on the compacted v5 FastLanes TLCS table.
  int64_t expected_sum = 0;
  for (const Row& r : heap_filtered) {
    expected_sum += r[2].AsInt64();
  }
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, res,
      SqlEngine(*db).Execute(
          reader, "SELECT COUNT(*), SUM(v) FROM fl_t WHERE k + b > 1400;"));
  const std::vector<Row> sql_rows = res.Collect();
  ASSERT_SUCCESS(res.GetStatus());
  ASSERT_SUCCESS(reader.Abort());

  ASSERT_EQ(sql_rows.size(), 1U);
  EXPECT_EQ(sql_rows[0][0], Value(static_cast<int64_t>(heap_filtered.size())));
  EXPECT_EQ(sql_rows[0][1], Value(expected_sum));
}

TEST(PipelineP3aTest, SelfJoinCompactTlcsFiresDirectDictCodeCompare) {
  const std::string db_name = "c7_self_join_direct_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) db->DeleteAll();
  });
  auto exec_sql = [&](TransactionContext& tx,
                      const std::string& sql) -> StatusOr<std::vector<Row>> {
    ASSIGN_OR_RETURN(QueryResult, res, SqlEngine(*db).Execute(tx, sql));
    std::vector<Row> out = res.Collect();
    RETURN_IF_FAIL(res.GetStatus());
    return out;
  };
  auto join_plan = [](const std::vector<Row>& rows) {
    std::string plan;
    for (const Row& r : rows) {
      if (r.Count() > 0 && r[0].type == ValueType::kVarChar) {
        plan += r[0].value.varchar_value;
        plan += "\n";
      }
    }
    return plan;
  };

  {
    TransactionContext tx = db->BeginContext();
    ASSERT_SUCCESS(exec_sql(tx, "CREATE TABLE sj_dict(code STRING, v INT64);")
                       .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(tx, "sj_dict"));
    for (int i = 0; i < 180; ++i) {
      Value code =
          (i % 17 == 0) ? Value() : Value("grp_" + std::to_string(i % 12));
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({std::move(code), Value(int64_t{i + 1})}))
              .GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }

  const std::string q_inner =
      "SELECT a.code, COUNT(*), SUM(a.v + b.v) "
      "FROM sj_dict a JOIN sj_dict b ON a.code = b.code "
      "GROUP BY a.code ORDER BY a.code;";
  const std::string q_left =
      "SELECT a.code, COUNT(*), SUM(COALESCE(b.v, 0)) "
      "FROM sj_dict a LEFT JOIN sj_dict b ON a.code = b.code "
      "GROUP BY a.code ORDER BY a.code;";

  std::vector<Row> heap_inner;
  std::vector<Row> heap_left;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r1, exec_sql(tx, q_inner));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, r2, exec_sql(tx, q_left));
    heap_inner = std::move(r1);
    heap_left = std::move(r2);
    ASSERT_SUCCESS(tx.Abort());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "sj_dict"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, tlcs_inner, exec_sql(tx, q_inner));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, tlcs_left, exec_sql(tx, q_left));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, exp_inner,
                          exec_sql(tx, "EXPLAIN ANALYZE " + q_inner));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, exp_left,
                          exec_sql(tx, "EXPLAIN ANALYZE " + q_left));
    ASSERT_SUCCESS(tx.Abort());

    EXPECT_EQ(tlcs_inner, heap_inner);
    EXPECT_EQ(tlcs_left, heap_left);
    const std::string plan_inner = join_plan(exp_inner);
    const std::string plan_left = join_plan(exp_left);
    EXPECT_NE(plan_inner.find("dict_join_direct="), std::string::npos)
        << plan_inner;
    EXPECT_NE(plan_left.find("dict_join_direct="), std::string::npos)
        << plan_left;
  }
}

TEST(PipelineP3aTest,
     PaxRleScanEmitsTileRleWithRunIdAndOocGroupAggConsumesRuns) {
  ScopedEnvVar encoding("TINYLAMB_FORCE_SCHEME", "RLE");
  ScopedEnvVar mapping("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "16777216");
  const std::string db_name = "c3_rle_runid_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) db->DeleteAll();
  });
  const Schema schema(
      "rle_t", {Column("x", ValueType::kInt64), Column("d", ValueType::kDate)});
  constexpr int64_t kRows = 1024;
  int64_t expected_sum = 0;
  int64_t expected_min = std::numeric_limits<int64_t>::max();
  int64_t expected_max = std::numeric_limits<int64_t>::min();
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t v = (i / 128) * 100 - 200;
      const int64_t dt = 18000 + (i / 256);
      ASSERT_SUCCESS(
          table.Insert(tx.txn_, Row({Value(v), Value::DateFromDays(dt)}))
              .GetStatus());
      expected_sum += v;
      expected_min = std::min(expected_min, v);
      expected_max = std::max(expected_max, v);
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "rle_t"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "rle_t"));
  PipelineContext ctx(&reader, QueryMemoryGrant{});
  ParallelTableScanSource scan(&table, schema);
  ASSERT_SUCCESS(scan.Open(&ctx));

  const Schema out_sc(
      "out", {Column("cnt", ValueType::kInt64), Column("s", ValueType::kInt64),
              Column("mn", ValueType::kInt64), Column("mx", ValueType::kInt64),
              Column("dmx", ValueType::kDate)});
  auto cnt_e =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("x"));
  auto sum_e =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"));
  auto min_e =
      AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("x"));
  auto max_e =
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("x"));
  auto dmax_e =
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("d"));
  OocGroupAggSink agg(
      schema, {},
      {&cnt_e->AsAggregateExpression(), &sum_e->AsAggregateExpression(),
       &min_e->AsAggregateExpression(), &max_e->AsAggregateExpression(),
       &dmax_e->AsAggregateExpression()},
      out_sc);
  ASSERT_SUCCESS(agg.Init(&ctx, 1));

  TileArena arena = MakePipelineWireArena();
  TileView tile;
  bool saw_rle_with_run_id = false;
  while (true) {
    arena.Reset();
    tile.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 512));
    if (!more) break;
    if (tile.Col(0).encoding == TileEncoding::kRle) {
      EXPECT_NE(tile.Col(0).meta.rle.run_id, 0U);
      EXPECT_LE(tile.Col(0).meta.rle.run_count, 8U);
      saw_rle_with_run_id = true;
    }
    ASSERT_SUCCESS(agg.ConsumeTile(&ctx, 0, tile));
  }
  ASSERT_SUCCESS(agg.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        agg.Finalize(&ctx));
  ASSERT_SUCCESS(out_src->Open(&ctx));
  DataChunk batch;
  ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*out_src, &ctx, &batch, 8));
  ASSERT_SUCCESS(reader.Abort());

  EXPECT_TRUE(saw_rle_with_run_id);
  ASSERT_TRUE(got);
  ASSERT_EQ(batch.Size(), 1U);
  const Row res = batch.RowAt(0);
  EXPECT_EQ(res[0], Value(kRows));
  EXPECT_EQ(res[1], Value(expected_sum));
  EXPECT_EQ(res[2], Value(expected_min));
  EXPECT_EQ(res[3], Value(expected_max));
  EXPECT_EQ(res[4], Value::DateFromDays(18003));
}

TEST(PipelineP3aTest,
     RleRunIdDistinctAcrossSlicesAndCacheValidatesNullBitmapAndPhysRows) {
  ScopedEnvVar encoding("TINYLAMB_FORCE_SCHEME", "RLE");
  ScopedEnvVar mapping("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "16777216");
  const std::string db_name = "c3_rle_slices_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) db->DeleteAll();
  });
  const Schema schema("rle_s", {Column("x", ValueType::kInt64)});
  // Two 1024-row slices with identical run_count==2 but distinct run lengths:
  // [0, 1024): 100x(10) + 924x(20)
  // [1024, 2048): 900x(10) + 124x(20)
  constexpr int64_t kRows = 2048;
  int64_t expected_sum = 0;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t v =
          (i < 100 || (i >= 1024 && i < 1924)) ? int64_t{10} : int64_t{20};
      expected_sum += v;
      ASSERT_SUCCESS(table.Insert(tx.txn_, Row({Value(v)})).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "rle_s"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "rle_s"));
  PipelineContext ctx(&reader, QueryMemoryGrant{});
  ParallelTableScanSource scan(&table, schema);
  ASSERT_SUCCESS(scan.Open(&ctx));
  const Schema out_schema("out", {Column("cnt", ValueType::kInt64),
                                  Column("s", ValueType::kInt64)});
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kCount,
                             ColumnValueExp(ColumnName("rle_s", "x"))),
      AggregateExpressionExp(AggregationType::kSum,
                             ColumnValueExp(ColumnName("rle_s", "x")))};
  OocGroupAggSink agg(schema, {}, aggs, out_schema);
  ASSERT_SUCCESS(agg.Init(&ctx, 1));
  TileArena arena = MakePipelineWireArena();
  TileView tile;
  std::vector<uint64_t> run_ids;
  while (true) {
    arena.Reset();
    tile.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 1024));
    if (!more) break;
    if (tile.Col(0).encoding == TileEncoding::kRle) {
      EXPECT_NE(tile.Col(0).meta.rle.run_id, 0U);
      run_ids.push_back(tile.Col(0).meta.rle.run_id);
    }
    ASSERT_SUCCESS(agg.ConsumeTile(&ctx, 0, tile));
  }
  ASSERT_SUCCESS(agg.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        agg.Finalize(&ctx));
  ASSERT_SUCCESS(out_src->Open(&ctx));
  DataChunk batch;
  ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*out_src, &ctx, &batch, 8));

  ASSERT_GE(run_ids.size(), 2U);
  for (size_t i = 0; i < run_ids.size(); ++i) {
    for (size_t j = i + 1; j < run_ids.size(); ++j) {
      EXPECT_NE(run_ids[i], run_ids[j]);
    }
  }
  ASSERT_TRUE(got);
  ASSERT_EQ(batch.Size(), 1U);
  EXPECT_EQ(batch.RowAt(0)[0], Value(kRows));
  EXPECT_EQ(batch.RowAt(0)[1], Value(expected_sum));

  // Direct cache-key validation: two hand-crafted RLE tiles sharing the SAME
  // run_id, run_count, and even the same run_null_bm pointer address, but
  // differing in run_null_bm contents / phys_rows must never reuse stale lens
  // or non_null_rows.
  OocGroupAggSink null_agg(schema, {}, aggs, out_schema);
  ASSERT_SUCCESS(null_agg.Init(&ctx, 1));
  alignas(64) std::array<int64_t, 2> vals1{10, 20};
  alignas(64) std::array<uint32_t, 2> ends1{3, 10};
  alignas(64) std::array<uint64_t, 1> run_null_bm{0ULL};
  alignas(64) std::array<uint64_t, 1> row_null_bm{0ULL};
  auto make_rle_tile = [&](uint32_t phys_rows, const uint32_t* ends_ptr,
                           const uint64_t* run_null_ptr) -> TileView {
    uint32_t null_rows = 0;
    row_null_bm[0] = 0ULL;
    if (run_null_ptr != nullptr) {
      uint32_t prev = 0;
      for (uint32_t r = 0; r < 2; ++r) {
        if (((run_null_ptr[0] >> r) & 1ULL) != 0ULL) {
          for (uint32_t row = prev; row < ends_ptr[r]; ++row) {
            row_null_bm[0] |= (uint64_t{1} << row);
          }
          null_rows += ends_ptr[r] - prev;
        }
        prev = ends_ptr[r];
      }
    }
    TileColumnView cv;
    cv.data = vals1.data();
    cv.null_bm = null_rows > 0 ? row_null_bm.data() : nullptr;
    cv.phys_rows = phys_rows;
    cv.null_count = null_rows;
    cv.logical_type = ValueType::kInt64;
    cv.phys_type = PhysType::FromLogical(ValueType::kInt64, false);
    cv.encoding = TileEncoding::kRle;
    cv.repr = {.alias_set = ReprFacts::kUnknownAliasSet,
               .alignment = 64,
               .tail_padding_bytes = 0,
               .slice_zero_padded = false};
    cv.meta.rle = {.run_ends = ends_ptr,
                   .run_null_bm = null_rows > 0 ? run_null_ptr : nullptr,
                   .run_count = 2,
                   .run_id = 99999ULL};
    TileView tv;
    tv.SetColumns(phys_rows, {cv});
    EXPECT_TRUE(tv.Valid());
    return tv;
  };
  // Tile 1: 10 rows, run 0 (3x10), run 1 (7x20) -> count=10, sum=170.
  ASSERT_SUCCESS(
      null_agg.ConsumeTile(&ctx, 0, make_rle_tile(10, ends1.data(), nullptr)));
  // Tile 2: same run_id=99999, same ends1, run 1 now NULL -> count+=3, sum+=30.
  run_null_bm[0] = uint64_t{1} << 1U;
  ASSERT_SUCCESS(null_agg.ConsumeTile(
      &ctx, 0, make_rle_tile(10, ends1.data(), run_null_bm.data())));
  // Tile 3: same run_id=99999, same run_null_bm pointer mutated to run 0 NULL,
  // different phys_rows=12 (ends={5, 12}) -> count+=7, sum+=140.
  ends1 = {5, 12};
  run_null_bm[0] = uint64_t{1} << 0U;
  ASSERT_SUCCESS(null_agg.ConsumeTile(
      &ctx, 0, make_rle_tile(12, ends1.data(), run_null_bm.data())));
  ASSERT_SUCCESS(null_agg.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, null_out,
                        null_agg.Finalize(&ctx));
  ASSERT_SUCCESS(null_out->Open(&ctx));
  DataChunk null_batch;
  ASSIGN_OR_ASSERT_FAIL(bool, got_null,
                        TestNextChunk(*null_out, &ctx, &null_batch, 8));
  ASSERT_SUCCESS(reader.Abort());

  ASSERT_TRUE(got_null);
  ASSERT_EQ(null_batch.Size(), 1U);
  EXPECT_EQ(null_batch.RowAt(0)[0], Value(int64_t{10 + 3 + 7}));
  EXPECT_EQ(null_batch.RowAt(0)[1], Value(int64_t{170 + 30 + 140}));
}

TEST(PipelineP3aTest,
     PagedTlcsScanZeroCopyBufferPinSurvivesCacheEvictionAndSqlE2E) {
  const std::string db_name = "c6_tlcs_pin_evict_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) db->DeleteAll();
  });
  const Schema schema("c6_t", {Column("id", ValueType::kInt64),
                               Column("tag", ValueType::kVarChar),
                               Column("payload", ValueType::kVarChar),
                               Column("val", ValueType::kDouble)});
  std::vector<Row> expected;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < 600; ++i) {
      Value tag = (i % 23 == 0)
                      ? Value()
                      : Value("dict_tag_long_value_" + std::to_string(i % 8));
      Value payload =
          (i % 31 == 0) ? Value()
                        : Value("borrowed_payload_string_over_12_bytes_" +
                                std::to_string(i) + "_" + std::string(24, 'x'));
      Value val = (i % 19 == 0) ? Value() : Value(static_cast<double>(i) * 1.5);
      Row row({Value(i), std::move(tag), std::move(payload), std::move(val)});
      ASSERT_SUCCESS(table.Insert(tx.txn_, row).GetStatus());
      expected.push_back(std::move(row));
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "c6_t"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();

  // Force paged TlcsFile mode (above mmap limit) so ParallelTableScanSource
  // exercises C6 TlcsFile::PinBlockColumn + BufferPin zero-copy lifetime.
  ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "c6_t"));
  const auto tlcs = table.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_TRUE(tlcs->IsPaged());

  PipelineContext ctx(&reader, QueryMemoryGrant{});
  ParallelTableScanSource scan(&table, schema);
  scan.SetCapturePositions(false);
  ASSERT_SUCCESS(scan.Open(&ctx));
  std::ostringstream exp;
  scan.DumpExplain(exp, 0);
  EXPECT_NE(exp.str().find("tlcs_pin=true"), std::string::npos) << exp.str();

  // Pull tiles, aggressively evict the TLCS decoded cache while holding each
  // TileView, and verify borrowed strings/dicts/ints remain 100% intact.
  TileArena arena = MakePipelineWireArena();
  TileView tile;
  std::vector<Row> got;
  size_t tiles_seen = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 128));
    if (!more) break;
    ++tiles_seen;
    EXPECT_TRUE(tile.Valid());
    // Up to one pin per column plus one shared pin for block-level ZoneMaps.
    EXPECT_LE(tile.Pins().size(), schema.ColumnCount() + 1U);
    (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      got.push_back(tile.RowAt(r));
    }
  }
  EXPECT_GT(tiles_seen, 0U);
  EXPECT_EQ(got, expected);

  // Real-SQL E2E on the paged TlcsFile.
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, res,
      SqlEngine(*db).Execute(
          reader, "SELECT COUNT(*), SUM(id), COUNT(payload) FROM c6_t;"));
  const std::vector<Row> sql_rows = res.Collect();
  ASSERT_SUCCESS(res.GetStatus());
  ASSERT_SUCCESS(reader.Abort());

  ASSERT_EQ(sql_rows.size(), 1U);
  EXPECT_EQ(sql_rows[0][0], Value(int64_t{600}));
  EXPECT_EQ(sql_rows[0][1], Value(int64_t{179700}));
  int64_t non_null_payloads = 0;
  for (const Row& r : expected) {
    if (!r[2].IsNull()) ++non_null_payloads;
  }
  EXPECT_EQ(sql_rows[0][2], Value(non_null_payloads));
}

TEST(PipelineP3aTest, PinnedTlcsVarcharRejectsMalformedDictAndFlatBounds) {
  TileArena arena = MakePipelineWireArena();
  StringSlice* slices = nullptr;

  // 1) dict_encoded with null dict and null fallback.
  TlcsFile::DecodedColumnChunk c_nodict;
  c_nodict.type = ValueType::kVarChar;
  c_nodict.dict_encoded = true;
  c_nodict.dict_codes = {0, 0};
  EXPECT_EQ(ParallelTableScanSource::BuildPinnedVarcharSlicesForTest(
                c_nodict, nullptr, 0, 2, nullptr, arena, &slices),
            Status::kCorrupt);

  // 2) dict_encoded with short dict_codes.
  LSTableColumnDictionary dict;
  dict.entries = {"alpha", "beta_long_string_over_12"};
  TlcsFile::DecodedColumnChunk c_short_codes;
  c_short_codes.type = ValueType::kVarChar;
  c_short_codes.dict_encoded = true;
  c_short_codes.dict = &dict;
  c_short_codes.dict_codes = {0};
  EXPECT_EQ(ParallelTableScanSource::BuildPinnedVarcharSlicesForTest(
                c_short_codes, nullptr, 0, 2, nullptr, arena, &slices),
            Status::kCorrupt);

  // 3) dict_encoded with out-of-range code (fallback dict used when
  // chunk.dict==nullptr).
  TlcsFile::DecodedColumnChunk c_oob_code;
  c_oob_code.type = ValueType::kVarChar;
  c_oob_code.dict_encoded = true;
  c_oob_code.dict_codes = {0, 2};
  EXPECT_EQ(ParallelTableScanSource::BuildPinnedVarcharSlicesForTest(
                c_oob_code, &dict, 0, 2, nullptr, arena, &slices),
            Status::kCorrupt);

  // 4) flat VARCHAR with short varchar_ends.
  TlcsFile::DecodedColumnChunk c_short_ends;
  c_short_ends.type = ValueType::kVarChar;
  c_short_ends.varchar_bytes = {'a', 'b', 'c'};
  c_short_ends.varchar_ends = {1};
  EXPECT_EQ(ParallelTableScanSource::BuildPinnedVarcharSlicesForTest(
                c_short_ends, nullptr, 0, 2, nullptr, arena, &slices),
            Status::kCorrupt);

  // 5) flat VARCHAR with non-monotonic end < begin.
  TlcsFile::DecodedColumnChunk c_nonmono;
  c_nonmono.type = ValueType::kVarChar;
  c_nonmono.varchar_bytes = {'a', 'b', 'c'};
  c_nonmono.varchar_ends = {3, 1};
  EXPECT_EQ(ParallelTableScanSource::BuildPinnedVarcharSlicesForTest(
                c_nonmono, nullptr, 0, 2, nullptr, arena, &slices),
            Status::kCorrupt);

  // 6) flat VARCHAR with end > varchar_bytes.size().
  TlcsFile::DecodedColumnChunk c_oob_bytes;
  c_oob_bytes.type = ValueType::kVarChar;
  c_oob_bytes.varchar_bytes = {'a', 'b'};
  c_oob_bytes.varchar_ends = {1, 5};
  EXPECT_EQ(ParallelTableScanSource::BuildPinnedVarcharSlicesForTest(
                c_oob_bytes, nullptr, 0, 2, nullptr, arena, &slices),
            Status::kCorrupt);

  // 7) valid dict fallback (chunk.dict == nullptr, fallback_dict populated).
  TlcsFile::DecodedColumnChunk c_ok_dict;
  c_ok_dict.type = ValueType::kVarChar;
  c_ok_dict.dict_encoded = true;
  c_ok_dict.dict_codes = {0, 1};
  arena.Reset();
  ASSERT_SUCCESS(ParallelTableScanSource::BuildPinnedVarcharSlicesForTest(
      c_ok_dict, &dict, 0, 2, nullptr, arena, &slices));
  ASSERT_NE(slices, nullptr);
  EXPECT_EQ(slices[0].View(), "alpha");
  EXPECT_EQ(slices[1].View(), "beta_long_string_over_12");
}

TEST(PipelineP3aTest,
     CodecAggSummaryPushdownTlcsZeroBlockReadsAndSafetyGuards) {
  const std::string db_name = "c5_tlcs_summary_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    TlcsFile::SetColumnAccessTelemetryEnabledForTest(false);
    if (db != nullptr) db->DeleteAll();
  });
  const Schema schema(
      "c5_t",
      {Column("const_i", ValueType::kInt64), Column("var_i", ValueType::kInt64),
       Column("null_i", ValueType::kInt64),
       Column("all_null_d", ValueType::kDouble),
       Column("all_null_i", ValueType::kInt64),
       Column("d_col", ValueType::kDate), Column("f_col", ValueType::kDouble)});
  constexpr int64_t kRows = 512;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      Value null_i = (i % 7 == 0) ? Value() : Value(i * 3 - 500);
      Row row({Value(int64_t{42}), Value(i - 200), std::move(null_i), Value(),
               Value(), Value::DateFromDays(19000 + (i % 60)),
               Value(static_cast<double>(i - 100) * 0.25)});
      ASSERT_SUCCESS(table.Insert(tx.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "c5_t"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();

  ScopedEnvVar paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  const std::string summary_sql =
      "SELECT COUNT(*), COUNT(const_i), SUM(const_i), MIN(var_i), MAX(var_i), "
      "MIN(null_i), MAX(null_i), COUNT(all_null_d), MIN(all_null_d), "
      "MAX(all_null_d), MIN(d_col), MAX(d_col), MIN(f_col), MAX(f_col) "
      "FROM c5_t;";
  TlcsFile::SetColumnAccessTelemetryEnabledForTest(true);
  TlcsFile::ResetColumnAccessTelemetryForTest();

  TransactionContext reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, exp_res,
      SqlEngine(*db).Execute(reader, "EXPLAIN ANALYZE " + summary_sql));
  const std::vector<Row> exp_rows = exp_res.Collect();
  ASSERT_SUCCESS(exp_res.GetStatus());
  std::string exp_text;
  for (const Row& r : exp_rows) {
    if (r.Count() > 0 && !r[0].IsNull()) {
      exp_text.append(r[0].value.varchar_value);
      exp_text.push_back('\n');
    }
  }
  const TlcsFile::ColumnAccessTelemetry tel =
      TlcsFile::GetColumnAccessTelemetryForTest();
  ASSIGN_OR_ASSERT_FAIL(QueryResult, res,
                        SqlEngine(*db).Execute(reader, summary_sql));
  const std::vector<Row> rows = res.Collect();
  ASSERT_SUCCESS(res.GetStatus());

  EXPECT_NE(exp_text.find("codec_agg_summary=true"), std::string::npos)
      << exp_text;
  uint64_t total_reads = tel.overflow.TotalAccesses();
  for (const auto& c : tel.by_col) {
    total_reads += c.TotalAccesses();
  }
  EXPECT_EQ(total_reads, 0U);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(kRows));
  EXPECT_EQ(rows[0][1], Value(kRows));
  EXPECT_EQ(rows[0][2], Value(int64_t{42} * kRows));
  EXPECT_EQ(rows[0][3], Value(int64_t{-200}));
  EXPECT_EQ(rows[0][4], Value(kRows - 1 - 200));
  EXPECT_EQ(rows[0][5], Value(int64_t{1 * 3 - 500}));
  EXPECT_EQ(rows[0][6], Value(int64_t{510 * 3 - 500}));
  EXPECT_EQ(rows[0][7], Value(int64_t{0}));
  EXPECT_TRUE(rows[0][8].IsNull());
  EXPECT_TRUE(rows[0][9].IsNull());
  EXPECT_EQ(rows[0][10], Value::DateFromDays(19000));
  EXPECT_EQ(rows[0][11], Value::DateFromDays(19059));
  EXPECT_DOUBLE_EQ(rows[0][12].value.double_value, -25.0);
  EXPECT_DOUBLE_EQ(rows[0][13].value.double_value,
                   static_cast<double>(kRows - 1 - 100) * 0.25);

  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, dbl_sum_exp,
      SqlEngine(*db).Execute(reader,
                             "EXPLAIN ANALYZE SELECT SUM(f_col) FROM c5_t;"));
  std::string dbl_sum_exp_text;
  for (const Row& r : dbl_sum_exp.Collect()) {
    if (r.Count() > 0 && !r[0].IsNull()) {
      dbl_sum_exp_text.append(r[0].value.varchar_value);
      dbl_sum_exp_text.push_back('\n');
    }
  }
  ASSERT_SUCCESS(dbl_sum_exp.GetStatus());
  EXPECT_EQ(dbl_sum_exp_text.find("codec_agg_summary=true"), std::string::npos)
      << dbl_sum_exp_text;

  // B4a guard: all-NULL INT64 column encoded as kFor has BlockIntBounds==false;
  // TryExactUnfilteredColumnSummary must fail closed (never infer all-null on
  // false) and SQL must fall back cleanly to exact results.
  {
    ASSIGN_OR_ASSERT_FAIL(Table, c5_ro, db->GetTable(reader, "c5_t"));
    PipelineContext c5_ctx(&reader, QueryMemoryGrant{});
    ParallelTableScanSource c5_scan(&c5_ro, schema);
    EXPECT_FALSE(
        c5_scan
            .TryExactUnfilteredColumnSummary(&c5_ctx, 4, CodecAggKind::kCount)
            .has_value());
    EXPECT_FALSE(
        c5_scan
            .TryExactUnfilteredColumnSummary(&c5_ctx, 4, CodecAggKind::kMinMax)
            .has_value());
    EXPECT_FALSE(
        c5_scan.TryExactUnfilteredColumnSummary(&c5_ctx, 4, CodecAggKind::kSum)
            .has_value());

    // B4b guard: PartialAggMode::kPartial SUM must never emit raw INT64 via
    // TryConsumeExactSourceSummary (while kNone on the same column succeeds).
    auto partial_sum = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp(ColumnName("c5_t", "const_i")));
    partial_sum->SetPartialMode(PartialAggMode::kPartial);
    Schema sum_out("out", {Column("s", ValueType::kInt64)});
    OocGroupAggSink partial_sink(
        schema, {}, std::vector<const AggregateExpression*>{partial_sum.get()},
        sum_out);
    ASSIGN_OR_ASSERT_FAIL(
        std::shared_ptr<PipelineSource>, partial_shortcut,
        partial_sink.TryConsumeExactSourceSummary(&c5_ctx, c5_scan));
    EXPECT_EQ(partial_shortcut, nullptr);

    auto plain_sum = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp(ColumnName("c5_t", "const_i")));
    OocGroupAggSink plain_sink(
        schema, {}, std::vector<const AggregateExpression*>{plain_sum.get()},
        sum_out);
    uint64_t obs_rows = 0;
    ASSIGN_OR_ASSERT_FAIL(
        std::shared_ptr<PipelineSource>, plain_shortcut,
        plain_sink.TryConsumeExactSourceSummary(&c5_ctx, c5_scan, &obs_rows));
    EXPECT_NE(plain_shortcut, nullptr);
    EXPECT_EQ(obs_rows, static_cast<uint64_t>(kRows));
  }
  {
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, null_int_res,
        SqlEngine(*db).Execute(
            reader,
            "SELECT COUNT(all_null_i), MIN(all_null_i), SUM(all_null_i) "
            "FROM c5_t;"));
    const std::vector<Row> null_int_rows = null_int_res.Collect();
    ASSERT_SUCCESS(null_int_res.GetStatus());
    ASSERT_EQ(null_int_rows.size(), 1U);
    EXPECT_EQ(null_int_rows[0][0], Value(int64_t{0}));
    EXPECT_TRUE(null_int_rows[0][1].IsNull());
    EXPECT_TRUE(null_int_rows[0][2].IsNull());
  }
  ASSERT_SUCCESS(reader.Abort());

  {
    TransactionContext rw = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(rw, "c5_t"));
    ASSERT_SUCCESS(
        table
            .Insert(rw.txn_,
                    Row({Value(int64_t{100}), Value(int64_t{999999}),
                         Value(int64_t{888888}), Value(3.5), Value(int64_t{7}),
                         Value::DateFromDays(20000), Value(9999.5)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, mvcc_res,
        SqlEngine(*db).Execute(
            rw, "SELECT MAX(var_i), SUM(const_i), MAX(null_i) FROM c5_t;"));
    const std::vector<Row> mvcc_rows = mvcc_res.Collect();
    ASSERT_SUCCESS(mvcc_res.GetStatus());
    ASSERT_EQ(mvcc_rows.size(), 1U);
    EXPECT_EQ(mvcc_rows[0][0], Value(int64_t{999999}));
    EXPECT_EQ(mvcc_rows[0][1], Value(int64_t{42} * kRows + 100));
    EXPECT_EQ(mvcc_rows[0][2], Value(int64_t{888888}));
    ASSERT_SUCCESS(rw.Abort());
  }

  const Schema guard_schema("c5_guard", {Column("ovf", ValueType::kInt64),
                                         Column("nan_d", ValueType::kDouble)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, gtbl, db->CreateTable(tx, guard_schema));
    for (int i = 0; i < 16; ++i) {
      const double dv = (i == 5) ? std::numeric_limits<double>::quiet_NaN()
                                 : static_cast<double>(i);
      ASSERT_SUCCESS(
          gtbl.Insert(tx.txn_,
                      Row({Value(std::numeric_limits<int64_t>::max() / 2),
                           Value(dv)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "c5_guard"));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext gr = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, nan_exp,
      SqlEngine(*db).Execute(
          gr, "EXPLAIN ANALYZE SELECT MIN(nan_d), MAX(nan_d) FROM c5_guard;"));
  std::string nan_exp_text;
  for (const Row& r : nan_exp.Collect()) {
    if (r.Count() > 0 && !r[0].IsNull()) {
      nan_exp_text.append(r[0].value.varchar_value);
      nan_exp_text.push_back('\n');
    }
  }
  ASSERT_SUCCESS(nan_exp.GetStatus());
  EXPECT_EQ(nan_exp_text.find("codec_agg_summary=true"), std::string::npos)
      << nan_exp_text;
  ASSIGN_OR_ASSERT_FAIL(Table, gtbl_ro, db->GetTable(gr, "c5_guard"));
  PipelineContext gctx(&gr, QueryMemoryGrant{});
  ParallelTableScanSource gscan(&gtbl_ro, guard_schema);
  const auto ovf_sum =
      gscan.TryExactUnfilteredColumnSummary(&gctx, 0, CodecAggKind::kSum);
  ASSERT_TRUE(ovf_sum.has_value());
  EXPECT_TRUE(ovf_sum->has_exact_int_sum);
  EXPECT_GT(ovf_sum->int_sum,
            static_cast<platform::Int128>(std::numeric_limits<int64_t>::max()));
  Expression sum_ovf = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("c5_guard", "ovf")));
  Schema ovf_out("out", {Column("s", ValueType::kInt64)});
  OocGroupAggSink ovf_sink(guard_schema, {}, std::vector<Expression>{sum_ovf},
                           ovf_out);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, ovf_shortcut,
                        ovf_sink.TryConsumeExactSourceSummary(&gctx, gscan));
  EXPECT_EQ(ovf_shortcut, nullptr);
  ASSERT_SUCCESS(gr.Abort());
}

TEST(PipelineP3aTest,
     CodecAggSummaryPushdownResidentPaxSubRegionsAndC11BudgetGate) {
  const std::string db_name = "c5_pax_c11_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) db->DeleteAll();
  });
  const Schema schema("c5_pax", {Column("rle_i", ValueType::kInt64),
                                 Column("dbl_v", ValueType::kDouble)});
  int64_t expected_sum = 0;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(tx, schema));
    for (int i = 0; i < 1024; ++i) {
      const int64_t rv = (i < 300) ? 5 : ((i < 700) ? -2 : 11);
      expected_sum += rv;
      const double dv = static_cast<double>((i % 32) - 10) * 0.5;
      ASSERT_SUCCESS(
          table.Insert(tx.txn_, Row({Value(rv), Value(dv)})).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "c5_pax"));
  const auto warm_store =
      GetOrBuildLSTableStore(reader.txn_, table, /*allow_lazy_build=*/true);
  ASSERT_NE(warm_store, nullptr);

  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, exp_res,
      SqlEngine(*db).Execute(
          reader,
          "EXPLAIN ANALYZE SELECT SUM(rle_i), MIN(dbl_v), MAX(dbl_v) "
          "FROM c5_pax;"));
  std::string exp_text;
  for (const Row& r : exp_res.Collect()) {
    if (r.Count() > 0 && !r[0].IsNull()) {
      exp_text.append(r[0].value.varchar_value);
      exp_text.push_back('\n');
    }
  }
  ASSERT_SUCCESS(exp_res.GetStatus());
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, res,
      SqlEngine(*db).Execute(
          reader, "SELECT SUM(rle_i), MIN(dbl_v), MAX(dbl_v) FROM c5_pax;"));
  const std::vector<Row> rows = res.Collect();
  ASSERT_SUCCESS(res.GetStatus());

  EXPECT_NE(exp_text.find("codec_agg_summary=true"), std::string::npos)
      << exp_text;
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(expected_sum));
  EXPECT_DOUBLE_EQ(rows[0][1].value.double_value, -5.0);
  EXPECT_DOUBLE_EQ(rows[0][2].value.double_value, 10.5);

  const Schema gschema("g", {Column("k", ValueType::kVarChar)});
  const Schema out_schema("out", {Column("k", ValueType::kVarChar),
                                  Column("cnt", ValueType::kInt64)});
  constexpr uint32_t kDictEntries = 16;
  constexpr uint32_t kTileRows = 128;
  TileArena tile_arena = MakePipelineWireArena();
  ASSIGN_OR_ASSERT_FAIL(StringSlice*, dict_vals,
                        tile_arena.AllocTypedPadded<StringSlice>(kDictEntries));
  std::vector<std::string> dict_storage;
  dict_storage.reserve(kDictEntries);
  for (uint32_t i = 0; i < kDictEntries; ++i) {
    dict_storage.push_back("c11_dict_key_entry_" + std::to_string(i));
    dict_vals[i] = StringSlice::MakePointer(
        dict_storage.back().data(),
        static_cast<uint32_t>(dict_storage.back().size()));
  }
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, codes,
                        tile_arena.AllocTypedPadded<uint8_t>(kTileRows));
  for (uint32_t i = 0; i < kTileRows; ++i) {
    codes[i] = static_cast<uint8_t>(i % kDictEntries);
  }
  TileColumnView dict_col;
  dict_col.data = codes;
  dict_col.phys_rows = kTileRows;
  dict_col.logical_type = ValueType::kVarChar;
  dict_col.phys_type = PhysType::FromLogical(ValueType::kVarChar, false);
  dict_col.encoding = TileEncoding::kDict;
  dict_col.repr = {
      .alias_set = ReprFacts::kUnknownAliasSet,
      .alignment = static_cast<uint32_t>(kTileAlignBytes),
      .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
      .slice_zero_padded = false};
  dict_col.meta.dict = {.values = dict_vals,
                        .dict_size = kDictEntries,
                        .code_bytes = 1,
                        .ordered = false,
                        .dict_id = 777,
                        .gen = 1};
  TileView dict_tile;
  dict_tile.SetColumns(kTileRows, {dict_col});
  ASSERT_TRUE(dict_tile.Valid());

  auto run_dict_agg = [&](QueryMemoryGrant grant, std::string* explain_out,
                          std::vector<Row>* rows_out) {
    PipelineContext pctx(&reader, std::move(grant));
    Expression gk = ColumnValueExp(ColumnName("g", "k"));
    Expression cnt = AggregateExpressionExp(AggregationType::kCount,
                                            ColumnValueExp(ColumnName("*")));
    OocGroupAggSink sink(gschema, {gk}, std::vector<Expression>{cnt},
                         out_schema);
    ASSERT_SUCCESS(sink.Init(&pctx, 1));
    ASSERT_SUCCESS(sink.ConsumeTile(&pctx, 0, dict_tile));
    ASSERT_SUCCESS(sink.Combine(&pctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                          sink.Finalize(&pctx));
    std::ostringstream exp;
    sink.DumpExplain(exp, 0);
    *explain_out = exp.str();
    ASSERT_SUCCESS(out_src->Open(&pctx));
    TileArena out_arena = MakePipelineWireArena();
    TileView out_tile;
    while (true) {
      out_arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            out_src->NextTile(&pctx, out_arena, &out_tile, 64));
      if (!more) break;
      for (uint32_t r = 0; r < out_tile.Size(); ++r) {
        rows_out->push_back(out_tile.RowAt(r));
      }
    }
  };

  std::string roomy_explain;
  std::vector<Row> roomy_rows;
  run_dict_agg(QueryMemoryGrant{}, &roomy_explain, &roomy_rows);

  QueryMemoryCoordinator tiny_coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny_grant,
                        tiny_coord.AcquireGrant(64, 64));
  std::string tight_explain;
  std::vector<Row> tight_rows;
  run_dict_agg(std::move(tiny_grant), &tight_explain, &tight_rows);
  ASSERT_SUCCESS(reader.Abort());

  EXPECT_NE(roomy_explain.find("dict_groupby_rows=128"), std::string::npos)
      << roomy_explain;
  EXPECT_EQ(tight_explain.find("dict_groupby_rows="), std::string::npos)
      << tight_explain;
  ASSERT_EQ(roomy_rows.size(), kDictEntries);
  ASSERT_EQ(tight_rows.size(), kDictEntries);
  for (const Row& r : roomy_rows) {
    EXPECT_EQ(r[1], Value(int64_t{kTileRows / kDictEntries}));
  }
  for (const Row& r : tight_rows) {
    EXPECT_EQ(r[1], Value(int64_t{kTileRows / kDictEntries}));
  }
}

TEST(PipelineP3aTest,
     ProjectOpTierC0HandlesDictLutEmitDictFusedFilterErrorReplayAndSqlE2E) {
  ScopedEnvVar disable_jit("TINYLAMB_DISABLE_STAGE_JIT", "1");

  // 1) Standalone ProjectOp over kDict INT64 column runs ExecuteStageTierC0
  //    C4 dictionary LUT and preserves TileEncoding::kDict on output.
  const Schema dschema(
      "d", {Column("k", ValueType::kInt64), Column("p", ValueType::kInt64)});
  constexpr uint32_t kDictEntries = 8;
  constexpr uint32_t kRows = 128;
  TileArena in_arena = MakePipelineWireArena();
  ASSIGN_OR_ASSERT_FAIL(int64_t*, dvals,
                        in_arena.AllocTypedPadded<int64_t>(kDictEntries));
  for (uint32_t i = 0; i < kDictEntries; ++i) {
    dvals[i] = static_cast<int64_t>(i) * 10 - 25;
  }
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, codes,
                        in_arena.AllocTypedPadded<uint8_t>(kRows));
  ASSIGN_OR_ASSERT_FAIL(int64_t*, pass_vals,
                        in_arena.AllocTypedPadded<int64_t>(kRows));
  ASSIGN_OR_ASSERT_FAIL(RowPosition*, pos_arr,
                        in_arena.AllocTypedPadded<RowPosition>(kRows));
  for (uint32_t i = 0; i < kRows; ++i) {
    codes[i] = static_cast<uint8_t>(i % kDictEntries);
    pass_vals[i] = static_cast<int64_t>(i);
    pos_arr[i] = RowPosition(1, static_cast<slot_t>(i));
  }
  TileColumnView dict_col;
  dict_col.data = codes;
  dict_col.phys_rows = kRows;
  dict_col.logical_type = ValueType::kInt64;
  dict_col.phys_type = PhysType::FromLogical(ValueType::kInt64, false);
  dict_col.encoding = TileEncoding::kDict;
  dict_col.repr = {
      .alias_set = ReprFacts::kUnknownAliasSet,
      .alignment = static_cast<uint32_t>(kTileAlignBytes),
      .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
      .slice_zero_padded = false};
  dict_col.meta.dict = {.values = dvals,
                        .dict_size = kDictEntries,
                        .code_bytes = 1,
                        .ordered = true,
                        .dict_id = 4242,
                        .gen = 1};
  TileColumnView pass_col;
  pass_col.data = pass_vals;
  pass_col.phys_rows = kRows;
  pass_col.logical_type = ValueType::kInt64;
  pass_col.phys_type = PhysType::FromLogical(ValueType::kInt64, false);
  pass_col.encoding = TileEncoding::kFlat;
  pass_col.repr = {
      .alias_set = ReprFacts::kUnknownAliasSet,
      .alignment = static_cast<uint32_t>(kTileAlignBytes),
      .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
      .slice_zero_padded = false};
  TileView in_tile;
  in_tile.SetColumns(kRows, {dict_col, pass_col});
  in_tile.SetPositions(pos_arr);
  ASSERT_TRUE(in_tile.Valid());

  Expression mul_add = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("d", "k")),
                          BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{7})));
  ProjectOp proj({NamedExpression("p", ColumnValueExp(ColumnName("d", "p"))),
                  NamedExpression("y", mul_add)},
                 dschema);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_SUCCESS(proj.Open(&ctx));
  TileArena out_arena = MakePipelineWireArena();
  TileView out_tile;
  bool exhausted = false;
  ASSERT_SUCCESS(
      proj.ProcessTile(&ctx, in_tile, out_arena, &out_tile, &exhausted));
  EXPECT_FALSE(exhausted);
  ASSERT_EQ(out_tile.Size(), kRows);
  EXPECT_EQ(out_tile.Col(1).encoding, TileEncoding::kDict);
  EXPECT_TRUE(out_tile.HasPositions());
  for (uint32_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(out_tile.ValueAt(0, i), Value(static_cast<int64_t>(i)));
    EXPECT_EQ(out_tile.ValueAt(1, i),
              Value(dvals[i % kDictEntries] * int64_t{3} + int64_t{7}));
    EXPECT_EQ(out_tile.PositionAt(i), pos_arr[i]);
  }
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(std::memory_order_relaxed), 0U);

  // 2) Fused FilterOp + ProjectOp via Tier C0 (with passthrough + positions
  //    + zero-row filtered batch + tight grant refusal).
  const Expression flt_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("d", "k")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{0})));
  const auto fstage = LambFilterStage::Match(flt_pred, dschema);
  const auto pitem = LambProjectionStage::Match(1, mul_add, dschema);
  ASSERT_TRUE(fstage && fstage->predicate && pitem);
  auto fused_pstage = std::make_shared<LambProjectionStage>();
  fused_pstage->items = {*pitem};
  fused_pstage->stage_program =
      fused_pstage->BuildStageProgram(&*fstage->predicate);
  constexpr LambOrigin kOrigin{21, 5};
  FilterOp flt(flt_pred, dschema, fstage,
               FilterOp::Estimate{kOrigin, kRows, kRows / 2U});
  ProjectOp fused_proj(
      {NamedExpression("p", ColumnValueExp(ColumnName("d", "p"))),
       NamedExpression("y", mul_add)},
      dschema, fused_pstage);
  ASSERT_TRUE(fused_proj.CanFuseFilter(flt));
  ASSERT_SUCCESS(flt.Open(&ctx));
  ASSERT_SUCCESS(fused_proj.Open(&ctx));
  TileArena fused_arena = MakePipelineWireArena();
  TileView fused_out;
  ASSIGN_OR_ASSERT_FAIL(
      bool, fused_ran,
      fused_proj.TryRunFusedStage(&ctx, in_tile, flt, fused_arena, &fused_out));
  ASSERT_TRUE(fused_ran);
  EXPECT_TRUE(fused_out.HasPositions());
  uint32_t fidx = 0;
  for (uint32_t i = 0; i < kRows; ++i) {
    const int64_t kv = dvals[i % kDictEntries];
    if (kv <= 0) continue;
    ASSERT_LT(fidx, fused_out.Size());
    EXPECT_EQ(fused_out.ValueAt(0, fidx), Value(static_cast<int64_t>(i)));
    EXPECT_EQ(fused_out.ValueAt(1, fidx), Value(kv * int64_t{3} + int64_t{7}));
    EXPECT_EQ(fused_out.PositionAt(fidx), pos_arr[i]);
    ++fidx;
  }
  EXPECT_EQ(fidx, fused_out.Size());
  EXPECT_EQ(ctx.lamb_fused_jit_batches.load(std::memory_order_relaxed), 0U);

  QueryMemoryCoordinator tight_coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, small_grant,
                        tight_coord.AcquireGrant(1));
  PipelineContext tight_ctx(nullptr, std::move(small_grant));
  TileArena tight_arena = MakePipelineWireArena();
  TileView tight_out;
  ASSIGN_OR_ASSERT_FAIL(bool, tight_ran,
                        fused_proj.TryRunFusedStage(&tight_ctx, in_tile, flt,
                                                    tight_arena, &tight_out));
  EXPECT_FALSE(tight_ran);
  EXPECT_EQ(tight_ctx.grant.UsedBytes(), 0U);

  const Expression empty_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("d", "k")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{10000})));
  const auto empty_fstage = LambFilterStage::Match(empty_pred, dschema);
  ASSERT_TRUE(empty_fstage && empty_fstage->predicate);
  FilterOp empty_flt(empty_pred, dschema, empty_fstage,
                     FilterOp::Estimate{kOrigin, kRows, 0U});
  ASSERT_SUCCESS(empty_flt.Open(&ctx));
  TileArena empty_arena = MakePipelineWireArena();
  TileView empty_out;
  ASSIGN_OR_ASSERT_FAIL(bool, empty_ran,
                        fused_proj.TryRunFusedStage(&ctx, in_tile, empty_flt,
                                                    empty_arena, &empty_out));
  ASSERT_TRUE(empty_ran);
  EXPECT_EQ(empty_out.Size(), 0U);

  // 3) Real-SQL E2E with JIT disabled (Tier C0 projection + filter + div-by-0
  //    diagnostic replay).
  const std::string db_name = "tierc0_proj_e2e_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) db->DeleteAll();
  });
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(tx, Schema("tc0_t", {Column("a", ValueType::kInt64),
                                             Column("b", ValueType::kInt64)})));
    for (int64_t i = 0; i < 256; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(i % 8), Value(i - 10)})).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "tc0_t"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  TransactionContext rtx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, res,
      SqlEngine(*db).Execute(
          rtx, "SELECT SUM(a * 3 + 7), COUNT(*) FROM tc0_t WHERE a > 2;"));
  const std::vector<Row> rows = res.Collect();
  ASSERT_SUCCESS(res.GetStatus());
  ASSERT_EQ(rows.size(), 1U);
  int64_t want_sum = 0;
  int64_t want_cnt = 0;
  for (int64_t i = 0; i < 256; ++i) {
    const int64_t a = i % 8;
    if (a > 2) {
      want_sum += a * 3 + 7;
      ++want_cnt;
    }
  }
  EXPECT_EQ(rows[0][0], Value(want_sum));
  EXPECT_EQ(rows[0][1], Value(want_cnt));

  auto div0 = SqlEngine(*db).Execute(rtx, "SELECT 100 / a FROM tc0_t;");
  if (div0.HasValue()) {
    (void)div0.Value().Collect();
    EXPECT_FALSE(div0.Value().GetStatus().ok());
  }
  ASSERT_SUCCESS(rtx.Abort());
}

TEST(PipelineP3aTest,
     ProjectOpTypedTileBuiltinStandaloneAndSelectionCollationJsonBytesAndSql) {
  const Schema schema(
      "b", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("s", ValueType::kVarChar), Column("raw", ValueType::kBytes),
            Column("dt", ValueType::kDate)});
  const auto i_col = ColumnValueExp(ColumnName("b", "i"));
  const auto d_col = ColumnValueExp(ColumnName("b", "d"));
  const auto s_col = ColumnValueExp(ColumnName("b", "s"));
  const auto raw_col = ColumnValueExp(ColumnName("b", "raw"));
  const auto dt_col = ColumnValueExp(ColumnName("b", "dt"));

  const std::vector<NamedExpression> exprs{
      {"bc", FunctionCallExp("bit_count", {i_col})},
      {"sg", FunctionCallExp("sign", {i_col})},
      {"sadd", FunctionCallExp("safe_add",
                               {i_col, ConstantValueExp(Value(int64_t{5}))})},
      {"cb", FunctionCallExp("cbrt", {d_col})},
      {"pw",
       FunctionCallExp("pow", {d_col, ConstantValueExp(Value(double{2.0}))})},
      {"cat3",
       FunctionCallExp(
           "concat",
           {s_col, ConstantValueExp(Value(std::string("-"))),
            ConstantValueExp(Value(std::string("long_suffix_past_inline")))})},
      {"blen", FunctionCallExp("byte_length", {s_col})},
      {"bup", FunctionCallExp("upper", {raw_col})},
      {"bsub", FunctionCallExp("byte_substr",
                               {raw_col, ConstantValueExp(Value(int64_t{2})),
                                ConstantValueExp(Value(int64_t{4}))})},
      {"udt", FunctionCallExp("unix_date", {dt_col})},
      {"dadd", FunctionCallExp(
                   "date_add",
                   {dt_col, std::make_shared<IntervalExpression>(3, "day")})},
  };

  // Standalone ProjectOp (stage == nullptr) binds TileCalls via MatchTileCall.
  ProjectOp proj(exprs, schema);
  std::ostringstream explain;
  proj.DumpExplain(explain, 0);
  EXPECT_NE(explain.str().find("lamb_tile_calls="), std::string::npos)
      << explain.str();

  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_SUCCESS(proj.Open(&ctx));

  const std::vector<Row> src_rows{
      Row({Value(int64_t{-7}), Value(8.0), Value("alpha_over_12_bytes"),
           Value::Bytes("abCDefGH"), Value::DateFromDays(100)}),
      Row({Value(), Value(), Value(), Value(), Value()}),
      Row({Value(std::numeric_limits<int64_t>::max()), Value(27.0), Value("hi"),
           Value::Bytes("0123456789abcdef"), Value::DateFromDays(200)}),
      Row({Value(int64_t{0}), Value(-8.0), Value("prefix_long_string_value"),
           Value::Bytes("xy"), Value::DateFromDays(300)}),
  };
  DataChunk dc(schema);
  for (const Row& r : src_rows) dc.Append(r);
  TileArena in_arena = MakePipelineWireArena();
  TileView in_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(dc, in_arena, &in_tile));

  TileArena out_arena = MakePipelineWireArena();
  TileView out_tile;
  bool exhausted = false;
  ASSERT_SUCCESS(
      proj.ProcessTile(&ctx, in_tile, out_arena, &out_tile, &exhausted));
  EXPECT_FALSE(exhausted);
  ASSERT_EQ(out_tile.Size(), src_rows.size());
  for (size_t c = 0; c < exprs.size(); ++c) {
    EXPECT_EQ(out_tile.Col(c).encoding, TileEncoding::kFlat) << "col=" << c;
    if (c < 10U) {
      EXPECT_NE(out_tile.Col(c).phys_type.kind, PhysTypeKind::kBoxedValue)
          << "col=" << c;
    }
  }
  for (size_t r = 0; r < src_rows.size(); ++r) {
    for (size_t c = 0; c < exprs.size(); ++c) {
      ASSIGN_OR_ASSERT_FAIL(
          Value, want, exprs[c].expression->TryEvaluate(src_rows[r], schema));
      EXPECT_EQ(out_tile.ValueAt(c, static_cast<uint32_t>(r)), want)
          << "row=" << r << " col=" << c;
    }
  }

  // Selected input tile with kNullRowIndex exercises FlattenColumn + NULLs.
  TileView sel_in = in_tile;
  const std::array<uint32_t, 3> sel_idx{3U, kNullRowIndex, 0U};
  sel_in.SetSelection(sel_idx.data(), static_cast<uint32_t>(sel_idx.size()));
  TileArena sel_arena = MakePipelineWireArena();
  TileView sel_out;
  ASSERT_SUCCESS(
      proj.ProcessTile(&ctx, sel_in, sel_arena, &sel_out, &exhausted));
  ASSERT_EQ(sel_out.Size(), 3U);
  for (size_t c = 0; c < exprs.size(); ++c) {
    EXPECT_TRUE(sel_out.IsNull(c, 1U)) << "col=" << c;
    ASSIGN_OR_ASSERT_FAIL(
        Value, w0, exprs[c].expression->TryEvaluate(src_rows[3], schema));
    ASSIGN_OR_ASSERT_FAIL(
        Value, w2, exprs[c].expression->TryEvaluate(src_rows[0], schema));
    EXPECT_EQ(sel_out.ValueAt(c, 0U), w0) << "col=" << c;
    EXPECT_EQ(sel_out.ValueAt(c, 2U), w2) << "col=" << c;
  }

  // Collated und:ci string column falls back cleanly with exact AST parity.
  Column ci_col("cs", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema ci_schema("ci", {ci_col});
  DataChunk ci_dc(ci_schema);
  Value ci_v("HelloWorldLongString");
  ci_v.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Row ci_row({ci_v});
  ci_dc.Append(ci_row);
  TileArena ci_in_arena = MakePipelineWireArena();
  TileView ci_in;
  ASSERT_SUCCESS(TileViewFromDataChunk(ci_dc, ci_in_arena, &ci_in));
  const Expression ci_sw =
      FunctionCallExp("starts_with", {ColumnValueExp(ColumnName("ci", "cs")),
                                      ConstantValueExp(Value("hello"))});
  const Expression ci_cat = FunctionCallExp(
      "concat", {ColumnValueExp(ColumnName("ci", "cs")),
                 ConstantValueExp(Value("_")), ConstantValueExp(Value("end"))});
  ProjectOp ci_proj({{"sw", ci_sw}, {"cc", ci_cat}}, ci_schema);
  ASSERT_SUCCESS(ci_proj.Open(&ctx));
  TileArena ci_out_arena = MakePipelineWireArena();
  TileView ci_out;
  ASSERT_SUCCESS(
      ci_proj.ProcessTile(&ctx, ci_in, ci_out_arena, &ci_out, &exhausted));
  ASSERT_EQ(ci_out.Size(), 1U);
  ASSIGN_OR_ASSERT_FAIL(Value, want_sw, ci_sw->TryEvaluate(ci_row, ci_schema));
  ASSIGN_OR_ASSERT_FAIL(Value, want_cc, ci_cat->TryEvaluate(ci_row, ci_schema));
  EXPECT_EQ(ci_out.ValueAt(0, 0), want_sw);
  EXPECT_EQ(ci_out.ValueAt(1, 0), want_cc);
  EXPECT_EQ(ci_out.ValueAt(1, 0).Collation(), want_cc.Collation());

  // JSON-tagged VARCHAR column must NOT strip its JSON tag into a plain
  // kStringSlice: TO_JSON_STRING(JSON) emits raw JSON (not a quoted string),
  // and JSON_TYPE(JSON) returns "object".
  const Schema js_schema("js", {Column("j", ValueType::kVarChar)});
  DataChunk js_dc(js_schema);
  Value jv(std::string("{\"a\":1}"));
  jv.SetJson();
  js_dc.Append(Row({jv}));
  TileArena js_in_arena = MakePipelineWireArena();
  TileView js_in;
  ASSERT_SUCCESS(TileViewFromDataChunk(js_dc, js_in_arena, &js_in));
  ProjectOp js_proj(
      {{"tjs", FunctionCallExp("to_json_string",
                               {ColumnValueExp(ColumnName("js", "j"))})},
       {"jt",
        FunctionCallExp("json_type", {ColumnValueExp(ColumnName("js", "j"))})}},
      js_schema);
  ASSERT_SUCCESS(js_proj.Open(&ctx));
  TileArena js_out_arena = MakePipelineWireArena();
  TileView js_out;
  ASSERT_SUCCESS(
      js_proj.ProcessTile(&ctx, js_in, js_out_arena, &js_out, &exhausted));
  ASSERT_EQ(js_out.Size(), 1U);
  EXPECT_EQ(js_out.ValueAt(0, 0), Value("{\"a\":1}"));
  EXPECT_EQ(js_out.ValueAt(1, 0), Value("object"));

  // kConst non-null input tile column exercises zero-copy constant binding.
  const Schema const_schema("cs_t", {Column("s", ValueType::kVarChar)});
  TileArena const_in_arena = MakePipelineWireArena();
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, const_col,
      TileColumnView::MakeConstValue(Value("constant_string_past_inline_12b"),
                                     8U, const_in_arena));
  TileView const_tile;
  const_tile.SetColumns(8U, {const_col});
  ProjectOp const_proj(
      {{"bl", FunctionCallExp("byte_length",
                              {ColumnValueExp(ColumnName("cs_t", "s"))})},
       {"cc",
        FunctionCallExp("concat", {ColumnValueExp(ColumnName("cs_t", "s")),
                                   ConstantValueExp(Value("_ok")),
                                   ConstantValueExp(Value("_123"))})}},
      const_schema);
  ASSERT_SUCCESS(const_proj.Open(&ctx));
  TileArena const_out_arena = MakePipelineWireArena();
  TileView const_out;
  ASSERT_SUCCESS(const_proj.ProcessTile(&ctx, const_tile, const_out_arena,
                                        &const_out, &exhausted));
  ASSERT_EQ(const_out.Size(), 8U);
  for (uint32_t r = 0; r < 8U; ++r) {
    EXPECT_EQ(const_out.ValueAt(0, r), Value(int64_t{31}));
    EXPECT_EQ(const_out.ValueAt(1, r),
              Value("constant_string_past_inline_12b_ok_123"));
  }

  // kNumeric / PhysTypeKind::kI128 columns store 16B Decimal128Bits (not 24B
  // Numeric128). Verify scale <= 9 (kDecimal128), unspecified scale (0), and
  // scale > 9 (kValue fallback) across multiple rows including NULLs.
  const Schema num_schema("num_t", {Column("n2", ValueType::kNumeric),
                                    Column("n0", ValueType::kNumeric),
                                    Column("n12", ValueType::kNumeric)});
  TileArena num_in_arena = MakePipelineWireArena();
  constexpr uint32_t kNumRows = 4U;
  auto make_i128_col = [&](uint8_t scale,
                           const std::array<int64_t, kNumRows>& unscaled,
                           uint64_t null_mask) -> StatusOr<TileColumnView> {
    const PhysType pt{.kind = PhysTypeKind::kI128, .scale = scale};
    TileColumnWriter::Options wopts;
    wopts.zero_null_bitmap = true;
    ASSIGN_OR_RETURN(
        TileColumnWriter, w,
        TileColumnWriter::BeginFlat(num_in_arena, ValueType::kNumeric, pt,
                                    kNumRows, /*may_have_nulls=*/true, wopts));
    auto* dst = w.DataAs<Decimal128Bits>();
    for (uint32_t r = 0; r < kNumRows; ++r) {
      dst[r] = Decimal128Bits::FromInt64(unscaled[r]);
    }
    w.NullBitmap()[0] = null_mask;
    return w.Commit(kNumRows);
  };
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, n2_col,
      make_i128_col(2U, {-12345, 0, 67890, -50}, uint64_t{1} << 1U));
  ASSIGN_OR_ASSERT_FAIL(TileColumnView, n0_col,
                        make_i128_col(kUnspecifiedDecimalScale, {42, -7, 0, 99},
                                      uint64_t{1} << 2U));
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, n12_col,
      make_i128_col(12U, {-500000000000LL, 250000000000LL, 0, 1000000000000LL},
                    uint64_t{1} << 2U));
  TileView num_tile;
  num_tile.SetColumns(kNumRows, {n2_col, n0_col, n12_col});
  ASSERT_TRUE(num_tile.Valid());
  const std::vector<NamedExpression> num_exprs{
      {"j2", FunctionCallExp("to_json_string",
                             {ColumnValueExp(ColumnName("num_t", "n2"))})},
      {"j0", FunctionCallExp("to_json_string",
                             {ColumnValueExp(ColumnName("num_t", "n0"))})},
      {"j12", FunctionCallExp("to_json_string",
                              {ColumnValueExp(ColumnName("num_t", "n12"))})},
  };
  ProjectOp num_proj(num_exprs, num_schema);
  std::ostringstream num_explain;
  num_proj.DumpExplain(num_explain, 0);
  EXPECT_NE(num_explain.str().find("lamb_tile_calls=3"), std::string::npos)
      << num_explain.str();
  ASSERT_SUCCESS(num_proj.Open(&ctx));
  TileArena num_out_arena = MakePipelineWireArena();
  TileView num_out;
  ASSERT_SUCCESS(num_proj.ProcessTile(&ctx, num_tile, num_out_arena, &num_out,
                                      &exhausted));
  ASSERT_EQ(num_out.Size(), kNumRows);
  for (uint32_t r = 0; r < kNumRows; ++r) {
    const Row row = num_tile.RowAt(r);
    for (size_t c = 0; c < num_exprs.size(); ++c) {
      ASSIGN_OR_ASSERT_FAIL(
          Value, want, num_exprs[c].expression->TryEvaluate(row, num_schema));
      EXPECT_EQ(num_out.ValueAt(c, r), want) << "row=" << r << " col=" << c;
    }
  }

  // Row-level SQL error propagation (DIV by zero).
  ProjectOp div_proj(
      {{"dv",
        FunctionCallExp("div", {ConstantValueExp(Value(int64_t{10})), i_col})}},
      schema);
  ASSERT_SUCCESS(div_proj.Open(&ctx));
  TileArena err_arena = MakePipelineWireArena();
  TileView err_out;
  const Status div_st =
      div_proj.ProcessTile(&ctx, in_tile, err_arena, &err_out, &exhausted);
  EXPECT_FALSE(div_st.ok());

  // Real-SQL E2E covering typed TileCall builtins over a compacted TLCS table.
  const std::string db_name = "typed_tilecall_e2e_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) db->DeleteAll();
  });
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(tx,
                        Schema("tb_t", {Column("i", ValueType::kInt64),
                                        Column("s", ValueType::kVarChar)})));
    ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value(int64_t{15}),
                                            Value("hello_world_12345")}))
                       .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(tx.txn_, Row({Value(int64_t{-3}), Value()})).GetStatus());
    ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value(int64_t{0}), Value("abc")}))
                       .GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "tb_t"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  TransactionContext rtx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, res,
      SqlEngine(*db).Execute(
          rtx,
          "SELECT BIT_COUNT(i), SIGN(i), CONCAT(s, '-', 'tail_over_12_bytes'), "
          "BYTE_LENGTH(s) FROM tb_t ORDER BY i;"));
  const std::vector<Row> rows = res.Collect();
  ASSERT_SUCCESS(res.GetStatus());
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{63}));
  EXPECT_EQ(rows[0][1], Value(int64_t{-1}));
  EXPECT_TRUE(rows[0][2].IsNull());
  EXPECT_TRUE(rows[0][3].IsNull());
  EXPECT_EQ(rows[1][0], Value(int64_t{0}));
  EXPECT_EQ(rows[1][1], Value(int64_t{0}));
  EXPECT_EQ(rows[1][2], Value("abc-tail_over_12_bytes"));
  EXPECT_EQ(rows[1][3], Value(int64_t{3}));
  EXPECT_EQ(rows[2][0], Value(int64_t{4}));
  EXPECT_EQ(rows[2][1], Value(int64_t{1}));
  EXPECT_EQ(rows[2][2], Value("hello_world_12345-tail_over_12_bytes"));
  EXPECT_EQ(rows[2][3], Value(int64_t{17}));
  ASSERT_SUCCESS(rtx.Abort());
}

TEST(PipelineP3aTest, ProjectOpTryRunStageTierC0FallbackCommitsOutArena) {
  if (!StageEvalEnabled() || !JitInt64Kernels::Available()) GTEST_SKIP();
  constexpr uint32_t kRows = 512U;
  const Schema schema(
      "u", {Column("k", ValueType::kInt64), Column("p", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  const Schema out_schema("o", {Column("p", ValueType::kInt64),
                                Column("sub", ValueType::kVarChar)});
  TileArena in_arena = MakePipelineWireArena();
  TileBuilder tb;
  tb.Reset(in_arena, schema, kRows, /*keep_positions=*/false,
           /*exact_capacity=*/true);
  for (uint32_t i = 0; i < kRows; ++i) {
    const int64_t kv =
        (i % 5U == 0U) ? -static_cast<int64_t>(i) - 1 : static_cast<int64_t>(i);
    Value sv;
    if (i % 7U != 0U) {
      std::string payload = "row_payload_prefix_" + std::to_string(i) + "_tail";
      sv = Value(std::move(payload));
    }
    ASSERT_SUCCESS(
        tb.AppendRow(Row({Value(kv), Value(static_cast<int64_t>(i)), sv})));
  }
  TileView in_tile;
  ASSERT_SUCCESS(tb.Finish(&in_tile));
  const Expression flt_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("u", "k")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{-1})));
  const Expression sub_expr =
      FunctionCallExp("substr", {ColumnValueExp(ColumnName("u", "s")),
                                 ConstantValueExp(Value(int64_t{1})),
                                 ConstantValueExp(Value(int64_t{20}))});
  const Expression k_plus_one = BinaryExpressionExp(
      ColumnValueExp(ColumnName("u", "k")), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{1})));
  const auto fstage = LambFilterStage::Match(flt_pred, schema);
  const auto pitem = LambProjectionStage::Match(1, sub_expr, schema);
  ASSERT_TRUE(fstage && fstage->predicate && pitem);
  auto fused_pstage = std::make_shared<LambProjectionStage>();
  fused_pstage->items = {*pitem};
  fused_pstage->stage_program =
      fused_pstage->BuildStageProgram(&*fstage->predicate);
  std::optional<FilterOp> flt;
  std::optional<ProjectOp> fused_proj;
  std::optional<ProjectOp> standalone_proj;
  {
    const ScopedEnvVar enable_jit("TINYLAMB_DISABLE_STAGE_JIT", nullptr);
    const ScopedEnvVar low_thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
    constexpr LambOrigin kOrigin{41, 9};
    flt.emplace(flt_pred, schema, fstage,
                FilterOp::Estimate{kOrigin, kRows, kRows});
    fused_proj.emplace(
        std::vector<NamedExpression>{
            NamedExpression("p", ColumnValueExp(ColumnName("u", "p"))),
            NamedExpression("sub", sub_expr)},
        schema, fused_pstage);
    standalone_proj.emplace(
        std::vector<NamedExpression>{NamedExpression("p", k_plus_one),
                                     NamedExpression("sub", sub_expr)},
        schema);
  }
  ASSERT_TRUE(fused_proj->CanFuseFilter(*flt));
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_SUCCESS(flt->Open(&ctx));
  ASSERT_SUCCESS(fused_proj->Open(&ctx));
  ASSERT_SUCCESS(standalone_proj->Open(&ctx));
  TileArena fused_arena = MakePipelineWireArena();
  const TileArena::Watermark fused_before = fused_arena.Mark();
  TileView fused_out;
  bool fused_ran = false;
  TileArena standalone_arena = MakePipelineWireArena();
  const TileArena::Watermark standalone_before = standalone_arena.Mark();
  TileView standalone_out;
  bool exhausted = false;

  {
    const ScopedEnvVar disable_jit("TINYLAMB_DISABLE_STAGE_JIT", "1");
    ASSIGN_OR_ASSERT_FAIL(bool, ran,
                          fused_proj->TryRunFusedStage(
                              &ctx, in_tile, *flt, fused_arena, &fused_out));
    fused_ran = ran;
  }
  ASSERT_SUCCESS(standalone_proj->ProcessTile(&ctx, in_tile, standalone_arena,
                                              &standalone_out, &exhausted));
  const TileArena::Watermark fused_after = fused_arena.Mark();
  const TileArena::Watermark standalone_after = standalone_arena.Mark();
  ASSIGN_OR_ASSERT_FAIL(void*, poison_a,
                        fused_arena.AllocPadded(size_t{64} << 10, false));
  std::memset(poison_a, 0xA5, size_t{64} << 10);
  ASSIGN_OR_ASSERT_FAIL(void*, poison_b,
                        standalone_arena.AllocPadded(size_t{64} << 10, false));
  std::memset(poison_b, 0x5A, size_t{64} << 10);
  DataChunk fused_chunk;
  ASSERT_SUCCESS(
      MaterializeTileToDataChunk(fused_out, &fused_chunk, &out_schema, false));
  DataChunk standalone_chunk;
  ASSERT_SUCCESS(MaterializeTileToDataChunk(standalone_out, &standalone_chunk,
                                            &out_schema, false));

  ASSERT_TRUE(fused_ran);
  EXPECT_FALSE(exhausted);
  EXPECT_EQ(ctx.lamb_fused_jit_batches.load(std::memory_order_relaxed), 0U);
  EXPECT_TRUE(fused_after.slab_count > fused_before.slab_count ||
              fused_after.offset > fused_before.offset);
  EXPECT_TRUE(standalone_after.slab_count > standalone_before.slab_count ||
              standalone_after.offset > standalone_before.offset);
  size_t fidx = 0;
  for (uint32_t i = 0; i < kRows; ++i) {
    const std::string expected =
        ("row_payload_prefix_" + std::to_string(i) + "_tail").substr(0, 20);
    if (i % 5U != 0U) {
      ASSERT_LT(fidx, fused_chunk.Size());
      EXPECT_EQ(fused_chunk.ColumnAt(0).ValueAt(fidx),
                Value(static_cast<int64_t>(i)));
      if (i % 7U == 0U) {
        EXPECT_TRUE(fused_chunk.ColumnAt(1).ValueAt(fidx).IsNull());
      } else {
        EXPECT_EQ(fused_chunk.ColumnAt(1).ValueAt(fidx),
                  Value(std::string(expected)));
      }
      ++fidx;
    }
    const int64_t kv =
        (i % 5U == 0U) ? -static_cast<int64_t>(i) - 1 : static_cast<int64_t>(i);
    EXPECT_EQ(standalone_chunk.ColumnAt(0).ValueAt(i), Value(kv + 1));
    if (i % 7U == 0U) {
      EXPECT_TRUE(standalone_chunk.ColumnAt(1).ValueAt(i).IsNull());
    } else {
      EXPECT_EQ(standalone_chunk.ColumnAt(1).ValueAt(i),
                Value(std::string(expected)));
    }
  }
  EXPECT_EQ(fidx, fused_chunk.Size());
}

TEST(PipelineP3aTest, ProjectOpTypedTileBuiltinUint64AndTemporalExtract) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  auto make_u64 = [](uint64_t v) {
    return Value(static_cast<int64_t>(v)).WithUnsigned();
  };
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  Column u2_col("u2", ValueType::kInt64);
  u2_col.SetUnsigned(true);
  const Schema schema("ut", {u_col, u2_col, Column("sh", ValueType::kInt64),
                             Column("ts", ValueType::kTimestamp),
                             Column("dt", ValueType::kDatetime),
                             Column("iv", ValueType::kInterval)});
  const auto u = ColumnValueExp(ColumnName("ut", "u"));
  const auto u2 = ColumnValueExp(ColumnName("ut", "u2"));
  const auto sh = ColumnValueExp(ColumnName("ut", "sh"));
  const auto ts = ColumnValueExp(ColumnName("ut", "ts"));
  const auto dt = ColumnValueExp(ColumnName("ut", "dt"));
  const auto iv = ColumnValueExp(ColumnName("ut", "iv"));

  const std::vector<NamedExpression> exprs{
      {"sn", FunctionCallExp("safe_negate", {u})},
      {"udiv", FunctionCallExp("div", {u, u2})},
      {"umod", FunctionCallExp("mod", {u, u2})},
      {"usadd", FunctionCallExp("safe_add", {u, u2})},
      {"ushl", FunctionCallExp("__shift_left", {u, sh})},
      {"ugr",
       FunctionCallExp("greatest",
                       {u, u2, ConstantValueExp(make_u64(uint64_t{100}))})},
      {"ulst", FunctionCallExp("least", {u, u2})},
      {"ts_yr", FunctionCallExp("extract_year", {ts})},
      {"ts_d", FunctionCallExp("extract_date", {ts})},
      {"ts_t", FunctionCallExp("extract_time", {ts})},
      {"dt_hr", FunctionCallExp("extract_hour", {dt})},
      {"dt_us", FunctionCallExp("extract_microsecond", {dt})},
      {"iv_mo", FunctionCallExp("extract_month", {iv})},
      {"iv_dy", FunctionCallExp("extract_day", {iv})},
      {"iv_ns", FunctionCallExp("extract_nanosecond", {iv})},
  };

  ProjectOp proj(exprs, schema);
  std::ostringstream explain;
  proj.DumpExplain(explain, 0);
  EXPECT_NE(explain.str().find("lamb_tile_calls=15"), std::string::npos)
      << explain.str();

  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_SUCCESS(proj.Open(&ctx));

  const TimestampValue tv1{1700000000LL, 123456789};
  const TimestampValue tv2{-86400LL, 500000000};
  const IntervalValue iv1{14, 5, 3661'000'000'123LL};
  const IntervalValue iv2{-25, -3, -7200'500'000'000LL};
  const std::vector<Row> rows{
      Row({make_u64(0), make_u64(3), Value(int64_t{2}), Value::Timestamp(tv1),
           Value::Datetime(tv1), Value::Interval(iv1)}),
      Row({make_u64(std::numeric_limits<uint64_t>::max()), make_u64(10),
           Value(int64_t{4}), Value::Timestamp(tv2), Value::Datetime(tv2),
           Value::Interval(iv2)}),
      Row({Value(), Value(), Value(), Value(), Value(), Value()}),
      Row({make_u64(42), make_u64(7), Value(int64_t{64}), Value::Timestamp(tv1),
           Value::Datetime(tv2), Value::Interval(iv1)}),
  };
  DataChunk dc(schema);
  for (const Row& r : rows) dc.Append(r);
  TileArena in_arena = MakePipelineWireArena();
  TileView in_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(dc, in_arena, &in_tile));

  TileArena out_arena = MakePipelineWireArena();
  TileView out_tile;
  bool exhausted = false;
  ASSERT_SUCCESS(
      proj.ProcessTile(&ctx, in_tile, out_arena, &out_tile, &exhausted));
  EXPECT_FALSE(exhausted);
  ASSERT_EQ(out_tile.Size(), rows.size());
  for (size_t c = 0; c < exprs.size(); ++c) {
    EXPECT_EQ(out_tile.Col(c).encoding, TileEncoding::kFlat) << "col=" << c;
    EXPECT_NE(out_tile.Col(c).phys_type.kind, PhysTypeKind::kBoxedValue)
        << "col=" << c;
    if (c < 7U) {
      EXPECT_TRUE(out_tile.Col(c).IsUnsigned()) << "col=" << c;
    }
  }
  for (size_t r = 0; r < rows.size(); ++r) {
    for (size_t c = 0; c < exprs.size(); ++c) {
      ASSIGN_OR_ASSERT_FAIL(Value, want,
                            exprs[c].expression->TryEvaluate(rows[r], schema));
      EXPECT_EQ(out_tile.ValueAt(c, static_cast<uint32_t>(r)), want)
          << "row=" << r << " col=" << c;
    }
  }
}

TEST(PipelineP3aTest, Wave4DictWideAndTlcsPinFiltersZoneMapsAndZeroPad) {
  // Part 1 (DI-03): wide_code_bytes==2 LSTable VARCHAR emits kDict(u16).
  {
    const std::string db_name = "w4_wide_dict_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    const Schema schema("wd_t", {Column("id", ValueType::kInt64),
                                 Column("k", ValueType::kVarChar)});
    std::vector<Row> expected;
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
      for (int64_t i = 0; i < 2400; ++i) {
        std::string s = "wide_dict_value_prefix_" + std::to_string(i % 300);
        Value kv = (i % 41 == 0) ? Value() : Value(std::move(s));
        Row r({Value(i), std::move(kv)});
        ASSERT_SUCCESS(tbl.Insert(tx.txn_, r).GetStatus());
        expected.push_back(std::move(r));
      }
      ASSERT_SUCCESS(tx.PreCommit());
    }
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "wd_t"));
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, warm,
        SqlEngine(*db).Execute(
            ro, "SELECT k, COUNT(*) FROM wd_t GROUP BY k LIMIT 1;"));
    (void)warm.Collect();
    ASSERT_SUCCESS(warm.GetStatus());
    const auto store = tbl.GetLSTableStore();
    ASSERT_NE(store, nullptr);
    ASSERT_EQ(store->dictionaries[1].wide_code_bytes, 2);

    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ParallelTableScanSource scan(&tbl, schema);
    scan.SetCapturePositions(false);
    ASSERT_SUCCESS(scan.Open(&ctx));
    TileArena arena = MakePipelineWireArena();
    TileView tile;
    std::vector<Row> got;
    uint64_t seen_dict_id = 0;
    size_t tiles = 0;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 512));
      if (!more) break;
      ++tiles;
      const TileColumnView& kc = tile.Col(1);
      EXPECT_EQ(kc.encoding, TileEncoding::kDict);
      EXPECT_EQ(kc.meta.dict.code_bytes, 2);
      EXPECT_NE(kc.meta.dict.dict_id, 0U);
      if (seen_dict_id == 0) {
        seen_dict_id = kc.meta.dict.dict_id;
      } else {
        EXPECT_EQ(kc.meta.dict.dict_id, seen_dict_id);
      }
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got.push_back(tile.RowAt(r));
      }
    }
    EXPECT_GT(tiles, 1U);
    EXPECT_EQ(got, expected);
    ASSERT_SUCCESS(ro.Abort());
  }

  // Part 2 (DI-04, DI-14, DI-20): paged TLCS pin fast path stays active under
  // row_filter_, varchar_runtime_filters_, and emit_slots_, preserves dict_id,
  // sets slice_zero_padded=true, and attaches block-level ZoneMaps.
  const std::string db_name = "w4_tlcs_pin_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const Schema schema("tp_t", {Column("id", ValueType::kInt64),
                               Column("tag", ValueType::kVarChar),
                               Column("payload", ValueType::kVarChar),
                               Column("val", ValueType::kDouble)});
  std::vector<Row> all_rows;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < 600; ++i) {
      Value tag = Value("t_" + std::to_string(i % 4));
      Value payload =
          Value("unique_payload_string_" + std::to_string(i) + "_padding");
      Value val = (i % 17 == 0) ? Value() : Value(static_cast<double>(i) * 0.5);
      Row r({Value(i), std::move(tag), std::move(payload), std::move(val)});
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, r).GetStatus());
      all_rows.push_back(std::move(r));
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "tp_t"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();

  ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_t"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_TRUE(tlcs->IsPaged());

  Expression pred = BinaryExpressionExp(ColumnValueExp("id"),
                                        BinaryOperation::kGreaterThanEquals,
                                        ConstantValueExp(Value(int64_t{100})));
  StringRuntimeFilterBuilder vrf_builder;
  vrf_builder.Observe("t_0");
  vrf_builder.Observe("t_2");
  const auto vrf = vrf_builder.Build();

  std::vector<Row> want_full;
  std::vector<Row> want_proj;
  for (const Row& r : all_rows) {
    const int64_t id = r[0].AsInt64();
    const std::string_view tag = r[1].AsStringView();
    if (id >= 100 && (tag == "t_0" || tag == "t_2")) {
      want_full.push_back(r);
      want_proj.emplace_back(std::vector<Value>{r[1], r[3]});
    }
  }

  // Full schema with row_filter_ + varchar_runtime_filters_.
  {
    auto compiled = relational_detail::CompileScanFilter(
        {pred}, schema, nullptr, /*compile_residual=*/false);
    auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ParallelTableScanSource scan(&tbl, schema);
    scan.SetCapturePositions(false);
    scan.SetRowFilter({pred}, std::move(compiled), std::move(programs));
    ASSERT_TRUE(scan.AttachRuntimeFilter(vrf, 1, ValueType::kVarChar));
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::ostringstream exp;
    scan.DumpExplain(exp, 0);
    EXPECT_NE(exp.str().find("tlcs_pin=true"), std::string::npos) << exp.str();

    TileArena arena = MakePipelineWireArena();
    TileView tile;
    std::vector<Row> got;
    uint64_t dict_id = 0;
    size_t tiles = 0;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 128));
      if (!more) break;
      ++tiles;
      EXPECT_TRUE(tile.Col(1).repr.slice_zero_padded);
      EXPECT_TRUE(tile.Col(2).repr.slice_zero_padded);
      if (tile.Col(1).encoding == TileEncoding::kDict) {
        EXPECT_NE(tile.Col(1).meta.dict.dict_id, 0U);
        if (dict_id == 0) {
          dict_id = tile.Col(1).meta.dict.dict_id;
        } else {
          EXPECT_EQ(tile.Col(1).meta.dict.dict_id, dict_id);
        }
      }
      const ZoneMap* zm_id = tile.ZoneMapAt(0);
      ASSERT_NE(zm_id, nullptr);
      EXPECT_TRUE(zm_id->EnvelopeTrusted());
      EXPECT_EQ(zm_id->ValueCount() + zm_id->NullCount(),
                tile.Col(0).phys_rows);
      const ZoneMap* zm_val = tile.ZoneMapAt(3);
      ASSERT_NE(zm_val, nullptr);
      EXPECT_EQ(zm_val->ValueCount() + zm_val->NullCount(),
                tile.Col(3).phys_rows);
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got.push_back(tile.RowAt(r));
      }
    }
    EXPECT_GT(tiles, 1U);
    EXPECT_EQ(got, want_full);
  }

  // Narrowed emit_slots_={1, 3} keeps tlcs_pin=true and remaps ZoneMaps.
  {
    auto compiled = relational_detail::CompileScanFilter(
        {pred}, schema, nullptr, /*compile_residual=*/false);
    auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ParallelTableScanSource scan(&tbl, schema);
    scan.SetCapturePositions(false);
    scan.SetRowFilter({pred}, std::move(compiled), std::move(programs));
    ASSERT_TRUE(scan.BindOutputColumns({1, 3}, 4));
    ASSERT_TRUE(scan.AttachRuntimeFilter(vrf, 0, ValueType::kVarChar));
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::ostringstream exp;
    scan.DumpExplain(exp, 0);
    EXPECT_NE(exp.str().find("tlcs_pin=true"), std::string::npos) << exp.str();

    TileArena arena = MakePipelineWireArena();
    TileView tile;
    std::vector<Row> got;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 128));
      if (!more) break;
      ASSERT_EQ(tile.ColumnCount(), 2U);
      EXPECT_TRUE(tile.Col(0).repr.slice_zero_padded);
      const ZoneMap* zm_val = tile.ZoneMapAt(1);
      ASSERT_NE(zm_val, nullptr);
      EXPECT_EQ(zm_val->ValueCount() + zm_val->NullCount(),
                tile.Col(1).phys_rows);
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got.push_back(tile.RowAt(r));
      }
    }
    EXPECT_EQ(got, want_proj);
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, Wave4WideDictScanTileWriterAndUncoveredBasePeek) {
  // Part 1: u16 kDict ScanTileWriter::AppendNulls (keeping kDict) and
  // EnsureWriter flat materialization across mixed wide dicts.
  {
    const std::string db_name = "w4_wd_mix_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    const Schema schema("wd_mix_t", {Column("k", ValueType::kVarChar)});
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value("seed")})).GetStatus());
      ASSERT_SUCCESS(tx.PreCommit());
    }
    db.reset();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(db_name));
    db = std::move(reopened);

    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "wd_mix_t"));

    auto make_wide_dict = [](char prefix, std::span<const uint16_t> codes,
                             uint64_t dict_id) {
      LSTableColumnDictionary d;
      d.active = false;
      d.value_type = ValueType::kVarChar;
      d.bytewise_equality = true;
      d.wide_code_bytes = 2;
      d.dict_id = dict_id;
      d.entries.reserve(300);
      for (size_t i = 0; i < 300; ++i) {
        d.entries.push_back(std::string(1, prefix) + "_" + std::to_string(i));
      }
      d.shared_entries =
          std::make_shared<const std::vector<std::string>>(d.entries);
      d.wide_codes.resize(codes.size() * 2);
      for (size_t i = 0; i < codes.size(); ++i) {
        std::memcpy(d.wide_codes.data() + (i * 2), &codes[i], sizeof(uint16_t));
      }
      return d;
    };

    const std::array<uint16_t, 3> codes_a = {0, 299, 150};
    const std::array<uint16_t, 2> codes_b = {257, 1};

    auto build_store = [&](bool include_mix_block) {
      auto store = std::make_shared<LSTableStore>();
      store->layout_generation.store(tbl.LayoutGeneration(),
                                     std::memory_order_relaxed);
      store->first_pid = tbl.FirstPageId();
      store->lstable_schema = schema;
      store->dictionaries.reserve(2);
      store->dictionaries.push_back(make_wide_dict('a', codes_a, 101));
      store->dictionaries.push_back(make_wide_dict('b', codes_b, 202));

      LSTablePageBlock b0;
      b0.page_id = 1;
      b0.row_count = 3;
      b0.identity_slots = true;
      b0.columns.resize(1);
      b0.columns[0].type = ValueType::kVarChar;
      b0.columns[0].dict = &store->dictionaries[0];
      b0.columns[0].wide_code_begin = 0;
      b0.columns[0].wide_code_count = 3;
      store->blocks.push_back(std::move(b0));
      store->page_ids.push_back(1);

      LSTablePageBlock b1;
      b1.page_id = 2;
      b1.row_count = 2;
      b1.has_any_null = true;
      b1.identity_slots = true;
      b1.columns.resize(1);
      b1.columns[0].type = ValueType::kNull;
      b1.columns[0].has_null = true;
      b1.columns[0].nulls = {1, 1};
      store->blocks.push_back(std::move(b1));
      store->page_ids.push_back(2);

      if (include_mix_block) {
        LSTablePageBlock b2;
        b2.page_id = 3;
        b2.row_count = 2;
        b2.identity_slots = true;
        b2.columns.resize(1);
        b2.columns[0].type = ValueType::kVarChar;
        b2.columns[0].dict = &store->dictionaries[1];
        b2.columns[0].wide_code_begin = 0;
        b2.columns[0].wide_code_count = 2;
        store->blocks.push_back(std::move(b2));
        store->page_ids.push_back(3);
      }
      store->total_rows = include_mix_block ? 7 : 5;
      return store;
    };

    // Block 0 (u16 kDict) + Block 1 (all-NULL AppendNulls): stays u16 kDict.
    {
      tbl.SetLSTableStore(build_store(/*include_mix_block=*/false));
      PipelineContext ctx(&ro, QueryMemoryGrant{});
      ParallelTableScanSource scan(&tbl, schema);
      scan.SetCapturePositions(false);
      ASSERT_SUCCESS(scan.Open(&ctx));
      TileArena arena = MakePipelineWireArena();
      TileView tile;
      ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 64));
      ASSERT_TRUE(more);
      EXPECT_EQ(tile.Col(0).encoding, TileEncoding::kDict);
      EXPECT_EQ(tile.Col(0).meta.dict.code_bytes, 2);
      const std::vector<Row> expected = {
          Row({Value("a_0")}), Row({Value("a_299")}), Row({Value("a_150")}),
          Row({Value()}),      Row({Value()}),
      };
      std::vector<Row> got;
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got.push_back(tile.RowAt(r));
      }
      EXPECT_EQ(got, expected);
    }

    // Block 0 (u16 kDict) + Block 1 (AppendNulls) + Block 2 (different u16
    // dict -> EnsureWriter flat materialization).
    {
      tbl.SetLSTableStore(build_store(/*include_mix_block=*/true));
      PipelineContext ctx(&ro, QueryMemoryGrant{});
      ParallelTableScanSource scan(&tbl, schema);
      scan.SetCapturePositions(false);
      ASSERT_SUCCESS(scan.Open(&ctx));
      TileArena arena = MakePipelineWireArena();
      TileView tile;
      std::vector<Row> got;
      while (true) {
        arena.Reset();
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              scan.NextTile(&ctx, arena, &tile, 64));
        if (!more) break;
        for (uint32_t r = 0; r < tile.Size(); ++r) {
          got.push_back(tile.RowAt(r));
        }
      }
      const std::vector<Row> expected = {
          Row({Value("a_0")}), Row({Value("a_299")}), Row({Value("a_150")}),
          Row({Value()}),      Row({Value()}),        Row({Value("b_257")}),
          Row({Value("b_1")}),
      };
      EXPECT_EQ(got, expected);
    }
    ASSERT_SUCCESS(ro.Abort());
  }

  // Part 2: Paged TLCS scan with uncovered base IntegerPeekCompare
  // (row_filter_ == nullptr) must not use tlcs_pin and must filter rows.
  {
    const std::string db_name = "w4_tlcs_peek_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    const Schema schema("tp_peek_t", {Column("id", ValueType::kInt64),
                                      Column("tag", ValueType::kVarChar)});
    std::vector<Row> expected;
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
      for (int64_t i = 0; i < 300; ++i) {
        Row r({Value(i), Value("t_" + std::to_string(i % 4))});
        ASSERT_SUCCESS(tbl.Insert(tx.txn_, r).GetStatus());
        if (i >= 100) {
          expected.push_back(std::move(r));
        }
      }
      ASSERT_SUCCESS(tx.PreCommit());
    }
    {
      TransactionContext c = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(c, "tp_peek_t"));
      ASSERT_SUCCESS(c.PreCommit());
    }
    db.reset();

    ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                          Database::Create(db_name));
    db = std::move(reopened);

    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_peek_t"));
    const auto tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    ASSERT_TRUE(tlcs->IsPaged());

    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ParallelTableScanSource scan(
        &tbl, schema, {},
        {IntegerPeekCompare{0, BinaryOperation::kGreaterThanEquals,
                            int64_t{100}}});
    scan.SetCapturePositions(false);
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::ostringstream exp;
    scan.DumpExplain(exp, 0);
    EXPECT_EQ(exp.str().find("tlcs_pin=true"), std::string::npos) << exp.str();

    TileArena arena = MakePipelineWireArena();
    TileView tile;
    std::vector<Row> got;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 128));
      if (!more) break;
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got.push_back(tile.RowAt(r));
      }
    }
    EXPECT_EQ(got, expected);
    ASSERT_SUCCESS(ro.Abort());
  }
}

TEST(PipelineP3aTest, DictSurvivesFilterProjectSharedCteAndSpillableStore) {
  constexpr uint32_t kRows = 64;
  const Schema in_schema("d_in", {Column("id", ValueType::kInt64),
                                  Column("tag", ValueType::kVarChar)});
  const Schema proj_schema("d_proj", {Column("tag", ValueType::kVarChar),
                                      Column("id", ValueType::kInt64)});
  const std::array<std::string, 3> dict_strs = {
      "dict_shared_alpha_payload_0001",
      "dict_shared_beta_payload_0002",
      "dict_shared_gamma_payload_0003",
  };

  TileArena src_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  auto* ids = src_arena.AllocTypedPadded<int64_t>(kRows, false).Value();
  auto* dict_slices =
      src_arena.AllocTypedPadded<StringSlice>(dict_strs.size(), false).Value();
  for (size_t i = 0; i < dict_strs.size(); ++i) {
    dict_slices[i] = src_arena.StoreSlice(dict_strs[i]).Value();
  }
  auto* codes = src_arena.AllocTypedPadded<uint8_t>(kRows, false).Value();
  auto* null_bm = src_arena.AllocNullBitmap(kRows, true).Value();
  uint32_t nulls = 0;
  std::vector<Row> expected;
  for (uint32_t r = 0; r < kRows; ++r) {
    ids[r] = static_cast<int64_t>(r);
    if (r % 7 == 0) {
      null_bm[r >> 6U] |= (uint64_t{1} << (r & 63U));
      codes[r] = 0;
      ++nulls;
    } else {
      codes[r] = static_cast<uint8_t>(r % dict_strs.size());
    }
    if (r % 2 == 0) {
      Value tag = (r % 7 == 0) ? Value() : Value(std::string(dict_strs[r % 3]));
      expected.emplace_back(std::vector<Value>{std::move(tag), Value(ids[r])});
    }
  }
  TileColumnView id_col;
  id_col.logical_type = ValueType::kInt64;
  id_col.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  id_col.encoding = TileEncoding::kFlat;
  id_col.data = ids;
  id_col.phys_rows = kRows;
  TileColumnView tag_col;
  tag_col.logical_type = ValueType::kVarChar;
  tag_col.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
  tag_col.encoding = TileEncoding::kDict;
  tag_col.data = codes;
  tag_col.null_bm = null_bm;
  tag_col.phys_rows = kRows;
  tag_col.null_count = nulls;
  tag_col.repr = ReprFacts{
      .alignment = static_cast<uint32_t>(kTileAlignBytes),
      .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
      .slice_zero_padded = true,
  };
  tag_col.meta.dict = TileDictMeta{
      .values = dict_slices,
      .dict_size = static_cast<uint32_t>(dict_strs.size()),
      .code_bytes = 1,
      .ordered = true,
      .dict_id = NextTileDictId(),
      .gen = 1,
  };
  TileView input;
  input.SetColumns(kRows, {id_col, tag_col});

  // Filter (id % 2 == 0) -> Project (tag, id).
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kModulo,
                          ConstantValueExp(Value(int64_t{2}))),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0})));
  FilterOp filter(pred, in_schema);
  ProjectOp project({NamedExpression("tag", ColumnName("tag")),
                     NamedExpression("id", ColumnName("id"))},
                    in_schema);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_SUCCESS(filter.Open(&ctx));
  ASSERT_SUCCESS(project.Open(&ctx));

  TileArena filter_arena = MakePipelineWireArena();
  TileView filtered;
  bool exhausted = false;
  bool passed_through = false;
  ASSERT_SUCCESS(filter.ProcessTilePassThrough(
      &ctx, input, filter_arena, &filtered, &exhausted, &passed_through));
  ASSERT_FALSE(passed_through);
  EXPECT_EQ(filtered.Col(1).encoding, TileEncoding::kDict);

  TileArena proj_arena = MakePipelineWireArena();
  TileView projected;
  ASSERT_SUCCESS(
      project.ProcessTile(&ctx, filtered, proj_arena, &projected, &exhausted));
  EXPECT_EQ(projected.Col(0).encoding, TileEncoding::kDict);

  // SharedCte (in-memory CloneTileToPinned with preserve_dict=true).
  {
    auto state = std::make_shared<OocSharedCteState>(proj_schema);
    OocSharedCteSink sink(state);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, projected));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    OocSharedCteSource reader(state);
    ASSERT_SUCCESS(reader.Open(&ctx));
    TileArena out_arena = MakePipelineWireArena();
    TileView out;
    ASSIGN_OR_ASSERT_FAIL(bool, got_more,
                          reader.NextTile(&ctx, out_arena, &out, 128));
    ASSERT_TRUE(got_more);
    EXPECT_EQ(out.Col(0).encoding, TileEncoding::kDict);
    EXPECT_NE(out.Col(0).meta.dict.dict_id, 0U);
    std::vector<Row> got;
    for (uint32_t r = 0; r < out.Size(); ++r) got.push_back(out.RowAt(r));
    EXPECT_EQ(got, expected);
    reader.MarkDone();
  }

  // SpillableStore (force_spill=true -> DI-06 WriteTile/DecodeTile kDict).
  {
    SpillStore spill_store;
    SpillableStore store(SpillableStore::Options{
        .spill_store = &spill_store,
        .force_spill = true,
    });
    ASSERT_SUCCESS(store.AppendTile(projected));
    ASSERT_SUCCESS(store.Seal());
    TileArena out_arena = MakePipelineWireArena();
    TileView out;
    ASSIGN_OR_ASSERT_FAIL(bool, got_more, store.NextTile(out_arena, &out));
    ASSERT_TRUE(got_more);
    EXPECT_EQ(out.Col(0).encoding, TileEncoding::kDict);
    EXPECT_NE(out.Col(0).meta.dict.dict_id, 0U);
    std::vector<Row> got;
    for (uint32_t r = 0; r < out.Size(); ++r) got.push_back(out.RowAt(r));
    EXPECT_EQ(got, expected);
  }
}

TEST(PipelineP3aTest, TlcsScanEmitsZeroCopyForBpTilesAndPreservesMvccParity) {
  ScopedEnvVar force_scheme("TINYLAMB_FORCE_SCHEME", "FOR_BP");
  const std::string db_name = "tlcs_scan_forbp_" + RandomString();
  const Schema schema("forbp_t", {Column("id", ValueType::kInt64),
                                  Column("k", ValueType::kInt64),
                                  Column("d", ValueType::kDate)});
  constexpr int64_t kRows = 2500;
  std::vector<Row> expected;
  expected.reserve(static_cast<size_t>(kRows));
  int64_t expected_sum_k = 0;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      const bool k_null = (i % 67 == 0);
      const bool d_null = (i % 83 == 0);
      const int64_t k = 5000 + ((i * 73) % 900);
      const Value vk = k_null ? Value() : Value(k);
      const Value vd =
          d_null ? Value() : Value::DateFromDays(19500 + (i % 365));
      if (!k_null) {
        expected_sum_k += k;
      }
      Row row({Value(i), vk, vd});
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, row).GetStatus());
      expected.push_back(std::move(row));
    }
    ASSERT_SUCCESS(tx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "forbp_t"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  for (const char* mmap_limit : {"16777216", "0"}) {
    ScopedEnvVar limit_env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", mmap_limit);
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "forbp_t"));
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ParallelTableScanSource scan(&tbl, schema);
    scan.SetCapturePositions(false);
    ASSERT_SUCCESS(scan.Open(&ctx));
    TileArena arena = MakePipelineWireArena();
    std::vector<Row> got;
    bool saw_forbp_k = false;
    bool saw_forbp_d = false;
    bool saw_fastlanes = false;
    bool saw_tail = false;
    while (true) {
      TileView tile;
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            scan.NextTile(&ctx, arena, &tile, 1024));
      if (!more) {
        break;
      }
      ASSERT_TRUE(tile.Valid());
      if (tile.Col(1).encoding == TileEncoding::kForBp) {
        saw_forbp_k = true;
        saw_fastlanes |= tile.Col(1).meta.for_bp.fastlanes;
        saw_tail |= !tile.Col(1).meta.for_bp.fastlanes;
      }
      if (tile.Col(2).encoding == TileEncoding::kForBp) {
        saw_forbp_d = true;
      }
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got.push_back(tile.RowAt(r));
      }
      arena.Reset();
    }
    EXPECT_TRUE(saw_forbp_k) << "mmap=" << mmap_limit;
    EXPECT_TRUE(saw_forbp_d) << "mmap=" << mmap_limit;
    EXPECT_TRUE(saw_fastlanes) << "mmap=" << mmap_limit;
    EXPECT_TRUE(saw_tail) << "mmap=" << mmap_limit;
    ASSERT_EQ(got.size(), expected.size());
    std::sort(got.begin(), got.end(), [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    EXPECT_EQ(got, expected) << "mmap=" << mmap_limit;

    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, res,
        SqlEngine(*db).Execute(
            ro, "SELECT COUNT(*), SUM(k), COUNT(d) FROM forbp_t;"));
    const std::vector<Row> sql_rows = res.Collect();
    ASSERT_SUCCESS(res.GetStatus());
    ASSERT_EQ(sql_rows.size(), 1U);
    EXPECT_EQ(sql_rows[0][0], Value(kRows));
    EXPECT_EQ(sql_rows[0][1], Value(expected_sum_k));
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Concurrent MVCC mutation must invalidate the zero-copy TLCS path cleanly.
  {
    ScopedEnvVar limit_env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "16777216");
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, wtbl, db->GetTable(writer, "forbp_t"));
    ASSERT_SUCCESS(
        wtbl.Insert(writer.txn_, Row({Value(kRows), Value(int64_t{777}),
                                      Value::DateFromDays(20000)}))
            .GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());

    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, res,
        SqlEngine(*db).Execute(ro, "SELECT COUNT(*), SUM(k) FROM forbp_t;"));
    const std::vector<Row> rows = res.Collect();
    ASSERT_SUCCESS(res.GetStatus());
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(kRows + 1));
    EXPECT_EQ(rows[0][1], Value(expected_sum_k + 777));
    ASSERT_SUCCESS(ro.PreCommit());
    db->DeleteAll();
  }
}

TEST(PipelineP3aTest, WorkerFilterEncodedDomainDictForBpAndRleJitAndParity) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  const ScopedEnvVar mapping("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "16777216");
  const std::string db_name = "wf_enc_dom_" + RandomString();
  const Schema schema("t", {Column("k_for", ValueType::kInt64),
                            Column("k_rle", ValueType::kInt64),
                            Column("tag", ValueType::kVarChar)});
  constexpr int64_t kRows = 2500;
  std::vector<Row> all_rows;
  all_rows.reserve(static_cast<size_t>(kRows));
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      const Value kf = (i % 79 == 0) ? Value() : Value(1000 + ((i * 37) % 600));
      const Value kr = (i % 101 == 0) ? Value() : Value((i / 64) % 5);
      const Value tg =
          (i % 53 == 0) ? Value() : Value("tag_" + std::to_string(i % 12));
      Row r({kf, kr, tg});
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, r).GetStatus());
      all_rows.push_back(std::move(r));
    }
    ASSERT_SUCCESS(tx.PreCommit());
    TransactionContext comp = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(comp, "t"));
    ASSERT_SUCCESS(comp.PreCommit());
    ASSERT_SUCCESS(
        db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus());
  }

  for (const bool disable_stage : {false, true}) {
    SCOPED_TRACE(disable_stage);
    const ScopedEnvVar no_jit("TINYLAMB_DISABLE_STAGE_JIT",
                              disable_stage ? "1" : nullptr);
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
    const bool expect_jit =
        !disable_stage && StageEvalEnabled() && JitInt64Kernels::Available();

    // 1. kDict VARCHAR LIKE + IN via EvalLSTableBlockFilter ->
    // JitEncodedCodecStage.
    {
      const Expression pred =
          BinaryExpressionExp(ColumnValueExp("tag"), BinaryOperation::kLike,
                              ConstantValueExp(Value("tag_1%")));
      auto compiled = relational_detail::CompileScanFilter(
          {pred}, schema, nullptr, /*compile_residual=*/false);
      ParallelTableScanSource scan(&tbl, schema);
      scan.SetRowFilter({pred}, std::move(compiled), {});
      PipelineContext ctx(&ro, QueryMemoryGrant{});
      ASSERT_SUCCESS(scan.Open(&ctx));
      std::vector<Row> got;
      DataChunk chunk;
      while (true) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(scan, &ctx, &chunk, 1024));
        if (!more) break;
        for (size_t i = 0; i < chunk.Size(); ++i) got.push_back(chunk.RowAt(i));
      }
      size_t expected_n = 0;
      for (const Row& r : all_rows) {
        if (!r[2].IsNull() && r[2].AsStringView().starts_with("tag_1")) {
          ++expected_n;
        }
      }
      EXPECT_EQ(got.size(), expected_n);
      if (expect_jit) {
        EXPECT_GT(ctx.lamb_dict_jit_batches.load(), 0U);
        EXPECT_GT(ctx.lamb_encoded_jit_batches.load(), 0U);
      } else {
        EXPECT_EQ(ctx.lamb_encoded_jit_batches.load(), 0U);
      }
    }

    // 2. kForBp range predicate via TryFilterPackedColumns -> JitEncodedStage.
    {
      const Expression pred = BinaryExpressionExp(
          ColumnValueExp("k_for"), BinaryOperation::kGreaterThan,
          ConstantValueExp(Value(int64_t{1300})));
      auto compiled = relational_detail::CompileScanFilter(
          {pred}, schema, nullptr, /*compile_residual=*/false);
      ParallelTableScanSource scan(&tbl, schema);
      scan.SetRowFilter({pred}, std::move(compiled), {});
      PipelineContext ctx(&ro, QueryMemoryGrant{});
      ASSERT_SUCCESS(scan.Open(&ctx));
      std::vector<Row> got;
      DataChunk chunk;
      while (true) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(scan, &ctx, &chunk, 1024));
        if (!more) break;
        for (size_t i = 0; i < chunk.Size(); ++i) got.push_back(chunk.RowAt(i));
      }
      size_t expected_n = 0;
      for (const Row& r : all_rows) {
        if (!r[0].IsNull() && r[0].AsInt64() > 1300) ++expected_n;
      }
      EXPECT_EQ(got.size(), expected_n);
      if (expect_jit) {
        EXPECT_GT(ctx.lamb_for_jit_batches.load(), 0U);
        EXPECT_GT(ctx.lamb_encoded_jit_batches.load(), 0U);
      } else {
        EXPECT_EQ(ctx.lamb_encoded_jit_batches.load(), 0U);
      }
    }

    // 3. kRle equality/range predicate with NULLs (run-level) via
    // JitEncodedStage.
    {
      const Expression pred = BinaryExpressionExp(
          ColumnValueExp("k_rle"), BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(Value(int64_t{3})));
      auto compiled = relational_detail::CompileScanFilter(
          {pred}, schema, nullptr, /*compile_residual=*/false);
      ParallelTableScanSource scan(&tbl, schema);
      scan.SetRowFilter({pred}, std::move(compiled), {});
      PipelineContext ctx(&ro, QueryMemoryGrant{});
      ASSERT_SUCCESS(scan.Open(&ctx));
      std::vector<Row> got;
      DataChunk chunk;
      while (true) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(scan, &ctx, &chunk, 1024));
        if (!more) break;
        for (size_t i = 0; i < chunk.Size(); ++i) got.push_back(chunk.RowAt(i));
      }
      size_t expected_n = 0;
      for (const Row& r : all_rows) {
        if (!r[1].IsNull() && r[1].AsInt64() >= 3) ++expected_n;
      }
      EXPECT_EQ(got.size(), expected_n);
      if (expect_jit) {
        EXPECT_GT(ctx.lamb_encoded_jit_batches.load(), 0U);
      } else {
        EXPECT_EQ(ctx.lamb_encoded_jit_batches.load(), 0U);
      }
    }

    ASSERT_SUCCESS(ro.Abort());
    if (disable_stage) {
      db->DeleteAll();
    }
  }
}

TEST(PipelineP3aTest, C12EncodingPreservingTransferFilterProjectAndGroupAgg) {
  constexpr uint32_t kN = 128;
  const Schema in_schema(
      "c12",
      {Column("id", ValueType::kInt64), Column("cn", ValueType::kInt64),
       Column("tag", ValueType::kVarChar), Column("rle", ValueType::kInt64),
       Column("fb", ValueType::kInt64), Column("bigd", ValueType::kInt64)});

  TileArena in_arena;
  std::vector<int64_t> ids(kN);
  std::array<uint64_t, 2> fb_nulls{};
  std::array<uint64_t, 1024> fl_deltas{};
  std::vector<std::string> tag_strs{"alpha", "beta", "gamma", "delta"};
  std::vector<StringSlice> tag_slices;
  for (const auto& s : tag_strs)
    tag_slices.push_back(StringSlice::MakeInline(s));
  std::vector<uint8_t> tag_codes(kN);
  std::vector<int64_t> bigd_vals(512);
  for (uint32_t i = 0; i < 512; ++i) bigd_vals[i] = static_cast<int64_t>(i * 3);
  std::vector<uint16_t> bigd_codes(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    ids[i] = static_cast<int64_t>(i);
    tag_codes[i] = static_cast<uint8_t>(i & 3U);
    bigd_codes[i] = static_cast<uint16_t>(i);
    fl_deltas[i] = i % 63U;
    if (i == 40U || i == 90U) {
      fb_nulls[i >> 6U] |= uint64_t{1} << (i & 63U);
    }
  }
  auto fl_buf =
      std::make_shared<std::vector<uint8_t>>(fastlanes::TileByteSize(6));
  fastlanes::PackTile1024U64(fl_deltas.data(), 6, fl_buf->data());
  int64_t const_val = 99;
  std::vector<int64_t> rle_vals{10, 0, 30, 40};
  std::vector<uint32_t> rle_ends{32, 64, 96, 128};
  uint64_t rle_rnull = uint64_t{1} << 1U;
  std::array<uint64_t, 2> rle_nulls{};
  for (uint32_t i = 32; i < 64; ++i) {
    rle_nulls[i >> 6U] |= uint64_t{1} << (i & 63U);
  }

  TileColumnView c_id;
  c_id.data = ids.data();
  c_id.phys_rows = kN;
  c_id.logical_type = ValueType::kInt64;
  c_id.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_id.repr.alignment = alignof(int64_t);

  TileColumnView c_cn;
  c_cn.data = &const_val;
  c_cn.phys_rows = kN;
  c_cn.logical_type = ValueType::kInt64;
  c_cn.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_cn.encoding = TileEncoding::kConst;
  c_cn.repr.alignment = alignof(int64_t);

  TileColumnView c_tag;
  c_tag.data = tag_codes.data();
  c_tag.phys_rows = kN;
  c_tag.logical_type = ValueType::kVarChar;
  c_tag.phys_type = PhysType::FromLogical(ValueType::kVarChar);
  c_tag.encoding = TileEncoding::kDict;
  c_tag.repr.alignment = 1;
  c_tag.meta.dict = TileDictMeta{.values = tag_slices.data(),
                                 .dict_size = 4,
                                 .code_bytes = 1,
                                 .dict_id = NextTileDictId(),
                                 .gen = 1};

  TileColumnView c_rle;
  c_rle.data = rle_vals.data();
  c_rle.null_bm = rle_nulls.data();
  c_rle.phys_rows = kN;
  c_rle.null_count = 32;
  c_rle.logical_type = ValueType::kInt64;
  c_rle.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_rle.encoding = TileEncoding::kRle;
  c_rle.repr.alignment = alignof(int64_t);
  c_rle.meta.rle = TileRleMeta{.run_ends = rle_ends.data(),
                               .run_null_bm = &rle_rnull,
                               .run_count = 4,
                               .run_id = NextTileDictId()};

  TileColumnView c_fb;
  c_fb.data = fl_buf->data();
  c_fb.null_bm = fb_nulls.data();
  c_fb.phys_rows = kN;
  c_fb.null_count = 2;
  c_fb.logical_type = ValueType::kInt64;
  c_fb.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_fb.encoding = TileEncoding::kForBp;
  c_fb.repr.alignment = 1;
  c_fb.meta.for_bp =
      TileForBpMeta{.base = 1000,
                    .first_row = 0,
                    .packed_bytes = static_cast<uint32_t>(fl_buf->size()),
                    .bit_width = 6,
                    .msb_first = false,
                    .fastlanes = true,
                    .stride = 1};

  TileColumnView c_bigd;
  c_bigd.data = bigd_codes.data();
  c_bigd.phys_rows = kN;
  c_bigd.logical_type = ValueType::kInt64;
  c_bigd.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_bigd.encoding = TileEncoding::kDict;
  c_bigd.repr.alignment = alignof(uint16_t);
  c_bigd.meta.dict = TileDictMeta{.values = bigd_vals.data(),
                                  .dict_size = 512,
                                  .code_bytes = 2,
                                  .dict_id = NextTileDictId(),
                                  .gen = 1};

  TileView input;
  input.SetColumns(kN, {c_id, c_cn, c_tag, c_rle, c_fb, c_bigd});
  input.AddPin(BufferPin::Wrap(fl_buf));
  ASSERT_TRUE(input.Valid());

  // Contiguous range filter: id >= 20 AND id < 100 (80 rows).
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("id"),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{20}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{100}))));
  FilterOp filter(pred, in_schema);
  ProjectOp project({NamedExpression("tag", ColumnName("tag")),
                     NamedExpression("cn", ColumnName("cn")),
                     NamedExpression("rle", ColumnName("rle")),
                     NamedExpression("fb", ColumnName("fb")),
                     NamedExpression("bigd", ColumnName("bigd"))},
                    in_schema);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  ASSERT_SUCCESS(filter.Open(&ctx));
  ASSERT_SUCCESS(project.Open(&ctx));

  TileArena filter_arena = MakePipelineWireArena();
  TileView filtered;
  bool exhausted = false;
  bool passed_through = false;
  ASSERT_SUCCESS(filter.ProcessTilePassThrough(
      &ctx, input, filter_arena, &filtered, &exhausted, &passed_through));
  ASSERT_FALSE(passed_through);
  ASSERT_TRUE(filtered.Valid());
  ASSERT_EQ(filtered.Size(), 80U);
  EXPECT_EQ(filtered.Col(1).encoding, TileEncoding::kConst);
  EXPECT_EQ(filtered.Col(2).encoding, TileEncoding::kDict);
  EXPECT_EQ(filtered.Col(3).encoding, TileEncoding::kRle);
  EXPECT_EQ(filtered.Col(4).encoding, TileEncoding::kForBp);
  EXPECT_EQ(filtered.Col(4).meta.for_bp.first_row, 20U);
  EXPECT_EQ(filtered.Col(4).null_count, 2U);
  // dict_size (512) > max(count=80, 256) flattens per C12 heuristic.
  EXPECT_EQ(filtered.Col(5).encoding, TileEncoding::kFlat);

  // Pass-through ProjectOp preserves encodings across selection.
  std::vector<uint32_t> sel;
  for (uint32_t i = 0; i < 64; ++i) sel.push_back(i);
  filtered.SetSelection(sel.data(), static_cast<uint32_t>(sel.size()));
  TileArena proj_arena = MakePipelineWireArena();
  TileView projected;
  ASSERT_SUCCESS(
      project.ProcessTile(&ctx, filtered, proj_arena, &projected, &exhausted));
  ASSERT_TRUE(projected.Valid());
  ASSERT_EQ(projected.Size(), 64U);
  EXPECT_EQ(projected.Col(0).encoding, TileEncoding::kDict);
  EXPECT_EQ(projected.Col(1).encoding, TileEncoding::kConst);
  EXPECT_EQ(projected.Col(2).encoding, TileEncoding::kRle);
  EXPECT_EQ(projected.Col(3).encoding, TileEncoding::kForBp);

  // Verify exact values and BufferPin survival after dropping local `fl_buf`.
  fl_buf.reset();
  input.Reset();
  filtered.Reset();
  for (uint32_t i = 0; i < 64; ++i) {
    const uint32_t orig = 20U + i;
    const Row r = projected.RowAt(i);
    EXPECT_EQ(r[0].AsStringView(), tag_strs[orig & 3U]);
    EXPECT_EQ(r[1].AsInt64(), 99);
    if (orig >= 32U && orig < 64U) {
      EXPECT_TRUE(r[2].IsNull());
    } else {
      EXPECT_EQ(r[2].AsInt64(), orig < 32U ? 10 : 30);
    }
    if (orig == 40U) {
      EXPECT_TRUE(r[3].IsNull());
    } else {
      EXPECT_EQ(r[3].AsInt64(), 1000 + static_cast<int64_t>(orig % 63U));
    }
    EXPECT_EQ(r[4].AsInt64(), static_cast<int64_t>(orig * 3U));
  }
}

TEST(PipelineP3aTest, C10RunAlignedIntersectionMultiRle3VlNullsAndFallback) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  constexpr uint32_t kN = 200;
  const Schema sc(
      "c10", {Column("r1", ValueType::kInt64), Column("r2", ValueType::kInt64),
              Column("ck", ValueType::kInt64)});

  // Mismatched run boundaries with 3VL NULL runs in both kRle columns:
  // r1: [0,30)=5, [30,70)=NULL, [70,120)=20, [120,200)=0
  // r2: [0,50)=2, [50,90)=2, [90,150)=NULL, [150,200)=3
  // Common refinement has 7 intervals (avg run len 200/7 = 28.5 >= 4).
  std::vector<int64_t> r1_vals{5, 0, 20, 0};
  std::vector<uint32_t> r1_ends{30, 70, 120, 200};
  uint64_t r1_rnull = uint64_t{1} << 1U;
  std::array<uint64_t, 4> r1_nulls{};
  for (uint32_t i = 30; i < 70; ++i)
    r1_nulls[i >> 6U] |= uint64_t{1} << (i & 63U);

  std::vector<int64_t> r2_vals{2, 9, 0, 3};
  std::vector<uint32_t> r2_ends{50, 90, 150, 200};
  uint64_t r2_rnull = uint64_t{1} << 2U;
  std::array<uint64_t, 4> r2_nulls{};
  for (uint32_t i = 90; i < 150; ++i)
    r2_nulls[i >> 6U] |= uint64_t{1} << (i & 63U);

  int64_t ck_val = 7;

  TileColumnView c_r1;
  c_r1.data = r1_vals.data();
  c_r1.null_bm = r1_nulls.data();
  c_r1.phys_rows = kN;
  c_r1.null_count = 40;
  c_r1.logical_type = ValueType::kInt64;
  c_r1.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_r1.encoding = TileEncoding::kRle;
  c_r1.repr.alignment = alignof(int64_t);
  c_r1.meta.rle = TileRleMeta{.run_ends = r1_ends.data(),
                              .run_null_bm = &r1_rnull,
                              .run_count = 4,
                              .run_id = NextTileDictId()};

  TileColumnView c_r2;
  c_r2.data = r2_vals.data();
  c_r2.null_bm = r2_nulls.data();
  c_r2.phys_rows = kN;
  c_r2.null_count = 60;
  c_r2.logical_type = ValueType::kInt64;
  c_r2.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_r2.encoding = TileEncoding::kRle;
  c_r2.repr.alignment = alignof(int64_t);
  c_r2.meta.rle = TileRleMeta{.run_ends = r2_ends.data(),
                              .run_null_bm = &r2_rnull,
                              .run_count = 4,
                              .run_id = NextTileDictId()};

  TileColumnView c_ck;
  c_ck.data = &ck_val;
  c_ck.phys_rows = kN;
  c_ck.logical_type = ValueType::kInt64;
  c_ck.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_ck.encoding = TileEncoding::kConst;
  c_ck.repr.alignment = alignof(int64_t);

  TileView rle_tile;
  rle_tile.SetColumns(kN, {c_r1, c_r2, c_ck});
  ASSERT_TRUE(rle_tile.Valid());

  TileArena flat_arena;
  TileView flat_tile;
  ASSERT_SUCCESS(rle_tile.CompactInto(flat_arena, &flat_tile,
                                      /*copy_strings=*/true,
                                      /*preserve_dict=*/false));

  using enum BinaryOperation;
  const std::vector<Expression> preds{
      // AND: TRUE AND NULL -> NULL (rejected).
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("r1"), kGreaterThan,
                              ConstantValueExp(Value(int64_t{10}))),
          kAnd,
          BinaryExpressionExp(ColumnValueExp("r2"), kEquals,
                              ConstantValueExp(Value(int64_t{9})))),
      // OR: TRUE OR NULL -> TRUE (kept), FALSE OR NULL -> FALSE.
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("r1"), kGreaterThan,
                              ConstantValueExp(Value(int64_t{10}))),
          kOr,
          BinaryExpressionExp(ColumnValueExp("r2"), kEquals,
                              ConstantValueExp(Value(int64_t{2})))),
      // IS NULL / IS NOT NULL.
      BinaryExpressionExp(
          UnaryExpressionExp(ColumnValueExp("r1"), UnaryOperation::kIsNull),
          kOr,
          UnaryExpressionExp(ColumnValueExp("r2"), UnaryOperation::kIsNull)),
      // Mixed kRle + kRle + kConst with IS DISTINCT FROM.
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("r1"), kIsDistinctFrom,
                              ConstantValueExp(Value(int64_t{5}))),
          kAnd,
          BinaryExpressionExp(ColumnValueExp("ck"), kEquals,
                              ConstantValueExp(Value(int64_t{7})))),
  };

  for (const bool disable_jit : {false, true}) {
    const ScopedEnvVar no_jit("TINYLAMB_DISABLE_STAGE_JIT",
                              disable_jit ? "1" : nullptr);
    const bool expect_jit =
        !disable_jit && StageEvalEnabled() && JitInt64Kernels::Available();
    for (size_t pi = 0; pi < preds.size(); ++pi) {
      const auto fstage = LambFilterStage::Match(preds[pi], sc);
      ASSERT_TRUE(fstage.has_value()) << "pi=" << pi;
      FilterOp rle_op(preds[pi], sc, fstage);
      FilterOp flat_op(preds[pi], sc, fstage);
      PipelineContext rle_ctx(nullptr, QueryMemoryGrant{}, 1);
      PipelineContext flat_ctx(nullptr, QueryMemoryGrant{}, 1);
      ASSERT_SUCCESS(rle_op.Open(&rle_ctx));
      ASSERT_SUCCESS(flat_op.Open(&flat_ctx));

      TileArena ra, fa;
      TileView ro, fo;
      bool rex = false;
      bool fex = false;
      ASSERT_SUCCESS(rle_op.ProcessTile(&rle_ctx, rle_tile, ra, &ro, &rex));
      ASSERT_SUCCESS(flat_op.ProcessTile(&flat_ctx, flat_tile, fa, &fo, &fex));
      ASSERT_EQ(ro.Size(), fo.Size())
          << "pi=" << pi << " nojit=" << disable_jit;
      for (uint32_t i = 0; i < ro.Size(); ++i) {
        EXPECT_EQ(ro.RowAt(i), fo.RowAt(i)) << "pi=" << pi << " i=" << i;
      }
      if (expect_jit) {
        EXPECT_GT(rle_ctx.lamb_rle_jit_batches.load(), 0U) << "pi=" << pi;
        EXPECT_GT(rle_ctx.lamb_encoded_jit_batches.load(), 0U) << "pi=" << pi;
      } else {
        EXPECT_EQ(rle_ctx.lamb_encoded_jit_batches.load(), 0U) << "pi=" << pi;
      }
    }
  }

  // Avg run length < 4 (runs of length 2 -> 100 runs) falls back with parity.
  std::vector<int64_t> short_vals(100);
  std::vector<uint32_t> short_ends(100);
  for (uint32_t i = 0; i < 100; ++i) {
    short_vals[i] = static_cast<int64_t>(i % 7U);
    short_ends[i] = (i + 1U) * 2U;
  }
  TileColumnView c_short = c_r1;
  c_short.data = short_vals.data();
  c_short.null_bm = nullptr;
  c_short.null_count = 0;
  c_short.meta.rle = TileRleMeta{.run_ends = short_ends.data(),
                                 .run_null_bm = nullptr,
                                 .run_count = 100,
                                 .run_id = NextTileDictId()};
  TileView short_tile;
  short_tile.SetColumns(kN, {c_short, c_r2, c_ck});
  ASSERT_TRUE(short_tile.Valid());
  const Expression spred =
      BinaryExpressionExp(ColumnValueExp("r1"), kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{4})));
  FilterOp sop(spred, sc, LambFilterStage::Match(spred, sc));
  PipelineContext sctx(nullptr, QueryMemoryGrant{}, 1);
  ASSERT_SUCCESS(sop.Open(&sctx));
  TileArena sa;
  TileView so;
  bool sex = false;
  ASSERT_SUCCESS(sop.ProcessTile(&sctx, short_tile, sa, &so, &sex));
  size_t exp_short = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    if (((i / 2U) % 7U) >= 4U) ++exp_short;
  }
  EXPECT_EQ(so.Size(), exp_short);
}

TEST(PipelineP3aTest, C10RunAlignedPredicateFiresOnReopenedTlcsSql) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  const ScopedEnvVar eager_early("TINYLAMB_JIT_EARLY_PROMOTION_ROWS", "64");
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const std::string prefix = "p3a_c10_sql_" + RandomString();
  auto run_sql = [](Database& db, TransactionContext& tx,
                    const std::string& sql) -> StatusOr<std::vector<Row>> {
    SqlEngine eng(db);
    ASSIGN_OR_RETURN(Executor, exec, eng.Prepare(tx, sql));
    std::vector<Row> out;
    Row row;
    RowPosition pos;
    while (exec->Next(&row, &pos)) out.push_back(std::move(row));
    RETURN_IF_FAIL(exec->GetStatus());
    return out;
  };
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix));
    TransactionContext tx = db->BeginContext();
    ASSERT_SUCCESS(run_sql(*db, tx,
                           "CREATE TABLE rle_t(rle_grp INT64, rle_flag INT64, "
                           "v INT64);")
                       .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(tx, "rle_t"));
    for (int64_t i = 0; i < 32768; ++i) {
      const Value g =
          (i >= 5000 && i < 5250) ? Value() : Value((i / 250) % 200);
      const Value f = (i >= 5100 && i < 5300) ? Value() : Value((i / 125) % 4);
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({g, f, Value(i % 17)})).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
    TransactionContext ctx_compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx_compact, "rle_t"));
    ASSERT_SUCCESS(ctx_compact.PreCommit());
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  for (const char* q : {
           "SELECT COUNT(*), SUM(v) FROM rle_t WHERE rle_grp >= 10 AND "
           "rle_grp < 120 AND rle_flag = 1",
           "SELECT COUNT(*), SUM(v) FROM rle_t WHERE rle_grp >= 10 AND "
           "rle_grp < 120 AND rle_flag IN (1, 2)",
       }) {
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, got,
                          run_sql(*db, ro, std::string(q) + ";"));
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, ex,
        run_sql(*db, ro, std::string("EXPLAIN ANALYZE ") + q + ";"));
    const ScopedEnvVar no_stage("TINYLAMB_DISABLE_STAGE_JIT", "1");
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ref,
                          run_sql(*db, ro, std::string(q) + ";"));
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
    EXPECT_EQ(got, ref) << q;
    std::string explain;
    for (const Row& r : ex) explain += std::string(r[0].AsStringView()) + "\n";
    if (StageEvalEnabled() && JitInt64Kernels::Available()) {
      EXPECT_NE(explain.find("c10_run_aligned_batches="), std::string::npos)
          << q << "\n"
          << explain;
    }
  }
}

TEST(PipelineP3aTest, CompactAggTrimsUnusedSumReservationsUnder8TPressure) {
  std::vector<Column> cols = {Column("k1", ValueType::kInt64),
                              Column("k2", ValueType::kInt64)};
  std::vector<Expression> aggs;
  for (int i = 0; i < 7; ++i) {
    const std::string name = "v" + std::to_string(i);
    cols.emplace_back(name, ValueType::kDouble);
    aggs.push_back(
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp(name)));
  }
  const Schema schema("t", std::move(cols));
  constexpr size_t kWorkers = 8;
  constexpr int64_t kGroupsPerWorker = 2000;
  // 8 * 2000 * 7 * 72 B = 8.06 MB phantom SumStorage, exceeding the 6 MB grant
  // even though live inline state is only ~1.8 MB when only 1% promote.
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(6U << 20));
  PipelineContext ctx(nullptr, std::move(grant), kWorkers);
  OocGroupAggSink sink(schema, {ColumnValueExp("k1"), ColumnValueExp("k2")},
                       aggs, schema);
  ASSERT_SUCCESS(sink.Init(&ctx, kWorkers));
  ASSERT_EQ(sink.WorkerCount(), kWorkers);
  for (size_t w = 0; w < kWorkers; ++w) {
    DataChunk input(schema);
    for (int64_t g = 0; g < kGroupsPerWorker; ++g) {
      std::vector<Value> vals(9, Value());
      vals[0] = Value(g / 20);
      vals[1] = Value(g % 20);
      vals[2 + (g % 7)] = Value(1.0);
      input.Append(Row(vals));
      if (g % 100 == 0) {
        vals[2 + (g % 7)] = Value(1e20);
        input.Append(Row(vals));
        vals[2 + (g % 7)] = Value(-1e20);
        input.Append(Row(vals));
      }
      if (input.Size() >= 1000 || g + 1 == kGroupsPerWorker) {
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, w, input));
        input.Reset(schema, 1024);
      }
    }
  }
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));
  EXPECT_EQ(ctx.spill_store.Stats().bytes_written, 0U);
  ASSERT_SUCCESS(source->Open(&ctx));
  TileArena arena = MakePipelineWireArena();
  size_t seen = 0;
  for (;;) {
    TileView res;
    ASSIGN_OR_ASSERT_FAIL(bool, got, source->NextTile(&ctx, arena, &res, 256));
    if (!got) break;
    seen += res.Size();
    arena.Reset();
  }
  EXPECT_EQ(seen, static_cast<size_t>(kGroupsPerWorker));
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, SharedSumTrimAmortizesGrantTrafficAcrossNewGroups) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble)});
  constexpr size_t kWorkers = 2;
  constexpr int64_t kGroups = 60000;
  // Past half of the worker budget every new group trims its own sum slots;
  // flushing the cache each time sent the next reserve back to the grant.
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(4U << 20));
  PipelineContext ctx(nullptr, std::move(grant), kWorkers);
  OocGroupAggSink sink(schema, {ColumnValueExp("k")},
                       std::vector<Expression>{AggregateExpressionExp(
                           AggregationType::kSum, ColumnValueExp("v"))},
                       schema);
  ASSERT_SUCCESS(sink.Init(&ctx, kWorkers));
  ASSERT_EQ(sink.WorkerCount(), kWorkers);
  DataChunk input(schema);
  for (int64_t g = 0; g < kGroups; ++g) {
    input.Append(Row({Value(g * 1000003), Value(1.0)}));
    if (input.Size() >= 1000 || g + 1 == kGroups) {
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
      input.Reset(schema, 1024);
    }
  }

  const OocGroupAggSink::SumTrimStats stats = sink.SumTrimStatsForTest();
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(source->Open(&ctx));
  TileArena arena = MakePipelineWireArena();
  size_t seen = 0;
  for (;;) {
    TileView res;
    ASSIGN_OR_ASSERT_FAIL(bool, got, source->NextTile(&ctx, arena, &res, 256));
    if (!got) break;
    for (size_t r = 0; r < res.Size(); ++r) {
      EXPECT_EQ(res.RowAt(r)[1], Value(1.0));
    }
    seen += res.Size();
    arena.Reset();
  }
  source.reset();

  EXPECT_EQ(seen, static_cast<size_t>(kGroups));
  EXPECT_GT(stats.trims, static_cast<uint64_t>(kGroups) / 4);
  EXPECT_LT(stats.grant_returns * 64, static_cast<uint64_t>(kGroups));
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, SumTrimReclaimsUnusedSlotsBeforeSpilling) {
  std::vector<Column> cols = {Column("k", ValueType::kInt64)};
  std::vector<Expression> aggs;
  for (int i = 0; i < 7; ++i) {
    const std::string name = "v" + std::to_string(i);
    cols.emplace_back(name, ValueType::kDouble);
    aggs.push_back(
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp(name)));
  }
  const Schema schema("t", std::move(cols));
  constexpr int64_t kGroups = 16000;
  // 16000 * 7 * 72 B = 8 MB of phantom SumStorage against a 2 MB grant: only
  // trimming on the refused reservation keeps the inline state resident.
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(2U << 20));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  OocGroupAggSink sink(schema, {ColumnValueExp("k")}, aggs, schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  DataChunk input(schema);
  for (int64_t g = 0; g < kGroups; ++g) {
    std::vector<Value> vals(8, Value(1.0));
    vals[0] = Value(g * 1000003);
    input.Append(Row(vals));
    if (input.Size() >= 1000 || g + 1 == kGroups) {
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
      input.Reset(schema, 1024);
    }
  }

  const OocGroupAggSink::SumTrimStats stats = sink.SumTrimStatsForTest();
  const uint64_t spilled = ctx.spill_store.Stats().bytes_written;
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(source->Open(&ctx));
  TileArena arena = MakePipelineWireArena();
  size_t seen = 0;
  for (;;) {
    TileView res;
    ASSIGN_OR_ASSERT_FAIL(bool, got, source->NextTile(&ctx, arena, &res, 256));
    if (!got) break;
    seen += res.Size();
    arena.Reset();
  }
  source.reset();

  EXPECT_GT(stats.trims, 0U);
  EXPECT_EQ(spilled, 0U);
  EXPECT_EQ(seen, static_cast<size_t>(kGroups));
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest,
     ScanTileWriterAndRuntimeFiltersPreserveHeterogeneousNullLogicalType) {
  TileArena arena = MakePipelineWireArena();
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, w,
      TileColumnWriter::BeginFlat(
          arena, ValueType::kNull, PhysType{.kind = PhysTypeKind::kBoxedValue},
          3, /*may_have_nulls=*/true,
          TileColumnWriter::Options{.zero_null_bitmap = true}));
  Value* vals = w.DataAs<Value>();
  tile_detail::SetNullBit(w.NullBitmap(), 0);
  vals[0] = Value{};
  vals[1] = Value(int64_t{7});
  vals[2] = Value("kept");
  TileColumnView col = w.Commit(3, /*known_null_count=*/1);
  col.logical_type = ValueType::kNull;
  col.is_heterogeneous = true;
  ASSERT_FALSE(col.IsAllNull());
  TileView src;
  src.SetColumns(3, {col});

  const Schema sc_int("het_scan_i", {Column("c", ValueType::kInt64)});
  const Schema sc_str("het_scan_s", {Column("c", ValueType::kVarChar)});
  TileView gathered;
  const std::array<uint32_t, 3> sel = {0, 1, 2};
  ASSERT_SUCCESS(ParallelTableScanSource::GatherTileThroughScanWriterForTest(
      sc_str, src, sel, arena, &gathered));
  ASSERT_EQ(gathered.Size(), 3U);
  EXPECT_TRUE(gathered.RowAt(0)[0].IsNull());
  EXPECT_EQ(gathered.RowAt(1)[0], Value(int64_t{7}));
  EXPECT_EQ(gathered.RowAt(2)[0], Value("kept"));
  EXPECT_TRUE(gathered.Col(0).is_heterogeneous);

  const std::string db_name = "het_rf_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(tx, sc_int).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(tx, sc_str).GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl_int, db->GetTable(ro, "het_scan_i"));
  ASSIGN_OR_ASSERT_FAIL(Table, tbl_str, db->GetTable(ro, "het_scan_s"));
  PipelineContext ctx(&ro, QueryMemoryGrant{});

  // Int runtime filter must not treat heterogeneous kNull as all-NULL.
  {
    ParallelTableScanSource scan(&tbl_int, sc_int);
    auto int_rf = RuntimeFilterBuilder::FromKeys({99});
    ASSERT_TRUE(scan.AttachRuntimeFilter(int_rf, 0, ValueType::kInt64));
    std::vector<uint32_t> kept;
    ASSERT_SUCCESS(scan.FilterTileRowsForTest(&ctx, src, &kept));
    EXPECT_EQ(kept, (std::vector<uint32_t>{0, 1, 2}));
  }

  // VarChar runtime filter must not treat heterogeneous kNull as all-NULL.
  {
    ParallelTableScanSource scan(&tbl_str, sc_str);
    StringRuntimeFilterBuilder str_builder;
    str_builder.Observe("other");
    auto str_rf = str_builder.Build();
    ASSERT_TRUE(scan.AttachRuntimeFilter(str_rf, 0, ValueType::kVarChar));
    std::vector<uint32_t> kept;
    ASSERT_SUCCESS(scan.FilterTileRowsForTest(&ctx, src, &kept));
    EXPECT_EQ(kept, (std::vector<uint32_t>{0, 1, 2}));
  }
}

TEST(PipelineP3aTest, LSTableCompositeRuntimeFilterIntDateVarcharAndParallel) {
  const std::string db_name = "lstable_crf_basic_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  const Schema schema(
      "crf_t",
      {Column("id", ValueType::kInt64), Column("dt", ValueType::kDate),
       Column("tag", ValueType::kVarChar), Column("val", ValueType::kInt64)});
  const Value d1 = Value::Date("2025-01-01");
  const Value d2 = Value::Date("2025-01-02");
  const Value d3 = Value::Date("2025-01-03");
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    const std::vector<Row> rows{
        Row({Value(int64_t{1}), d1, Value("Alpha"), Value(int64_t{10})}),
        Row({Value(int64_t{1}), d2, Value("alpha"), Value(int64_t{20})}),
        Row({Value(int64_t{2}), d1, Value("BETA"), Value(int64_t{30})}),
        Row({Value(int64_t{2}), d2, Value("beta"), Value(int64_t{40})}),
        Row({Value{}, d1, Value("Alpha"), Value(int64_t{50})}),
        Row({Value(int64_t{1}), Value{}, Value("Alpha"), Value(int64_t{60})}),
        Row({Value(int64_t{1}), d1, Value{}, Value(int64_t{70})}),
        Row({Value{}, Value{}, Value{}, Value(int64_t{80})}),
        Row({Value(int64_t{3}), d3, Value(""), Value(int64_t{90})}),
    };
    for (const Row& r : rows) {
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, r).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  auto make_int_date_rf =
      [](std::initializer_list<std::pair<int64_t, Value>> pairs) {
        StringRuntimeFilterBuilder b(/*case_insensitive=*/false);
        std::string buf;
        for (const auto& [k, d] : pairs) {
          buf.clear();
          AppendTupleKeyInt64(&buf, k);
          AppendTupleKeyInt64(&buf, d.value.int_value);
          b.Observe(buf);
        }
        return b.Build(/*allow_reject_all=*/true);
      };
  auto make_int_str_rf =
      [](std::initializer_list<std::pair<int64_t, std::string_view>> pairs,
         bool ci) {
        StringRuntimeFilterBuilder b(/*case_insensitive=*/false);
        std::string buf;
        for (const auto& [k, s] : pairs) {
          buf.clear();
          AppendTupleKeyInt64(&buf, k);
          AppendTupleKeyString(&buf, s, ci);
          b.Observe(buf);
        }
        return b.Build(/*allow_reject_all=*/true);
      };
  auto drain_vals = [](ParallelTableScanSource& scan, PipelineContext& ctx,
                       size_t val_col) {
    std::vector<int64_t> out;
    DataChunk batch;
    while (true) {
      auto more = TestNextChunk(scan, &ctx, &batch, 4);
      EXPECT_SUCCESS(more.GetStatus());
      if (!more.HasValue() || !more.Value()) break;
      for (size_t i = 0; i < batch.Size(); ++i) {
        out.push_back(batch.RowAt(i)[val_col].value.int_value);
      }
    }
    std::sort(out.begin(), out.end());
    return out;
  };

  TransactionContext ro = db->BeginReadOnlyContext();
  ro.txn_.SweepCommittedVersionChains();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "crf_t"));
  ASSERT_EQ(tbl.GetLSTableStore(), nullptr);
  PipelineContext ctx(&ro, QueryMemoryGrant{});

  // 1. (INT64, DATE) rejects cross-product pairs (1, d2) / (2, d1) and NULLs.
  {
    const auto rf = make_int_date_rf({{1, d1}, {2, d2}});
    ParallelTableScanSource scan(&tbl, schema);
    ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
        rf, {0, 1}, {ValueType::kInt64, ValueType::kDate}, {false, false}));
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::ostringstream exp;
    scan.DumpExplain(exp, 0);
    EXPECT_NE(exp.str().find("ranges=lstable"), std::string::npos) << exp.str();

    EXPECT_EQ(drain_vals(scan, ctx, 3), (std::vector<int64_t>{10, 40, 70}));
    EXPECT_EQ(rf->RejectedRows(), 6U);
  }

  // 2. Projection subset {0, 2, 3} with (INT64, VARCHAR) case-insensitive vs
  //    case-sensitive, plus empty string key.
  {
    const Schema proj_schema("crf_p", {Column("id", ValueType::kInt64),
                                       Column("tag", ValueType::kVarChar),
                                       Column("val", ValueType::kInt64)});
    const auto rf_ci = make_int_str_rf({{1, "ALPHA"}, {3, ""}}, true);
    ParallelTableScanSource scan_ci(&tbl, proj_schema,
                                    std::vector<slot_t>{0, 2, 3});
    ASSERT_TRUE(scan_ci.AttachCompositeRuntimeFilter(
        rf_ci, {0, 1}, {ValueType::kInt64, ValueType::kVarChar},
        {false, true}));
    ASSERT_SUCCESS(scan_ci.Open(&ctx));
    std::ostringstream exp;
    scan_ci.DumpExplain(exp, 0);
    EXPECT_NE(exp.str().find("ranges=lstable"), std::string::npos) << exp.str();

    EXPECT_EQ(drain_vals(scan_ci, ctx, 2),
              (std::vector<int64_t>{10, 20, 60, 90}));
    EXPECT_EQ(rf_ci->RejectedRows(), 5U);

    const auto rf_cs = make_int_str_rf({{1, "alpha"}}, false);
    ParallelTableScanSource scan_cs(&tbl, proj_schema,
                                    std::vector<slot_t>{0, 2, 3});
    ASSERT_TRUE(scan_cs.AttachCompositeRuntimeFilter(
        rf_cs, {0, 1}, {ValueType::kInt64, ValueType::kVarChar},
        {false, false}));
    ASSERT_SUCCESS(scan_cs.Open(&ctx));

    EXPECT_EQ(drain_vals(scan_cs, ctx, 2), (std::vector<int64_t>{20}));
    EXPECT_EQ(rf_cs->RejectedRows(), 8U);
  }

  // 3. Projection subset with row_filter_ + emit_slots_ narrowing + parallel.
  {
    const auto rf = make_int_date_rf({{1, d1}, {2, d2}, {3, d3}});
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp("val"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{40})));
    auto compiled =
        relational_detail::CompileScanFilter({pred}, schema, nullptr);
    auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
    ParallelTableScanSource scan(&tbl, schema);
    scan.SetRowFilter({pred}, std::move(compiled), std::move(programs));
    ASSERT_TRUE(scan.BindOutputColumns({0, 1, 3}, 4));
    ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
        rf, {0, 1}, {ValueType::kInt64, ValueType::kDate}, {false, false}));
    ASSERT_SUCCESS(scan.OpenParallel(&ctx, 4));
    std::ostringstream exp;
    scan.DumpExplain(exp, 0);
    EXPECT_NE(exp.str().find("ranges=lstable"), std::string::npos) << exp.str();

    std::mutex mu;
    std::vector<int64_t> got;
    ASSERT_SUCCESS(RunParallelTasks(4, [&](size_t wid) -> Status {
      DataChunk batch;
      while (true) {
        ASSIGN_OR_RETURN(bool, more,
                         TestNextChunkParallel(scan, &ctx, wid, &batch, 2));
        if (!more) break;
        std::lock_guard<std::mutex> lock(mu);
        for (size_t i = 0; i < batch.Size(); ++i) {
          got.push_back(batch.RowAt(i)[2].value.int_value);
        }
      }
      return Status::kSuccess;
    }));
    std::sort(got.begin(), got.end());
    EXPECT_EQ(got, (std::vector<int64_t>{40, 70, 90}));
  }

  // 4. Empty build (RejectsAll) returns 0 rows, keeps ranges=lstable, and
  //    records all rejected rows; Reset + re-Open stays consistent.
  {
    StringRuntimeFilterBuilder empty_b(/*case_insensitive=*/false);
    const auto reject_all = empty_b.Build(/*allow_reject_all=*/true);
    ASSERT_NE(reject_all, nullptr);
    ASSERT_TRUE(reject_all->RejectsAll());
    ParallelTableScanSource scan(&tbl, schema);
    ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
        reject_all, {0, 1}, {ValueType::kInt64, ValueType::kDate},
        {false, false}));
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::ostringstream exp;
    scan.DumpExplain(exp, 0);
    EXPECT_NE(exp.str().find("ranges=lstable"), std::string::npos) << exp.str();

    EXPECT_TRUE(drain_vals(scan, ctx, 3).empty());
    EXPECT_EQ(reject_all->RejectedRows(), 9U);

    ASSERT_SUCCESS(scan.Reset(&ctx));
    ASSERT_SUCCESS(scan.Open(&ctx));
    EXPECT_TRUE(drain_vals(scan, ctx, 3).empty());
  }

  // 5. Absent integer equality peek engages rejected_by_membership_ early exit
  //    even when a composite runtime filter is attached.
  {
    const auto rf = make_int_date_rf({{1, d1}});
    ParallelTableScanSource scan(
        &tbl, schema, std::nullopt,
        {IntegerPeekCompare{0, BinaryOperation::kEquals, int64_t{9999}}});
    ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
        rf, {0, 1}, {ValueType::kInt64, ValueType::kDate}, {false, false}));
    ASSERT_SUCCESS(scan.Open(&ctx));

    EXPECT_TRUE(drain_vals(scan, ctx, 3).empty());
    EXPECT_EQ(rf->RejectedRows(), 0U);
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest,
     LSTableCompositeRuntimeFilterResidualsCollationUnsignedPaxAndMvcc) {
  const std::string db_name = "lstable_crf_edge_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });

  // 1. Throwing residual (10 / b = 5) must NOT be masked by RejectsAll or a
  //    selective composite RF.
  {
    const Schema sc("err_t", {Column("a", ValueType::kInt64),
                              Column("b", ValueType::kInt64)});
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{2})}))
              .GetStatus());
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(int64_t{2}), Value(int64_t{0})}))
              .GetStatus());
      ASSERT_SUCCESS(tx.PreCommit());
    }
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "err_t"));
    const Expression div_eq_5 = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                            BinaryOperation::kDivide, ColumnValueExp("b")),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{5})));
    StringRuntimeFilterBuilder eb(/*case_insensitive=*/false);
    const auto reject_all = eb.Build(/*allow_reject_all=*/true);
    auto compiled =
        relational_detail::CompileScanFilter({div_eq_5}, sc, nullptr);
    auto programs = relational_detail::CompileWorkerFilter(compiled, sc);
    ParallelTableScanSource scan(&tbl, sc);
    scan.SetRowFilter({div_eq_5}, std::move(compiled), std::move(programs));
    ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
        reject_all, {0, 1}, {ValueType::kInt64, ValueType::kInt64},
        {false, false}));
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ASSERT_SUCCESS(scan.Open(&ctx));

    DataChunk batch;
    Status st = Status::kSuccess;
    while (true) {
      auto more = TestNextChunk(scan, &ctx, &batch, 16);
      if (!more.HasValue()) {
        st = more.GetStatus();
        break;
      }
      if (!more.Value()) break;
    }
    EXPECT_FALSE(st.ok());
    ASSERT_SUCCESS(ro.Abort());
  }

  // 2. und:ci collation column falls back cleanly and preserves exact rows.
  {
    Column ci_col("tag", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema sc("ci_t", {Column("id", ValueType::kInt64), ci_col});
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value("AbC")}))
                         .GetStatus());
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value("abc")}))
                         .GetStatus());
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value(int64_t{2}), Value("abc")}))
                         .GetStatus());
      ASSERT_SUCCESS(tx.PreCommit());
    }
    StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
    std::string buf;
    AppendTupleKeyInt64(&buf, 1);
    AppendTupleKeyString(&buf, "ABC", /*case_insensitive=*/true);
    sb.Observe(buf);
    const auto rf = sb.Build(/*allow_reject_all=*/true);

    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "ci_t"));
    ParallelTableScanSource scan(&tbl, sc);
    ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
        rf, {0, 1}, {ValueType::kInt64, ValueType::kVarChar}, {false, true}));
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ASSERT_SUCCESS(scan.Open(&ctx));

    DataChunk batch;
    size_t kept = 0;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(scan, &ctx, &batch, 16));
      if (!more) break;
      kept += batch.Size();
    }
    EXPECT_EQ(kept, 2U);
    ASSERT_SUCCESS(ro.Abort());
  }

  // 3. Unsigned key column is refused; unsigned payload column with signed
  //    composite RF keys falls back off LSTableFastPath and stays exact.
  {
    Column u_col("u", ValueType::kInt64);
    u_col.SetUnsigned(true);
    const Schema sc("u_t", {Column("k1", ValueType::kInt64),
                            Column("k2", ValueType::kInt64), u_col});
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{10}),
                                   Value(int64_t{-1}).WithUnsigned()}))
              .GetStatus());
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{20}),
                                   Value(int64_t{5}).WithUnsigned()}))
              .GetStatus());
      ASSERT_SUCCESS(tx.PreCommit());
    }
    StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
    std::string buf;
    AppendTupleKeyInt64(&buf, 1);
    AppendTupleKeyInt64(&buf, 10);
    sb.Observe(buf);
    const auto rf = sb.Build(/*allow_reject_all=*/true);

    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "u_t"));
    ParallelTableScanSource bad_scan(&tbl, sc);
    EXPECT_FALSE(bad_scan.AttachCompositeRuntimeFilter(
        rf, {0, 2}, {ValueType::kInt64, ValueType::kInt64}, {false, false}));

    ParallelTableScanSource ok_scan(&tbl, sc);
    ASSERT_TRUE(ok_scan.AttachCompositeRuntimeFilter(
        rf, {0, 1}, {ValueType::kInt64, ValueType::kInt64}, {false, false}));
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ASSERT_SUCCESS(ok_scan.Open(&ctx));
    std::vector<int64_t> got_k2;
    DataChunk batch;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunk(ok_scan, &ctx, &batch, 16));
      if (!more) break;
      for (size_t i = 0; i < batch.Size(); ++i) {
        got_k2.push_back(batch.RowAt(i)[1].value.int_value);
      }
    }
    EXPECT_EQ(got_k2, (std::vector<int64_t>{10}));
    ASSERT_SUCCESS(ro.Abort());
  }

  // 4. PAX-only numeric block and all-NULL block in
  //    TryFilterLSTableBlockSimpleForTest.
  {
    const Schema sc("pax_t", {Column("k1", ValueType::kInt64),
                              Column("k2", ValueType::kInt64)});
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
    StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
    std::string buf;
    AppendTupleKeyInt64(&buf, 0);
    AppendTupleKeyInt64(&buf, 0);
    sb.Observe(buf);
    const auto rf = sb.Build(/*allow_reject_all=*/true);
    ParallelTableScanSource scan(&tbl, sc);
    ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
        rf, {0, 1}, {ValueType::kInt64, ValueType::kInt64}, {false, false}));

    const std::array<uint8_t, 8> pax_hdr{
        kPaxNativeWireVersion,
        static_cast<uint8_t>(ValueType::kInt64),
        0,
        0,
        4,
        0,
        0,
        0};
    LSTablePageBlock pax_blk;
    pax_blk.row_count = 4;
    pax_blk.columns.resize(2);
    pax_blk.columns[0].type = ValueType::kInt64;
    pax_blk.columns[0].pax_native_bytes = pax_hdr;
    pax_blk.columns[1].type = ValueType::kInt64;
    pax_blk.columns[1].pax_native_bytes = pax_hdr;
    std::vector<uint32_t> sel;
    EXPECT_FALSE(scan.TryFilterLSTableBlockSimpleForTest(pax_blk, 0, 4, &sel));

    LSTablePageBlock null_blk;
    null_blk.row_count = 4;
    null_blk.columns.resize(2);
    null_blk.columns[0].type = ValueType::kNull;
    null_blk.columns[0].has_null = true;
    null_blk.columns[1].type = ValueType::kInt64;
    null_blk.columns[1].pax_native_bytes = pax_hdr;
    EXPECT_TRUE(scan.TryFilterLSTableBlockSimpleForTest(null_blk, 0, 4, &sel));
    EXPECT_TRUE(sel.empty());
    ASSERT_SUCCESS(tx.Abort());
  }

  // 5. MVCC visibility: uncommitted insert/delete is invisible to snapshot
  //    scanning with a composite runtime filter after LSTableStore is warmed.
  {
    const Schema sc("mvcc_t", {Column("k1", ValueType::kInt64),
                               Column("k2", ValueType::kInt64)});
    RowPosition row2_pos;
    {
      TransactionContext tx = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
              .GetStatus());
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, p2,
          tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{20})})));
      row2_pos = p2;
      ASSERT_SUCCESS(tx.PreCommit());
    }
    {
      TransactionContext warm = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(warm, "mvcc_t"));
      ASSERT_NE(GetOrBuildLSTableStore(warm.txn_, tbl, true, nullptr, false),
                nullptr);
      ASSERT_SUCCESS(warm.Abort());
    }
    TransactionContext writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, wtbl, db->GetTable(writer, "mvcc_t"));
    ASSERT_SUCCESS(
        wtbl.Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{30})}))
            .GetStatus());
    ASSERT_SUCCESS(wtbl.Delete(writer.txn_, row2_pos));

    StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
    std::string buf;
    for (int64_t k2 : {10, 20, 30}) {
      buf.clear();
      AppendTupleKeyInt64(&buf, 1);
      AppendTupleKeyInt64(&buf, k2);
      sb.Observe(buf);
    }
    const auto rf = sb.Build(/*allow_reject_all=*/true);

    TransactionContext reader = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, rtbl, db->GetTable(reader, "mvcc_t"));
    ParallelTableScanSource scan(&rtbl, sc);
    ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
        rf, {0, 1}, {ValueType::kInt64, ValueType::kInt64}, {false, false}));
    PipelineContext ctx(&reader, QueryMemoryGrant{});
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::vector<int64_t> seen;
    DataChunk batch;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(scan, &ctx, &batch, 16));
      if (!more) break;
      for (size_t i = 0; i < batch.Size(); ++i) {
        seen.push_back(batch.RowAt(i)[1].value.int_value);
      }
    }
    std::sort(seen.begin(), seen.end());
    EXPECT_EQ(seen, (std::vector<int64_t>{10, 20}));
    ASSERT_SUCCESS(reader.Abort());
    ASSERT_SUCCESS(writer.Abort());
  }

  // 6. FilterTileRowsForTest over a sparse selection vector (Parachute-style)
  //    maps logical indices through MapRow and preserves heterogeneous kNull.
  {
    const Schema sc("sel_t", {Column("k1", ValueType::kInt64),
                              Column("k2", ValueType::kInt64)});
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
    TileArena arena = MakePipelineWireArena();
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnWriter, w1,
        TileColumnWriter::BeginFlat(arena, ValueType::kInt64,
                                    PhysType{.kind = PhysTypeKind::kI64}, 4,
                                    /*may_have_nulls=*/false));
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnWriter, w2,
        TileColumnWriter::BeginFlat(
            arena, ValueType::kInt64, PhysType{.kind = PhysTypeKind::kI64}, 4,
            /*may_have_nulls=*/true, {.zero_null_bitmap = true}));
    w1.DataAs<int64_t>()[0] = 1;
    w1.DataAs<int64_t>()[1] = 2;
    w1.DataAs<int64_t>()[2] = 1;
    w1.DataAs<int64_t>()[3] = 3;
    w2.DataAs<int64_t>()[0] = 10;
    w2.DataAs<int64_t>()[1] = 20;
    tile_detail::SetNullBit(w2.NullBitmap(), 2);
    w2.DataAs<int64_t>()[3] = 30;
    TileView tv;
    tv.SetColumns(4, {w1.Commit(4, 0), w2.Commit(4, 1)});
    const std::array<uint32_t, 3> phys_sel{3, 2, 0};
    tv.SetSelection(phys_sel.data(), static_cast<uint32_t>(phys_sel.size()));

    StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
    std::string buf;
    AppendTupleKeyInt64(&buf, 1);
    AppendTupleKeyInt64(&buf, 10);
    sb.Observe(buf);
    const auto rf = sb.Build(/*allow_reject_all=*/true);
    ParallelTableScanSource scan(&tbl, sc);
    ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
        rf, {0, 1}, {ValueType::kInt64, ValueType::kInt64}, {false, false}));
    PipelineContext ctx(&tx, QueryMemoryGrant{});
    std::vector<uint32_t> kept;
    ASSERT_SUCCESS(scan.FilterTileRowsForTest(&ctx, tv, &kept));
    EXPECT_EQ(kept, (std::vector<uint32_t>{2U}));
    ASSERT_SUCCESS(tx.Abort());
  }
}

TEST(PipelineP3aTest, TlcsPinFastPathSupportsCompositeRuntimeFilter) {
  const std::string db_name = "tlcs_pin_crf_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  const Schema schema("tp_crf", {Column("id", ValueType::kInt64),
                                 Column("tag", ValueType::kVarChar),
                                 Column("val", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_,
                     Row({Value(i % 20), Value("t_" + std::to_string(i % 4)),
                          Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "tp_crf"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();

  ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_crf"));
  ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);
  ASSERT_TRUE(tbl.GetBackingTlcsStore()->IsPaged());

  StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
  std::string buf;
  AppendTupleKeyInt64(&buf, 2);
  AppendTupleKeyString(&buf, "T_2", /*case_insensitive=*/true);
  sb.Observe(buf);
  const auto rf = sb.Build(/*allow_reject_all=*/true);
  const Expression pred = BinaryExpressionExp(
      ColumnValueExp("val"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{300})));
  auto compiled = relational_detail::CompileScanFilter({pred}, schema, nullptr);
  auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
  ParallelTableScanSource scan(&tbl, schema);
  scan.SetCapturePositions(false);
  scan.SetRowFilter({pred}, std::move(compiled), std::move(programs));
  ASSERT_TRUE(scan.BindOutputColumns({0, 1}, 3));
  ASSERT_TRUE(scan.AttachCompositeRuntimeFilter(
      rf, {0, 1}, {ValueType::kInt64, ValueType::kVarChar}, {false, true}));
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  ASSERT_SUCCESS(scan.Open(&ctx));
  std::ostringstream exp;
  scan.DumpExplain(exp, 0);
  EXPECT_NE(exp.str().find("tlcs_pin=true"), std::string::npos) << exp.str();

  TileArena arena = MakePipelineWireArena();
  TileView tile;
  size_t count = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 64));
    if (!more) break;
    count += tile.Size();
  }
  // Values in [300, 399] with i % 20 == 2 (which implies i % 4 == 2):
  // 302, 322, 342, 362, 382 -> 5 rows.
  EXPECT_EQ(count, 5U);

  StringRuntimeFilterBuilder eb(/*case_insensitive=*/false);
  const auto reject_all = eb.Build(/*allow_reject_all=*/true);
  ParallelTableScanSource empty_scan(&tbl, schema);
  empty_scan.SetCapturePositions(false);
  ASSERT_TRUE(empty_scan.AttachCompositeRuntimeFilter(
      reject_all, {0, 1}, {ValueType::kInt64, ValueType::kVarChar},
      {false, true}));
  ASSERT_SUCCESS(empty_scan.OpenParallel(&ctx, 2));
  size_t empty_count = 0;
  for (size_t wid = 0; wid < 2; ++wid) {
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(
          bool, more, empty_scan.NextTileParallel(&ctx, wid, arena, &tile, 64));
      if (!more) break;
      empty_count += tile.Size();
    }
  }
  EXPECT_EQ(empty_count, 0U);
  EXPECT_EQ(reject_all->RejectedRows(), 400U);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, TlcsPinFastPathNotShadowedByProjectedLSTableStore) {
  const std::string db_name = "tlcs_pin_proj_shadow_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  const Schema schema("tp_shadow", {Column("a", ValueType::kInt64),
                                    Column("b", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(i), Value(i * 3)})).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "tp_shadow"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();

  ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_shadow"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_TRUE(tlcs->IsPaged());

  const std::vector<slot_t> proj_a = {0};
  const auto store_a = GetOrBuildLSTableStore(
      ro.txn_, tbl, /*allow_lazy_build=*/true, &proj_a, false);
  ASSERT_NE(store_a, nullptr);
  ASSERT_NE(tbl.GetProjectedLSTableStore(), nullptr);

  ParallelTableScanSource scan(&tbl, schema);
  scan.SetCapturePositions(false);
  ASSERT_TRUE(scan.BindOutputColumns({1}, 2));
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  ASSERT_SUCCESS(scan.Open(&ctx));

  std::ostringstream exp;
  scan.DumpExplain(exp, 0);
  EXPECT_NE(exp.str().find("ranges=tlcs"), std::string::npos) << exp.str();
  EXPECT_NE(exp.str().find("tlcs_pin=true"), std::string::npos) << exp.str();
  EXPECT_EQ(exp.str().find("ranges=lstable"), std::string::npos) << exp.str();

  TileArena arena = MakePipelineWireArena();
  TileView tile;
  size_t count = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 64));
    if (!more) break;
    count += tile.Size();
  }
  EXPECT_EQ(count, 400U);
  EXPECT_EQ(tlcs->CachedEncodedBlocksForTest(), 0U);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, TlcsPinFastPathSupportsTimestampAndDatetime) {
  const std::string db_name = "tlcs_pin_ts_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  const Schema schema("tp_ts", {Column("id", ValueType::kInt64),
                                Column("ts", ValueType::kTimestamp),
                                Column("dt", ValueType::kDatetime)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < 300; ++i) {
      Value ts = (i % 7 == 0)
                     ? Value()
                     : Value::Timestamp(TimestampValue{
                           1700000000 + i, static_cast<int32_t>(i * 1000)});
      Value dt = (i % 5 == 0)
                     ? Value()
                     : Value::Datetime(TimestampValue{
                           1700001000 + i, static_cast<int32_t>(i * 500)});
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value(i), ts, dt})).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "tp_ts"));
    ASSERT_SUCCESS(c.PreCommit());
  }
  db.reset();

  ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_ts"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_TRUE(tlcs->IsPaged());

  ParallelTableScanSource scan(&tbl, schema);
  scan.SetCapturePositions(false);
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  ASSERT_SUCCESS(scan.Open(&ctx));

  std::ostringstream exp;
  scan.DumpExplain(exp, 0);
  EXPECT_NE(exp.str().find("ranges=tlcs"), std::string::npos) << exp.str();
  EXPECT_NE(exp.str().find("tlcs_pin=true"), std::string::npos) << exp.str();

  TileArena arena = MakePipelineWireArena();
  TileView tile;
  size_t count = 0;
  size_t ts_nulls = 0;
  size_t dt_nulls = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 64));
    if (!more) break;
    DataChunk chunk;
    ASSERT_SUCCESS(MaterializeTileToDataChunk(tile, &chunk, &schema));
    for (size_t r = 0; r < chunk.Size(); ++r) {
      const Row row = chunk.RowAt(r);
      const int64_t id = row[0].AsInt64();
      const Value& ts = row[1];
      const Value& dt = row[2];
      if (id % 7 == 0) {
        EXPECT_TRUE(ts.IsNull());
        ++ts_nulls;
      } else {
        ASSERT_FALSE(ts.IsNull());
        EXPECT_EQ(ts.AsTimestamp().seconds, 1700000000 + id);
        EXPECT_EQ(ts.AsTimestamp().nanos, static_cast<int32_t>(id * 1000));
      }
      if (id % 5 == 0) {
        EXPECT_TRUE(dt.IsNull());
        ++dt_nulls;
      } else {
        ASSERT_FALSE(dt.IsNull());
        EXPECT_EQ(dt.AsDatetime().seconds, 1700001000 + id);
        EXPECT_EQ(dt.AsDatetime().nanos, static_cast<int32_t>(id * 500));
      }
      ++count;
    }
  }
  EXPECT_EQ(count, 300U);
  EXPECT_EQ(ts_nulls, 43U);
  EXPECT_EQ(dt_nulls, 60U);
  EXPECT_EQ(tlcs->CachedEncodedBlocksForTest(), 0U);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, EmitsUncollatedVarcharOverridesFailClosed) {
  const std::string db_name = "test_emit_uncoll_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  Column ci_col("ci_s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("bin_s", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Schema schema("t", {Column("s", ValueType::kVarChar),
                            Column("id", ValueType::kInt64), ci_col, bin_col});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value("abc"), Value(int64_t{1}),
                                            Value("X"), Value("Y")}))
                       .GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  auto scan = std::make_shared<ParallelTableScanSource>(&tbl, schema);
  ASSERT_TRUE(scan->EmitsUncollatedVarchar(0));
  ASSERT_FALSE(scan->EmitsUncollatedVarchar(1));
  ASSERT_FALSE(scan->EmitsUncollatedVarchar(2));
  ASSERT_FALSE(scan->EmitsUncollatedVarchar(3));

  DeferredPipelineSource deferred("d");
  EXPECT_FALSE(deferred.EmitsUncollatedVarchar(0));
  ASSERT_SUCCESS(deferred.Bind(scan, std::nullopt));
  EXPECT_TRUE(deferred.EmitsUncollatedVarchar(0));
  EXPECT_FALSE(deferred.EmitsUncollatedVarchar(1));
  EXPECT_FALSE(deferred.EmitsUncollatedVarchar(2));
  EXPECT_FALSE(deferred.EmitsUncollatedVarchar(9));

  const Schema plain_schema("p", {Column("s", ValueType::kVarChar)});
  for (bool spill : {false, true}) {
    auto state = std::make_shared<OocSharedCteState>(plain_schema);
    OocSharedCteSource cte_src(state);
    EXPECT_FALSE(cte_src.EmitsUncollatedVarchar(0));
    OocSharedCteSink sink(state);
    PipelineContext ctx(&ro, QueryMemoryGrant{}, 1);
    const bool prev_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(spill);
    ScopeExit restore_spill([prev_spill] {
      ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_spill);
    });
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    TileArena arena = MakePipelineWireArena();
    TileBuilder tb;
    tb.Reset(arena, plain_schema, 1, /*keep_positions=*/false);
    ASSERT_SUCCESS(tb.AppendRow(Row({Value("ok")})));
    TileView tile;
    ASSERT_SUCCESS(tb.Finish(&tile));
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    EXPECT_FALSE(cte_src.EmitsUncollatedVarchar(0));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, done,
                          sink.Finalize(&ctx));
    (void)done;
    EXPECT_TRUE(cte_src.EmitsUncollatedVarchar(0));
    EXPECT_FALSE(cte_src.EmitsUncollatedVarchar(1));
    state->ReleasePayload();
    EXPECT_FALSE(cte_src.EmitsUncollatedVarchar(0));
  }

  {
    auto state = std::make_shared<OocSharedCteState>(plain_schema);
    OocSharedCteSink sink(state);
    PipelineContext ctx(&ro, QueryMemoryGrant{}, 1);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    TileArena arena = MakePipelineWireArena();
    TileBuilder tb;
    tb.Reset(arena, plain_schema, 1, /*keep_positions=*/false);
    Value ci_val("AbC");
    ci_val.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    ASSERT_SUCCESS(tb.AppendRow(Row({std::move(ci_val)})));
    TileView tile;
    ASSERT_SUCCESS(tb.Finish(&tile));
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, done,
                          sink.Finalize(&ctx));
    (void)done;
    OocSharedCteSource cte_src(state);
    EXPECT_FALSE(cte_src.EmitsUncollatedVarchar(0));
  }

  {
    auto raw_state = std::make_shared<OocSharedCteState>(plain_schema);
    raw_state->published.store(true, std::memory_order_release);
    OocSharedCteSource cte_src(raw_state);
    EXPECT_FALSE(cte_src.EmitsUncollatedVarchar(0));
  }

  const Schema s_one("o", {Column("s", ValueType::kVarChar)});
  const Schema s_null("n", {Column("s", ValueType::kNull)});
  const Schema s_ci("c", {ci_col});
  const Schema s_bin("b", {bin_col});
  auto scan_s = std::make_shared<ParallelTableScanSource>(
      &tbl, s_one, std::vector<slot_t>{0});
  OocConcatSource both_ok(
      {{.source = scan_s, .operators = {}, .schema = s_one},
       {.source = scan_s, .operators = {}, .schema = s_one}},
      s_one);
  EXPECT_TRUE(both_ok.EmitsUncollatedVarchar(0));

  OocConcatSource with_provably_null(
      {{.source = scan_s, .operators = {}, .schema = s_one},
       {.source = std::make_shared<EmptyPipelineSource>(),
        .operators = {},
        .schema = s_null,
        .provably_null_cols = {1}}},
      s_one);
  EXPECT_TRUE(with_provably_null.EmitsUncollatedVarchar(0));

  OocConcatSource with_dynamic_null(
      {{.source = scan_s, .operators = {}, .schema = s_one},
       {.source = std::make_shared<EmptyPipelineSource>(),
        .operators = {},
        .schema = s_null}},
      s_one);
  EXPECT_FALSE(with_dynamic_null.EmitsUncollatedVarchar(0));

  OocConcatSource conflicting_coll(
      {{.source = scan_s, .operators = {}, .schema = s_ci},
       {.source = scan_s, .operators = {}, .schema = s_bin}},
      s_one);
  EXPECT_FALSE(conflicting_coll.EmitsUncollatedVarchar(0));

  auto unbound = std::make_shared<DeferredPipelineSource>("u");
  OocConcatSource with_unbound(
      {{.source = scan_s, .operators = {}, .schema = s_one},
       {.source = unbound, .operators = {}, .schema = s_one}},
      s_one);
  EXPECT_FALSE(with_unbound.EmitsUncollatedVarchar(0));
  ASSERT_SUCCESS(unbound->Bind(scan_s, std::nullopt));
  EXPECT_TRUE(with_unbound.EmitsUncollatedVarchar(0));

  auto proj_const_ok =
      std::make_shared<ProjectOp>(std::vector<NamedExpression>{NamedExpression(
                                      "s", ConstantValueExp(Value("lit")))},
                                  s_one);
  Value ci_lit("lit");
  ci_lit.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  auto proj_const_ci =
      std::make_shared<ProjectOp>(std::vector<NamedExpression>{NamedExpression(
                                      "s", ConstantValueExp(ci_lit))},
                                  s_one);
  auto proj_col = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{NamedExpression("s", ColumnValueExp("s"))},
      schema);
  OocConcatSource with_proj_ok(
      {{.source = scan, .operators = {proj_col}, .schema = s_one},
       {.source = scan_s, .operators = {proj_const_ok}, .schema = s_one}},
      s_one);
  EXPECT_TRUE(with_proj_ok.EmitsUncollatedVarchar(0));
  OocConcatSource with_proj_ci(
      {{.source = scan, .operators = {proj_col}, .schema = s_one},
       {.source = scan_s, .operators = {proj_const_ci}, .schema = s_one}},
      s_one);
  EXPECT_FALSE(with_proj_ci.EmitsUncollatedVarchar(0));

  // OocAdaptiveHashProbeSource: probe side, build side, and blocking ops.
  OocHashJoinSpec jspec;
  jspec.left_schema = schema;
  jspec.right_schema = s_one;
  jspec.left_cols = {0};
  jspec.right_cols = {0};
  jspec.kind = JoinKind::kInner;
  jspec.build_left = false;
  auto jctx = std::make_shared<OocHashJoinContext>(jspec);
  jctx->build_source_weak = scan_s;
  OocAdaptiveHashProbeSource probe(jctx, scan, {});
  EXPECT_TRUE(probe.EmitsUncollatedVarchar(0));
  EXPECT_FALSE(probe.EmitsUncollatedVarchar(2));
  EXPECT_TRUE(probe.EmitsUncollatedVarchar(4));
  OocAdaptiveHashProbeSource probe_blocked(jctx, scan, {proj_col});
  EXPECT_FALSE(probe_blocked.EmitsUncollatedVarchar(0));
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, FanoutPipelineSinkParallelCombineAndFinalize) {
  struct ProbeState {
    std::atomic<size_t> combine_calls{0};
    std::atomic<size_t> finalize_calls{0};
    std::atomic<size_t> scope_seen{0};
    std::atomic<size_t> in_flight{0};
    std::atomic<size_t> max_in_flight{0};
    std::mutex mu;
    std::condition_variable cv;
    size_t arrived{0};
    size_t wait_target{0};
  };
  class TrackingSink final : public PipelineSink {
   public:
    TrackingSink(size_t id, std::shared_ptr<ProbeState> st, Status combine_err,
                 bool throw_in_combine = false,
                 Status finalize_err = Status::kSuccess)
        : id_(id),
          st_(std::move(st)),
          combine_err_(std::move(combine_err)),
          throw_in_combine_(throw_in_combine),
          finalize_err_(std::move(finalize_err)) {}
    bool SupportsParallelConsume() const noexcept override { return true; }
    Status Init(PipelineContext*, size_t) override { return Status::kSuccess; }
    Status ConsumeTile(PipelineContext*, size_t, const TileView&) override {
      return Status::kSuccess;
    }
    Status Combine(PipelineContext*) override {
      st_->combine_calls.fetch_add(1, std::memory_order_relaxed);
      if (OocQueryScope::CurrentScope() != nullptr) {
        st_->scope_seen.fetch_add(1, std::memory_order_relaxed);
      }
      const size_t cur =
          st_->in_flight.fetch_add(1, std::memory_order_acq_rel) + 1;
      size_t prev = st_->max_in_flight.load(std::memory_order_relaxed);
      while (cur > prev &&
             !st_->max_in_flight.compare_exchange_weak(prev, cur)) {
      }
      if (st_->wait_target > 1) {
        std::unique_lock lock(st_->mu);
        ++st_->arrived;
        st_->cv.notify_all();
        st_->cv.wait_for(lock, std::chrono::milliseconds(200),
                         [&] { return st_->arrived >= st_->wait_target; });
      }
      st_->in_flight.fetch_sub(1, std::memory_order_acq_rel);
      if (throw_in_combine_) {
        throw std::runtime_error("boom");
      }
      return combine_err_;
    }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext*) override {
      st_->finalize_calls.fetch_add(1, std::memory_order_relaxed);
      if (!finalize_err_.ok()) return finalize_err_;
      return std::make_shared<TileVectorSource>(
          std::vector<TileView>{}, "branch_" + std::to_string(id_));
    }
    std::string Describe() const override { return "TrackingSink"; }

   private:
    size_t id_;
    std::shared_ptr<ProbeState> st_;
    Status combine_err_;
    bool throw_in_combine_;
    Status finalize_err_;
  };

  constexpr size_t kBranches = 4;
  {
    auto st = std::make_shared<ProbeState>();
    const size_t par = ParallelWorkerCount(kBranches);
    st->wait_target = std::min<size_t>(par, 2);
    std::vector<FanoutPipelineSink::Branch> branches;
    std::vector<std::shared_ptr<DeferredPipelineSource>> bindings;
    for (size_t i = 0; i < kBranches; ++i) {
      auto bind = std::make_shared<DeferredPipelineSource>("b");
      bindings.push_back(bind);
      branches.push_back(FanoutPipelineSink::Branch{
          .name = "b" + std::to_string(i),
          .sink = std::make_shared<TrackingSink>(i, st, Status::kSuccess),
          .output_binding = std::move(bind),
      });
    }
    FanoutPipelineSink fanout(std::move(branches));
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(4U << 20));
    PipelineContext ctx(nullptr, std::move(grant), kBranches);
    ASSERT_SUCCESS(fanout.Init(&ctx, kBranches));
    ASSERT_SUCCESS(fanout.Combine(&ctx));
    EXPECT_EQ(st->combine_calls.load(), kBranches);
    if (par > 1) {
      EXPECT_EQ(st->scope_seen.load(), kBranches);
      EXPECT_GE(st->max_in_flight.load(), 2U);
    }
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                          fanout.Finalize(&ctx));
    (void)out;
    EXPECT_EQ(st->finalize_calls.load(), kBranches);
    for (size_t i = 0; i < kBranches; ++i) {
      ASSERT_NE(bindings[i]->Bound(), nullptr);
      EXPECT_EQ(bindings[i]->Bound()->Describe(),
                "branch_" + std::to_string(i));
    }
  }

  // Deterministic lowest-index error propagation in parallel Combine.
  {
    auto st = std::make_shared<ProbeState>();
    std::vector<FanoutPipelineSink::Branch> branches;
    for (size_t i = 0; i < kBranches; ++i) {
      Status err = Status::kSuccess;
      if (i == 1) err = Status::kRuntimeError;
      if (i == 3) err = Status::kInvalidArgument;
      branches.push_back(FanoutPipelineSink::Branch{
          .name = "e" + std::to_string(i),
          .sink = std::make_shared<TrackingSink>(i, st, err),
      });
    }
    FanoutPipelineSink fanout(std::move(branches));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, kBranches);
    ASSERT_SUCCESS(fanout.Init(&ctx, kBranches));
    const Status combined = fanout.Combine(&ctx);
    EXPECT_FALSE(combined.ok());
    EXPECT_TRUE(combined == Status::kRuntimeError ||
                combined == Status::kInvalidArgument);
  }

  // Exception translation in parallel Combine.
  {
    auto st = std::make_shared<ProbeState>();
    std::vector<FanoutPipelineSink::Branch> branches;
    for (size_t i = 0; i < kBranches; ++i) {
      branches.push_back(FanoutPipelineSink::Branch{
          .name = "x" + std::to_string(i),
          .sink = std::make_shared<TrackingSink>(i, st, Status::kSuccess,
                                                 /*throw_in_combine=*/i == 2),
      });
    }
    FanoutPipelineSink fanout(std::move(branches));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, kBranches);
    ASSERT_SUCCESS(fanout.Init(&ctx, kBranches));
    EXPECT_FALSE(fanout.Combine(&ctx).ok());
  }

  // Finalize error leaves remaining state clean and returns non-OK.
  {
    auto st = std::make_shared<ProbeState>();
    std::vector<FanoutPipelineSink::Branch> branches;
    for (size_t i = 0; i < kBranches; ++i) {
      branches.push_back(FanoutPipelineSink::Branch{
          .name = "f" + std::to_string(i),
          .sink = std::make_shared<TrackingSink>(
              i, st, Status::kSuccess, false,
              i == 2 ? Status::kMemoryLimitExceeded : Status::kSuccess),
      });
    }
    FanoutPipelineSink fanout(std::move(branches));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, kBranches);
    ASSERT_SUCCESS(fanout.Init(&ctx, kBranches));
    ASSERT_SUCCESS(fanout.Combine(&ctx));
    auto res = fanout.Finalize(&ctx);
    EXPECT_FALSE(res.HasValue());
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }

  // Cancellation propagation.
  {
    auto st = std::make_shared<ProbeState>();
    std::vector<FanoutPipelineSink::Branch> branches;
    for (size_t i = 0; i < kBranches; ++i) {
      branches.push_back(FanoutPipelineSink::Branch{
          .name = "c" + std::to_string(i),
          .sink = std::make_shared<TrackingSink>(i, st, Status::kSuccess),
      });
    }
    FanoutPipelineSink fanout(std::move(branches));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, kBranches);
    ASSERT_SUCCESS(fanout.Init(&ctx, kBranches));
    Transaction::ScopedThreadStatementDeadline expired(1);
    const Status combined = fanout.Combine(&ctx);
    EXPECT_FALSE(combined.ok());
    EXPECT_EQ(st->combine_calls.load(), 0U);
  }
}

TEST(PipelineP3aTest, OocConcatSourceParallelPullAndEarlyStop) {
  const std::string db_name = "concat_par_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  const Schema sa(
      "a", {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema sb(
      "b", {Column("id", ValueType::kInt64), Column("v", ValueType::kDouble)});
  const Schema se(
      "e", {Column("id", ValueType::kInt64), Column("v", ValueType::kDouble)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->CreateTable(tx, sa));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->CreateTable(tx, sb));
    ASSERT_SUCCESS(db->CreateTable(tx, se).GetStatus());
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          ta.Insert(tx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
      ASSERT_SUCCESS(
          tb.Insert(tx.txn_,
                    Row({Value(200 + i), Value(static_cast<double>(i) + 0.5)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(ro, "a"));
  ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(ro, "b"));
  ASSIGN_OR_ASSERT_FAIL(Table, te, db->GetTable(ro, "e"));
  auto scan_a = std::make_shared<ParallelTableScanSource>(
      &ta, sa, std::nullopt, std::vector<IntegerPeekCompare>{}, 1);
  auto scan_e = std::make_shared<ParallelTableScanSource>(
      &te, se, std::nullopt, std::vector<IntegerPeekCompare>{}, 1);
  auto scan_b = std::make_shared<ParallelTableScanSource>(
      &tb, sb, std::nullopt, std::vector<IntegerPeekCompare>{}, 1);
  OocConcatSource concat({{.source = scan_a, .operators = {}, .schema = sa},
                          {.source = scan_e, .operators = {}, .schema = se},
                          {.source = scan_b, .operators = {}, .schema = sb}},
                         sb);
  EXPECT_TRUE(concat.SupportsParallelPull());

  constexpr size_t kWorkers = 8;
  PipelineContext ctx(&ro, QueryMemoryGrant{}, kWorkers);
  ASSERT_SUCCESS(concat.OpenParallel(&ctx, kWorkers));
  std::mutex mu;
  std::vector<std::pair<int64_t, double>> got;
  Status pull_err = Status::kSuccess;
  ASSERT_SUCCESS(RunParallelTasks(kWorkers, [&](size_t wid) {
    TileArena arena = MakePipelineWireArena();
    TileView tile;
    auto zero = concat.NextTileParallel(&ctx, wid, arena, &tile, 0);
    if (!zero.HasValue() || zero.Value()) {
      std::lock_guard lock(mu);
      pull_err = Status::kRuntimeError;
    }
    while (true) {
      arena.Reset();
      auto more = concat.NextTileParallel(&ctx, wid, arena, &tile, 32);
      if (!more.HasValue()) {
        std::lock_guard lock(mu);
        if (pull_err.ok()) pull_err = more.GetStatus();
        break;
      }
      if (!more.Value()) break;
      std::lock_guard lock(mu);
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        const Row row = tile.RowAt(r);
        got.emplace_back(row[0].value.int_value, row[1].value.double_value);
      }
    }
    concat.ReleaseParallelWorker(wid);
  }));
  ASSERT_SUCCESS(pull_err);
  ASSERT_EQ(got.size(), 400U);
  std::ranges::sort(got);
  for (int64_t i = 0; i < 200; ++i) {
    EXPECT_EQ(got[i].first, i);
    EXPECT_DOUBLE_EQ(got[i].second, static_cast<double>(i * 2));
    EXPECT_EQ(got[200 + i].first, 200 + i);
    EXPECT_DOUBLE_EQ(got[200 + i].second, static_cast<double>(i) + 0.5);
  }

  // Early stop + reopen replays cleanly, and custom parallel branch receives
  // ReleaseParallelWorker for every worker.
  class ReleaseTrackSource final : public PipelineSource {
   public:
    ReleaseTrackSource(bool fail_on_pull,
                       std::shared_ptr<std::atomic<uint32_t>> mask)
        : fail_(fail_on_pull), mask_(std::move(mask)) {}
    bool SupportsParallelPull() const noexcept override { return true; }
    Status OpenParallel(PipelineContext*, size_t) override {
      next_.store(0, std::memory_order_relaxed);
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    StatusOr<bool> NextTileParallel(PipelineContext*, size_t, TileArena& arena,
                                    TileView* out, size_t max_rows) override {
      if (max_rows == 0) return false;
      if (fail_) return Status::kRuntimeError;
      const size_t idx = next_.fetch_add(1, std::memory_order_relaxed);
      if (idx >= 16) return false;
      const Schema s("r", {Column("id", ValueType::kInt64)});
      TileBuilder tb;
      tb.Reset(arena, s, 1, false);
      RETURN_IF_FAIL(tb.AppendRow(Row({Value(static_cast<int64_t>(idx))})));
      RETURN_IF_FAIL(tb.Finish(out));
      return true;
    }
    void ReleaseParallelWorker(size_t wid) noexcept override {
      if (wid < 32) {
        mask_->fetch_or(uint32_t{1} << wid, std::memory_order_acq_rel);
      }
    }
    std::string Describe() const override { return "ReleaseTrack"; }

   private:
    bool fail_;
    std::atomic<size_t> next_{0};
    std::shared_ptr<std::atomic<uint32_t>> mask_;
  };

  const Schema s1("r", {Column("id", ValueType::kInt64)});
  auto mask0 = std::make_shared<std::atomic<uint32_t>>(0);
  auto mask1 = std::make_shared<std::atomic<uint32_t>>(0);
  OocConcatSource early(
      {{.source = std::make_shared<ReleaseTrackSource>(false, mask0),
        .operators = {},
        .schema = s1},
       {.source = std::make_shared<ReleaseTrackSource>(false, mask1),
        .operators = {},
        .schema = s1}},
      s1);
  ASSERT_TRUE(early.SupportsParallelPull());
  ASSERT_SUCCESS(early.OpenParallel(&ctx, kWorkers));
  ASSERT_SUCCESS(RunParallelTasks(kWorkers, [&](size_t wid) {
    TileArena arena = MakePipelineWireArena();
    TileView tile;
    (void)early.NextTileParallel(&ctx, wid, arena, &tile, 1);
    early.ReleaseParallelWorker(wid);
  }));
  EXPECT_EQ(mask0->load(), (uint32_t{1} << kWorkers) - 1U);
  EXPECT_EQ(mask1->load(), (uint32_t{1} << kWorkers) - 1U);

  // Error from a parallel branch propagates cleanly.
  auto mask_err = std::make_shared<std::atomic<uint32_t>>(0);
  OocConcatSource failing(
      {{.source = std::make_shared<ReleaseTrackSource>(true, mask_err),
        .operators = {},
        .schema = s1}},
      s1);
  ASSERT_SUCCESS(failing.OpenParallel(&ctx, 2));
  {
    TileArena arena = MakePipelineWireArena();
    TileView tile;
    auto res = failing.NextTileParallel(&ctx, 0, arena, &tile, 4);
    EXPECT_FALSE(res.HasValue());
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kRuntimeError);
    failing.ReleaseParallelWorker(0);
    failing.ReleaseParallelWorker(1);
  }
  EXPECT_EQ(mask_err->load(), 3U);

  // stage_dynamic_, OnDemand deferred, and LimitOp must stay serial.
  const Schema s_null("n", {Column("id", ValueType::kNull)});
  OocConcatSource dynamic_null(
      {{.source = std::make_shared<ReleaseTrackSource>(false, mask0),
        .operators = {},
        .schema = s1},
       {.source = std::make_shared<ReleaseTrackSource>(false, mask1),
        .operators = {},
        .schema = s_null}},
      s1);
  EXPECT_FALSE(dynamic_null.SupportsParallelPull());
  EXPECT_EQ(dynamic_null.MaxParallelWorkers(&ctx), std::optional<size_t>{1});

  auto on_demand = std::make_shared<DeferredPipelineSource>("od");
  on_demand->DeferUntilOpen();
  OocConcatSource with_od(
      {{.source = std::make_shared<ReleaseTrackSource>(false, mask0),
        .operators = {},
        .schema = s1},
       {.source = on_demand, .operators = {}, .schema = s1}},
      s1);
  EXPECT_FALSE(with_od.SupportsParallelPull());
  EXPECT_EQ(with_od.MaxParallelWorkers(&ctx), std::optional<size_t>{1});

  OocConcatSource with_limit(
      {{.source = std::make_shared<ReleaseTrackSource>(false, mask0),
        .operators = {std::make_shared<LimitOp>(5)},
        .schema = s1}},
      s1);
  EXPECT_FALSE(with_limit.SupportsParallelPull());
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, OocConcatSourceRuntimeFilterPushdownGuards) {
  class RfRecorderSource final : public PipelineSource {
   public:
    explicit RfRecorderSource(bool uncollated_str = false)
        : uncollated_str_(uncollated_str) {}
    bool EmitsUncollatedVarchar(slot_t) const noexcept override {
      return uncollated_str_;
    }
    bool AttachRuntimeFilter(const std::shared_ptr<const RuntimeFilterGroup>&,
                             slot_t col, ValueType type) override {
      single.emplace_back(col, type);
      return true;
    }
    bool AttachCompositeRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>&,
        const std::vector<slot_t>& cols, const std::vector<ValueType>&,
        const std::vector<bool>&) override {
      composite.push_back(cols);
      return true;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    std::string Describe() const override { return "RfRecorder"; }
    std::vector<std::pair<slot_t, ValueType>> single;
    std::vector<std::vector<slot_t>> composite;

   private:
    bool uncollated_str_;
  };

  RuntimeFilterBuilder rb(16);
  rb.Observe(42);
  const auto int_rf = rb.Build(/*allow_reject_all=*/true);
  ASSERT_NE(int_rf, nullptr);

  const Schema s_swapped(
      "sw", {Column("v", ValueType::kInt64), Column("k", ValueType::kInt64)});
  const Schema s_int(
      "si", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema s_out(
      "so", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble)});
  auto r_remap = std::make_shared<RfRecorderSource>();
  auto r_throw = std::make_shared<RfRecorderSource>();
  auto r_bad_coerce = std::make_shared<RfRecorderSource>();
  auto proj_remap = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{NamedExpression("k", ColumnValueExp("k")),
                                   NamedExpression("v", ColumnValueExp("v"))},
      s_swapped);
  auto throwing_filter = std::make_shared<FilterOp>(
      BinaryExpressionExp(
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                              BinaryOperation::kDivide, ColumnValueExp("k")),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1}))),
      s_out);
  const Schema s_date_str(
      "sd", {Column("k", ValueType::kInt64), Column("d", ValueType::kVarChar)});
  const Schema s_date_out(
      "sdo", {Column("k", ValueType::kInt64), Column("d", ValueType::kDate)});

  // Branch 0: remapped k (slot 1 -> 0) + infallible INT64->DOUBLE sibling ->
  // pushed to slot 1.
  // Branch 1: throwing residual 1 / k -> skipped!
  OocConcatSource concat_mixed(
      {{.source = r_remap, .operators = {proj_remap}, .schema = s_int},
       {.source = r_throw, .operators = {throwing_filter}, .schema = s_out}},
      s_out);
  EXPECT_TRUE(concat_mixed.AttachRuntimeFilter(int_rf, 0, ValueType::kInt64));
  EXPECT_TRUE(concat_mixed.HasRuntimeFilterDependency());
  ASSERT_EQ(r_remap->single.size(), 1U);
  EXPECT_EQ(r_remap->single[0],
            (std::pair<slot_t, ValueType>{slot_t{1}, ValueType::kInt64}));
  EXPECT_TRUE(r_throw->single.empty());

  // Widened target column (slot 1: INT64 -> DOUBLE) must fail-open (rejected).
  EXPECT_FALSE(concat_mixed.AttachRuntimeFilter(int_rf, 1, ValueType::kInt64));
  EXPECT_FALSE(concat_mixed.AttachRuntimeFilter(int_rf, 1, ValueType::kDouble));

  // Type mismatch on INT64 key column must fail-open.
  EXPECT_FALSE(
      concat_mixed.AttachRuntimeFilter(int_rf, 0, ValueType::kVarChar));

  // Fallible sibling coercion (VARCHAR -> DATE) must skip branch.
  auto r_date_ok = std::make_shared<RfRecorderSource>();
  OocConcatSource concat_fallible(
      {{.source = r_bad_coerce, .operators = {}, .schema = s_date_str},
       {.source = r_date_ok, .operators = {}, .schema = s_date_out}},
      s_date_out);
  EXPECT_TRUE(
      concat_fallible.AttachRuntimeFilter(int_rf, 0, ValueType::kInt64));
  EXPECT_TRUE(r_bad_coerce->single.empty());
  EXPECT_EQ(r_date_ok->single.size(), 1U);

  // Case-sensitive VARCHAR RF requires EmitsUncollatedVarchar on each branch.
  StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
  sb.Observe("foo");
  const auto str_rf = sb.Build(/*allow_reject_all=*/true);
  const Schema s_str("ss", {Column("s", ValueType::kVarChar)});
  auto r_uncoll = std::make_shared<RfRecorderSource>(true);
  auto r_maybe_coll = std::make_shared<RfRecorderSource>(false);
  OocConcatSource concat_str(
      {{.source = r_uncoll, .operators = {}, .schema = s_str},
       {.source = r_maybe_coll, .operators = {}, .schema = s_str}},
      s_str);
  EXPECT_TRUE(concat_str.AttachRuntimeFilter(str_rf, 0, ValueType::kVarChar));
  EXPECT_EQ(r_uncoll->single.size(), 1U);
  EXPECT_TRUE(r_maybe_coll->single.empty());

  // Composite RF with column remapping and throwing guard.
  StringRuntimeFilterBuilder cb(/*case_insensitive=*/false);
  std::string buf;
  AppendTupleKeyInt64(&buf, 1);
  AppendTupleKeyInt64(&buf, 2);
  cb.Observe(buf);
  const auto comp_rf = cb.Build(/*allow_reject_all=*/true);
  auto rc0 = std::make_shared<RfRecorderSource>();
  auto rc1 = std::make_shared<RfRecorderSource>();
  auto proj_swap = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{NamedExpression("k", ColumnValueExp("k")),
                                   NamedExpression("v", ColumnValueExp("v"))},
      s_swapped);
  auto throw_proj = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{
          NamedExpression("k", ColumnValueExp("k")),
          NamedExpression(
              "v", BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                       BinaryOperation::kDivide,
                                       ColumnValueExp("v")))},
      s_int);
  OocConcatSource concat_comp(
      {{.source = rc0, .operators = {proj_swap}, .schema = s_int},
       {.source = rc1, .operators = {throw_proj}, .schema = s_int}},
      s_int);
  EXPECT_TRUE(concat_comp.AttachCompositeRuntimeFilter(
      comp_rf, {0, 1}, {ValueType::kInt64, ValueType::kInt64}, {false, false}));
  ASSERT_EQ(rc0->composite.size(), 1U);
  EXPECT_EQ(rc0->composite[0], (std::vector<slot_t>{1, 0}));
  EXPECT_TRUE(rc1->composite.empty());

  // End-to-end PipelineLowering: mixed-type infallible sibling (0 INT64 vs
  // DOUBLE, q5 shape) preserves exact results & pushes RF, while fallible
  // sibling coercion (VARCHAR -> DATE) still errors when dim is empty.
  const std::string db_name = "concat_rf_e2e_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  auto exec_sql = [&](const std::string& sql,
                      std::vector<Row>* rows_out = nullptr) -> Status {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_RETURN(QueryResult, res, SqlEngine(*db).Execute(tx, sql));
    std::vector<Row> collected = res.Collect();
    RETURN_IF_FAIL(res.GetStatus());
    if (rows_out) *rows_out = std::move(collected);
    return tx.PreCommit();
  };
  ASSERT_SUCCESS(exec_sql("CREATE TABLE u_sales (k INT64, amt DOUBLE)"));
  ASSERT_SUCCESS(exec_sql("CREATE TABLE u_ret (k INT64, amt DOUBLE)"));
  ASSERT_SUCCESS(exec_sql("CREATE TABLE u_dim (k INT64)"));
  ASSERT_SUCCESS(
      exec_sql("INSERT INTO u_sales VALUES (1, 10.5), (2, 20.0), (3, 30.0)"));
  ASSERT_SUCCESS(exec_sql("INSERT INTO u_ret VALUES (1, 2.5), (4, 4.0)"));
  ASSERT_SUCCESS(exec_sql("INSERT INTO u_dim VALUES (1)"));
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      exec_sql("SELECT SUM(u.s), SUM(u.r) FROM ("
               "  SELECT k, amt AS s, 0 AS r FROM u_sales "
               "  UNION ALL "
               "  SELECT k, 0 AS s, amt AS r FROM u_ret"
               ") u JOIN u_dim d ON u.k = d.k",
               &rows));
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_DOUBLE_EQ(rows[0][0].value.double_value, 10.5);
  EXPECT_DOUBLE_EQ(rows[0][1].value.double_value, 2.5);

  ASSERT_SUCCESS(exec_sql("CREATE TABLE u_bad_str (k INT64, d STRING)"));
  ASSERT_SUCCESS(exec_sql("CREATE TABLE u_good_date (k INT64, d DATE)"));
  ASSERT_SUCCESS(exec_sql("CREATE TABLE u_miss_dim (k INT64)"));
  ASSERT_SUCCESS(
      exec_sql("INSERT INTO u_bad_str VALUES (1, 'not-a-valid-date')"));
  ASSERT_SUCCESS(
      exec_sql("INSERT INTO u_good_date VALUES (2, DATE '2026-01-01')"));
  ASSERT_SUCCESS(exec_sql("INSERT INTO u_miss_dim VALUES (99)"));
  std::vector<Row> bad_rows;
  const Status bad_st = exec_sql(
      "SELECT u.k, u.d, u.tag FROM ("
      "  SELECT k, d, CASE WHEN k > 0 THEN 1 ELSE 2 END AS tag FROM u_bad_str "
      "  UNION ALL "
      "  SELECT k, d, CASE WHEN k > 0 THEN 1 ELSE 2 END AS tag FROM "
      "u_good_date"
      ") u JOIN u_miss_dim e ON u.k = e.k",
      &bad_rows);
  EXPECT_FALSE(bad_st.ok());
}

TEST(PipelineP3aTest, JoinPartitionChainBuildSideRuntimeCiSpillParity) {
  const std::string db_name = "jpc_build_ci_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  auto exec_sql = [&](const std::string& sql,
                      std::vector<Row>* rows_out = nullptr) -> Status {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_RETURN(QueryResult, res, SqlEngine(*db).Execute(tx, sql));
    std::vector<Row> collected = res.Collect();
    RETURN_IF_FAIL(res.GetStatus());
    if (rows_out) *rows_out = std::move(collected);
    return tx.PreCommit();
  };
  ASSERT_SUCCESS(exec_sql("CREATE TABLE l (s STRING)"));
  ASSERT_SUCCESS(exec_sql("CREATE TABLE r (id INT64, s STRING)"));
  ASSERT_SUCCESS(
      exec_sql("INSERT INTO l VALUES ('a'), ('A'), ('X'), ('Xy'), ('W'), "
               "('b'), ('C'), ('z'), ('q')"));
  ASSERT_SUCCESS(
      exec_sql("INSERT INTO r VALUES (1, 'a'), (1, 'x'), (1, 'xy'), "
               "(1, 'w'), (2, 'b'), (2, 'C'), (2, 'Z')"));

  const std::string sql =
      "SELECT DISTINCT s FROM l "
      "WHERE s IN (SELECT IF(MOD(id, 2) = 1, COLLATE(s, 'und:ci'), s) FROM r) "
      "ORDER BY s";
  std::vector<Row> resident;
  std::vector<Row> spilled;
  ASSERT_SUCCESS(exec_sql(sql, &resident));
  {
    const bool prev = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    ScopeExit restore(
        [prev] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev); });
    ASSERT_SUCCESS(exec_sql(sql, &spilled));
  }
  EXPECT_EQ(spilled, resident);
  EXPECT_EQ(resident.size(), 7U);
}

TEST(PipelineP3aTest, SingleIntBatchResolveAndDoubleVsIntHavingParity) {
  const std::string db_name = "p3a_sint_hav_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  auto exec_sql = [&](const std::string& sql,
                      std::vector<Row>* rows_out = nullptr) -> Status {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_RETURN(QueryResult, res, SqlEngine(*db).Execute(tx, sql));
    std::vector<Row> collected = res.Collect();
    RETURN_IF_FAIL(res.GetStatus());
    if (rows_out != nullptr) *rows_out = std::move(collected);
    return tx.PreCommit();
  };
  auto explain_text = [&](const std::string& sql) -> std::string {
    std::vector<Row> rows;
    EXPECT_SUCCESS(exec_sql("EXPLAIN ANALYZE " + sql, &rows));
    std::string out;
    for (const Row& r : rows) {
      if (r.Size() > 0 && r[0].type == ValueType::kVarChar) {
        out += r[0].value.varchar_value;
        out.push_back('\n');
      }
    }
    return out;
  };

  ASSERT_SUCCESS(exec_sql("CREATE TABLE t (k INT64, v DOUBLE, keep INT64)"));
  {
    // 20,000 distinct keys (> kMaxDenseSpan=16384 to force non-dense hash table
    // and multiple rehashes) with sorted runs, scattered duplicates, NULL keys,
    // INT64_MIN/INT64_MAX, and a selection column `keep`.
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable("t"));
    for (int64_t i = 0; i < 20000; ++i) {
      const int64_t key = i * 4 + 1;
      const double val = (i % 1000 == 0) ? 160.0 : 10.0;
      ASSERT_SUCCESS(
          tbl->Insert(tx.txn_, Row({Value(key), Value(val), Value(int64_t{1})}))
              .GetStatus());
      ASSERT_SUCCESS(
          tbl->Insert(tx.txn_, Row({Value(key), Value(val), Value(int64_t{1})}))
              .GetStatus());
      if (i % 500 == 0) {
        ASSERT_SUCCESS(tbl->Insert(tx.txn_, Row({Value(key), Value(1000.0),
                                                 Value(int64_t{0})}))
                           .GetStatus());
      }
    }
    // Scattered duplicate across earlier key and boundary INT64/NULL keys.
    ASSERT_SUCCESS(tbl->Insert(tx.txn_, Row({Value(int64_t{5}), Value(285.0),
                                             Value(int64_t{1})}))
                       .GetStatus());
    ASSERT_SUCCESS(
        tbl->Insert(tx.txn_, Row({Value(std::numeric_limits<int64_t>::min()),
                                  Value(300.0), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl->Insert(tx.txn_, Row({Value(std::numeric_limits<int64_t>::max()),
                                  Value(301.0), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl->Insert(tx.txn_, Row({Value(), Value(200.0), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl->Insert(tx.txn_, Row({Value(), Value(200.0), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "t"));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  const std::string q_gt =
      "SELECT k FROM t WHERE keep = 1 GROUP BY k HAVING SUM(v) > 300 "
      "ORDER BY k";
  const std::string q_flipped =
      "SELECT k FROM t WHERE keep = 1 GROUP BY k HAVING 300 < SUM(v) "
      "ORDER BY k";
  const std::string q_ne =
      "SELECT COUNT(*) FROM (SELECT k FROM t WHERE keep = 1 GROUP BY k "
      "HAVING SUM(v) != 20)";
  const std::string q_distinct = "SELECT COUNT(DISTINCT k) FROM t";

  std::vector<Row> gt_1t;
  std::vector<Row> gt_4t;
  std::vector<Row> flipped_1t;
  std::vector<Row> gt_nojit;
  std::vector<Row> gt_spill;
  std::vector<Row> ne_rows;
  std::vector<Row> dist_rows;
  std::string ea_1t;
  std::string ea_4t;
  {
    const ScopedEnvVar threads("TINYLAMB_MAX_THREADS", "1");
    ASSERT_SUCCESS(exec_sql(q_gt, &gt_1t));
    ASSERT_SUCCESS(exec_sql(q_flipped, &flipped_1t));
    ASSERT_SUCCESS(exec_sql(q_ne, &ne_rows));
    ASSERT_SUCCESS(exec_sql(q_distinct, &dist_rows));
    ea_1t = explain_text(q_gt);
  }
  {
    const ScopedEnvVar threads("TINYLAMB_MAX_THREADS", "4");
    ASSERT_SUCCESS(exec_sql(q_gt, &gt_4t));
    ea_4t = explain_text(q_gt);
  }
  {
    const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
    ASSERT_SUCCESS(exec_sql(q_gt, &gt_nojit));
  }
  {
    const bool prev = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    const ScopeExit restore(
        [prev] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev); });
    ASSERT_SUCCESS(exec_sql(q_gt, &gt_spill));
  }

  // 20 keys (i = 0, 1000, ..., 19000 -> 320.0) + key 5 (305.0) + INT64_MAX
  // (301.0) + NULL (400.0) = 23 keys; INT64_MIN (300.0) is excluded.
  EXPECT_EQ(gt_1t.size(), 23U);
  EXPECT_EQ(gt_4t, gt_1t);
  EXPECT_EQ(flipped_1t, gt_1t);
  EXPECT_EQ(gt_nojit, gt_1t);
  EXPECT_EQ(gt_spill, gt_1t);
  // 23 above 300 + INT64_MIN (300.0) = 24 keys with SUM(v) != 20.
  ASSERT_EQ(ne_rows.size(), 1U);
  EXPECT_EQ(ne_rows[0][0], Value(int64_t{24}));
  ASSERT_EQ(dist_rows.size(), 1U);
  EXPECT_EQ(dist_rows[0][0], Value(int64_t{20002}));
  if (!ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    EXPECT_NE(ea_1t.find("r16_pruned_groups="), std::string::npos) << ea_1t;
    EXPECT_NE(ea_4t.find("r16_pruned_groups="), std::string::npos) << ea_4t;
  }

  // Tight memory budget fallback still produces exact parity.
  {
    const ScopedEnvVar tight("TINYLAMB_QUERY_MEMORY_BYTES", "524288");
    std::vector<Row> gt_tight;
    ASSERT_SUCCESS(exec_sql(q_gt, &gt_tight));
    EXPECT_EQ(gt_tight, gt_1t);
  }

  // Exact 2^53 boundary vs inexact 2^53 + 1, -0.0, NaN, and pruned-group SUM
  // overflow preservation.
  ASSERT_SUCCESS(exec_sql("CREATE TABLE e (k INT64, v DOUBLE)"));
  ASSERT_SUCCESS(
      exec_sql("INSERT INTO e VALUES "
               "(1, 9007199254740992.0), "
               "(2, 9007199254740992.0), (2, 2.0), "
               "(3, -0.0), (3, 0.0), "
               "(4, CAST('NaN' AS DOUBLE))"));
  const std::string q_exact_b =
      "SELECT k FROM e GROUP BY k HAVING SUM(v) = 9007199254740992 ORDER BY k";
  const std::string q_inexact_b =
      "SELECT k FROM e GROUP BY k HAVING SUM(v) = 9007199254740993 ORDER BY k";
  const std::string q_zero =
      "SELECT k FROM e GROUP BY k HAVING SUM(v) = 0 ORDER BY k";
  std::vector<Row> r_exact;
  std::vector<Row> r_inexact;
  std::vector<Row> r_zero;
  ASSERT_SUCCESS(exec_sql(q_exact_b, &r_exact));
  ASSERT_SUCCESS(exec_sql(q_inexact_b, &r_inexact));
  ASSERT_SUCCESS(exec_sql(q_zero, &r_zero));
  const std::string ea_inexact = explain_text(q_inexact_b);

  ASSERT_EQ(r_exact.size(), 1U);
  EXPECT_EQ(r_exact[0][0], Value(int64_t{1}));
  // 2^53 + 1 rounds to 2^53 in double, so ExtractHavingBounds must fall back
  // (no r16_pruned_groups) and match TryEvaluateBinary's ToDouble semantics.
  EXPECT_EQ(ea_inexact.find("r16_pruned_groups="), std::string::npos)
      << ea_inexact;
  ASSERT_EQ(r_zero.size(), 1U);
  EXPECT_EQ(r_zero[0][0], Value(int64_t{3}));

  // Finite SUM(DOUBLE) overflow on a group excluded by HAVING must still fail.
  ASSERT_SUCCESS(exec_sql("CREATE TABLE ov (k INT64, v DOUBLE)"));
  ASSERT_SUCCESS(
      exec_sql("INSERT INTO ov VALUES (1, 1e308), (1, 1e308), (2, -5.0)"));
  for (const char* threads_val : {"1", "4"}) {
    const ScopedEnvVar threads("TINYLAMB_MAX_THREADS", threads_val);
    std::vector<Row> ov_rows;
    const Status ov_st = exec_sql(
        "SELECT k FROM ov GROUP BY k HAVING SUM(v) < 0 ORDER BY k", &ov_rows);
    EXPECT_FALSE(ov_st.ok());
  }
  (void)r_inexact;
}

TEST(PipelineP3aTest, FlatPairsL25L26L8aAmacSerialCollisionsNullAndParity) {
  auto insert_slot = [](std::vector<FlatAoS16Slot>& slots, size_t mask,
                        int64_t key, uint64_t head) {
    size_t pos = HashInt64(key) & mask;
    while (slots[pos].head != FlatAoS16Slot::kEmpty) {
      pos = (pos + 1U) & mask;
    }
    slots[pos].key = key;
    slots[pos].head = head;
  };
  auto find_colliding_keys = [](size_t mask, size_t target_bucket,
                                size_t count) {
    std::vector<int64_t> out;
    out.reserve(count);
    for (int64_t cand = 1; out.size() < count; ++cand) {
      if ((HashInt64(cand) & mask) == target_bucket) {
        out.push_back(cand);
      }
    }
    return out;
  };

  auto check_kernel = [&](const std::optional<JitHtProbeStage>& jit,
                          const char* label) {
    // Small L1 (1 KiB & 8 KiB, serial), exact 2 MiB boundary (serial), and
    // 4 MiB (serial; kFlatPairsAmacMinBytes is 512 MiB).
    for (const size_t mask :
         {size_t{63}, size_t{511}, size_t{131071}, size_t{262143}}) {
      std::vector<FlatAoS16Slot> slots(mask + 1U);
      std::vector<LowProbe::Entry> entries;
      std::vector<int64_t> probe_keys;

      // Empty HT check.
      for (int64_t k = 0; k < 17; ++k) probe_keys.push_back(k);
      {
        std::vector<uint32_t> want_p(probe_keys.size(), 0),
            want_b(probe_keys.size(), 0), got_p(probe_keys.size(), 0),
            got_b(probe_keys.size(), 0);
        const size_t want_n = ProbeFlatAoS16PairsTierC0(
            slots.data(), mask, probe_keys.data(), 0, probe_keys.size(),
            entries.data(), want_p.data(), want_b.data());
        EXPECT_EQ(want_n, 0U) << label << " mask=" << mask;
        if (jit.has_value()) {
          const size_t got_n = jit->ProbePairs(
              slots.data(), mask, probe_keys.data(), 0, probe_keys.size(),
              entries.data(), got_p.data(), got_b.data());
          EXPECT_EQ(got_n, 0U) << label << " mask=" << mask;
        }
      }

      // Linear-probe collision clusters of length 1, 2, 8, and (when table
      // fits) 64, including duplicate entry chain heads.
      probe_keys.clear();
      const std::vector<size_t> cluster_lens =
          mask >= 511U ? std::vector<size_t>{1, 2, 8, 64}
                       : std::vector<size_t>{1, 2, 8};
      size_t inserted_slots = 0;
      size_t next_bucket = 0;
      for (const size_t clen : cluster_lens) {
        const auto ckeys = find_colliding_keys(mask, next_bucket, clen + 1U);
        for (size_t i = 0; i < clen; ++i) {
          const uint64_t head = entries.size();
          entries.push_back(LowProbe::Entry{
              .row = static_cast<size_t>(head * 3U + 7U),
              .next = (i % 2U == 1U) ? head + 1U : FlatAoS16Slot::kEmpty});
          if (i % 2U == 1U) {
            entries.push_back(
                LowProbe::Entry{.row = static_cast<size_t>(head * 3U + 9U),
                                .next = FlatAoS16Slot::kEmpty});
          }
          insert_slot(slots, mask, ckeys[i], head);
          ++inserted_slots;
          probe_keys.push_back(ckeys[i]);
        }
        // Unmatched key that walks the entire cluster.
        probe_keys.push_back(ckeys.back());
        next_bucket = (next_bucket + (mask >= 511U ? 97U : 19U)) & mask;
      }
      // Pad with extra hits/misses across multi-tile counts (1, 15, 64, 256,
      // 513).
      for (int64_t i = 0; i < 600; ++i) {
        const int64_t k = 10'000'000LL + i * 31LL;
        if (i % 3 == 0 && inserted_slots + 1U < (mask + 1U) / 2U) {
          const uint64_t head = entries.size();
          entries.push_back(LowProbe::Entry{.row = static_cast<size_t>(i + 100),
                                            .next = FlatAoS16Slot::kEmpty});
          insert_slot(slots, mask, k, head);
          ++inserted_slots;
        }
        probe_keys.push_back(k);
      }

      for (const size_t cnt :
           {size_t{1}, size_t{15}, size_t{64}, size_t{256}, size_t{513}}) {
        ASSERT_LE(cnt + 2U, probe_keys.size());
        std::vector<uint32_t> want_p(cnt, 0xBEEFU), want_b(cnt, 0xBEEFU);
        const size_t want_n = ProbeFlatAoS16PairsTierC0(
            slots.data(), mask, probe_keys.data(), 2U, cnt, entries.data(),
            want_p.data(), want_b.data());
        if (!jit.has_value()) continue;
        std::vector<uint32_t> got_p(cnt, 0xBEEFU), got_b(cnt, 0xBEEFU);
        const size_t got_n =
            jit->ProbePairs(slots.data(), mask, probe_keys.data(), 2U, cnt,
                            entries.data(), got_p.data(), got_b.data());
        ASSERT_EQ(got_n, want_n) << label << " mask=" << mask << " cnt=" << cnt;
        for (size_t i = 0; i < got_n; ++i) {
          EXPECT_EQ(got_p[i], want_p[i]) << label << " i=" << i;
          EXPECT_EQ(got_b[i], want_b[i]) << label << " i=" << i;
        }
      }
    }
  };

  if (JitInt64Kernels::Available()) {
    const std::filesystem::path dump_dir =
        std::filesystem::temp_directory_path() /
        ("tl_flat_pairs_" + RandomString(8));
    std::filesystem::create_directories(dump_dir);
    const ScopeExit cleanup([&] {
      std::error_code ec;
      std::filesystem::remove_all(dump_dir, ec);
    });
    const ScopedEnvVar dump_env("TINYLAMB_JIT_DUMP_DIR",
                                dump_dir.string().c_str());
    const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
    for (const char* tier_str : {"a", "b", "d"}) {
      const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", tier_str);
      auto jit = JitHtProbeStage::Acquire(JitHtProbeStage::Kernel::kFlatPairs);
      ASSERT_TRUE(jit.has_value()) << "tier=" << tier_str;
      check_kernel(jit, tier_str);
    }

    // Verify L25/L26/L8a markers in dumped IR for tinylamb_ht_probe_pairs.
    bool saw_pre_dispatch = false;
    bool saw_post_amac = false;
    for (const auto& entry : std::filesystem::directory_iterator(dump_dir)) {
      const std::string name = entry.path().filename().string();
      if (name.find("tinylamb_ht_probe_pairs") == std::string::npos) continue;
      std::ifstream ifs(entry.path());
      std::ostringstream oss;
      oss << ifs.rdbuf();
      const std::string ir = oss.str();
      if (name.ends_with(".pre.ll")) {
        if (ir.find("l26_amac") != std::string::npos &&
            ir.find("l26_serial") != std::string::npos) {
          saw_pre_dispatch = true;
        }
      } else if (name.ends_with(".ll")) {
        if (ir.find("!\"tinylamb.l25.amac\"") != std::string::npos) {
          saw_post_amac = true;
          EXPECT_EQ(ir.find(" alloca "), std::string::npos) << name;
        }
      }
    }
    EXPECT_TRUE(saw_pre_dispatch);
    EXPECT_TRUE(saw_post_amac);
  } else {
    check_kernel(std::nullopt, "c0");
  }

  // End-to-end SQL join parity (NULL keys, duplicates, unmatched, empty build).
  const std::string db_name = "flat_pairs_sql_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit drop_db([&]() { db->DeleteAll(); });
  auto exec_sql = [&](const std::string& sql,
                      std::vector<Row>* out = nullptr) -> Status {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_RETURN(QueryResult, res, SqlEngine(*db).Execute(tx, sql));
    std::vector<Row> collected = res.Collect();
    RETURN_IF_FAIL(res.GetStatus());
    if (out != nullptr) *out = std::move(collected);
    return tx.PreCommit();
  };
  ASSERT_SUCCESS(exec_sql("CREATE TABLE b (k INT64, v INT64)"));
  ASSERT_SUCCESS(exec_sql("CREATE TABLE p (k INT64, w INT64)"));
  ASSERT_SUCCESS(exec_sql("CREATE TABLE b_empty (k INT64, v INT64)"));
  ASSERT_SUCCESS(exec_sql(
      "INSERT INTO p VALUES (1, 10), (2, 20), (NULL, 30), (999, 40), (1, 50)"));
  const std::string q_empty =
      "SELECT p.k, p.w, b_empty.v FROM p JOIN b_empty ON p.k = b_empty.k "
      "ORDER BY p.w";
  std::vector<Row> e_jit, e_nojit;
  ASSERT_SUCCESS(exec_sql(q_empty, &e_jit));
  {
    const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
    ASSERT_SUCCESS(exec_sql(q_empty, &e_nojit));
  }
  EXPECT_TRUE(e_jit.empty());
  EXPECT_EQ(e_jit, e_nojit);

  ASSERT_SUCCESS(exec_sql(
      "INSERT INTO b VALUES (1, 100), (2, 200), (NULL, 300), (3, 400)"));
  const std::string q_join =
      "SELECT p.k, p.w, b.v FROM p JOIN b ON p.k = b.k ORDER BY p.w, b.v";
  std::vector<Row> j_jit, j_nojit;
  ASSERT_SUCCESS(exec_sql(q_join, &j_jit));
  {
    const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
    ASSERT_SUCCESS(exec_sql(q_join, &j_nojit));
  }
  EXPECT_EQ(j_jit.size(), 3U);
  EXPECT_EQ(j_jit, j_nojit);
}

TEST(PipelineP3aTest, GraceSwcScatterParityBloomSelectionEmptyAndTightGrant) {
  struct SelectedTileSource final : public PipelineSource {
    explicit SelectedTileSource(std::vector<DataChunk> chunks)
        : chunks_(std::move(chunks)) {}
    Status Open(PipelineContext*) override {
      idx_ = 0;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                            size_t) override {
      if (idx_ >= chunks_.size()) {
        out->Reset();
        return false;
      }
      TileView base;
      RETURN_IF_FAIL(TileViewFromDataChunk(chunks_[idx_++], arena, &base));
      sel_.clear();
      const uint32_t n = base.Size();
      // Keep odd rows (still >= kSwcRadixMinRows) so TileView carries a
      // non-null Selection() into Grace PrepareGracePartitions.
      sel_.reserve((n + 1U) / 2U);
      for (uint32_t r = 1; r < n; r += 2) {
        sel_.push_back(r);
      }
      if (!sel_.empty()) {
        base.SetSelection(sel_.data(), static_cast<uint32_t>(sel_.size()));
      } else {
        base.SetSelection(sel_.data(), 0U);
      }
      *out = std::move(base);
      return true;
    }
    std::string Describe() const override { return "SelectedTileSource"; }

    std::vector<DataChunk> chunks_;
    std::vector<uint32_t> sel_;
    size_t idx_{0};
  };

  auto run_join =
      [&](JoinKind kind, const std::vector<int64_t>& build_keys,
          const std::vector<int64_t>& probe_keys, bool with_selection,
          bool dynamic_filter, size_t op_budget_bytes, size_t grant_bytes,
          size_t* out_rejected, size_t* out_probe_rows, bool* out_saw_bloom,
          bool* out_spilled = nullptr,
          std::string* out_desc =
              nullptr) -> std::vector<std::tuple<int64_t, int64_t, int64_t>> {
    constexpr int64_t kNullSentinel = std::numeric_limits<int64_t>::min();
    OpBudgetOverrideGuard budget_guard(op_budget_bytes);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    QueryMemoryCoordinator coordinator(nullptr);
    auto grant_or = coordinator.AcquireGrant(grant_bytes);
    EXPECT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
    if (!grant_or.HasValue()) return {};
    PipelineContext ctx(nullptr, grant_or.MoveValue(), 1);
    const Schema schema(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    OocHashJoinSpec spec;
    spec.left_cols = spec.right_cols = {0};
    spec.left_schema = spec.right_schema = schema;
    spec.kind = kind;
    spec.dynamic_filter = dynamic_filter;
    auto jc = std::make_shared<OocHashJoinContext>(spec);
    OocHashBuildSink build(jc);
    OocQueryScope scope(&ctx.ooc_metrics);
    EXPECT_TRUE(build.Init(&ctx, 1).ok());
    constexpr size_t kChunkRows = 512;
    for (size_t off = 0; off < build_keys.size(); off += kChunkRows) {
      DataChunk chunk(schema);
      const size_t end = std::min(build_keys.size(), off + kChunkRows);
      for (size_t i = off; i < end; ++i) {
        const int64_t k = build_keys[i];
        chunk.Append(Row({k == kNullSentinel ? Value() : Value(k),
                          Value(static_cast<int64_t>(i))}));
      }
      if (with_selection) {
        TileArena build_arena = MakePipelineWireArena();
        TileView tile;
        EXPECT_TRUE(TileViewFromDataChunk(chunk, build_arena, &tile).ok());
        std::vector<uint32_t> sel;
        sel.reserve(tile.Size());
        for (uint32_t r = 0; r < tile.Size(); ++r) sel.push_back(r);
        tile.SetSelection(sel.data(), static_cast<uint32_t>(sel.size()));
        EXPECT_TRUE(build.ConsumeTile(&ctx, 0, tile).ok());
      } else {
        EXPECT_TRUE(TestConsumeChunk(build, &ctx, 0, chunk).ok());
      }
    }
    EXPECT_TRUE(build.Combine(&ctx).ok());
    EXPECT_TRUE(build.Finalize(&ctx).HasValue());
    if (out_saw_bloom != nullptr) {
      *out_saw_bloom = jc->grace_bloom.words != nullptr;
    }
    if (out_spilled != nullptr) {
      *out_spilled = jc->spilled;
    }
    if (out_desc != nullptr) {
      *out_desc = jc->dynamic_filter_description;
    }

    std::vector<DataChunk> probe_chunks;
    for (size_t off = 0; off < probe_keys.size(); off += kChunkRows) {
      DataChunk chunk(schema);
      const size_t end = std::min(probe_keys.size(), off + kChunkRows);
      for (size_t i = off; i < end; ++i) {
        const int64_t k = probe_keys[i];
        chunk.Append(Row({k == kNullSentinel ? Value() : Value(k),
                          Value(static_cast<int64_t>(i))}));
      }
      probe_chunks.push_back(std::move(chunk));
    }
    std::shared_ptr<PipelineSource> probe_src =
        with_selection
            ? std::shared_ptr<PipelineSource>(
                  std::make_shared<SelectedTileSource>(std::move(probe_chunks)))
            : MakeTestTileSource(std::move(probe_chunks), "GraceSwcProbe");
    OocAdaptiveHashProbeSource probe(jc, probe_src, {});
    EXPECT_TRUE(probe.Open(&ctx).ok());
    DataChunk output;
    std::vector<std::tuple<int64_t, int64_t, int64_t>> rows;
    for (;;) {
      auto more_or = TestNextChunk(probe, &ctx, &output, 128);
      EXPECT_TRUE(more_or.HasValue()) << more_or.GetStatus();
      if (!more_or.HasValue() || !more_or.Value()) break;
      for (size_t r = 0; r < output.Size(); ++r) {
        const Row row = output.RowAt(r);
        const int64_t lk = row[0].IsNull() ? kNullSentinel : row[0].AsInt64();
        const int64_t lv = row[1].IsNull() ? kNullSentinel : row[1].AsInt64();
        const int64_t rv = (row.Count() > 3 && !row[3].IsNull())
                               ? row[3].AsInt64()
                               : kNullSentinel;
        rows.emplace_back(lk, lv, rv);
      }
    }
    if (out_rejected != nullptr) {
      *out_rejected = jc->probe_stats.dynamic_filter_rejected;
    }
    if (out_probe_rows != nullptr) {
      *out_probe_rows = jc->probe_stats.dynamic_filter_probe_rows;
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    std::ranges::sort(rows);
    return rows;
  };

  constexpr int64_t kNull = std::numeric_limits<int64_t>::min();
  std::vector<int64_t> build_keys;
  build_keys.reserve(1024);
  for (int64_t i = 0; i < 640; ++i) build_keys.push_back(i % 16);
  for (int64_t i = 0; i < 256; ++i) build_keys.push_back(42);
  for (int64_t i = 0; i < 128; ++i) build_keys.push_back(kNull);
  std::vector<int64_t> probe_keys;
  probe_keys.reserve(1536);
  for (int64_t i = 0; i < 1024; ++i) probe_keys.push_back(10000 + i);
  for (int64_t i = 0; i < 256; ++i) probe_keys.push_back(i % 20);
  for (int64_t i = 0; i < 128; ++i) probe_keys.push_back(42);
  for (int64_t i = 0; i < 128; ++i) probe_keys.push_back(kNull);
  std::vector<int64_t> miss_keys;
  miss_keys.reserve(512);
  for (int64_t i = 0; i < 512; ++i) miss_keys.push_back(1'000'000 + i);
  // Multi-level recursion stress: 2048 rows sharing keys under a tight 64 KiB
  // operator budget forces Grace repartitioning beyond the 16-bit slice.
  std::vector<int64_t> deep_build(2048, 7);
  std::vector<int64_t> deep_probe(2048, 7);

  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit reset_spill([&mb] { mb.SetTestAlwaysSpill(false); });
  mb.SetTestAlwaysSpill(true);

  const std::array<JoinKind, 6> kinds = {
      JoinKind::kInner,     JoinKind::kLeftOuter, JoinKind::kRightOuter,
      JoinKind::kFullOuter, JoinKind::kSemi,      JoinKind::kAnti,
  };
  for (const JoinKind kind : kinds) {
    for (const bool with_sel : {false, true}) {
      size_t jit_rej = 0, ast_rej = 0, jit_pr = 0, ast_pr = 0;
      bool jit_bloom = false, ast_bloom = false;
      bool jit_spilled = false, ast_spilled = false;
      std::string jit_desc, ast_desc;
      std::vector<std::tuple<int64_t, int64_t, int64_t>> jit_rows, ast_rows;
      {
        const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
        jit_rows = run_join(kind, build_keys, probe_keys, with_sel, true,
                            size_t{2} << 20, size_t{16} << 20, &jit_rej,
                            &jit_pr, &jit_bloom, &jit_spilled, &jit_desc);
      }
      {
        const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
        const ScopedEnvVar ast("TINYLAMB_JIT_TIER", "ast");
        ast_rows = run_join(kind, build_keys, probe_keys, with_sel, true,
                            size_t{2} << 20, size_t{16} << 20, &ast_rej,
                            &ast_pr, &ast_bloom, &ast_spilled, &ast_desc);
      }
      EXPECT_TRUE(jit_spilled)
          << "kind=" << static_cast<int>(kind) << " sel=" << with_sel;
      EXPECT_TRUE(ast_spilled)
          << "kind=" << static_cast<int>(kind) << " sel=" << with_sel;
      EXPECT_EQ(jit_rows, ast_rows)
          << "kind=" << static_cast<int>(kind) << " sel=" << with_sel;
      EXPECT_EQ(jit_bloom, ast_bloom)
          << "kind=" << static_cast<int>(kind) << " sel=" << with_sel
          << " jit_spilled=" << jit_spilled << " ast_spilled=" << ast_spilled
          << " jit_desc=" << jit_desc << " ast_desc=" << ast_desc
          << " jit_rej=" << jit_rej << " ast_rej=" << ast_rej;
      EXPECT_EQ(jit_rej, ast_rej)
          << "kind=" << static_cast<int>(kind) << " sel=" << with_sel;
      EXPECT_EQ(jit_pr, ast_pr);
      if (jit_bloom) {
        EXPECT_GT(jit_rej, 0U);
      }
    }
  }

  // Empty build / empty probe / 100%-Bloom-miss probe parity.
  for (const bool empty_build : {true, false}) {
    const auto& bk = empty_build ? std::vector<int64_t>{} : build_keys;
    const auto& pk = empty_build ? probe_keys : miss_keys;
    size_t jit_rej = 0, ast_rej = 0;
    std::vector<std::tuple<int64_t, int64_t, int64_t>> jit_rows, ast_rows;
    {
      const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
      jit_rows =
          run_join(JoinKind::kInner, bk, pk, false, true, size_t{2} << 20,
                   size_t{16} << 20, &jit_rej, nullptr, nullptr);
    }
    {
      const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
      const ScopedEnvVar ast("TINYLAMB_JIT_TIER", "ast");
      ast_rows =
          run_join(JoinKind::kInner, bk, pk, false, true, size_t{2} << 20,
                   size_t{16} << 20, &ast_rej, nullptr, nullptr);
    }
    EXPECT_TRUE(jit_rows.empty());
    EXPECT_EQ(jit_rows, ast_rows);
    EXPECT_EQ(jit_rej, ast_rej);
  }
  {
    size_t jit_rej = 0, ast_rej = 0;
    std::vector<std::tuple<int64_t, int64_t, int64_t>> jit_rows, ast_rows;
    {
      const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
      jit_rows = run_join(JoinKind::kInner, build_keys, {}, false, true,
                          size_t{2} << 20, size_t{16} << 20, &jit_rej, nullptr,
                          nullptr);
    }
    {
      const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
      const ScopedEnvVar ast("TINYLAMB_JIT_TIER", "ast");
      ast_rows = run_join(JoinKind::kInner, build_keys, {}, false, true,
                          size_t{2} << 20, size_t{16} << 20, &ast_rej, nullptr,
                          nullptr);
    }
    EXPECT_TRUE(jit_rows.empty());
    EXPECT_EQ(jit_rows, ast_rows);
    EXPECT_EQ(jit_rej, ast_rej);
  }

  // Tight grant + deep skew (exercises MixHashWithDepth fallback safely).
  {
    size_t jit_rej = 0, ast_rej = 0;
    std::vector<std::tuple<int64_t, int64_t, int64_t>> jit_rows, ast_rows;
    {
      const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
      jit_rows = run_join(JoinKind::kSemi, deep_build, deep_probe, false, false,
                          size_t{64} << 10, size_t{8} << 20, &jit_rej, nullptr,
                          nullptr);
    }
    {
      const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
      const ScopedEnvVar ast("TINYLAMB_JIT_TIER", "ast");
      ast_rows = run_join(JoinKind::kSemi, deep_build, deep_probe, false, false,
                          size_t{64} << 10, size_t{8} << 20, &ast_rej, nullptr,
                          nullptr);
    }
    EXPECT_EQ(jit_rows, ast_rows);
    EXPECT_EQ(jit_rows.size(), deep_probe.size());
    EXPECT_EQ(jit_rej, 0U);
  }

  if (JitInt64Kernels::Available()) {
    using K = JitSwcScatterStage::Kernel;
    EXPECT_TRUE(JitSwcScatterStage::Lookup(K::kIdentity).has_value());
    EXPECT_TRUE(JitSwcScatterStage::Lookup(K::kPhysRows).has_value());
    EXPECT_TRUE(JitSwcScatterStage::Lookup(K::kBloomIdentity).has_value());
  }
}

namespace {

std::string NormalizeDhjRows(const std::vector<Row>& rows) {
  std::vector<std::string> lines;
  lines.reserve(rows.size());
  for (const Row& r : rows) {
    std::ostringstream oss;
    oss << r;
    lines.push_back(oss.str());
  }
  std::ranges::sort(lines);
  std::ostringstream out;
  for (const std::string& line : lines) {
    out << line << '\n';
  }
  return out.str();
}

std::string WideDhjPayload(std::string_view tag, int64_t id) {
  std::string s(tag);
  s.append("_");
  s.append(std::to_string(id));
  s.append("_");
  s.resize(160, static_cast<char>('a' + (id % 26)));
  return s;
}

std::vector<Row> ComputeDhjRefJoinRows(
    const std::vector<Row>& fact_rows,
    const std::vector<std::vector<Row>>& dims,
    const std::vector<size_t>& fact_key_cols,
    const std::vector<size_t>& dim_key_cols,
    const std::vector<size_t>& final_slots = {}) {
  std::vector<Row> cur = fact_rows;
  for (size_t d = 0; d < dims.size(); ++d) {
    std::vector<Row> next;
    for (const Row& lr : cur) {
      const Value& lk = lr[fact_key_cols[d]];
      if (lk.IsNull()) continue;
      for (const Row& rr : dims[d]) {
        const Value& rk = rr[dim_key_cols[d]];
        if (rk.IsNull() || !(lk == rk)) continue;
        std::vector<Value> vals;
        vals.reserve(lr.Count() + rr.Count());
        for (size_t c = 0; c < lr.Count(); ++c) vals.push_back(lr[c]);
        for (size_t c = 0; c < rr.Count(); ++c) vals.push_back(rr[c]);
        next.emplace_back(std::move(vals));
      }
    }
    cur = std::move(next);
  }
  if (!final_slots.empty()) {
    std::vector<Row> proj;
    proj.reserve(cur.size());
    for (const Row& r : cur) {
      std::vector<Value> vals;
      vals.reserve(final_slots.size());
      for (const size_t s : final_slots) vals.push_back(r[s]);
      proj.emplace_back(std::move(vals));
    }
    return proj;
  }
  return cur;
}

struct DhjChainRunResult {
  std::vector<Row> rows;
  std::string explain;
  size_t grant_used_after{0};
  bool any_spilled{false};
};

DhjChainRunResult RunDhjHashJoinChain(
    TransactionContext* txn, std::shared_ptr<PipelineSource> fact_src,
    const Schema& fact_schema, const std::vector<Schema>& dim_schemas,
    const std::vector<std::vector<Row>>& dim_rows,
    const std::vector<slot_t>& fact_key_cols,
    const std::vector<slot_t>& dim_key_cols, size_t dop,
    const std::vector<std::vector<size_t>>& step_layouts = {},
    const std::vector<JoinKind>& step_kinds = {},
    const std::vector<bool>& step_build_left = {},
    const std::vector<Expression>& step_residuals = {},
    const std::vector<std::shared_ptr<PipelineOperator>>& mid_ops_after_0 = {},
    const std::vector<size_t>& override_step1_probe_cols = {},
    const std::vector<size_t>& override_step2_probe_cols = {}) {
  DhjChainRunResult res;
  auto& mb = ProcessMemoryBudget::Global();
  const size_t query_used_before = mb.QueryUsed();
  QueryMemoryCoordinator coord(&mb);
  auto grant_or = coord.AcquireGrant(64ULL << 20);
  EXPECT_TRUE(grant_or.HasValue()) << grant_or.GetStatus();
  QueryMemoryGrant grant = grant_or.MoveValue();

  const size_t k = dim_schemas.size();
  PipelineGraph g;
  g.requested_dop = dop;
  std::shared_ptr<PipelineSource> cur_src = std::move(fact_src);
  Schema cur_schema = fact_schema;
  std::vector<std::shared_ptr<OocHashJoinContext>> jctxs;
  jctxs.reserve(k);

  for (size_t i = 0; i < k; ++i) {
    OocHashJoinSpec spec;
    spec.kind = i < step_kinds.size() ? step_kinds[i] : JoinKind::kInner;
    spec.build_left = i < step_build_left.size() ? step_build_left[i] : false;
    spec.left_schema = cur_schema;
    spec.right_schema = dim_schemas[i];
    slot_t pcol = fact_key_cols[i];
    if (i == 1 && !override_step1_probe_cols.empty()) {
      pcol = static_cast<slot_t>(override_step1_probe_cols[0]);
    } else if (i == 2 && !override_step2_probe_cols.empty()) {
      pcol = static_cast<slot_t>(override_step2_probe_cols[0]);
    }
    spec.left_cols = {pcol};
    spec.right_cols = {dim_key_cols[i]};
    if (i < step_residuals.size() && step_residuals[i] != nullptr) {
      spec.residual_predicate = step_residuals[i];
      spec.residual_schema = cur_schema + dim_schemas[i];
    }
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    jctxs.push_back(jc);
    g.stages.push_back(PipelineStage{
        .id = g.stages.size(),
        .name = "Build" + std::to_string(i),
        .source = std::make_shared<RowVectorSource>(dim_rows[i]),
        .operators = {},
        .sink =
            std::make_shared<OocHashBuildSink>(jc, "Build" + std::to_string(i)),
        .output_binding = nullptr,
    });
    std::vector<std::shared_ptr<PipelineOperator>> probe_ops;
    if (i == 1 && !mid_ops_after_0.empty()) {
      probe_ops = mid_ops_after_0;
    }
    auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
        jc, std::move(cur_src), std::move(probe_ops),
        "HashJoin" + std::to_string(i));
    Schema next_schema = IsSemiOrAntiJoinKind(jc->spec.kind)
                             ? cur_schema
                             : (cur_schema + dim_schemas[i]);
    if (i < step_layouts.size() && !step_layouts[i].empty()) {
      const size_t full_w = next_schema.ColumnCount();
      EXPECT_TRUE(probe->BindOutputColumns(step_layouts[i], full_w));
      std::vector<Column> proj_cols;
      for (const size_t s : step_layouts[i]) {
        proj_cols.push_back(next_schema.GetColumn(static_cast<slot_t>(s)));
      }
      next_schema = Schema("proj" + std::to_string(i), std::move(proj_cols));
    }
    cur_src = std::move(probe);
    cur_schema = std::move(next_schema);
  }
  g.output_schema = cur_schema;
  g.stages.push_back(PipelineStage{
      .id = g.stages.size(),
      .name = "ProbeRoot",
      .source = std::move(cur_src),
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });

  {
    PipelineExecutor exec(txn, std::move(g), std::move(grant));
    res.rows = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess) << exec.GetStatus();
    std::ostringstream oss;
    exec.Explain(oss, 0);
    res.explain = oss.str();
  }
  for (const auto& jc : jctxs) {
    if (jc->spilled) res.any_spilled = true;
    EXPECT_FALSE(jc->resident_guard.has_value());
    EXPECT_TRUE(jc->resident_grant_cache == nullptr ||
                jc->resident_grant_cache->HeldBytes() == 0U);
  }
  const size_t query_used_after = mb.QueryUsed();
  res.grant_used_after = query_used_after > query_used_before
                             ? (query_used_after - query_used_before)
                             : 0U;
  return res;
}

}  // namespace

TEST(PipelineP3aTest, DhjMultiJoinResidentTwoAndThreeStepPayloadDeferral) {
  const Schema fact_schema(
      "f",
      {Column("fk1", ValueType::kInt64), Column("fk2", ValueType::kInt64),
       Column("fk3", ValueType::kVarChar), Column("fval", ValueType::kInt64)});
  const Schema dim1_schema(
      "d1", {Column("k1", ValueType::kInt64), Column("d1_i", ValueType::kInt64),
             Column("d1_d", ValueType::kDouble),
             Column("d1_s", ValueType::kVarChar)});
  const Schema dim2_schema(
      "d2", {Column("k2", ValueType::kInt64), Column("d2_i", ValueType::kInt64),
             Column("d2_d", ValueType::kDouble),
             Column("d2_s", ValueType::kVarChar)});
  const Schema dim3_schema("d3", {Column("k3", ValueType::kVarChar),
                                  Column("d3_i", ValueType::kInt64),
                                  Column("d3_d", ValueType::kDouble),
                                  Column("d3_s", ValueType::kVarChar)});

  std::vector<Row> fact_rows;
  for (int64_t i = 0; i < 48; ++i) {
    const Value k1 = (i % 9 == 0) ? Value() : Value(i % 8);
    const Value k2 = (i % 11 == 0) ? Value() : Value(i % 7);
    const Value k3 =
        (i % 13 == 0) ? Value() : Value("key_" + std::to_string(i % 6));
    fact_rows.emplace_back(std::vector<Value>{k1, k2, k3, Value(i)});
  }

  std::vector<Row> dim1_rows;
  for (int64_t k = 0; k < 6; ++k) {
    for (int dup = 0; dup < 2; ++dup) {
      const int64_t id = k * 10 + dup;
      dim1_rows.emplace_back(std::vector<Value>{
          Value(k), (id % 3 == 0) ? Value() : Value(id),
          (id % 4 == 0) ? Value() : Value(static_cast<double>(id) + 0.25),
          (id % 5 == 0) ? Value() : Value(WideDhjPayload("d1", id))});
    }
  }
  dim1_rows.emplace_back(
      std::vector<Value>{Value(), Value(int64_t{-1}), Value(-1.0),
                         Value(WideDhjPayload("d1_nullk", 1))});

  std::vector<Row> dim2_rows;
  for (int64_t k = 0; k < 5; ++k) {
    for (int dup = 0; dup < 2; ++dup) {
      const int64_t id = k * 20 + dup;
      dim2_rows.emplace_back(std::vector<Value>{
          Value(k), (id % 4 == 0) ? Value() : Value(id * 2),
          (id % 3 == 0) ? Value() : Value(static_cast<double>(id) - 0.5),
          (id % 6 == 0) ? Value() : Value(WideDhjPayload("d2", id))});
    }
  }
  dim2_rows.emplace_back(
      std::vector<Value>{Value(), Value(int64_t{-2}), Value(-2.0),
                         Value(WideDhjPayload("d2_nullk", 2))});

  std::vector<Row> dim3_rows;
  for (int64_t k = 0; k < 4; ++k) {
    for (int dup = 0; dup < 2; ++dup) {
      const int64_t id = k * 30 + dup;
      dim3_rows.emplace_back(std::vector<Value>{
          Value("key_" + std::to_string(k)),
          (id % 5 == 0) ? Value() : Value(id * 3),
          (id % 2 == 0) ? Value() : Value(static_cast<double>(id) + 0.75),
          (id % 3 == 0) ? Value() : Value(WideDhjPayload("d3", id))});
    }
  }
  dim3_rows.emplace_back(
      std::vector<Value>{Value(), Value(int64_t{-3}), Value(-3.0),
                         Value(WideDhjPayload("d3_nullk", 3))});

  // 2-step resident INT64 1:N join chain (dop=1 and dop=4, JIT vs AST).
  {
    const std::string expected = NormalizeDhjRows(ComputeDhjRefJoinRows(
        fact_rows, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}));
    for (const size_t dop : {size_t{1}, size_t{4}}) {
      DhjChainRunResult jit_res;
      {
        const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
        jit_res = RunDhjHashJoinChain(
            nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
            {dim1_schema, dim2_schema}, {dim1_rows, dim2_rows}, {0, 1}, {0, 0},
            dop);
      }
      if (dop == 1U) {
        EXPECT_NE(jit_res.explain.find("DhjExpand (DHJ) domain.expand"),
                  std::string::npos)
            << jit_res.explain;
        EXPECT_NE(jit_res.explain.find("DhjLookup (DHJ domain.lookup)"),
                  std::string::npos)
            << jit_res.explain;
      } else {
        EXPECT_EQ(jit_res.explain.find("DhjExpand"), std::string::npos)
            << jit_res.explain;
      }
      EXPECT_EQ(jit_res.grant_used_after, 0U);
      EXPECT_EQ(NormalizeDhjRows(jit_res.rows), expected);

      DhjChainRunResult ast_res;
      {
        const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
        const ScopedEnvVar ast("TINYLAMB_JIT_TIER", "ast");
        ast_res = RunDhjHashJoinChain(
            nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
            {dim1_schema, dim2_schema}, {dim1_rows, dim2_rows}, {0, 1}, {0, 0},
            dop);
      }
      EXPECT_EQ(ast_res.grant_used_after, 0U);
      EXPECT_EQ(NormalizeDhjRows(ast_res.rows), expected);
    }
  }

  // 3-step mixed INT64 + INT64 + VARCHAR(tuple) chain with non-empty
  // output_layout projection and reordering on every step (dop=1 and dop=4).
  {
    // After step 0 [f0..f3, d1_0..d1_3] -> keep [f1, f2, f3, d1_1, d1_2, d1_3].
    const std::vector<size_t> lay0 = {1, 2, 3, 5, 6, 7};
    // After step 1 [f1, f2, f3, d1_1, d1_2, d1_3, d2_0..d2_3]
    // -> keep [f2, f3, d1_3, d2_3, d1_1, d2_2].
    const std::vector<size_t> lay1 = {1, 2, 5, 9, 3, 8};
    // After step 2 [f2, f3, d1_3, d2_3, d1_1, d2_2, d3_0..d3_3]
    // -> keep [d3_s, d1_s, d2_s, fval, d1_i, d2_d, d3_i, d3_d].
    const std::vector<size_t> lay2 = {9, 2, 3, 1, 4, 5, 7, 8};
    // Equivalent slots in unprojected [f0..f3, d1_0..d1_3, d2_0..d2_3,
    // d3_0..d3_3].
    const std::vector<size_t> ref_slots = {15, 7, 11, 3, 5, 10, 13, 14};
    const std::string expected = NormalizeDhjRows(
        ComputeDhjRefJoinRows(fact_rows, {dim1_rows, dim2_rows, dim3_rows},
                              {0, 1, 2}, {0, 0, 0}, ref_slots));

    const std::string db_name = "p3a_dhj_3step_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    TransactionContext txn = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, fact_tbl, db->CreateTable(txn, fact_schema));
    for (const Row& r : fact_rows) {
      ASSERT_EQ(fact_tbl.Insert(txn.txn_, r).GetStatus(), Status::kSuccess);
    }
    ASSERT_EQ(txn.PreCommit(), Status::kSuccess);

    TransactionContext ro = db->BeginContext();
    for (const size_t dop : {size_t{1}, size_t{4}}) {
      DhjChainRunResult jit_res;
      {
        const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
        jit_res = RunDhjHashJoinChain(
            &ro,
            std::make_shared<ParallelTableScanSource>(&fact_tbl, fact_schema),
            fact_schema, {dim1_schema, dim2_schema, dim3_schema},
            {dim1_rows, dim2_rows, dim3_rows}, {0, 0, 0}, {0, 0, 0}, dop,
            {lay0, lay1, lay2});
      }
      if (dop == 1U) {
        EXPECT_NE(jit_res.explain.find("DhjExpand (DHJ) domain.expand"),
                  std::string::npos)
            << jit_res.explain;
        EXPECT_NE(jit_res.explain.find("DhjLookup (DHJ domain.lookup)"),
                  std::string::npos)
            << jit_res.explain;
      } else if (jit_res.explain.find("(1 workers") != std::string::npos) {
        EXPECT_NE(jit_res.explain.find("DhjExpand (DHJ) domain.expand"),
                  std::string::npos)
            << jit_res.explain;
      } else {
        EXPECT_EQ(jit_res.explain.find("DhjExpand"), std::string::npos)
            << jit_res.explain;
      }
      EXPECT_EQ(jit_res.grant_used_after, 0U);
      EXPECT_EQ(NormalizeDhjRows(jit_res.rows), expected);

      DhjChainRunResult ast_res;
      {
        const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
        const ScopedEnvVar ast("TINYLAMB_JIT_TIER", "ast");
        ast_res = RunDhjHashJoinChain(
            &ro,
            std::make_shared<ParallelTableScanSource>(&fact_tbl, fact_schema),
            fact_schema, {dim1_schema, dim2_schema, dim3_schema},
            {dim1_rows, dim2_rows, dim3_rows}, {0, 0, 0}, {0, 0, 0}, dop,
            {lay0, lay1, lay2});
      }
      EXPECT_EQ(ast_res.grant_used_after, 0U);
      EXPECT_EQ(NormalizeDhjRows(ast_res.rows), expected);
    }
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  }

  // Verify OpenParallel(ctx, 4) never activates DHJ (never serializes 4T ->
  // 1T).
  {
    class FixedParallelSource final : public PipelineSource {
     public:
      explicit FixedParallelSource(std::vector<Row> rows)
          : rows_(std::move(rows)) {}
      Status Open(PipelineContext*) override { return Status::kSuccess; }
      Status OpenParallel(PipelineContext*, size_t nworkers) override {
        nworkers_ = nworkers;
        return Status::kSuccess;
      }
      [[nodiscard]] bool SupportsParallelPull() const noexcept override {
        return true;
      }
      [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
          PipelineContext* /*ctx*/) noexcept override {
        return size_t{4};
      }
      StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                              size_t max_rows) override {
        return NextTileParallel(nullptr, 0, arena, out, max_rows);
      }
      StatusOr<bool> NextTileParallel(PipelineContext*, size_t worker_id,
                                      TileArena& arena, TileView* out,
                                      size_t /*max_rows*/) override {
        if (worker_id >= nworkers_ || done_[worker_id]) return false;
        done_[worker_id] = true;
        TileBuilder tb;
        tb.ResetUntyped(arena, rows_.front().Count(),
                        static_cast<uint32_t>(rows_.size()));
        for (size_t i = worker_id; i < rows_.size(); i += nworkers_) {
          RETURN_IF_FAIL(tb.AppendRow(rows_[i], RowPosition()));
        }
        if (tb.Size() == 0) return false;
        RETURN_IF_FAIL(tb.Finish(out));
        return true;
      }
      [[nodiscard]] std::string Describe() const override {
        return "FixedParallel";
      }
      void Explain(std::ostream& out, int indent) const override {
        out << std::string(static_cast<size_t>(indent), ' ')
            << "FixedParallel\n";
      }
      void DumpExplain(std::ostream& out, int indent) const override {
        Explain(out, indent);
      }

     private:
      std::vector<Row> rows_;
      size_t nworkers_{1};
      std::array<bool, 4> done_{};
    };
    const std::string expected = NormalizeDhjRows(ComputeDhjRefJoinRows(
        fact_rows, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}));
    auto& mb = ProcessMemoryBudget::Global();
    const size_t query_used_before = mb.QueryUsed();
    std::vector<Row> actual;
    std::string explain;
    {
      QueryMemoryCoordinator coord(&mb);
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coord.AcquireGrant(64ULL << 20));
      PipelineContext ctx(nullptr, std::move(grant), 4);
      OocHashJoinSpec sp1;
      sp1.kind = JoinKind::kInner;
      sp1.left_schema = fact_schema;
      sp1.right_schema = dim1_schema;
      sp1.left_cols = {0};
      sp1.right_cols = {0};
      auto jc1 = std::make_shared<OocHashJoinContext>(std::move(sp1));
      OocHashBuildSink b1(jc1, "PB1");
      ASSERT_SUCCESS(b1.Init(&ctx, 1));
      DataChunk c1(dim1_schema, kDefaultVectorSize);
      for (const Row& r : dim1_rows) c1.Append(r);
      ASSERT_SUCCESS(TestConsumeChunk(b1, &ctx, 0, c1));
      ASSERT_SUCCESS(b1.Finalize(&ctx).GetStatus());

      OocHashJoinSpec sp2;
      sp2.kind = JoinKind::kInner;
      sp2.left_schema = fact_schema + dim1_schema;
      sp2.right_schema = dim2_schema;
      sp2.left_cols = {1};
      sp2.right_cols = {0};
      auto jc2 = std::make_shared<OocHashJoinContext>(std::move(sp2));
      OocHashBuildSink b2(jc2, "PB2");
      ASSERT_SUCCESS(b2.Init(&ctx, 1));
      DataChunk c2(dim2_schema, kDefaultVectorSize);
      for (const Row& r : dim2_rows) c2.Append(r);
      ASSERT_SUCCESS(TestConsumeChunk(b2, &ctx, 0, c2));
      ASSERT_SUCCESS(b2.Finalize(&ctx).GetStatus());

      auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
          jc1, std::make_shared<FixedParallelSource>(fact_rows),
          std::vector<std::shared_ptr<PipelineOperator>>{}, "P1");
      auto p2 = std::make_shared<OocAdaptiveHashProbeSource>(
          jc2, p1, std::vector<std::shared_ptr<PipelineOperator>>{}, "P2");
      ASSERT_SUCCESS(p2->OpenParallel(&ctx, 4));
      std::ostringstream oss;
      p2->Explain(oss, 0);
      explain = oss.str();
      TileArena arena = MakePipelineWireArena();
      for (size_t w = 0; w < 4; ++w) {
        for (;;) {
          arena.Reset();
          TileView tile;
          ASSIGN_OR_ASSERT_FAIL(
              bool, got,
              p2->NextTileParallel(&ctx, w, arena, &tile, kDefaultVectorSize));
          if (!got) break;
          DataChunk ch;
          const Schema out_sc = fact_schema + dim1_schema + dim2_schema;
          ASSERT_SUCCESS(MaterializeTileToDataChunk(tile, &ch, &out_sc));
          for (size_t i = 0; i < ch.Size(); ++i) actual.push_back(ch.RowAt(i));
        }
        p2->ReleaseParallelWorker(w);
      }
    }
    EXPECT_EQ(explain.find("DhjExpand"), std::string::npos) << explain;
    EXPECT_EQ(NormalizeDhjRows(actual), expected);
    EXPECT_LE(mb.QueryUsed(), query_used_before);
  }

  // Empty build (each step) and empty probe parity + 0 grant leaks.
  for (size_t empty_dim = 0; empty_dim < 3; ++empty_dim) {
    std::vector<std::vector<Row>> dims = {dim1_rows, dim2_rows, dim3_rows};
    dims[empty_dim].clear();
    const DhjChainRunResult res = RunDhjHashJoinChain(
        nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
        {dim1_schema, dim2_schema, dim3_schema}, dims, {0, 1, 2}, {0, 0, 0}, 1);
    EXPECT_TRUE(res.rows.empty()) << "empty_dim=" << empty_dim;
    EXPECT_EQ(res.grant_used_after, 0U);
  }
  {
    const DhjChainRunResult res = RunDhjHashJoinChain(
        nullptr, std::make_shared<RowVectorSource>(std::vector<Row>{}),
        fact_schema, {dim1_schema, dim2_schema, dim3_schema},
        {dim1_rows, dim2_rows, dim3_rows}, {0, 1, 2}, {0, 0, 0}, 1);
    EXPECT_TRUE(res.rows.empty());
    EXPECT_EQ(res.grant_used_after, 0U);
  }
}

TEST(PipelineP3aTest, DhjMultiJoinExclusionsAndIntermediateDependency) {
  const Schema fact_schema("f", {Column("fk1", ValueType::kInt64),
                                 Column("fk2", ValueType::kInt64)});
  const Schema dim1_schema("d1", {Column("k1", ValueType::kInt64),
                                  Column("d1_k2", ValueType::kInt64),
                                  Column("d1_s", ValueType::kVarChar)});
  const Schema dim2_schema("d2", {Column("k2", ValueType::kInt64),
                                  Column("d2_s", ValueType::kVarChar)});

  const std::vector<Row> fact_rows = {
      Row({Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{2}), Value(int64_t{20})}),
      Row({Value(int64_t{3}), Value(int64_t{30})}),
  };
  const std::vector<Row> dim1_rows = {
      Row({Value(int64_t{1}), Value(int64_t{10}),
           Value(WideDhjPayload("d1", 1))}),
      Row({Value(int64_t{1}), Value(int64_t{20}),
           Value(WideDhjPayload("d1", 2))}),
      Row({Value(int64_t{2}), Value(int64_t{20}),
           Value(WideDhjPayload("d1", 3))}),
  };
  const std::vector<Row> dim2_rows = {
      Row({Value(int64_t{10}), Value(WideDhjPayload("d2", 10))}),
      Row({Value(int64_t{10}), Value(WideDhjPayload("d2", 11))}),
      Row({Value(int64_t{20}), Value(WideDhjPayload("d2", 20))}),
  };

  // Snowflake: dim2 joins on dim1.d1_k2 (slot 3), so dim1 MUST stay
  // materialized.
  {
    const DhjChainRunResult res = RunDhjHashJoinChain(
        nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
        {dim1_schema, dim2_schema}, {dim1_rows, dim2_rows}, {0, 3}, {0, 0}, 1);
    EXPECT_EQ(res.explain.find("DhjExpand"), std::string::npos) << res.explain;
    EXPECT_EQ(res.grant_used_after, 0U);
    EXPECT_EQ(res.rows.size(), 4U);
  }

  // Intermediate FilterOp referencing dim1.d1_k2 between dim1 and dim2.
  {
    auto filter_op = std::make_shared<FilterOp>(
        BinaryExpressionExp(ColumnValueExp("d1_k2"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{10}))),
        fact_schema + dim1_schema);
    const DhjChainRunResult res = RunDhjHashJoinChain(
        nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
        {dim1_schema, dim2_schema}, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}, 1,
        {}, {}, {}, {}, {filter_op});
    EXPECT_EQ(res.explain.find("DhjExpand"), std::string::npos) << res.explain;
    EXPECT_EQ(res.grant_used_after, 0U);
    EXPECT_EQ(res.rows.size(), 2U);
  }

  // kLeftOuter on step 0 or step 1 excluded.
  for (const size_t outer_idx : {size_t{0}, size_t{1}}) {
    std::vector<JoinKind> kinds = {JoinKind::kInner, JoinKind::kInner};
    kinds[outer_idx] = JoinKind::kLeftOuter;
    const DhjChainRunResult res = RunDhjHashJoinChain(
        nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
        {dim1_schema, dim2_schema}, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}, 1,
        {}, kinds);
    EXPECT_EQ(res.explain.find("DhjExpand"), std::string::npos)
        << "outer_idx=" << outer_idx << "\n"
        << res.explain;
    EXPECT_EQ(res.grant_used_after, 0U);
  }

  // build_left=true on step 0 or step 1 excluded.
  for (const size_t bl_idx : {size_t{0}, size_t{1}}) {
    std::vector<bool> bl = {false, false};
    bl[bl_idx] = true;
    const DhjChainRunResult res = RunDhjHashJoinChain(
        nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
        {dim1_schema, dim2_schema}, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}, 1,
        {}, {}, bl);
    EXPECT_EQ(res.explain.find("DhjExpand"), std::string::npos)
        << "bl_idx=" << bl_idx << "\n"
        << res.explain;
    EXPECT_EQ(res.grant_used_after, 0U);
  }

  // Residual predicate on step 0 or step 1 excluded.
  {
    const Expression r0 =
        BinaryExpressionExp(ColumnValueExp("d1_k2"), BinaryOperation::kEquals,
                            ColumnValueExp("fk2"));
    const DhjChainRunResult res0 = RunDhjHashJoinChain(
        nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
        {dim1_schema, dim2_schema}, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}, 1,
        {}, {}, {}, {r0, nullptr});
    EXPECT_EQ(res0.explain.find("DhjExpand"), std::string::npos)
        << res0.explain;
    EXPECT_EQ(res0.grant_used_after, 0U);
    EXPECT_EQ(res0.rows.size(), 3U);

    const Expression r1 =
        BinaryExpressionExp(ColumnValueExp("k2"), BinaryOperation::kEquals,
                            ColumnValueExp("d1_k2"));
    const DhjChainRunResult res1 = RunDhjHashJoinChain(
        nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
        {dim1_schema, dim2_schema}, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}, 1,
        {}, {}, {}, {nullptr, r1});
    EXPECT_EQ(res1.explain.find("DhjExpand"), std::string::npos)
        << res1.explain;
    EXPECT_EQ(res1.grant_used_after, 0U);
    EXPECT_EQ(res1.rows.size(), 3U);
  }
}

TEST(PipelineP3aTest, DhjMultiJoinAlwaysSpillFallbackParity) {
  const Schema fact_schema(
      "f", {Column("fk1", ValueType::kInt64), Column("fk2", ValueType::kInt64),
            Column("fval", ValueType::kInt64)});
  const Schema dim1_schema(
      "d1", {Column("k1", ValueType::kInt64), Column("d1_i", ValueType::kInt64),
             Column("d1_d", ValueType::kDouble),
             Column("d1_s", ValueType::kVarChar)});
  const Schema dim2_schema(
      "d2", {Column("k2", ValueType::kInt64), Column("d2_i", ValueType::kInt64),
             Column("d2_s", ValueType::kVarChar)});

  std::vector<Row> fact_rows;
  for (int64_t i = 0; i < 40; ++i) {
    fact_rows.emplace_back(
        std::vector<Value>{(i % 7 == 0) ? Value() : Value(i % 6),
                           (i % 5 == 0) ? Value() : Value(i % 4), Value(i)});
  }
  std::vector<Row> dim1_rows;
  for (int64_t k = 0; k < 5; ++k) {
    for (int dup = 0; dup < 2; ++dup) {
      const int64_t id = k * 10 + dup;
      dim1_rows.emplace_back(std::vector<Value>{
          Value(k), (id % 3 == 0) ? Value() : Value(id),
          (id % 2 == 0) ? Value() : Value(static_cast<double>(id) + 0.5),
          (id % 4 == 0) ? Value() : Value(WideDhjPayload("sd1", id))});
    }
  }
  std::vector<Row> dim2_rows;
  for (int64_t k = 0; k < 4; ++k) {
    for (int dup = 0; dup < 2; ++dup) {
      const int64_t id = k * 10 + dup;
      dim2_rows.emplace_back(std::vector<Value>{
          Value(k), (id % 2 == 0) ? Value() : Value(id * 3),
          (id % 3 == 0) ? Value() : Value(WideDhjPayload("sd2", id))});
    }
  }
  const std::string expected = NormalizeDhjRows(
      ComputeDhjRefJoinRows(fact_rows, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}));

  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit spill_guard([&mb] { mb.SetTestAlwaysSpill(false); });
  mb.SetTestAlwaysSpill(true);

  // Path 1: OocAdaptiveHashProbeSource chain skips DHJ and spills cleanly.
  {
    const DhjChainRunResult res = RunDhjHashJoinChain(
        nullptr, std::make_shared<RowVectorSource>(fact_rows), fact_schema,
        {dim1_schema, dim2_schema}, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}, 1);
    EXPECT_TRUE(res.any_spilled);
    EXPECT_EQ(res.explain.find("DhjExpand"), std::string::npos) << res.explain;
    EXPECT_EQ(res.grant_used_after, 0U);
    EXPECT_EQ(NormalizeDhjRows(res.rows), expected);
  }

  // Path 2: Direct chained OocDhjLookupSource -> OocDhjExpandSource falls back
  // cleanly through kDhjFallbackRef under AlwaysSpillEnabled().
  {
    const size_t query_used_before = mb.QueryUsed();
    QueryMemoryCoordinator coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(64ULL << 20));
    OocHashJoinSpec sp1;
    sp1.kind = JoinKind::kInner;
    sp1.left_schema = fact_schema;
    sp1.right_schema = dim1_schema;
    sp1.left_cols = {0};
    sp1.right_cols = {0};
    auto jc1 = std::make_shared<OocHashJoinContext>(std::move(sp1));
    auto st1 = std::make_shared<OocDhjState>(
        jc1, std::nullopt, fact_schema.ColumnCount(), dim1_schema.ColumnCount(),
        dim2_schema.ColumnCount());

    OocHashJoinSpec sp2;
    sp2.kind = JoinKind::kInner;
    sp2.left_schema = fact_schema + dim1_schema;
    sp2.right_schema = dim2_schema;
    sp2.left_cols = {1};
    sp2.right_cols = {0};
    auto jc2 = std::make_shared<OocHashJoinContext>(std::move(sp2));
    auto st2 = std::make_shared<OocDhjState>(jc2, std::nullopt,
                                             fact_schema.ColumnCount() + 1,
                                             dim2_schema.ColumnCount(), 0);
    st2->probe_cols = {1};
    st2->probe_schema = fact_schema;

    auto lk1 = std::make_shared<OocDhjLookupSource>(
        st1, std::make_shared<RowVectorSource>(fact_rows),
        std::vector<std::shared_ptr<PipelineOperator>>{});
    auto lk2 = std::make_shared<OocDhjLookupSource>(
        st2, lk1, std::vector<std::shared_ptr<PipelineOperator>>{});
    const Schema ref_col_s("__dhj",
                           {Column(kDhjRefColName, ValueType::kInt64)});
    auto ex2 = std::make_shared<OocDhjExpandSource>(
        st2, lk2, fact_schema + ref_col_s, dim2_schema, Schema("__lk", {}));
    auto ex1 = std::make_shared<OocDhjExpandSource>(st1, ex2, fact_schema,
                                                    dim1_schema, dim2_schema);

    PipelineGraph g;
    g.output_schema = fact_schema + dim1_schema + dim2_schema;
    g.requested_dop = 1;
    g.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "B1",
                      .source = std::make_shared<RowVectorSource>(dim1_rows),
                      .operators = {},
                      .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
                      .output_binding = nullptr});
    g.stages.push_back(
        PipelineStage{.id = 1,
                      .name = "B2",
                      .source = std::make_shared<RowVectorSource>(dim2_rows),
                      .operators = {},
                      .sink = std::make_shared<OocHashBuildSink>(jc2, "B2"),
                      .output_binding = nullptr});
    g.stages.push_back(PipelineStage{.id = 2,
                                     .name = "Probe",
                                     .source = ex1,
                                     .operators = {},
                                     .sink = nullptr,
                                     .output_binding = nullptr});

    std::vector<Row> actual;
    {
      PipelineExecutor exec(nullptr, std::move(g), std::move(grant));
      actual = DrainExecutor(&exec);
      ASSERT_EQ(exec.GetStatus(), Status::kSuccess) << exec.GetStatus();
    }
    EXPECT_TRUE(jc1->spilled);
    EXPECT_TRUE(jc2->spilled);
    EXPECT_FALSE(st1->use_resident_tuple);
    EXPECT_FALSE(st1->use_resident_int64);
    EXPECT_FALSE(st2->use_resident_tuple);
    EXPECT_FALSE(st2->use_resident_int64);
    EXPECT_FALSE(st1->resident_guard.has_value());
    EXPECT_FALSE(st2->resident_guard.has_value());
    EXPECT_LE(mb.QueryUsed(), query_used_before);
    EXPECT_EQ(NormalizeDhjRows(actual), expected);
  }

  // Path 3: Direct chained OocDhjLookupSource -> OocDhjExpandSource with
  // non-empty inner_output_slots and mixed spilled jc1 + resident jc2.
  {
    const std::vector<size_t> lay0 = {1, 2, 4, 5, 6};
    const std::vector<size_t> lay1 = {0, 1, 2, 3, 5, 6};
    const std::vector<size_t> ref_slots = {1, 2, 4, 5, 6, 8, 9};
    const std::string mixed_expected = NormalizeDhjRows(ComputeDhjRefJoinRows(
        fact_rows, {dim1_rows, dim2_rows}, {0, 1}, {0, 0}, ref_slots));

    const size_t query_used_before = mb.QueryUsed();
    std::shared_ptr<OocHashJoinContext> jc1;
    std::shared_ptr<OocHashJoinContext> jc2;
    std::shared_ptr<OocDhjState> st1;
    std::shared_ptr<OocDhjState> st2;
    std::vector<Row> actual;
    {
      QueryMemoryCoordinator coord(&mb);
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coord.AcquireGrant(64ULL << 20));
      OocHashJoinSpec sp1;
      sp1.kind = JoinKind::kInner;
      sp1.left_schema = fact_schema;
      sp1.right_schema = dim1_schema;
      sp1.left_cols = {0};
      sp1.right_cols = {0};
      jc1 = std::make_shared<OocHashJoinContext>(std::move(sp1));
      st1 = std::make_shared<OocDhjState>(jc1, std::nullopt,
                                          fact_schema.ColumnCount(),
                                          dim1_schema.ColumnCount(), 2);

      OocHashJoinSpec sp2;
      sp2.kind = JoinKind::kInner;
      sp2.left_schema = fact_schema + dim1_schema;
      sp2.right_schema = dim2_schema;
      sp2.left_cols = {1};
      sp2.right_cols = {0};
      jc2 = std::make_shared<OocHashJoinContext>(std::move(sp2));
      st2 = std::make_shared<OocDhjState>(jc2, std::nullopt,
                                          fact_schema.ColumnCount() + 1,
                                          dim2_schema.ColumnCount(), 0);
      st2->probe_cols = {1};
      st2->probe_schema = fact_schema;

      // Force jc1 to spill while leaving jc2 resident.
      PipelineContext b1_ctx(nullptr, std::move(grant), 1);
      OocHashBuildSink b1(jc1, "B1Spill");
      ASSERT_SUCCESS(b1.Init(&b1_ctx, 1));
      DataChunk b1_chunk(dim1_schema, kDefaultVectorSize);
      for (const Row& r : dim1_rows) b1_chunk.Append(r);
      ASSERT_SUCCESS(TestConsumeChunk(b1, &b1_ctx, 0, b1_chunk));
      ASSERT_SUCCESS(b1.Finalize(&b1_ctx).GetStatus());

      mb.SetTestAlwaysSpill(false);
      OocHashBuildSink b2(jc2, "B2Res");
      ASSERT_SUCCESS(b2.Init(&b1_ctx, 1));
      DataChunk b2_chunk(dim2_schema, kDefaultVectorSize);
      for (const Row& r : dim2_rows) b2_chunk.Append(r);
      ASSERT_SUCCESS(TestConsumeChunk(b2, &b1_ctx, 0, b2_chunk));
      ASSERT_SUCCESS(b2.Finalize(&b1_ctx).GetStatus());

      auto lk1 = std::make_shared<OocDhjLookupSource>(
          st1, std::make_shared<RowVectorSource>(fact_rows),
          std::vector<std::shared_ptr<PipelineOperator>>{});
      auto lk2 = std::make_shared<OocDhjLookupSource>(
          st2, lk1, std::vector<std::shared_ptr<PipelineOperator>>{});
      const Schema ref_col_s("__dhj",
                             {Column(kDhjRefColName, ValueType::kInt64)});
      auto ex2 = std::make_shared<OocDhjExpandSource>(
          st2, lk2, fact_schema + ref_col_s, dim2_schema, Schema("__lk", {}),
          "DhjExpand2", lay1);
      const Schema kept_d2(
          "d2k", {dim2_schema.GetColumn(1), dim2_schema.GetColumn(2)});
      auto ex1 = std::make_shared<OocDhjExpandSource>(
          st1, ex2, fact_schema, dim1_schema, kept_d2, "DhjExpand1", lay0);

      ASSERT_SUCCESS(ex1->Open(&b1_ctx));
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(*ex1, &b1_ctx, &out, 16));
        if (!more) break;
        for (size_t i = 0; i < out.Size(); ++i) {
          actual.push_back(out.RowAt(i));
        }
      }
    }
    EXPECT_TRUE(jc1->spilled);
    EXPECT_FALSE(jc2->spilled);
    EXPECT_FALSE(st1->use_resident_int64);
    EXPECT_TRUE(st2->use_resident_int64);
    EXPECT_FALSE(st1->resident_guard.has_value());
    EXPECT_FALSE(st2->resident_guard.has_value());
    EXPECT_LE(mb.QueryUsed(), query_used_before);
    EXPECT_EQ(NormalizeDhjRows(actual), mixed_expected);
    mb.SetTestAlwaysSpill(true);
  }
}

TEST(PipelineP3aTest, DhjSqlThreeStepLookupPushdownAndProjection) {
  const std::string db_name = "p3a_dhj_sql3_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&db] { db->DeleteAll(); });
  SqlEngine eng(*db);
  auto run = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto exec_or = eng.Prepare(tx, sql);
    ASSERT_TRUE(exec_or.HasValue()) << sql << ": " << exec_or.GetStatus();
    (void)DrainExecutor(exec_or.Value().get());
    ASSERT_EQ(exec_or.Value()->GetStatus(), Status::kSuccess) << sql;
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess) << sql;
  };
  run("CREATE TABLE r9_a (id INT64 PRIMARY KEY, grp INT64 NOT NULL)");
  run("CREATE TABLE r9_b (id INT64 PRIMARY KEY, a_id INT64 NOT NULL, "
      "d_id INT64 NOT NULL, e_id INT64 NOT NULL, bv INT64, bd DOUBLE, "
      "bs VARCHAR)");
  run("CREATE TABLE r9_d (id INT64 PRIMARY KEY, flag INT64 NOT NULL, "
      "ds VARCHAR)");
  run("CREATE TABLE r9_e (id INT64 PRIMARY KEY, ev INT64 NOT NULL, "
      "es VARCHAR)");

  std::ostringstream ins_a, ins_b, ins_d, ins_e;
  ins_a << "INSERT INTO r9_a VALUES ";
  for (int i = 0; i < 120; ++i) {
    if (i > 0) ins_a << ",";
    ins_a << "(" << i << "," << (i % 3) << ")";
  }
  run(ins_a.str());
  ins_d << "INSERT INTO r9_d VALUES ";
  for (int i = 0; i < 60; ++i) {
    if (i > 0) ins_d << ",";
    ins_d << "(" << i << "," << (i % 10 == 0 ? 1 : 0) << ",'"
          << WideDhjPayload("dd", i) << "')";
  }
  run(ins_d.str());
  ins_e << "INSERT INTO r9_e VALUES ";
  for (int i = 0; i < 60; ++i) {
    if (i > 0) ins_e << ",";
    ins_e << "(" << i << "," << (i * 2) << ",'" << WideDhjPayload("ee", i)
          << "')";
  }
  run(ins_e.str());
  ins_b << "INSERT INTO r9_b VALUES ";
  for (int a = 0; a < 120; ++a) {
    for (int r = 0; r < 6; ++r) {
      const int id = a * 6 + r;
      if (id > 0) ins_b << ",";
      const std::string bv = (id % 5 == 0) ? "NULL" : std::to_string(id);
      const std::string bd =
          (id % 7 == 0) ? "NULL" : std::to_string(id) + ".25";
      const std::string bs =
          (id % 4 == 0) ? "NULL" : ("'" + WideDhjPayload("bb", id) + "'");
      ins_b << "(" << id << "," << a << "," << ((a + r) % 60) << ","
            << ((a + r * 2) % 60) << "," << bv << "," << bd << "," << bs << ")";
    }
  }
  run(ins_b.str());
  run("ANALYZE TABLE r9_a");
  run("ANALYZE TABLE r9_b");
  run("ANALYZE TABLE r9_d");
  run("ANALYZE TABLE r9_e");

  const std::string q =
      "SELECT b.bv, b.bd, b.bs, d.ds, e.es "
      "FROM r9_a a "
      "JOIN r9_b b ON b.a_id = a.id "
      "JOIN r9_d d ON d.id = b.d_id "
      "JOIN r9_e e ON e.id = b.e_id "
      "WHERE a.grp = 1 AND d.flag = 1";

  auto run_q = [&](const std::string& sql) {
    TransactionContext tx = db->BeginContext();
    auto ex = eng.Prepare(tx, sql);
    EXPECT_TRUE(ex.HasValue()) << ex.GetStatus();
    auto rows = DrainExecutor(ex.Value().get());
    EXPECT_EQ(ex.Value()->GetStatus(), Status::kSuccess);
    return rows;
  };

  std::vector<Row> jit_rows;
  {
    const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
    jit_rows = run_q(q);
  }
  std::vector<Row> ast_rows;
  {
    const ScopedEnvVar nojit("TINYLAMB_DISABLE_STAGE_JIT", "1");
    const ScopedEnvVar ast("TINYLAMB_JIT_TIER", "ast");
    ast_rows = run_q(q);
  }
  EXPECT_FALSE(jit_rows.empty());
  EXPECT_EQ(NormalizeDhjRows(jit_rows), NormalizeDhjRows(ast_rows));
}

TEST(PipelineP3aTest, DirectTupleBuildSingleKeyVarCharDynamicFilter) {
  struct RecordingFilterTarget final : public PipelineSource {
    std::shared_ptr<const RuntimeFilterGroup> group;
    slot_t column{0};
    ValueType type{ValueType::kNull};
    size_t attached_count{0};

    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    bool AttachRuntimeFilter(const std::shared_ptr<const RuntimeFilterGroup>& g,
                             slot_t col, ValueType t) override {
      group = g;
      column = col;
      type = t;
      ++attached_count;
      return true;
    }
    std::string Describe() const override { return "RecordingFilterTarget"; }
  };

  using OptStr = std::optional<std::string>;
  using KeyPair = std::tuple<OptStr, int64_t, int64_t>;
  const auto make_chunks = [](const Schema& schema,
                              const std::vector<OptStr>& keys,
                              uint8_t runtime_collation = 0) {
    std::vector<DataChunk> chunks;
    constexpr size_t kChunkRows = 512;
    for (size_t off = 0; off < keys.size(); off += kChunkRows) {
      DataChunk chunk(schema);
      const size_t end = std::min(keys.size(), off + kChunkRows);
      for (size_t i = off; i < end; ++i) {
        Value kv = keys[i].has_value() ? Value(std::string(*keys[i])) : Value();
        if (keys[i].has_value() && runtime_collation != 0) {
          kv = kv.WithCollation(runtime_collation);
        }
        chunk.Append(Row({std::move(kv), Value(static_cast<int64_t>(i))}));
      }
      chunks.push_back(std::move(chunk));
    }
    return chunks;
  };
  const auto ascii_lower = [](const std::string& s) {
    std::string out = s;
    for (char& c : out) {
      if (c >= 'A' && c <= 'Z') c = static_cast<char>(c + ('a' - 'A'));
    }
    return out;
  };
  const auto run_str_join =
      [&](JoinKind kind, bool build_left, const Schema& left_schema,
          const Schema& right_schema, const std::vector<OptStr>& build_keys,
          const std::vector<OptStr>& probe_keys, ValueType rf_probe_type,
          uint8_t build_runtime_collation, bool always_spill,
          std::vector<KeyPair>* out_actual, bool* out_tuple_ready_after_build,
          bool* out_build_rows_empty_after_build,
          std::shared_ptr<OocHashJoinContext>* out_jc,
          std::shared_ptr<RecordingFilterTarget>* out_target) -> void {
    auto& mb = ProcessMemoryBudget::Global();
    const ScopeExit reset_spill([&mb, always_spill] {
      if (always_spill) mb.SetTestAlwaysSpill(false);
    });
    if (always_spill) mb.SetTestAlwaysSpill(true);
    OpBudgetOverrideGuard budget_guard(always_spill ? (64U << 10) : 0U);
    // Keep coordinator + ctx alive until the caller drops both `out_jc` and
    // `out_target` so the zero-leak check runs after charged published RFs
    // release, without moving `ctx.grant` (which would invalidate its anchor).
    struct GrantLease {
      QueryMemoryCoordinator coordinator{nullptr};
      std::optional<PipelineContext> ctx;
      std::shared_ptr<OocHashJoinContext> jc;
      std::shared_ptr<RecordingFilterTarget> target;
      ~GrantLease() {
        target.reset();
        jc.reset();
        if (ctx.has_value()) {
          EXPECT_EQ(ctx->grant.UsedBytes(), 0U);
        }
      }
    };
    auto lease = std::make_shared<GrantLease>();
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          lease->coordinator.AcquireGrant(32U << 20));
    lease->ctx.emplace(nullptr, std::move(grant), 1);
    PipelineContext& ctx = *lease->ctx;
    auto target = std::make_shared<RecordingFilterTarget>();
    OocHashJoinSpec spec;
    spec.left_cols = spec.right_cols = {0};
    spec.left_schema = left_schema;
    spec.right_schema = right_schema;
    spec.kind = kind;
    spec.build_left = build_left;
    spec.dynamic_filter = true;
    spec.runtime_filter_probe_target = target;
    spec.runtime_filter_probe_col = slot_t{0};
    spec.runtime_filter_probe_type = rf_probe_type;
    auto jc = std::make_shared<OocHashJoinContext>(spec);
    OocHashBuildSink build(jc);
    OocQueryScope scope(&ctx.ooc_metrics);
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    const Schema& bschema = build_left ? left_schema : right_schema;
    const Schema& pschema = build_left ? right_schema : left_schema;
    const uint8_t bcoll = build_runtime_collation != 0
                              ? build_runtime_collation
                              : bschema.GetColumn(0).GetCollation();
    const uint8_t pcoll = pschema.GetColumn(0).GetCollation();
    for (const auto& chunk : make_chunks(bschema, build_keys, bcoll)) {
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, chunk));
    }
    ASSERT_SUCCESS(build.Combine(&ctx));
    ASSERT_TRUE(build.Finalize(&ctx).HasValue());
    *out_tuple_ready_after_build = jc->tuple_index_ready;
    *out_build_rows_empty_after_build = jc->build_rows.empty();

    auto probe_src = MakeTestTileSource(make_chunks(pschema, probe_keys, pcoll),
                                        "VarCharTupleProbe");
    OocAdaptiveHashProbeSource probe(jc, probe_src, {});
    ASSERT_SUCCESS(probe.Open(&ctx));
    std::vector<KeyPair> actual;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(probe, &ctx, &out, 128));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        const Row row = out.RowAt(r);
        OptStr k =
            row[0].IsNull() ? OptStr{} : OptStr{row[0].value.varchar_value};
        const int64_t lv = row[1].IsNull() ? -1 : row[1].AsInt64();
        const int64_t rv =
            (row.Count() > 3 && !row[3].IsNull()) ? row[3].AsInt64() : -1;
        actual.emplace_back(std::move(k), lv, rv);
      }
    }
    std::ranges::sort(actual);
    if (target->group == nullptr) {
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    }
    lease->jc = std::move(jc);
    lease->target = std::move(target);
    *out_jc = std::shared_ptr<OocHashJoinContext>(lease, lease->jc.get());
    *out_target =
        std::shared_ptr<RecordingFilterTarget>(lease, lease->target.get());
    *out_actual = std::move(actual);
  };
  const auto expected_join =
      [&](JoinKind kind, bool build_left, const std::vector<OptStr>& build_keys,
          const std::vector<OptStr>& probe_keys, bool ci = false) {
        const auto& left = build_left ? build_keys : probe_keys;
        const auto& right = build_left ? probe_keys : build_keys;
        const auto eq = [&](const OptStr& a, const OptStr& b) {
          if (!a.has_value() || !b.has_value()) return false;
          return ci ? ascii_lower(*a) == ascii_lower(*b) : *a == *b;
        };
        std::vector<KeyPair> expected;
        for (size_t li = 0; li < left.size(); ++li) {
          bool matched = false;
          for (size_t ri = 0; ri < right.size(); ++ri) {
            if (!eq(left[li], right[ri])) continue;
            matched = true;
            if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter) {
              expected.emplace_back(left[li], static_cast<int64_t>(li),
                                    static_cast<int64_t>(ri));
            } else if (kind == JoinKind::kSemi) {
              expected.emplace_back(left[li], static_cast<int64_t>(li), -1);
              break;
            }
          }
          if (!matched && kind == JoinKind::kLeftOuter) {
            expected.emplace_back(left[li], static_cast<int64_t>(li), -1);
          } else if (!matched && kind == JoinKind::kAnti) {
            expected.emplace_back(left[li], static_cast<int64_t>(li), -1);
          }
        }
        std::ranges::sort(expected);
        return expected;
      };

  const Schema str_schema(
      "t", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  const std::string exact_12 = "123456789012";
  const std::string long_22 = "long-key-over-12-bytes";
  const std::string long_5k(5000, 'x');
  const std::vector<OptStr> small_build = {
      std::string(""), std::nullopt, std::string("alpha"),
      exact_12,        long_22,      long_5k};
  const std::vector<OptStr> small_probe = {
      std::string(""),
      std::nullopt,
      std::string("alpha"),
      std::string("ALPHA"),
      exact_12,
      long_22,
      long_5k,
      std::string("missing"),
      std::string("123456789013"),
      std::string("long-key-over-12-byteZ"),
      long_5k + "y"};

  // Empty build emits RejectAll cleanly.
  {
    std::vector<KeyPair> got;
    bool tuple_ready = false;
    bool build_rows_empty = false;
    std::shared_ptr<OocHashJoinContext> jc;
    std::shared_ptr<RecordingFilterTarget> target;
    run_str_join(JoinKind::kInner, false, str_schema, str_schema, {},
                 small_probe, ValueType::kVarChar, 0, false, &got, &tuple_ready,
                 &build_rows_empty, &jc, &target);
    EXPECT_TRUE(got.empty());
    EXPECT_FALSE(jc->spilled);
    EXPECT_TRUE(build_rows_empty);
    EXPECT_TRUE(jc->dynamic_filter_published);
    ASSERT_NE(target->group, nullptr);
    EXPECT_TRUE(target->group->RejectsAll());
    EXPECT_EQ(target->attached_count, 1U);
  }

  // All-NULL build uses direct tuple build and emits RejectAll cleanly.
  {
    std::vector<KeyPair> got;
    bool tuple_ready = false;
    bool build_rows_empty = false;
    std::shared_ptr<OocHashJoinContext> jc;
    std::shared_ptr<RecordingFilterTarget> target;
    run_str_join(JoinKind::kInner, false, str_schema, str_schema,
                 {std::nullopt, std::nullopt}, small_probe, ValueType::kVarChar,
                 0, false, &got, &tuple_ready, &build_rows_empty, &jc, &target);
    EXPECT_TRUE(got.empty());
    EXPECT_TRUE(tuple_ready);
    EXPECT_TRUE(build_rows_empty);
    EXPECT_TRUE(jc->dynamic_filter_published);
    ASSERT_NE(target->group, nullptr);
    EXPECT_TRUE(target->group->RejectsAll());
  }

  // Small exact domain across INNER/SEMI/ANTI/LEFT (both build sides for
  // INNER/LEFT), covering "", NULL, <=12B, >12B, and >4 KiB strings.
  const struct {
    JoinKind kind;
    bool build_left;
    bool expect_rf;
  } cases[] = {
      {JoinKind::kInner, false, true},      {JoinKind::kInner, true, true},
      {JoinKind::kSemi, false, true},       {JoinKind::kAnti, false, false},
      {JoinKind::kLeftOuter, false, false}, {JoinKind::kLeftOuter, true, true},
  };
  for (const auto& tc : cases) {
    SCOPED_TRACE(testing::Message() << "kind=" << static_cast<int>(tc.kind)
                                    << " build_left=" << tc.build_left);
    std::vector<KeyPair> got;
    bool tuple_ready = false;
    bool build_rows_empty = false;
    std::shared_ptr<OocHashJoinContext> jc;
    std::shared_ptr<RecordingFilterTarget> target;
    run_str_join(tc.kind, tc.build_left, str_schema, str_schema, small_build,
                 small_probe, ValueType::kVarChar, 0, false, &got, &tuple_ready,
                 &build_rows_empty, &jc, &target);
    EXPECT_EQ(got,
              expected_join(tc.kind, tc.build_left, small_build, small_probe));
    EXPECT_TRUE(tuple_ready);
    EXPECT_TRUE(build_rows_empty);
    EXPECT_EQ(jc->dynamic_filter_published, tc.expect_rf);
    if (tc.expect_rf) {
      EXPECT_EQ(target->attached_count, 1U);
      EXPECT_EQ(target->column, slot_t{0});
      EXPECT_EQ(target->type, ValueType::kVarChar);
      EXPECT_NE(jc->dynamic_filter_description.find("string_exact(ci)"),
                std::string::npos)
          << jc->dynamic_filter_description;
      ASSERT_NE(target->group, nullptr);
      EXPECT_FALSE(target->group->RejectString(""));
      EXPECT_FALSE(target->group->RejectString("alpha"));
      EXPECT_FALSE(target->group->RejectString("ALPHA"));
      EXPECT_FALSE(target->group->RejectString(exact_12));
      EXPECT_FALSE(target->group->RejectString(long_22));
      EXPECT_FALSE(target->group->RejectString(long_5k));
      EXPECT_TRUE(target->group->RejectString("missing"));
      EXPECT_TRUE(target->group->RejectString("long-key-over-12-byteZ"));
      EXPECT_TRUE(target->group->RejectString(long_5k + "y"));
    } else {
      EXPECT_EQ(target->attached_count, 0U);
      EXPECT_EQ(target->group, nullptr);
    }
  }

  // Larger domain (> kMaxExactStringKeys = 4096) emits string_bloom(ci) from
  // build_tuples with zero false negatives and real rejections on misses.
  {
    std::vector<OptStr> bloom_build = small_build;
    bloom_build.reserve(4200);
    for (int i = 0; i < 4194; ++i) {
      bloom_build.emplace_back(i % 2 == 0
                                   ? ("k" + std::to_string(i))
                                   : ("long-bloom-key-" + std::to_string(i)));
    }
    std::vector<OptStr> bloom_probe = {std::string(""),
                                       std::nullopt,
                                       std::string("ALPHA"),
                                       exact_12,
                                       long_22,
                                       long_5k,
                                       std::string("k10"),
                                       std::string("long-bloom-key-11")};
    for (int i = 0; i < 256; ++i) {
      bloom_probe.emplace_back("absent-probe-key-" + std::to_string(i));
    }
    std::vector<KeyPair> got;
    bool tuple_ready = false;
    bool build_rows_empty = false;
    std::shared_ptr<OocHashJoinContext> jc;
    std::shared_ptr<RecordingFilterTarget> target;
    run_str_join(JoinKind::kInner, false, str_schema, str_schema, bloom_build,
                 bloom_probe, ValueType::kVarChar, 0, false, &got, &tuple_ready,
                 &build_rows_empty, &jc, &target);
    EXPECT_EQ(got,
              expected_join(JoinKind::kInner, false, bloom_build, bloom_probe));
    EXPECT_TRUE(tuple_ready);
    EXPECT_TRUE(build_rows_empty);
    EXPECT_TRUE(jc->dynamic_filter_published);
    EXPECT_NE(jc->dynamic_filter_description.find("string_blocked_bloom(ci)"),
              std::string::npos)
        << jc->dynamic_filter_description;
    ASSERT_NE(target->group, nullptr);
    for (const auto& k : bloom_build) {
      if (k.has_value()) {
        EXPECT_FALSE(target->group->RejectString(*k)) << *k;
      }
    }
    EXPECT_FALSE(target->group->RejectString("ALPHA"));
    size_t rejected_misses = 0;
    for (int i = 0; i < 256; ++i) {
      if (target->group->RejectString("absent-probe-key-" +
                                      std::to_string(i))) {
        ++rejected_misses;
      }
    }
    EXPECT_GT(rejected_misses, 0U);
  }

  // Schema und:ci (on either side) and runtime und:ci build tiles fall back
  // safely to build_rows.
  {
    Column ci_col("k", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema ci_schema("t",
                           {std::move(ci_col), Column("v", ValueType::kInt64)});
    const std::vector<OptStr> ci_build = {std::string("alpha"), long_22};
    const std::vector<OptStr> ci_probe = {std::string("ALPHA"),
                                          std::string("LONG-KEY-OVER-12-BYTES"),
                                          std::string("miss")};
    const auto want =
        expected_join(JoinKind::kInner, false, ci_build, ci_probe, /*ci=*/true);
    ASSERT_EQ(want.size(), 2U);

    for (const auto& [ls, rs, rt_coll] : {
             std::tuple{str_schema, ci_schema, uint8_t{0}},
             std::tuple{ci_schema, str_schema, uint8_t{0}},
             std::tuple{str_schema, str_schema,
                        static_cast<uint8_t>(Collation::kCaseInsensitive)},
         }) {
      std::vector<KeyPair> got;
      bool tuple_ready = false;
      bool build_rows_empty = false;
      std::shared_ptr<OocHashJoinContext> jc;
      std::shared_ptr<RecordingFilterTarget> target;
      run_str_join(JoinKind::kInner, false, ls, rs, ci_build, ci_probe,
                   ValueType::kVarChar, rt_coll, false, &got, &tuple_ready,
                   &build_rows_empty, &jc, &target);
      EXPECT_EQ(got, want);
      EXPECT_FALSE(tuple_ready);
      EXPECT_FALSE(build_rows_empty);
    }
  }

  // Mismatched runtime_filter_probe_type stays off direct tuple build.
  {
    std::vector<KeyPair> got;
    bool tuple_ready = false;
    bool build_rows_empty = false;
    std::shared_ptr<OocHashJoinContext> jc;
    std::shared_ptr<RecordingFilterTarget> target;
    run_str_join(JoinKind::kInner, false, str_schema, str_schema, small_build,
                 small_probe, ValueType::kInt64, 0, false, &got, &tuple_ready,
                 &build_rows_empty, &jc, &target);
    EXPECT_EQ(got,
              expected_join(JoinKind::kInner, false, small_build, small_probe));
    // Takes the build_rows path (not direct build_tuples);
    // TryBuildTupleJoinIndex may still attach tuple_index_ready afterwards.
    EXPECT_FALSE(build_rows_empty);
  }

  // Single-key non-VARCHAR types with dynamic_filter stay off direct tuple
  // build so rf_builder is preserved.
  {
    Column u64_col("k", ValueType::kInt64);
    u64_col.SetUnsigned(true);
    const Schema u64_schema(
        "t", {std::move(u64_col), Column("v", ValueType::kInt64)});
    const Schema dbl_schema(
        "t", {Column("k", ValueType::kDouble), Column("v", ValueType::kInt64)});
    const Schema ts_schema("t", {Column("k", ValueType::kTimestamp),
                                 Column("v", ValueType::kInt64)});
    const auto check_non_varchar = [&](const Schema& sc, const Value& k0,
                                       const Value& k1, ValueType rf_type) {
      QueryMemoryCoordinator coordinator(nullptr);
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coordinator.AcquireGrant(16U << 20));
      PipelineContext ctx(nullptr, std::move(grant), 1);
      auto target = std::make_shared<RecordingFilterTarget>();
      OocHashJoinSpec spec;
      spec.left_cols = spec.right_cols = {0};
      spec.left_schema = spec.right_schema = sc;
      spec.kind = JoinKind::kInner;
      spec.dynamic_filter = true;
      spec.runtime_filter_probe_target = target;
      spec.runtime_filter_probe_col = slot_t{0};
      spec.runtime_filter_probe_type = rf_type;
      auto jc = std::make_shared<OocHashJoinContext>(spec);
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      DataChunk bchunk(sc);
      bchunk.Append(Row({k0, Value(int64_t{10})}));
      bchunk.Append(Row({Value(), Value(int64_t{11})}));
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      // Takes the build_rows path (not direct build_tuples) so rf_builder is
      // preserved; TryBuildTupleJoinIndex may still attach tuple_index_ready
      // afterwards over build_rows.
      EXPECT_FALSE(jc->build_rows.empty());
      DataChunk pchunk(sc);
      pchunk.Append(Row({k0, Value(int64_t{20})}));
      pchunk.Append(Row({k1, Value(int64_t{21})}));
      auto probe_src = MakeTestTileSource(
          std::vector<DataChunk>{std::move(pchunk)}, "NonVarCharProbe");
      OocAdaptiveHashProbeSource probe(jc, probe_src, {});
      ASSERT_SUCCESS(probe.Open(&ctx));
      DataChunk out;
      size_t matched = 0;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(probe, &ctx, &out, 16));
        if (!more) break;
        matched += out.Size();
      }
      EXPECT_EQ(matched, 1U);
    };
    check_non_varchar(u64_schema, Value(int64_t{7}).WithUnsigned(),
                      Value(int64_t{9}).WithUnsigned(), ValueType::kInt64);
    check_non_varchar(dbl_schema, Value(1.5), Value(2.5), ValueType::kDouble);
    check_non_varchar(ts_schema, Value::Timestamp({100, 5, 0}),
                      Value::Timestamp({200, 9, 0}), ValueType::kTimestamp);
  }

  // Spill/hybrid fallback with AlwaysSpill preserves exact results.
  {
    std::vector<OptStr> spill_build = small_build;
    spill_build.push_back(std::string("alpha"));
    spill_build.push_back(long_22);
    std::vector<KeyPair> got;
    bool tuple_ready = false;
    bool build_rows_empty = false;
    std::shared_ptr<OocHashJoinContext> jc;
    std::shared_ptr<RecordingFilterTarget> target;
    run_str_join(JoinKind::kInner, false, str_schema, str_schema, spill_build,
                 small_probe, ValueType::kVarChar, 0, true, &got, &tuple_ready,
                 &build_rows_empty, &jc, &target);
    EXPECT_TRUE(jc->spilled);
    EXPECT_EQ(got,
              expected_join(JoinKind::kInner, false, spill_build, small_probe));
  }
}

// P3-1a: `(probe_payload, build_payload)` multiset of a tuple join plus the
// K18a slab layout it was built with. `-1` marks a NULL-padded build side and
// `-2` a probe-only (semi/anti) output row.
struct P31JoinRun {
  std::multiset<std::pair<int64_t, int64_t>> rows;
  bool tuple_ready{false};
  bool spilled{false};
  uint32_t key_words{0};
  uint32_t int_words{0};
  bool all_keys_inline{false};
  size_t charged{0};
  size_t ht_probe_llvm_rows{0};
  size_t used_after{SIZE_MAX};
};

// Runs `probe <kind> build` over the leading `nk` key columns of `sc` (both
// sides; payload in the last column) with `probe_rows` output batches.
P31JoinRun RunP31TupleJoin(JoinKind kind, bool build_left, const Schema& sc,
                           size_t nk, const std::vector<Row>& build,
                           const std::vector<Row>& probe, bool always_spill,
                           size_t out_rows = 16) {
  P31JoinRun res;
  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit reset_spill([&mb, always_spill] {
    if (always_spill) mb.SetTestAlwaysSpill(false);
  });
  if (always_spill) mb.SetTestAlwaysSpill(true);
  OpBudgetOverrideGuard budget_guard(always_spill ? (64U << 10) : 0U);
  QueryMemoryCoordinator coord(nullptr);
  auto grant = coord.AcquireGrant(64ULL << 20);
  EXPECT_TRUE(grant.HasValue());
  if (!grant.HasValue()) return res;
  PipelineContext ctx(nullptr, std::move(grant.Value()), 1);
  {
    OocQueryScope scope(&ctx.ooc_metrics);
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.build_left = build_left;
    spec.left_schema = spec.right_schema = sc;
    for (size_t k = 0; k < nk; ++k) {
      spec.left_cols.push_back(k);
      spec.right_cols.push_back(k);
    }
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    {
      OocHashBuildSink sink(jc, "P31Build");
      EXPECT_SUCCESS(sink.Init(&ctx, 1));
      for (size_t base = 0; base < build.size(); base += 512) {
        DataChunk ch(sc, 512);
        for (size_t i = base; i < std::min(build.size(), base + 512); ++i) {
          ch.Append(build[i]);
        }
        EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, ch));
      }
      EXPECT_SUCCESS(sink.Combine(&ctx));
      EXPECT_SUCCESS(sink.Finalize(&ctx).GetStatus());
    }
    res.tuple_ready = jc->tuple_index_ready;
    res.spilled = jc->spilled;
    res.key_words = jc->tuple_table.key_words;
    res.int_words = jc->tuple_table.int_words;
    res.all_keys_inline = jc->tuple_table.all_keys_inline;
    res.charged = jc->tuple_table.charged_bytes;
    std::vector<DataChunk> chunks;
    for (size_t base = 0; base < probe.size(); base += 333) {
      DataChunk ch(sc, 333);
      for (size_t i = base; i < std::min(probe.size(), base + 333); ++i) {
        ch.Append(probe[i]);
      }
      chunks.push_back(std::move(ch));
    }
    {
      OocAdaptiveHashProbeSource src(
          jc, MakeTestTileSource(std::move(chunks), "P31Probe"), {},
          "P31Probe");
      EXPECT_SUCCESS(src.Open(&ctx));
      DataChunk out;
      const size_t width = sc.ColumnCount();
      for (;;) {
        auto more = TestNextChunk(src, &ctx, &out, out_rows);
        EXPECT_TRUE(more.HasValue());
        if (!more.HasValue() || !more.Value()) break;
        for (size_t i = 0; i < out.Size(); ++i) {
          const Row r = out.RowAt(i);
          if (r.Count() <= width) {
            res.rows.emplace(r[width - 1].AsInt64(), -2);
            continue;
          }
          const Value& lp = r[width - 1];
          const Value& rp = r[2 * width - 1];
          const Value& pp = build_left ? rp : lp;
          const Value& bp = build_left ? lp : rp;
          res.rows.emplace(pp.IsNull() ? -1 : pp.AsInt64(),
                           bp.IsNull() ? -1 : bp.AsInt64());
        }
      }
    }
    res.ht_probe_llvm_rows = jc->probe_stats.ht_probe_llvm_rows;
  }
  res.used_after = ctx.grant.UsedBytes();
  return res;
}

// Reference SQL `=` (NULL never matches; `und:ci` values fold ASCII case).
bool P31KeyEq(const Value& a, const Value& b) {
  if (a.IsNull() || b.IsNull()) return false;
  if (a.type == ValueType::kVarChar) {
    if (a.IsCaseInsensitive() || b.IsCaseInsensitive()) {
      auto lower = [](std::string_view sv) {
        std::string s(sv);
        for (char& c : s) {
          if (c >= 'A' && c <= 'Z') c = static_cast<char>(c + ('a' - 'A'));
        }
        return s;
      };
      return lower(a.value.varchar_value) == lower(b.value.varchar_value);
    }
    return a.value.varchar_value == b.value.varchar_value;
  }
  return a.value.int_value == b.value.int_value;
}

std::multiset<std::pair<int64_t, int64_t>> P31Expected(
    JoinKind kind, size_t nk, const std::vector<Row>& build,
    const std::vector<Row>& probe) {
  std::multiset<std::pair<int64_t, int64_t>> want;
  bool build_has_null = false;
  for (const Row& b : build) {
    for (size_t k = 0; k < nk; ++k) build_has_null |= b[k].IsNull();
  }
  for (const Row& p : probe) {
    const int64_t pv = p[nk].AsInt64();
    bool probe_null = false;
    for (size_t k = 0; k < nk; ++k) probe_null |= p[k].IsNull();
    bool found = false;
    for (const Row& b : build) {
      bool eq = true;
      for (size_t k = 0; k < nk && eq; ++k) eq = P31KeyEq(p[k], b[k]);
      if (!eq) continue;
      found = true;
      if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter ||
          kind == JoinKind::kRightOuter) {
        want.emplace(pv, b[nk].AsInt64());
      }
    }
    if ((kind == JoinKind::kLeftOuter || kind == JoinKind::kRightOuter) &&
        !found) {
      want.emplace(pv, -1);
    }
    if ((kind == JoinKind::kSemi && found) ||
        (kind == JoinKind::kAnti && !found)) {
      want.emplace(pv, -2);
    }
    if (kind == JoinKind::kNullAwareAnti &&
        (build.empty() || (!probe_null && !build_has_null && !found))) {
      want.emplace(pv, -2);
    }
  }
  return want;
}

// String vocabulary spanning empty, embedded NUL, <= 12 B inline, 13 B,
// 40 B and 5000 B tails that differ only after the 4 B prefix, and ASCII
// case variants.
std::vector<std::string> P31Vocabulary() {
  std::vector<std::string> v = {
      "",
      "a",
      "A",
      std::string("\0", 1),
      std::string("a\0", 2),
      std::string("a\0b", 3),
      "abc",
      "abcd",
      "abcde",
      "abcdefghijkl",
      "abcdefghijkL",
      "abcdefghijklm",
      std::string(20, '\0'),
      std::string(19, '\0') + "\x01",
      std::string(39, 'q') + "1",
      std::string(39, 'q') + "2",
      "zzzz" + std::string(36, 'q'),
      std::string(4999, 'x') + "1",
      std::string(4999, 'x') + "2",
      std::string(2500, 'x') + "y" + std::string(2499, 'x')};
  for (int i = 0; i < 40; ++i) v.push_back("page-" + std::to_string(i));
  return v;
}

TEST(PipelineP3aTest, P31InlineSliceTupleJoinParityAcrossShapesAndKinds) {
  const std::vector<std::string> vocab = P31Vocabulary();
  struct Shape {
    std::vector<ValueType> keys;
  };
  const std::vector<Shape> shapes{
      {{ValueType::kVarChar}},
      {{ValueType::kInt64, ValueType::kVarChar}},
      {{ValueType::kVarChar, ValueType::kInt64}},
      {{ValueType::kVarChar, ValueType::kDate, ValueType::kVarChar}},
  };
  for (const Shape& shape : shapes) {
    const size_t nk = shape.keys.size();
    std::vector<Column> cols;
    uint32_t want_int = 0;
    uint32_t want_str = 0;
    for (size_t k = 0; k < nk; ++k) {
      cols.emplace_back("k" + std::to_string(k), shape.keys[k]);
      if (shape.keys[k] == ValueType::kVarChar) {
        ++want_str;
      } else {
        ++want_int;
      }
    }
    cols.emplace_back("v", ValueType::kInt64);
    const Schema sc("t", cols);
    auto key_value = [&](size_t k, size_t id, bool probe) -> Value {
      if (shape.keys[k] == ValueType::kVarChar) {
        return Value(std::string(vocab[(id + k * 7) % vocab.size()]));
      }
      const int64_t d = static_cast<int64_t>((id / (probe ? 2 : 3)) % 3);
      return shape.keys[k] == ValueType::kDate ? Value::DateFromDays(d)
                                               : Value(d);
    };
    std::vector<Row> build;
    std::vector<Row> probe;
    int64_t bpay = 0;
    for (size_t id = 0; id < vocab.size(); ++id) {
      if (id % 5 == 4) continue;                  // probe-only keys
      const size_t copies = id % 3 == 0 ? 3 : 1;  // 1:N chains
      for (size_t c = 0; c < copies; ++c) {
        std::vector<Value> vals;
        for (size_t k = 0; k < nk; ++k) vals.push_back(key_value(k, id, false));
        vals.emplace_back(bpay++);
        build.emplace_back(vals);
      }
    }
    for (size_t i = 0; i < 3; ++i) {  // NULL build keys never match
      std::vector<Value> vals;
      for (size_t k = 0; k < nk; ++k) {
        vals.push_back(k == i % nk ? Value() : key_value(k, i, false));
      }
      vals.emplace_back(bpay++);
      build.emplace_back(vals);
    }
    int64_t ppay = 10000;
    for (size_t rep = 0; rep < 3; ++rep) {
      for (size_t id = 0; id < vocab.size(); ++id) {
        std::vector<Value> vals;
        for (size_t k = 0; k < nk; ++k) {
          vals.push_back(rep == 2 && id % 11 == k ? Value()
                                                  : key_value(k, id, true));
        }
        vals.emplace_back(ppay++);
        probe.emplace_back(vals);
      }
    }
    struct KindCase {
      JoinKind kind;
      bool build_left;
    };
    std::vector<KindCase> kinds{
        {JoinKind::kInner, false},     {JoinKind::kInner, true},
        {JoinKind::kLeftOuter, false}, {JoinKind::kRightOuter, true},
        {JoinKind::kSemi, false},      {JoinKind::kAnti, false}};
    for (const KindCase& kc : kinds) {
      for (const bool spill : {false, true}) {
        SCOPED_TRACE(testing::Message()
                     << "nk=" << nk << " kind=" << static_cast<int>(kc.kind)
                     << " build_left=" << kc.build_left << " spill=" << spill);

        const P31JoinRun r = RunP31TupleJoin(kc.kind, kc.build_left, sc, nk,
                                             build, probe, spill);

        EXPECT_EQ(r.rows, P31Expected(kc.kind, nk, build, probe));
        EXPECT_EQ(r.used_after, 0U);
        if (spill) {
          EXPECT_TRUE(r.spilled);
          continue;
        }
        ASSERT_TRUE(r.tuple_ready);
        EXPECT_EQ(r.int_words, want_int);
        EXPECT_EQ(r.key_words, want_int + 2U * want_str);
        EXPECT_TRUE(r.all_keys_inline);
      }
    }
  }
}

TEST(PipelineP3aTest, P31InlineSliceNullAwareAntiAndPureInt64Layout) {
  const std::vector<std::string> vocab = P31Vocabulary();
  const Schema sc(
      "t", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  std::vector<Row> build;
  std::vector<Row> probe;
  for (size_t i = 0; i < vocab.size(); i += 2) {
    build.push_back(
        Row({Value(std::string(vocab[i])), Value(static_cast<int64_t>(i))}));
  }
  for (size_t i = 0; i < vocab.size(); ++i) {
    probe.push_back(Row(
        {Value(std::string(vocab[i])), Value(static_cast<int64_t>(1000 + i))}));
  }
  probe.push_back(Row({Value(), Value(int64_t{5000})}));

  const P31JoinRun naa = RunP31TupleJoin(JoinKind::kNullAwareAnti, false, sc, 1,
                                         build, probe, false);
  std::vector<Row> build_null = build;
  build_null.push_back(Row({Value(), Value(int64_t{777})}));
  const P31JoinRun naa_null = RunP31TupleJoin(JoinKind::kNullAwareAnti, false,
                                              sc, 1, build_null, probe, false);

  EXPECT_EQ(naa.rows, P31Expected(JoinKind::kNullAwareAnti, 1, build, probe));
  EXPECT_TRUE(naa_null.rows.empty());
  EXPECT_EQ(naa.used_after, 0U);
  EXPECT_EQ(naa_null.used_after, 0U);

  // Pure INT64 keys keep the K18a layout byte-for-byte (no slice words).
  const Schema isc(
      "i", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  std::vector<Row> ib;
  std::vector<Row> ip;
  for (int64_t i = 0; i < 300; ++i) {
    ib.push_back(Row({Value(i % 17), Value(i % 5), Value(i)}));
    ip.push_back(Row({Value(i % 23), Value(i % 5), Value(1000 + i)}));
  }
  const P31JoinRun ir =
      RunP31TupleJoin(JoinKind::kInner, false, isc, 2, ib, ip, false);
  ASSERT_TRUE(ir.tuple_ready);
  EXPECT_EQ(ir.key_words, 2U);
  EXPECT_EQ(ir.int_words, 2U);
  EXPECT_TRUE(ir.all_keys_inline);
  EXPECT_EQ(ir.rows, P31Expected(JoinKind::kInner, 2, ib, ip));
  EXPECT_EQ(ir.used_after, 0U);
}

TEST(PipelineP3aTest, P31InlineSliceRejectsCaseInsensitiveCollations) {
  const std::vector<std::string> vocab = P31Vocabulary();
  Column ci_col("k", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema ci_sc("t", {ci_col, Column("v", ValueType::kInt64)});
  const Schema sc(
      "t", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  std::vector<Row> build;
  std::vector<Row> probe;
  std::vector<Row> probe_rt_ci;
  for (size_t i = 0; i < vocab.size(); ++i) {
    build.push_back(
        Row({Value(std::string(vocab[i])), Value(static_cast<int64_t>(i))}));
    probe.push_back(Row({Value(std::string(vocab[(i * 3) % vocab.size()])),
                         Value(static_cast<int64_t>(1000 + i))}));
    probe_rt_ci.push_back(Row(
        {Value(std::string(vocab[(i * 3) % vocab.size()]))
             .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive)),
         Value(static_cast<int64_t>(1000 + i))}));
  }

  // Schema `und:ci` keys never pack binary slices.
  const auto ci_rows = [](const std::vector<Row>& rows) {
    std::vector<Row> out;
    for (const Row& r : rows) {
      out.push_back(Row({r[0].WithCollation(
                             static_cast<uint8_t>(Collation::kCaseInsensitive)),
                         r[1]}));
    }
    return out;
  };
  const std::vector<Row> ci_build = ci_rows(build);
  const std::vector<Row> ci_probe = ci_rows(probe);
  for (const JoinKind kind :
       {JoinKind::kInner, JoinKind::kSemi, JoinKind::kAnti}) {
    const P31JoinRun r =
        RunP31TupleJoin(kind, false, ci_sc, 1, ci_build, ci_probe, false);
    if (r.tuple_ready) EXPECT_EQ(r.key_words, r.int_words);
    EXPECT_EQ(r.used_after, 0U);
    EXPECT_EQ(r.rows, P31Expected(kind, 1, ci_build, ci_probe));
  }

  // Runtime `und:ci` probe values bypass the inline slice compare.
  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                              JoinKind::kSemi, JoinKind::kAnti}) {
    const P31JoinRun r =
        RunP31TupleJoin(kind, false, sc, 1, build, probe_rt_ci, false);
    EXPECT_EQ(r.rows, P31Expected(kind, 1, build, probe_rt_ci));
    EXPECT_EQ(r.used_after, 0U);
  }
}

// P3-1b: the `kTupleSlice` LambSSA kernel serves binary VARCHAR / mixed
// INT64 + VARCHAR tuple probes (`TINYLAMB_JIT_SYNC=1`) with results identical
// to the C++ inline-slab probe (`TINYLAMB_DISABLE_STAGE_JIT=1`), and never
// fires for runtime `und:ci` probe text.
TEST(PipelineP3aTest, P31SliceKernelFiresAndMatchesDisabledStageJit) {
  const std::vector<std::string> vocab = P31Vocabulary();
  const std::vector<std::vector<ValueType>> shapes{
      {ValueType::kVarChar},
      {ValueType::kInt64, ValueType::kVarChar},
      {ValueType::kVarChar, ValueType::kInt64}};
  for (const auto& keys : shapes) {
    const size_t nk = keys.size();
    std::vector<Column> cols;
    for (size_t k = 0; k < nk; ++k) {
      cols.emplace_back("k" + std::to_string(k), keys[k]);
    }
    cols.emplace_back("v", ValueType::kInt64);
    const Schema sc("t", cols);
    auto key_value = [&](size_t k, size_t id, size_t div) -> Value {
      if (keys[k] == ValueType::kVarChar) {
        return Value(std::string(vocab[(id + k) % vocab.size()]));
      }
      return Value(static_cast<int64_t>((id / div) % 3));
    };
    std::vector<Row> build;
    std::vector<Row> probe;
    for (size_t id = 0; id < 3 * vocab.size(); ++id) {
      if (id % 5 == 4) continue;
      std::vector<Value> vals;
      for (size_t k = 0; k < nk; ++k) vals.push_back(key_value(k, id, 3));
      vals.emplace_back(static_cast<int64_t>(id));
      build.emplace_back(vals);
    }
    for (size_t id = 0; id < 4 * vocab.size(); ++id) {
      std::vector<Value> vals;
      for (size_t k = 0; k < nk; ++k) {
        vals.push_back(id % 17 == k ? Value() : key_value(k, id, 2));
      }
      vals.emplace_back(static_cast<int64_t>(10000 + id));
      probe.emplace_back(vals);
    }
    std::vector<JoinKind> kinds{JoinKind::kInner, JoinKind::kLeftOuter,
                                JoinKind::kSemi, JoinKind::kAnti};
    if (nk == 1) kinds.push_back(JoinKind::kNullAwareAnti);
    for (const JoinKind kind : kinds) {
      SCOPED_TRACE(testing::Message()
                   << "nk=" << nk << " kind=" << static_cast<int>(kind));
      P31JoinRun on;
      {
        const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
        const ScopedEnvVar enable("TINYLAMB_DISABLE_STAGE_JIT", nullptr);
        on = RunP31TupleJoin(kind, false, sc, nk, build, probe, false);
      }
      P31JoinRun off;
      {
        const ScopedEnvVar disable("TINYLAMB_DISABLE_STAGE_JIT", "1");
        off = RunP31TupleJoin(kind, false, sc, nk, build, probe, false);
      }

      EXPECT_EQ(on.rows, P31Expected(kind, nk, build, probe));
      EXPECT_EQ(on.rows, off.rows);
      EXPECT_EQ(off.ht_probe_llvm_rows, 0U);
      if (JitInt64Kernels::Available()) {
        EXPECT_GT(on.ht_probe_llvm_rows, 0U);
      }
      EXPECT_EQ(on.used_after, 0U);
      EXPECT_EQ(off.used_after, 0U);
    }
  }

  // Runtime `und:ci` probe text keeps the row compare (no slice kernel).
  const Schema sc(
      "t", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  std::vector<Row> build;
  std::vector<Row> probe;
  for (size_t i = 0; i < vocab.size(); ++i) {
    build.push_back(
        Row({Value(std::string(vocab[i])), Value(static_cast<int64_t>(i))}));
    probe.push_back(Row(
        {Value(std::string(vocab[i]))
             .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive)),
         Value(static_cast<int64_t>(1000 + i))}));
  }
  const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
  const P31JoinRun ci =
      RunP31TupleJoin(JoinKind::kInner, false, sc, 1, build, probe, false);
  EXPECT_EQ(ci.rows, P31Expected(JoinKind::kInner, 1, build, probe));
  EXPECT_EQ(ci.ht_probe_llvm_rows, 0U);
  EXPECT_EQ(ci.used_after, 0U);
}

TEST(PipelineP3aTest,
     OocTransferFilterBuildSinkBoundsPerWorkerBloomAndSkipsSaturated) {
  struct CaptureFilterSource final : PipelineSource {
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    bool AttachRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
        ValueType) override {
      single[column] = group;
      return true;
    }
    bool AttachCompositeRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group,
        const std::vector<slot_t>&, const std::vector<ValueType>&,
        const std::vector<bool>&) override {
      composite = group;
      return true;
    }
    std::string Describe() const override { return "Capture"; }
    std::map<slot_t, std::shared_ptr<const RuntimeFilterGroup>> single;
    std::shared_ptr<const RuntimeFilterGroup> composite;
  };

  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{256} << 20));
  PipelineContext ctx(nullptr, std::move(grant), 32);

  // Per-worker cap divides kMaxRptBloomBytes down to a 256 KiB floor for both
  // budgeted and null-context callers (avoiding N * 4 MiB replication).
  constexpr size_t kMinPerWorker = size_t{256} << 10;
  const std::array<std::pair<size_t, size_t>, 7> cap_cases = {{
      {1, size_t{4} << 20},
      {2, size_t{2} << 20},
      {3, size_t{1} << 20},
      {4, size_t{1} << 20},
      {8, size_t{512} << 10},
      {16, kMinPerWorker},
      {32, kMinPerWorker},
  }};
  for (const auto& [workers, expected_cap] : cap_cases) {
    SCOPED_TRACE(workers);
    OocTransferFilterBuildSink sink({0}, {ValueType::kInt64});
    OocTransferFilterBuildSink null_ctx_sink({0}, {ValueType::kInt64});

    ASSERT_SUCCESS(sink.Init(&ctx, workers));
    ASSERT_SUCCESS(null_ctx_sink.Init(nullptr, workers));

    EXPECT_EQ(sink.BloomMaxBytes(0), expected_cap);
    EXPECT_EQ(null_ctx_sink.BloomMaxBytes(0), expected_cap);
    if (workers <= 16) {
      EXPECT_LE(workers * sink.BloomMaxBytes(0), kMaxRptBloomBytes);
    }
  }

  // Known NDV / row estimates that saturate the per-worker cap skip per-worker
  // Bloom allocation, while unsaturated and unknown estimates retain Blooms.
  {
    OocTransferFilterBuildSink keep_600k({0}, {ValueType::kInt64}, "Keep600k",
                                         {600'000}, 7'200'000);
    OocTransferFilterBuildSink keep_100k({0}, {ValueType::kInt64}, "Keep100k",
                                         {100'000}, 100'000);
    OocTransferFilterBuildSink sat_ndv({0}, {ValueType::kInt64}, "SatNdv",
                                       {7'200'000}, 7'200'000);
    OocTransferFilterBuildSink sat_rows({0}, {ValueType::kInt64}, "SatRows",
                                        {0}, 7'200'000);
    OocTransferFilterBuildSink unknown({0}, {ValueType::kInt64}, "Unknown", {},
                                       0);
    OocTransferFilterBuildSink sat_tuple({0, 1},
                                         {ValueType::kInt64, ValueType::kInt64},
                                         "SatTuple", {2000, 2000}, 4'000'000);

    ASSERT_SUCCESS(keep_600k.Init(&ctx, 8));
    ASSERT_SUCCESS(keep_100k.Init(&ctx, 8));
    ASSERT_SUCCESS(sat_ndv.Init(&ctx, 8));
    ASSERT_SUCCESS(sat_rows.Init(&ctx, 8));
    ASSERT_SUCCESS(unknown.Init(&ctx, 8));
    ASSERT_SUCCESS(sat_tuple.Init(&ctx, 8));

    EXPECT_EQ(keep_600k.BloomMaxBytes(0), size_t{512} << 10);
    EXPECT_EQ(keep_100k.BloomMaxBytes(0), size_t{256} << 10);
    EXPECT_EQ(sat_ndv.BloomMaxBytes(0), 0U);
    EXPECT_EQ(sat_rows.BloomMaxBytes(0), 0U);
    EXPECT_EQ(unknown.BloomMaxBytes(0), size_t{512} << 10);
    EXPECT_EQ(sat_tuple.BloomMaxBytes(0), size_t{4096});
    EXPECT_EQ(sat_tuple.BloomMaxBytes(1), size_t{4096});
    EXPECT_EQ(sat_tuple.TupleBloomMaxBytes(), 0U);
  }

  // Saturated INT64 with worker spill skips Bloom and falls back to MinMax
  // with zero false negatives; without overflow, Finalize still builds a Bloom.
  const Schema int_sc("t", {Column("k", ValueType::kInt64)});
  {
    auto spill_target = std::make_shared<CaptureFilterSource>();
    auto exact_target = std::make_shared<CaptureFilterSource>();
    {
      OocTransferFilterBuildSink spill_sink({0}, {ValueType::kInt64},
                                            "SatSpill", {7'200'000}, 7'200'000);
      OocTransferFilterBuildSink exact_sink({0}, {ValueType::kInt64},
                                            "SatExact", {7'200'000}, 7'200'000);
      spill_sink.AddTarget(spill_target, {0});
      exact_sink.AddTarget(exact_target, {0});
      ASSERT_SUCCESS(spill_sink.Init(&ctx, 8));
      ASSERT_SUCCESS(exact_sink.Init(&ctx, 8));
      ASSERT_EQ(spill_sink.BloomMaxBytes(0), 0U);
      ASSERT_EQ(exact_sink.BloomMaxBytes(0), 0U);

      for (size_t off = 0, ci = 0; off < 20'000; off += 500, ++ci) {
        DataChunk ch(int_sc, 500);
        for (size_t j = 0; j < 500; ++j) {
          ch.Append(
              Row({Value(static_cast<int64_t>(off + j) * 100'000'000LL)}));
        }
        ASSERT_SUCCESS(TestConsumeChunk(spill_sink, &ctx, ci % 8, ch));
        ASSERT_SUCCESS(TestConsumeChunk(exact_sink, &ctx, ci % 8, ch));
      }
      ASSERT_SUCCESS(spill_sink.OnSpillRequested(&ctx, 0));
      ASSERT_SUCCESS(spill_sink.Combine(&ctx));
      ASSERT_SUCCESS(exact_sink.Combine(&ctx));
      ASSERT_TRUE(spill_sink.Finalize(&ctx).HasValue());
      ASSERT_TRUE(exact_sink.Finalize(&ctx).HasValue());
    }

    ASSERT_TRUE(spill_target->single.contains(0));
    EXPECT_FALSE(spill_target->single[0]->Has(RuntimeFilterKind::kBloom));
    EXPECT_TRUE(spill_target->single[0]->has_bounds());
    ASSERT_TRUE(exact_target->single.contains(0));
    EXPECT_TRUE(exact_target->single[0]->IsInlineBlockedBloom());
    for (size_t i = 0; i < 20'000; ++i) {
      const int64_t k = static_cast<int64_t>(i) * 100'000'000LL;
      ASSERT_FALSE(spill_target->single[0]->Reject(k));
      ASSERT_FALSE(exact_target->single[0]->Reject(k));
    }
    spill_target.reset();
    exact_target.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // Saturated VARCHAR/DOUBLE with worker spill omit the filter safely.
  {
    const Schema mixed_sc("m", {Column("d", ValueType::kDouble),
                                Column("s", ValueType::kVarChar)});
    auto target = std::make_shared<CaptureFilterSource>();
    {
      OocTransferFilterBuildSink sink(
          {0, 1}, {ValueType::kDouble, ValueType::kVarChar}, "SatMixed",
          {7'200'000, 7'200'000}, 7'200'000);
      sink.AddTarget(target, {0, 1});
      ASSERT_SUCCESS(sink.Init(&ctx, 8));
      ASSERT_EQ(sink.BloomMaxBytes(0), 0U);
      ASSERT_EQ(sink.BloomMaxBytes(1), 0U);

      DataChunk ch(mixed_sc, 64);
      for (int64_t i = 0; i < 64; ++i) {
        ch.Append(Row(
            {Value(static_cast<double>(i)), Value("v_" + std::to_string(i))}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, ch));
      ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 0));
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSERT_TRUE(sink.Finalize(&ctx).HasValue());
    }

    EXPECT_TRUE(target->single.empty());
    EXPECT_EQ(target->composite, nullptr);
    target.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 8-worker 512 KiB per-worker Blooms merge cleanly via striped OR merge with
  // zero false negatives and zero leaked grant bytes.
  {
    auto target = std::make_shared<CaptureFilterSource>();
    {
      OocTransferFilterBuildSink sink({0}, {ValueType::kInt64}, "Merge512k",
                                      {600'000}, 600'000);
      sink.AddTarget(target, {0});
      ASSERT_SUCCESS(sink.Init(&ctx, 8));
      ASSERT_EQ(sink.BloomMaxBytes(0), size_t{512} << 10);

      for (size_t off = 0, ci = 0; off < 40'000; off += 500, ++ci) {
        DataChunk ch(int_sc, 500);
        for (size_t j = 0; j < 500; ++j) {
          ch.Append(Row({Value(static_cast<int64_t>(off + j) * 17 + 3)}));
        }
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, ci % 8, ch));
      }
      ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 0));
      ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 3));
      ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 7));
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSERT_TRUE(sink.Finalize(&ctx).HasValue());
    }

    ASSERT_TRUE(target->single.contains(0));
    EXPECT_TRUE(target->single[0]->IsInlineBlockedBloom());
    EXPECT_EQ((static_cast<size_t>(target->single[0]->BlockedBloomMask()) + 1) *
                  sizeof(uint64_t),
              size_t{512} << 10);
    for (size_t i = 0; i < 40'000; ++i) {
      ASSERT_FALSE(target->single[0]->Reject(static_cast<int64_t>(i) * 17 + 3));
    }
    target.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, SpilledGroupAggWorkersFlushBeforeGrantBoundedFinalize) {
  const Schema schema("t", {Column("k", ValueType::kInt64),
                            Column("pad", ValueType::kVarChar)});
  const Schema output(
      "g", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64)});
  const std::string pad(64, 'q');
  constexpr size_t kWorkers = 4;
  constexpr int64_t kGroups = 6000;
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(size_t{1} << 20));
  PipelineContext ctx(nullptr, std::move(grant), kWorkers);
  OocGroupAggSink sink(schema, {ColumnValueExp("k")},
                       std::vector<Expression>{AggregateExpressionExp(
                           AggregationType::kCount, ColumnValueExp("pad"))},
                       output);
  ASSERT_SUCCESS(sink.Init(&ctx, kWorkers));
  ASSERT_EQ(sink.WorkerCount(), kWorkers);
  for (size_t worker = 0; worker < kWorkers; ++worker) {
    DataChunk input(schema);
    for (int64_t k = 0; k < kGroups; ++k) {
      input.Append(Row({Value(k), Value(std::string(pad))}));
      if (input.Size() == 1000) {
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, worker, input));
        input.Reset(schema, 1000);
      }
    }
    ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, worker));
  }

  // Every worker is spilled, so Combine flushes all staged tiles before any
  // worker finalizes, then finalizes as many at once as the grant covers.
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(source->Open(&ctx));
  std::vector<int64_t> counts(kGroups, 0);
  for (;;) {
    DataChunk result;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          TestNextChunk(*source, &ctx, &result, 512));
    if (!got) break;
    for (size_t r = 0; r < result.Size(); ++r) {
      const Row row = result.RowAt(r);
      const int64_t k = row[0].AsInt64();
      ASSERT_GE(k, 0);
      ASSERT_LT(k, kGroups);
      counts[static_cast<size_t>(k)] += row[1].AsInt64();
    }
  }
  source.reset();

  for (int64_t k = 0; k < kGroups; ++k) {
    ASSERT_EQ(counts[static_cast<size_t>(k)], static_cast<int64_t>(kWorkers))
        << k;
  }
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, TransferFilterSaturationFollowsBloomLayout) {
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{256} << 20));
  PipelineContext ctx(nullptr, std::move(grant), 8);
  // 1.5M keys in a 512 KiB per-worker cap is ~2.86 keys/byte: past the
  // 8-probe split-block limit (~2.49) but within the 3-probe register-blocked
  // limit (~4.21) used for INT64/DATE/DOUBLE keys.
  constexpr size_t kKeys = 1'500'000;
  OocTransferFilterBuildSink int_sink({0}, {ValueType::kInt64}, "IntLayout",
                                      {kKeys}, kKeys);
  OocTransferFilterBuildSink date_sink({0}, {ValueType::kDate}, "DateLayout",
                                       {kKeys}, kKeys);
  OocTransferFilterBuildSink dbl_sink({0}, {ValueType::kDouble}, "DblLayout",
                                      {kKeys}, kKeys);
  OocTransferFilterBuildSink str_sink({0}, {ValueType::kVarChar}, "StrLayout",
                                      {kKeys}, kKeys);

  ASSERT_SUCCESS(int_sink.Init(&ctx, 8));
  ASSERT_SUCCESS(date_sink.Init(&ctx, 8));
  ASSERT_SUCCESS(dbl_sink.Init(&ctx, 8));
  ASSERT_SUCCESS(str_sink.Init(&ctx, 8));

  EXPECT_EQ(int_sink.BloomMaxBytes(0), size_t{512} << 10);
  EXPECT_EQ(date_sink.BloomMaxBytes(0), size_t{512} << 10);
  EXPECT_EQ(dbl_sink.BloomMaxBytes(0), size_t{512} << 10);
  EXPECT_EQ(str_sink.BloomMaxBytes(0), 0U);
}

TEST(PipelineP3aTest, TransferFilterOverflowBloomSurvivesHighWorkerCounts) {
  struct CaptureFilterSource final : PipelineSource {
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    bool AttachRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
        ValueType) override {
      single[column] = group;
      return true;
    }
    std::string Describe() const override { return "Capture"; }
    std::map<slot_t, std::shared_ptr<const RuntimeFilterGroup>> single;
  };
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{256} << 20));
  PipelineContext ctx(nullptr, std::move(grant), 32);
  // 1M string keys saturate the 256 KiB per-worker cap of 16+ workers
  // (~3.8 keys/byte, split-block) but fit the 8-worker 512 KiB cap.
  constexpr size_t kKeys = 1'000'000;
  constexpr size_t kSatKeys = 7'200'000;
  const Schema str_sc("s", {Column("s", ValueType::kVarChar)});
  OocTransferFilterBuildSink str8({0}, {ValueType::kVarChar}, "Str8", {kKeys},
                                  kKeys);
  OocTransferFilterBuildSink str32({0}, {ValueType::kVarChar}, "Str32", {kKeys},
                                   kKeys);
  OocTransferFilterBuildSink sat8({0}, {ValueType::kInt64}, "Sat8", {kSatKeys},
                                  kSatKeys);
  OocTransferFilterBuildSink sat16({0}, {ValueType::kInt64}, "Sat16",
                                   {kSatKeys}, kSatKeys);
  OocTransferFilterBuildSink unknown16({0}, {ValueType::kVarChar}, "Unknown16");
  auto target = std::make_shared<CaptureFilterSource>();
  std::vector<std::string> keys;
  for (int i = 0; i < 4096; ++i) {
    keys.push_back("key_" + std::to_string(i * 7919));
  }

  ASSERT_SUCCESS(str8.Init(&ctx, 8));
  ASSERT_SUCCESS(sat8.Init(&ctx, 8));
  ASSERT_SUCCESS(sat16.Init(&ctx, 16));
  ASSERT_SUCCESS(unknown16.Init(&ctx, 16));
  {
    OocTransferFilterBuildSink str16({0}, {ValueType::kVarChar}, "Str16",
                                     {kKeys}, kKeys);
    str16.AddTarget(target, {0});
    ASSERT_SUCCESS(str16.Init(&ctx, 16));
    ASSERT_EQ(str16.BloomMaxBytes(0), size_t{512} << 10);
    DataChunk ch(str_sc, keys.size());
    for (const std::string& k : keys) {
      ch.Append(Row({Value(std::string(k))}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(str16, &ctx, 3, ch));
    ASSERT_SUCCESS(str16.OnSpillRequested(&ctx, 3));
    ASSERT_SUCCESS(str16.Combine(&ctx));
    ASSERT_TRUE(str16.Finalize(&ctx).HasValue());
  }
  ASSERT_SUCCESS(str32.Init(&ctx, 32));

  EXPECT_EQ(str8.BloomMaxBytes(0), size_t{512} << 10);
  EXPECT_EQ(str32.BloomMaxBytes(0), size_t{512} << 10);
  EXPECT_EQ(sat8.BloomMaxBytes(0), 0U);
  EXPECT_EQ(sat16.BloomMaxBytes(0), 0U);
  EXPECT_EQ(unknown16.BloomMaxBytes(0), size_t{256} << 10);
  ASSERT_TRUE(target->single.contains(0));
  for (const std::string& k : keys) {
    ASSERT_FALSE(target->single[0]->RejectString(k)) << k;
  }
  target.reset();
}

TEST(PipelineP3aTest, StageDopChecksRowCapBeforeGrowthAndStepsDown) {
  struct RowsParallelSource final : PipelineSource {
    explicit RowsParallelSource(std::optional<uint64_t> rows_in)
        : rows(rows_in) {}
    bool SupportsParallelPull() const noexcept override { return true; }
    std::optional<uint64_t> EstimatedRowCount() const noexcept override {
      return rows;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    StatusOr<bool> NextTileParallel(PipelineContext*, size_t, TileArena&,
                                    TileView*, size_t) override {
      return false;
    }
    std::string Describe() const override { return "RowsParallelSource"; }
    std::optional<uint64_t> rows;
  };
  struct PinSink final : PipelineSink {
    explicit PinSink(size_t bytes) : pin_bytes(bytes) {}
    Status Init(PipelineContext*, size_t) override { return Status::kSuccess; }
    Status ConsumeTile(PipelineContext*, size_t, const TileView&) override {
      return Status::kSuccess;
    }
    Status Combine(PipelineContext*) override { return Status::kSuccess; }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext* ctx) override {
      if (!ctx->grant.TryConsume(pin_bytes)) {
        return Status::kMemoryLimitExceeded;
      }
      held = pin_bytes;
      return std::shared_ptr<PipelineSource>(
          std::make_shared<RowVectorSource>(std::vector<Row>{}));
    }
    void Release(PipelineContext* ctx) noexcept {
      if (held > 0) {
        ctx->grant.ReleaseConsumed(std::exchange(held, 0));
      }
    }
    std::string Describe() const override { return "PinSink"; }
    size_t pin_bytes{0};
    size_t held{0};
  };
  struct ObsSink final : PipelineSink {
    ObsSink(std::shared_ptr<PinSink> pin_in, size_t min_worker)
        : pin(std::move(pin_in)), min_worker_bytes(min_worker) {}
    bool SupportsParallelConsume() const noexcept override { return true; }
    size_t MinWorkerBudgetBytes() const noexcept override {
      return min_worker_bytes;
    }
    Status Init(PipelineContext* ctx, size_t workers) override {
      observed_dop = workers;
      observed_granted = ctx->grant.GrantedBytes();
      return Status::kSuccess;
    }
    Status ConsumeTile(PipelineContext*, size_t, const TileView&) override {
      return Status::kSuccess;
    }
    Status Combine(PipelineContext*) override { return Status::kSuccess; }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext* ctx) override {
      pin->Release(ctx);
      return std::shared_ptr<PipelineSource>(
          std::make_shared<RowVectorSource>(std::vector<Row>{}));
    }
    std::string Describe() const override { return "ObsSink"; }
    std::shared_ptr<PinSink> pin;
    size_t min_worker_bytes{0};
    size_t observed_dop{0};
    size_t observed_granted{0};
  };

  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit reset_mb([&] { mb.ResetForTest(0); });
  mb.ResetForTest(size_t{256} << 20, 0, 0, /*check_rss_pressure=*/false);
  const OpBudgetOverrideGuard no_override(0);
  constexpr size_t kInitialGrant = size_t{2} << 20;
  constexpr size_t kMinWorker = size_t{256} << 10;
  constexpr size_t kReqDop = 4;
  struct Case {
    const char* name;
    std::optional<uint64_t> rows;
    size_t max_grant;  // 0 = elastic solo grant
    size_t expect_dop;
    size_t expect_granted;
  };
  // Every case pins the whole initial grant, so any worker past the first
  // needs growth. A stage the row cap clamps to one worker never grows; a
  // row cap of two grows for two workers, not the requested four; and a
  // ceiling that only fits two workers still grows for those two.
  const std::array<Case, 3> cases = {{
      {"small_stage", 1000, 0, 1, kInitialGrant},
      {"row_capped", 2048, 0, 2, kInitialGrant + (2 * kMinWorker)},
      {"step_down", std::nullopt, kInitialGrant + (2 * kMinWorker), 2,
       kInitialGrant + (2 * kMinWorker)},
  }};

  for (const Case& tc : cases) {
    SCOPED_TRACE(tc.name);
    const std::string max_str =
        tc.max_grant > 0 ? std::to_string(tc.max_grant) : std::string();
    const ScopedEnvVar max_grant_env("TINYLAMB_QUERY_MEMORY_BYTES",
                                     max_str.c_str());
    QueryMemoryCoordinator coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(kInitialGrant, kInitialGrant, 50));
    grant.EnableAutoGrow(true);
    auto pin_sink = std::make_shared<PinSink>(kInitialGrant);
    auto obs_sink = std::make_shared<ObsSink>(pin_sink, kMinWorker);
    auto binding = std::make_shared<DeferredPipelineSource>("ObsOut");
    binding->SetUpstreamStageId(1);
    const LambValue done_token{1, 1};
    binding->RequireReady(LambValue::ReadyAfter(done_token));
    PipelineGraph graph;
    graph.requested_dop = kReqDop;
    graph.output_schema = Schema("t", {Column("k", ValueType::kInt64)});
    graph.stages.push_back(PipelineStage{
        .id = 0,
        .name = "PinStage",
        .source = std::make_shared<RowsParallelSource>(std::nullopt),
        .operators = {},
        .sink = pin_sink,
        .output_binding = nullptr,
        .ready_after = 0,
    });
    graph.stages.push_back(PipelineStage{
        .id = 1,
        .name = "ObsStage",
        .source = std::make_shared<RowsParallelSource>(tc.rows),
        .operators = {},
        .sink = obs_sink,
        .output_binding = binding,
        .ready_after = 1,
        .completion = done_token,
    });
    graph.stages.push_back(PipelineStage{
        .id = 2,
        .name = "RootStage",
        .source = binding,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    ASSERT_SUCCESS(graph.Verify());
    PipelineExecutor exec(nullptr, std::move(graph), std::move(grant));

    const std::vector<Row> rows = DrainExecutor(&exec);

    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_TRUE(rows.empty());
    EXPECT_EQ(obs_sink->observed_dop, tc.expect_dop);
    EXPECT_EQ(obs_sink->observed_granted, tc.expect_granted);
    EXPECT_EQ(pin_sink->held, 0U);
  }
}

TEST(PipelineP3aTest, TlcsPinFastPathSubBlockMorselsAreBlockMajorAndReusePins) {
  const std::string db_name = "tlcs_pin_scan02_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    TlcsFile::SetColumnAccessTelemetryEnabledForTest(false);
    if (db != nullptr) {
      db->DeleteAll();
    }
  });
  const Schema schema("tp_s02", {Column("k", ValueType::kInt64),
                                 Column("d", ValueType::kDouble)});
  constexpr int64_t kRows = 40000;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_,
                     Row({Value(i), Value(static_cast<double>(i) * 0.25)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "tp_s02"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  db.reset();

  const ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_s02"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_TRUE(tlcs->IsPaged());
  const uint32_t blocks = tlcs->BlockCount();
  ASSERT_GE(blocks, 2U);

  (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  TlcsFile::SetColumnAccessTelemetryEnabledForTest(true);
  TlcsFile::ResetColumnAccessTelemetryForTest();
  PipelineContext ctx(&ro, QueryMemoryGrant{}, 2);
  ParallelTableScanSource serial_scan(&tbl, schema);
  serial_scan.SetCapturePositions(false);
  ASSERT_SUCCESS(serial_scan.OpenParallel(&ctx, 2));
  std::ostringstream exp;
  serial_scan.DumpExplain(exp, 0);
  TileArena arena = MakePipelineWireArena();
  TileView tile;
  int64_t expected_next = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(
        bool, more, serial_scan.NextTileParallel(&ctx, 0, arena, &tile, 1024));
    if (!more) {
      break;
    }
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      const Row row = tile.RowAt(r);
      ASSERT_EQ(row[0].AsInt64(), expected_next);
      EXPECT_DOUBLE_EQ(row[1].AsDouble(),
                       static_cast<double>(expected_next) * 0.25);
      ++expected_next;
    }
  }
  const TlcsFile::ColumnAccessTelemetry serial_tel =
      TlcsFile::GetColumnAccessTelemetryForTest();
  tile.Reset();
  ASSERT_SUCCESS(serial_scan.Reset(&ctx));

  EXPECT_NE(exp.str().find("tlcs_pin=true"), std::string::npos) << exp.str();
  EXPECT_EQ(expected_next, kRows);
  EXPECT_EQ(serial_tel.by_col[1].block_decode_calls, blocks);

  ParallelTableScanSource interleaved_scan(&tbl, schema);
  interleaved_scan.SetCapturePositions(false);
  ASSERT_SUCCESS(interleaved_scan.OpenParallel(&ctx, 2));
  std::vector<uint8_t> seen(static_cast<size_t>(kRows), 0U);
  std::array<size_t, 2> worker_rows{0, 0};
  std::array<bool, 2> worker_done{false, false};
  size_t total_seen = 0;
  while (!worker_done[0] || !worker_done[1]) {
    for (size_t wid = 0; wid < 2; ++wid) {
      if (worker_done[wid]) {
        continue;
      }
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(
          bool, more,
          interleaved_scan.NextTileParallel(&ctx, wid, arena, &tile, 1024));
      if (!more) {
        worker_done[wid] = true;
        continue;
      }
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        const int64_t id = tile.ValueAt(0, r).AsInt64();
        ASSERT_GE(id, 0);
        ASSERT_LT(id, kRows);
        EXPECT_EQ(seen[static_cast<size_t>(id)], 0U);
        seen[static_cast<size_t>(id)] = 1U;
        ++worker_rows[wid];
        ++total_seen;
      }
    }
  }
  tile.Reset();
  ASSERT_SUCCESS(interleaved_scan.Reset(&ctx));

  EXPECT_EQ(total_seen, static_cast<size_t>(kRows));
  EXPECT_GT(worker_rows[0], 0U);
  EXPECT_GT(worker_rows[1], 0U);

  const Expression pred = BinaryExpressionExp(
      ColumnValueExp("k"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{35000})));
  auto compiled = relational_detail::CompileScanFilter({pred}, schema, nullptr);
  auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
  ParallelTableScanSource pruned_scan(&tbl, schema);
  pruned_scan.SetCapturePositions(false);
  pruned_scan.SetRowFilter({pred}, std::move(compiled), std::move(programs));
  (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  TlcsFile::ResetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(pruned_scan.OpenParallel(&ctx, 2));
  size_t pruned_count = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(
        bool, more, pruned_scan.NextTileParallel(&ctx, 0, arena, &tile, 1024));
    if (!more) {
      break;
    }
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      EXPECT_GE(tile.ValueAt(0, r).AsInt64(), 35000);
      ++pruned_count;
    }
  }
  const TlcsFile::ColumnAccessTelemetry pruned_tel =
      TlcsFile::GetColumnAccessTelemetryForTest();
  tile.Reset();
  ASSERT_SUCCESS(pruned_scan.Reset(&ctx));

  EXPECT_EQ(pruned_count, 5000U);
  EXPECT_EQ(pruned_tel.by_col[1].block_decode_calls, 1U);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, TlcsPinFastPathLateMaterializesWidePayloadColumns) {
  const std::string db_name = "tlcs_pin_scan04_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    TlcsFile::SetColumnAccessTelemetryEnabledForTest(false);
    if (db != nullptr) {
      db->DeleteAll();
    }
  });
  const Schema schema(
      "tp_s04",
      {Column("id", ValueType::kInt64), Column("grp", ValueType::kInt64),
       Column("wide", ValueType::kVarChar), Column("amt", ValueType::kDouble)});
  constexpr int64_t kRows = 1024;
  std::vector<Row> all_rows;
  all_rows.reserve(static_cast<size_t>(kRows));
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      Value wide;
      if (i % 37 != 0) {
        std::string s(128, '\0');
        uint64_t state = static_cast<uint64_t>(i) * 0x9e3779b97f4a7c15ULL + 1U;
        for (char& ch : s) {
          state ^= state >> 12U;
          state ^= state << 25U;
          state ^= state >> 27U;
          const uint64_t v = state * 0x2545f4914f6cdd1dULL;
          ch = static_cast<char>('!' + ((v >> 32U) % 90U));
        }
        wide = Value(std::move(s));
      }
      Row row({Value(i), Value(i % 10), std::move(wide),
               Value(static_cast<double>(i) * 1.5)});
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, row).GetStatus());
      all_rows.push_back(std::move(row));
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "tp_s04"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  db.reset();

  const ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_s04"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_TRUE(tlcs->IsPaged());
  ASSERT_EQ(tlcs->BlockCount(), 1U);
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  TileArena arena = MakePipelineWireArena();
  TileView tile;

  const Expression empty_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{500}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("grp"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{9}))));
  auto empty_compiled =
      relational_detail::CompileScanFilter({empty_pred}, schema, nullptr);
  auto empty_programs =
      relational_detail::CompileWorkerFilter(empty_compiled, schema);
  ParallelTableScanSource empty_scan(&tbl, schema);
  empty_scan.SetCapturePositions(false);
  empty_scan.SetRowFilter({empty_pred}, std::move(empty_compiled),
                          std::move(empty_programs));
  (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  TlcsFile::SetColumnAccessTelemetryEnabledForTest(true);
  TlcsFile::ResetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(empty_scan.Open(&ctx));
  std::ostringstream empty_exp;
  empty_scan.DumpExplain(empty_exp, 0);
  size_t empty_rows = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          empty_scan.NextTile(&ctx, arena, &tile, 1024));
    if (!more) {
      break;
    }
    empty_rows += tile.Size();
  }
  const TlcsFile::ColumnAccessTelemetry empty_tel =
      TlcsFile::GetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(empty_scan.Reset(&ctx));

  EXPECT_NE(empty_exp.str().find("tlcs_pin=true"), std::string::npos)
      << empty_exp.str();
  EXPECT_EQ(empty_rows, 0U);
  EXPECT_EQ(empty_tel.by_col[2].TotalAccesses(), 0U);
  EXPECT_EQ(empty_tel.by_col[3].TotalAccesses(), 0U);

  const Expression sparse_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{37}))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{500}))));
  auto sparse_compiled =
      relational_detail::CompileScanFilter({sparse_pred}, schema, nullptr);
  auto sparse_programs =
      relational_detail::CompileWorkerFilter(sparse_compiled, schema);
  ParallelTableScanSource sparse_scan(&tbl, schema);
  sparse_scan.SetCapturePositions(false);
  sparse_scan.SetRowFilter({sparse_pred}, std::move(sparse_compiled),
                           std::move(sparse_programs));
  (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  TlcsFile::ResetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(sparse_scan.Open(&ctx));
  std::vector<Row> sparse_got;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          sparse_scan.NextTile(&ctx, arena, &tile, 1024));
    if (!more) {
      break;
    }
    EXPECT_TRUE(tile.Valid());
    EXPECT_TRUE(tile.Col(2).repr.slice_zero_padded);
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      sparse_got.push_back(tile.RowAt(r));
    }
  }
  const TlcsFile::ColumnAccessTelemetry sparse_tel =
      TlcsFile::GetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(sparse_scan.Reset(&ctx));

  ASSERT_EQ(sparse_got.size(), 2U);
  EXPECT_EQ(sparse_got[0], all_rows[37]);
  EXPECT_EQ(sparse_got[1], all_rows[500]);
  EXPECT_EQ(sparse_tel.by_col[2].block_decode_calls, 0U);
  EXPECT_EQ(sparse_tel.by_col[2].point_decode_calls, 1U);
  EXPECT_EQ(sparse_tel.by_col[2].point_decoded_rows, 2U);

  const Expression full_pred = BinaryExpressionExp(
      ColumnValueExp("grp"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{0})));
  auto full_compiled =
      relational_detail::CompileScanFilter({full_pred}, schema, nullptr);
  auto full_programs =
      relational_detail::CompileWorkerFilter(full_compiled, schema);
  ParallelTableScanSource full_scan(&tbl, schema);
  full_scan.SetCapturePositions(false);
  full_scan.SetRowFilter({full_pred}, std::move(full_compiled),
                         std::move(full_programs));
  ASSERT_SUCCESS(full_scan.Open(&ctx));
  std::vector<Row> full_got;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          full_scan.NextTile(&ctx, arena, &tile, 256));
    if (!more) {
      break;
    }
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      full_got.push_back(tile.RowAt(r));
    }
  }
  ASSERT_SUCCESS(full_scan.Reset(&ctx));

  EXPECT_EQ(full_got, all_rows);

  auto partial_compiled =
      relational_detail::CompileScanFilter({full_pred}, schema, nullptr);
  auto partial_programs =
      relational_detail::CompileWorkerFilter(partial_compiled, schema);
  ParallelTableScanSource dead_col_scan(&tbl, schema);
  dead_col_scan.SetCapturePositions(false);
  dead_col_scan.SetRowFilter({full_pred}, std::move(partial_compiled),
                             std::move(partial_programs));
  ASSERT_TRUE(dead_col_scan.BindOutputColumns({0, 3}, 4));
  (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  TlcsFile::ResetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(dead_col_scan.Open(&ctx));
  size_t dead_count = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          dead_col_scan.NextTile(&ctx, arena, &tile, 256));
    if (!more) {
      break;
    }
    ASSERT_EQ(tile.ColumnCount(), 2U);
    dead_count += tile.Size();
  }
  const TlcsFile::ColumnAccessTelemetry dead_tel =
      TlcsFile::GetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(dead_col_scan.Reset(&ctx));

  EXPECT_EQ(dead_count, static_cast<size_t>(kRows));
  EXPECT_EQ(dead_tel.by_col[2].TotalAccesses(), 0U);

  const Expression mid_pred =
      BinaryExpressionExp(ColumnValueExp("grp"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{3})));
  auto mid_compiled =
      relational_detail::CompileScanFilter({mid_pred}, schema, nullptr);
  auto mid_programs =
      relational_detail::CompileWorkerFilter(mid_compiled, schema);
  ParallelTableScanSource mid_scan(&tbl, schema);
  mid_scan.SetCapturePositions(false);
  mid_scan.SetRowFilter({mid_pred}, std::move(mid_compiled),
                        std::move(mid_programs));
  std::vector<Row> mid_want;
  for (int64_t i = 0; i < kRows; ++i) {
    if (i % 10 == 3) {
      mid_want.push_back(all_rows[static_cast<size_t>(i)]);
    }
  }
  ASSERT_SUCCESS(mid_scan.Open(&ctx));
  std::vector<Row> mid_got;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          mid_scan.NextTile(&ctx, arena, &tile, 128));
    if (!more) {
      break;
    }
    EXPECT_TRUE(tile.Valid());
    const ZoneMap* zm_amt = tile.ZoneMapAt(3);
    ASSERT_NE(zm_amt, nullptr);
    EXPECT_EQ(zm_amt->ValueCount() + zm_amt->NullCount(),
              tile.Col(3).phys_rows);
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      mid_got.push_back(tile.RowAt(r));
    }
  }
  tile.Reset();
  ASSERT_SUCCESS(mid_scan.Reset(&ctx));

  EXPECT_EQ(mid_got, mid_want);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, TlcsPinFastPathSupportsNumericUnsignedBytesAndCollated) {
  const std::string db_name = "tlcs_pin_scan08_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) {
      db->DeleteAll();
    }
  });
  Column d64_col("d64", ValueType::kNumeric);
  d64_col.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  d64_col.SetNumericParameters(18, 2);
  Column d128_col("d128", ValueType::kNumeric);
  d128_col.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  d128_col.SetNumericParameters(38, 9);
  Column dbare_col("d_bare", ValueType::kNumeric);
  dbare_col.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  Column dnull_col("d_null", ValueType::kNumeric);
  dnull_col.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  dnull_col.SetNumericParameters(18, 2);
  Column u64_col("u64", ValueType::kInt64);
  u64_col.SetUnsigned(true);
  Column raw_col("raw", ValueType::kBytes);
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("bin", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Schema schema("tp_s08", {d64_col, d128_col, dbare_col, dnull_col,
                                 u64_col, raw_col, ci_col, bin_col});
  const std::string short_bytes("\x00\x01\xff\x00", 4);
  const std::string long_bytes(
      "\x00\xfe\xed\xfa\xce\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\xff", 16);
  const std::array<uint64_t, 5> u_vals = {
      0ULL, 1ULL, static_cast<uint64_t>(std::numeric_limits<int64_t>::max()),
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 1ULL,
      std::numeric_limits<uint64_t>::max()};
  const std::array<std::string_view, 5> ci_vals = {"Alpha", "alpha", "ALPHA",
                                                   "Beta", "beta"};
  const std::array<std::string_view, 2> bin_vals = {"Alpha", "alpha"};
  constexpr size_t kRows = 120;
  std::vector<Row> expected;
  expected.reserve(kRows);
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (size_t i = 0; i < kRows; ++i) {
      Value d64;
      switch (i % 6) {
        case 0:
          break;
        case 1:
          d64 = Value::Numeric(Numeric128::FromRaw(0, 0, 2));
          break;
        case 2:
          d64 = Value::Numeric(Decimal64ToNumeric(-12345678, 2));
          break;
        case 3:
          d64 = Value::Numeric(Decimal64ToNumeric(kDecimal64MaxUnscaled, 2));
          break;
        case 4:
          d64 = Value::Numeric(Decimal64ToNumeric(kDecimal64MinUnscaled, 2));
          break;
        default:
          d64 = Value::Numeric(
              Decimal64ToNumeric(static_cast<int64_t>(i) * 100 + 5, 2));
          break;
      }
      Value d128;
      switch (i % 5) {
        case 0:
          break;
        case 1:
          d128 = Value::Numeric(Numeric128::FromRaw(0, 0, 9));
          break;
        case 2:
          d128 = Value::Numeric(Numeric128::FromRaw(1, 0, 9));
          break;
        case 3:
          d128 = Value::Numeric(Numeric128::FromRaw(-2, 0, 9));
          break;
        default:
          d128 = Value::Numeric(Numeric128::FromRaw(0, 42, 9));
          break;
      }
      Value dbare =
          (i % 4 == 0) ? Value() : Value::Numeric(Numeric128::FromRaw(1, i, 9));
      Value u64 = (i % 7 == 0)
                      ? Value()
                      : Value(static_cast<int64_t>(u_vals[i % u_vals.size()]))
                            .WithUnsigned();
      Value raw;
      switch (i % 4) {
        case 0:
          break;
        case 1:
          raw = Value::Bytes("");
          break;
        case 2:
          raw = Value::Bytes(short_bytes);
          break;
        default:
          raw = Value::Bytes(long_bytes);
          break;
      }
      Value ci = (i % 8 == 0) ? Value()
                              : Value(std::string(ci_vals[i % ci_vals.size()]))
                                    .WithCollation(static_cast<uint8_t>(
                                        Collation::kCaseInsensitive));
      Value bin =
          (i % 9 == 0)
              ? Value()
              : Value(std::string(bin_vals[i % bin_vals.size()]))
                    .WithCollation(static_cast<uint8_t>(Collation::kBinary));
      Row row({d64, d128, dbare, Value(), u64, raw, ci, bin});
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, row).GetStatus());
      expected.push_back(std::move(row));
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "tp_s08"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  db.reset();

  const ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_s08"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_TRUE(tlcs->IsPaged());
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  TileArena arena = MakePipelineWireArena();
  TileView tile;

  ParallelTableScanSource full_scan(&tbl, schema);
  full_scan.SetCapturePositions(false);
  ASSERT_SUCCESS(full_scan.Open(&ctx));
  std::ostringstream exp;
  full_scan.DumpExplain(exp, 0);
  EXPECT_NE(exp.str().find("ranges=tlcs"), std::string::npos) << exp.str();
  EXPECT_NE(exp.str().find("tlcs_pin=true"), std::string::npos) << exp.str();

  std::vector<Row> got;
  std::vector<Row> got_chunk;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          full_scan.NextTile(&ctx, arena, &tile, 1024));
    if (!more) {
      break;
    }
    EXPECT_TRUE(tile.Valid());
    EXPECT_EQ(tile.Col(0).phys_type.kind, PhysTypeKind::kDec64);
    EXPECT_EQ(tile.Col(0).Scale(), 2U);
    EXPECT_EQ(tile.Col(1).phys_type.kind, PhysTypeKind::kDec128);
    EXPECT_EQ(tile.Col(1).Scale(), 9U);
    EXPECT_EQ(tile.Col(2).phys_type.kind, PhysTypeKind::kDec128);
    EXPECT_EQ(tile.Col(2).Scale(), 9U);
    EXPECT_EQ(tile.Col(3).phys_type.kind, PhysTypeKind::kDec64);
    EXPECT_TRUE(tile.Col(3).IsAllNull());
    EXPECT_EQ(tile.Col(4).phys_type.kind, PhysTypeKind::kI64);
    EXPECT_TRUE(tile.Col(4).IsUnsigned());
    EXPECT_EQ(tile.Col(5).phys_type.kind, PhysTypeKind::kSlice16);
    EXPECT_EQ(tile.Col(5).encoding, TileEncoding::kFlat);
    EXPECT_EQ(tile.Col(6).collation, Collation::kCaseInsensitive);
    if (tile.Col(6).encoding == TileEncoding::kDict) {
      EXPECT_FALSE(tile.Col(6).meta.dict.ordered);
    }
    EXPECT_EQ(tile.Col(7).collation, Collation::kBinary);
    const ZoneMap* zm_u = tile.ZoneMapAt(4);
    ASSERT_NE(zm_u, nullptr);
    ASSERT_TRUE(zm_u->Minimum().has_value() && zm_u->Maximum().has_value());
    EXPECT_TRUE(zm_u->Minimum()->IsUnsigned());
    EXPECT_TRUE(zm_u->Maximum()->IsUnsigned());
    EXPECT_EQ(static_cast<uint64_t>(zm_u->Minimum()->AsInt64()), 0ULL);
    EXPECT_EQ(static_cast<uint64_t>(zm_u->Maximum()->AsInt64()),
              std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(zm_u->ValueCount() + zm_u->NullCount(), tile.Col(4).phys_rows);
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      got.push_back(tile.RowAt(r));
    }
    DataChunk chunk;
    ASSERT_SUCCESS(MaterializeTileToDataChunk(tile, &chunk, &schema));
    for (size_t r = 0; r < chunk.Size(); ++r) {
      got_chunk.push_back(chunk.RowAt(r));
    }
  }
  ASSERT_SUCCESS(full_scan.Reset(&ctx));

  ASSERT_EQ(got.size(), kRows);
  ASSERT_EQ(got_chunk.size(), kRows);
  for (size_t i = 0; i < kRows; ++i) {
    for (const Row& actual : {got[i], got_chunk[i]}) {
      for (size_t c = 0; c < schema.ColumnCount(); ++c) {
        ASSERT_EQ(actual[c].IsNull(), expected[i][c].IsNull())
            << "row=" << i << " col=" << c;
        if (actual[c].IsNull()) {
          continue;
        }
        ASSERT_EQ(actual[c].type, expected[i][c].type);
        EXPECT_EQ(actual[c].IsUnsigned(), expected[i][c].IsUnsigned());
        EXPECT_EQ(actual[c].Collation(), expected[i][c].Collation());
        if (actual[c].type == ValueType::kNumeric) {
          const Numeric128 a = actual[c].value.numeric_value;
          const Numeric128 e = expected[i][c].value.numeric_value;
          EXPECT_EQ(a.RawHi(), e.RawHi());
          EXPECT_EQ(a.RawLo(), e.RawLo());
          EXPECT_EQ(a.Scale(), e.Scale());
        } else if (actual[c].type == ValueType::kInt64) {
          EXPECT_EQ(actual[c].AsInt64(), expected[i][c].AsInt64());
        } else if (actual[c].type == ValueType::kBytes) {
          EXPECT_EQ(actual[c].AsBytesView(), expected[i][c].AsBytesView());
        } else {
          EXPECT_EQ(actual[c].AsStringView(), expected[i][c].AsStringView());
        }
      }
    }
  }

  const auto run_filtered =
      [&](const Expression& pred,
          const std::shared_ptr<const RuntimeFilterGroup>& bytes_rf,
          size_t* count_out, std::vector<Row>* rows_out = nullptr) {
        auto compiled =
            relational_detail::CompileScanFilter({pred}, schema, nullptr);
        auto programs =
            relational_detail::CompileWorkerFilter(compiled, schema);
        ParallelTableScanSource scan(&tbl, schema);
        scan.SetCapturePositions(false);
        scan.SetRowFilter({pred}, std::move(compiled), std::move(programs));
        if (bytes_rf != nullptr) {
          ASSERT_TRUE(scan.AttachRuntimeFilter(bytes_rf, 5, ValueType::kBytes));
        }
        ASSERT_SUCCESS(scan.Open(&ctx));
        std::ostringstream fexp;
        scan.DumpExplain(fexp, 0);
        EXPECT_NE(fexp.str().find("tlcs_pin=true"), std::string::npos)
            << fexp.str();
        *count_out = 0;
        if (rows_out != nullptr) {
          rows_out->clear();
        }
        while (true) {
          arena.Reset();
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                scan.NextTile(&ctx, arena, &tile, 64));
          if (!more) {
            break;
          }
          *count_out += tile.Size();
          if (rows_out != nullptr) {
            for (uint32_t r = 0; r < tile.Size(); ++r) {
              rows_out->push_back(tile.RowAt(r));
            }
          }
        }
        ASSERT_SUCCESS(scan.Reset(&ctx));
      };

  const Expression u_pred = BinaryExpressionExp(
      ColumnValueExp("u64"), BinaryOperation::kGreaterThan,
      ConstantValueExp(
          Value(std::numeric_limits<int64_t>::max()).WithUnsigned()));
  size_t u_want = 0;
  for (const Row& r : expected) {
    if (!r[4].IsNull() &&
        static_cast<uint64_t>(r[4].AsInt64()) >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
      ++u_want;
    }
  }
  size_t u_got = 0;
  run_filtered(u_pred, nullptr, &u_got);
  EXPECT_EQ(u_got, u_want);
  EXPECT_GT(u_want, 0U);

  const Expression ci_pred =
      BinaryExpressionExp(ColumnValueExp("ci"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("ALPHA")));
  size_t ci_want = 0;
  for (const Row& r : expected) {
    if (!r[6].IsNull() &&
        (r[6].AsStringView() == "Alpha" || r[6].AsStringView() == "alpha" ||
         r[6].AsStringView() == "ALPHA")) {
      ++ci_want;
    }
  }
  size_t ci_got = 0;
  run_filtered(ci_pred, nullptr, &ci_got);
  EXPECT_EQ(ci_got, ci_want);
  EXPECT_GT(ci_want, 0U);

  StringRuntimeFilterBuilder brf_builder(/*case_insensitive=*/false);
  brf_builder.Observe(short_bytes);
  const auto brf = brf_builder.Build();
  const Expression bin_pred =
      BinaryExpressionExp(ColumnValueExp("bin"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("Alpha")));
  size_t bb_want = 0;
  for (const Row& r : expected) {
    if (!r[5].IsNull() && r[5].AsBytesView() == short_bytes && !r[7].IsNull() &&
        r[7].AsStringView() == "Alpha") {
      ++bb_want;
    }
  }
  size_t bb_got = 0;
  std::vector<Row> bb_rows;
  run_filtered(bin_pred, brf, &bb_got, &bb_rows);
  EXPECT_EQ(bb_got, bb_want);
  EXPECT_GT(bb_want, 0U);
  for (const Row& r : bb_rows) {
    ASSERT_EQ(r[5].type, ValueType::kBytes);
    EXPECT_EQ(r[5].AsBytesView(), short_bytes);
    ASSERT_EQ(r[7].type, ValueType::kVarChar);
    EXPECT_EQ(r[7].AsStringView(), "Alpha");
  }

  const Expression num_pred = BinaryExpressionExp(
      BinaryExpressionExp(
          ColumnValueExp("d64"), BinaryOperation::kGreaterThan,
          ConstantValueExp(Value::Numeric(Numeric128::FromRaw(0, 0, 2)))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          ColumnValueExp("d128"), BinaryOperation::kGreaterThan,
          ConstantValueExp(Value::Numeric(Numeric128::FromRaw(0, 0, 9)))));
  size_t num_want = 0;
  for (const Row& r : expected) {
    if (!r[0].IsNull() && r[0].value.numeric_value.RawHi() >= 0 &&
        (r[0].value.numeric_value.RawHi() > 0 ||
         r[0].value.numeric_value.RawLo() > 0) &&
        !r[1].IsNull() && r[1].value.numeric_value.RawHi() >= 0 &&
        (r[1].value.numeric_value.RawHi() > 0 ||
         r[1].value.numeric_value.RawLo() > 0)) {
      ++num_want;
    }
  }
  size_t num_got = 0;
  run_filtered(num_pred, nullptr, &num_got);
  EXPECT_EQ(num_got, num_want);
  EXPECT_GT(num_want, 0U);
  tile.Reset();
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, TlcsPinFastPathLateMaterializesProjectedRemappedSlots) {
  const std::string db_name = "tlcs_pin_scan04_proj_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    TlcsFile::SetColumnAccessTelemetryEnabledForTest(false);
    if (db != nullptr) {
      db->DeleteAll();
    }
  });
  const Schema full_schema(
      "tp_s04_p",
      {Column("pad0", ValueType::kInt64), Column("wide_a", ValueType::kVarChar),
       Column("flag", ValueType::kInt64), Column("pad1", ValueType::kInt64),
       Column("wide_b", ValueType::kVarChar),
       Column("high_k", ValueType::kInt64)});
  constexpr int64_t kRows = 1024;
  auto make_wide = [](uint64_t seed) {
    std::string s(128, '\0');
    uint64_t state = seed * 0x9e3779b97f4a7c15ULL + 1U;
    for (char& ch : s) {
      state ^= state >> 12U;
      state ^= state << 25U;
      state ^= state >> 27U;
      const uint64_t v = state * 0x2545f4914f6cdd1dULL;
      ch = static_cast<char>('!' + ((v >> 32U) % 90U));
    }
    return Value(std::move(s));
  };
  std::vector<Row> expected_sparse;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, full_schema));
    for (int64_t i = 0; i < kRows; ++i) {
      Value wa = make_wide(static_cast<uint64_t>(i));
      Value wb = make_wide(static_cast<uint64_t>(i) + 100000U);
      const int64_t flag = (i % 10 == 7) ? 0 : (i % 10);
      if (i == 37 || i == 500) {
        expected_sparse.push_back(Row({wa, Value(flag), wb, Value(i)}));
      }
      Row row({Value(i * 2), std::move(wa), Value(flag), Value(i * 3),
               std::move(wb), Value(i)});
      ASSERT_SUCCESS(tbl.Insert(tx.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "tp_s04_p"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  db.reset();

  const ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_s04_p"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_TRUE(tlcs->IsPaged());
  ASSERT_EQ(tlcs->BlockCount(), 1U);
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  TileArena arena = MakePipelineWireArena();
  TileView tile;

  const std::vector<slot_t> proj_high{1, 2, 4, 5};
  const Schema proj_high_schema(
      "tp_s04_p", {full_schema.GetColumn(1), full_schema.GetColumn(2),
                   full_schema.GetColumn(4), full_schema.GetColumn(5)});
  const Expression empty_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("high_k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{500}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("flag"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{9}))));
  auto empty_compiled = relational_detail::CompileScanFilter(
      {empty_pred}, proj_high_schema, nullptr);
  auto empty_programs =
      relational_detail::CompileWorkerFilter(empty_compiled, proj_high_schema);
  ParallelTableScanSource empty_scan(&tbl, proj_high_schema, proj_high);
  empty_scan.SetCapturePositions(false);
  empty_scan.SetRowFilter({empty_pred}, std::move(empty_compiled),
                          std::move(empty_programs));
  (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  TlcsFile::SetColumnAccessTelemetryEnabledForTest(true);
  TlcsFile::ResetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(empty_scan.Open(&ctx));
  std::ostringstream empty_exp;
  empty_scan.DumpExplain(empty_exp, 0);
  size_t empty_rows = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          empty_scan.NextTile(&ctx, arena, &tile, 1024));
    if (!more) {
      break;
    }
    empty_rows += tile.Size();
  }
  const TlcsFile::ColumnAccessTelemetry empty_tel =
      TlcsFile::GetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(empty_scan.Reset(&ctx));

  EXPECT_NE(empty_exp.str().find("tlcs_pin=true"), std::string::npos)
      << empty_exp.str();
  EXPECT_EQ(empty_rows, 0U);
  EXPECT_EQ(empty_tel.by_col[1].TotalAccesses(), 0U);
  EXPECT_EQ(empty_tel.by_col[4].TotalAccesses(), 0U);

  const std::vector<slot_t> proj_remap{1, 2, 4};
  const Schema proj_remap_schema(
      "tp_s04_p", {full_schema.GetColumn(1), full_schema.GetColumn(2),
                   full_schema.GetColumn(4)});
  const Expression remap_pred =
      BinaryExpressionExp(ColumnValueExp("flag"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{7})));
  auto remap_compiled = relational_detail::CompileScanFilter(
      {remap_pred}, proj_remap_schema, nullptr);
  auto remap_programs =
      relational_detail::CompileWorkerFilter(remap_compiled, proj_remap_schema);
  ParallelTableScanSource remap_scan(&tbl, proj_remap_schema, proj_remap);
  remap_scan.SetCapturePositions(false);
  remap_scan.SetRowFilter({remap_pred}, std::move(remap_compiled),
                          std::move(remap_programs));
  (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  TlcsFile::ResetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(remap_scan.Open(&ctx));
  size_t remap_rows = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          remap_scan.NextTile(&ctx, arena, &tile, 1024));
    if (!more) {
      break;
    }
    remap_rows += tile.Size();
  }
  const TlcsFile::ColumnAccessTelemetry remap_tel =
      TlcsFile::GetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(remap_scan.Reset(&ctx));

  EXPECT_EQ(remap_rows, 0U);
  EXPECT_EQ(remap_tel.by_col[1].TotalAccesses(), 0U);
  EXPECT_EQ(remap_tel.by_col[4].TotalAccesses(), 0U);

  const Expression sparse_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("high_k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{37}))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp("high_k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{500}))));
  auto sparse_compiled = relational_detail::CompileScanFilter(
      {sparse_pred}, proj_high_schema, nullptr);
  auto sparse_programs =
      relational_detail::CompileWorkerFilter(sparse_compiled, proj_high_schema);
  ParallelTableScanSource sparse_scan(&tbl, proj_high_schema, proj_high);
  sparse_scan.SetCapturePositions(false);
  sparse_scan.SetRowFilter({sparse_pred}, std::move(sparse_compiled),
                           std::move(sparse_programs));
  (void)tlcs->EvictDecodedCacheForTest(SIZE_MAX);
  TlcsFile::ResetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(sparse_scan.Open(&ctx));
  std::vector<Row> sparse_got;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          sparse_scan.NextTile(&ctx, arena, &tile, 1024));
    if (!more) {
      break;
    }
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      sparse_got.push_back(tile.RowAt(r));
    }
  }
  const TlcsFile::ColumnAccessTelemetry sparse_tel =
      TlcsFile::GetColumnAccessTelemetryForTest();
  ASSERT_SUCCESS(sparse_scan.Reset(&ctx));

  ASSERT_EQ(sparse_got, expected_sparse);
  EXPECT_EQ(sparse_tel.by_col[1].block_decode_calls, 0U);
  EXPECT_EQ(sparse_tel.by_col[1].point_decode_calls, 1U);
  EXPECT_EQ(sparse_tel.by_col[1].point_decoded_rows, 2U);
  EXPECT_EQ(sparse_tel.by_col[4].block_decode_calls, 0U);
  EXPECT_EQ(sparse_tel.by_col[4].point_decode_calls, 1U);
  EXPECT_EQ(sparse_tel.by_col[4].point_decoded_rows, 2U);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, TlcsPinFastPathReleaseParallelWorkerDropsOnlyThatWorker) {
  const std::string db_name = "tlcs_pin_release_w_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() {
    if (db != nullptr) {
      db->DeleteAll();
    }
  });
  const Schema schema("tp_rel_w", {Column("k", ValueType::kInt64),
                                   Column("d", ValueType::kDouble)});
  constexpr int64_t kRows = 40000;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_,
                     Row({Value(i), Value(static_cast<double>(i) * 0.25)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "tp_rel_w"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  db.reset();

  const ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, reopened,
                        Database::Create(db_name));
  db = std::move(reopened);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "tp_rel_w"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_TRUE(tlcs->IsPaged());
  ASSERT_GE(tlcs->BlockCount(), 2U);

  PipelineContext ctx(&ro, QueryMemoryGrant{}, 2);
  ParallelTableScanSource scan(&tbl, schema);
  scan.SetCapturePositions(false);
  ASSERT_SUCCESS(scan.OpenParallel(&ctx, 2));
  TileArena arena = MakePipelineWireArena();
  TileView tile;

  ASSIGN_OR_ASSERT_FAIL(bool, more0,
                        scan.NextTileParallel(&ctx, 0, arena, &tile, 1024));
  ASSERT_TRUE(more0);
  tile.Reset();
  arena.Reset();
  ASSIGN_OR_ASSERT_FAIL(bool, more1,
                        scan.NextTileParallel(&ctx, 1, arena, &tile, 1024));
  ASSERT_TRUE(more1);
  tile.Reset();
  ASSERT_GT(scan.WorkerTlcsPinCountForTest(0), 0U);
  ASSERT_GT(scan.WorkerTlcsPinCountForTest(1), 0U);
  const size_t w1_pins_before = scan.WorkerTlcsPinCountForTest(1);

  scan.ReleaseParallelWorker(0);
  scan.ReleaseParallelWorker(0);
  scan.ReleaseParallelWorker(999);

  EXPECT_EQ(scan.WorkerTlcsPinCountForTest(0), 0U);
  EXPECT_EQ(scan.WorkerTlcsPinCountForTest(1), w1_pins_before);
  ASSIGN_OR_ASSERT_FAIL(bool, after0,
                        scan.NextTileParallel(&ctx, 0, arena, &tile, 1024));
  EXPECT_FALSE(after0);

  size_t w1_rows = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          scan.NextTileParallel(&ctx, 1, arena, &tile, 1024));
    if (!more) {
      break;
    }
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      const int64_t k = tile.ValueAt(0, r).AsInt64();
      EXPECT_DOUBLE_EQ(tile.ValueAt(1, r).AsDouble(),
                       static_cast<double>(k) * 0.25);
      ++w1_rows;
    }
  }
  scan.ReleaseParallelWorker(1);
  EXPECT_GT(w1_rows, 0U);
  EXPECT_EQ(scan.WorkerTlcsPinCountForTest(1), 0U);

  ASSERT_SUCCESS(scan.Reset(&ctx));
  ASSERT_SUCCESS(scan.OpenParallel(&ctx, 2));
  size_t total_after_reset = 0;
  for (size_t wid = 0; wid < 2; ++wid) {
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(
          bool, more, scan.NextTileParallel(&ctx, wid, arena, &tile, 1024));
      if (!more) {
        break;
      }
      total_after_reset += tile.Size();
    }
  }
  EXPECT_EQ(total_after_reset, static_cast<size_t>(kRows));
  ASSERT_SUCCESS(ro.Abort());
}

}  // namespace
}  // namespace tinylamb
