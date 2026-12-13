/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/pipeline_p3a_test.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/jit.hpp"
#include "expression/unary_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/values_plan.hpp"
#include "type/collation.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {
using namespace pipeline_p3a_test;

TEST(PipelineP3aTest, FusedSumLowersAndKeepsNullAndErrorSemantics) {
  const auto kernel =
      JitInt64Kernels::CompileFilterProjectSum(BinaryOperation::kGreaterThan);
  const Schema schema(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("fused_sum_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto make_plan = [&](std::vector<Row> rows) -> Plan {
    auto values = std::make_shared<ValuesPlan>(schema, std::move(rows));
    const auto predicate =
        BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})));
    auto selection =
        std::make_shared<SelectionPlan>(values, predicate, values->GetStats());
    const auto multiply =
        BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kMultiply,
                            ConstantValueExp(Value(int64_t{3})));
    auto project = std::make_shared<ProjectionPlan>(
        selection, std::vector<NamedExpression>{{"p", multiply}});
    return std::make_shared<AggregationPlan>(
        project, std::vector<NamedExpression>{
                     {"s", AggregateExpressionExp(AggregationType::kSum,
                                                  ColumnValueExp("p"))}});
  };

  std::vector<Row> values(65536, Row({Value(1), Value(2)}));
  values.emplace_back(Row({Value(-1), Value(INT64_MAX)}));
  values.emplace_back(Row({Value(1), Value()}));
  ASSIGN_OR_ASSERT_FAIL(
      Executor, fused,
      PipelineLowering::LowerToExecutor(make_plan(std::move(values)), ctx));
  const auto result = DrainExecutor(fused.get());
  ASSERT_TRUE(fused->GetStatus().ok()) << fused->GetStatus();
  ASSERT_EQ(result.size(), 1U);
  EXPECT_EQ(result[0][0].AsInt64(), 65536 * 6);
  if (kernel) {
    std::ostringstream explain;
    fused->Dump(explain, 0);
    EXPECT_NE(explain.str().find("FusedFilterProjectSum (jit_batches=1)"),
              std::string::npos)
        << explain.str();
  }

  ASSIGN_OR_ASSERT_FAIL(Executor, empty,
                        PipelineLowering::LowerToExecutor(
                            make_plan({Row({Value(-1), Value(INT64_MAX)}),
                                       Row({Value(), Value(1)})}),
                            ctx));
  const auto null_result = DrainExecutor(empty.get());
  ASSERT_TRUE(empty->GetStatus().ok());
  ASSERT_EQ(null_result.size(), 1U);
  EXPECT_TRUE(null_result[0][0].IsNull());

  ASSIGN_OR_ASSERT_FAIL(
      Executor, overflow,
      PipelineLowering::LowerToExecutor(
          make_plan({Row({Value(1), Value(INT64_MAX)})}), ctx));
  EXPECT_TRUE(DrainExecutor(overflow.get()).empty());
  EXPECT_EQ(overflow->GetStatus(), StatusCode::kIsInfinity);
}

TEST(PipelineP3aTest, FilterProjectLimitAndMetricsWorkEndToEnd) {
  Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  std::vector<Row> input;
  input.reserve(200);
  for (int64_t i = 0; i < 200; ++i) {
    input.push_back(Row({Value(i), Value(i * 10)}));
  }
  auto val_exec = std::make_shared<ValuesExecutor>(std::move(input));
  auto src = std::make_shared<StreamingExecutorSource>(val_exec, "ValuesScan");

  // WHERE a >= 50, project a+b AS sum_ab, LIMIT 5 OFFSET 2.
  Expression pred = BinaryExpressionExp(ColumnValueExp("a"),
                                        BinaryOperation::kGreaterThanEquals,
                                        ConstantValueExp(Value(int64_t{50})));
  auto filter = std::make_shared<FilterOp>(pred, schema);

  std::vector<NamedExpression> proj_exprs;
  proj_exprs.emplace_back(
      "sum_ab", BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                                    ColumnValueExp("b")));
  auto project = std::make_shared<ProjectOp>(std::move(proj_exprs), schema);
  auto limit = std::make_shared<LimitOp>(5, 2, true);

  PipelineGraph graph;
  graph.output_schema = Schema("out", {Column("sum_ab", ValueType::kInt64)});
  graph.requested_dop = 4;
  graph.estimated_grant_bytes = size_t{2} << 20;
  graph.min_grant_bytes = size_t{1} << 20;
  graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "RootStream",
      .source = src,
      .operators = {filter, project, limit},
      .sink = nullptr,
      .output_binding = nullptr,
  });

  PipelineExecutor exec(nullptr, std::move(graph));
  const std::vector<Row> out = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
  ASSERT_EQ(out.size(), 5U);
  for (size_t i = 0; i < 5; ++i) {
    const int64_t a = 52 + static_cast<int64_t>(i);
    EXPECT_EQ(out[i][0].AsInt64(), a + (a * 10));
  }
  const PipelineExecutionMetrics m = exec.Metrics();
  EXPECT_DOUBLE_EQ(m.legacy_source_ms, 0.0);
  EXPECT_EQ(m.ooc.spill_bytes, 0U);
  EXPECT_NE(exec.ExplainPipeline().find("Pipeline:"), std::string::npos);

  // Explicit LegacySource tracks nonzero legacy_source_ms.
  auto legacy_src = std::make_shared<LegacySource>(
      std::make_shared<ValuesExecutor>(
          std::vector<Row>{Row({Value(int64_t{7})})}),
      "TestLegacy");
  PipelineGraph legacy_graph;
  legacy_graph.output_schema = Schema("l", {Column("x", ValueType::kInt64)});
  legacy_graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "LegacyRoot",
      .source = legacy_src,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor legacy_exec(nullptr, std::move(legacy_graph));
  EXPECT_EQ(DrainExecutor(&legacy_exec).size(), 1U);
  EXPECT_GT(legacy_exec.Metrics().legacy_source_ms, 0.0);
}

TEST(PipelineP3aTest, OocSortAndTopNSinkHandleSpilledExpressionKeys) {
  OpBudgetOverrideGuard guard(64ULL << 10);

  Schema schema("s", {Column("k", ValueType::kInt64),
                      Column("pad", ValueType::kVarChar)});
  constexpr int kRows = 2500;
  std::vector<Row> input;
  input.reserve(kRows);
  const std::string pad(128, 'S');
  for (int i = 0; i < kRows; ++i) {
    const int64_t v = (static_cast<int64_t>(i) * 97LL) % kRows;
    input.push_back(Row({Value(v), Value(std::string(pad))}));
  }

  // Sort by computed key `-k` descending == ascending `k`!
  Expression neg_k =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{0})),
                          BinaryOperation::kSubtract, ColumnValueExp("k"));
  std::vector<OocSortSink::KeySpec> keys{
      OocSortSink::KeySpec{.expression = neg_k, .ascending = false}};

  auto binding = std::make_shared<DeferredPipelineSource>("SortOut");
  auto sort_sink = std::make_shared<OocSortSink>(keys, schema, /*limit=*/10,
                                                 /*offset=*/5, "TopN");

  PipelineGraph g;
  g.output_schema = schema;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "SortStage",
      .source = std::make_shared<RowVectorSource>(std::move(input)),
      .operators = {},
      .sink = sort_sink,
      .output_binding = binding,
  });
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Root",
      .source = binding,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> out = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
  ASSERT_EQ(out.size(), 10U);
  for (size_t i = 0; i < 10; ++i) {
    EXPECT_EQ(out[i][0].AsInt64(), static_cast<int64_t>(5 + i));
  }
}

TEST(PipelineP3aTest, OocSortSinkSizesComputedKeysFromChunkNotEmptySchema) {
  OpBudgetOverrideGuard guard(64ULL << 10);

  // input_schema_ is empty while the source still emits two-column chunks:
  // computed-key and Top-N seq column indices must be sized from the actual
  // chunk width, not the declared (empty) schema.
  Schema empty_schema("empty", {});
  Schema out_schema("out", {Column("k", ValueType::kInt64),
                            Column("pad", ValueType::kVarChar)});
  std::vector<Row> input;
  for (int64_t v : {9, 8, 7, 6, 5}) {
    input.push_back(Row({Value(v), Value(std::string("p"))}));
  }

  // Constant computed key: every row ties on the primary key, so the
  // appended seq column alone decides the bounded Top-N selection.
  std::vector<OocSortSink::KeySpec> keys{OocSortSink::KeySpec{
      .expression = ConstantValueExp(Value(int64_t{7})), .ascending = true}};
  auto sort_sink =
      std::make_shared<OocSortSink>(keys, empty_schema, /*limit=*/3,
                                    /*offset=*/0, "TopN");

  auto binding = std::make_shared<DeferredPipelineSource>("SortOut");
  PipelineGraph g;
  g.output_schema = out_schema;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "SortStage",
      .source = std::make_shared<RowVectorSource>(std::move(input)),
      .operators = {},
      .sink = sort_sink,
      .output_binding = binding,
  });
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Root",
      .source = binding,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> out = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
  ASSERT_EQ(out.size(), 3U);
  // seq tiebreak keeps the first three arrival rows (k = 9,8,7); a sorter
  // key mis-indexed at payload_cols_=0 would instead order by column 0.
  EXPECT_EQ(out[0][0].AsInt64(), 9);
  EXPECT_EQ(out[1][0].AsInt64(), 8);
  EXPECT_EQ(out[2][0].AsInt64(), 7);
}

TEST(PipelineP3aTest, OocSortSinkValidatesSlotsAndWidthsAgainstChunks) {
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocSortSink sink({{.expression = ColumnValueExp("k"), .column_slot = 0}},
                   Schema{});
  ASSERT_SUCCESS(sink.Init(&ctx, 1));

  DataChunk input;
  input.Append(Row({Value(2)}));
  input.Append(Row({Value(1)}));
  ASSERT_SUCCESS(sink.Consume(&ctx, 0, input));

  DataChunk wrong_width;
  wrong_width.Append(Row({Value(3), Value(4)}));
  EXPECT_EQ(sink.Consume(&ctx, 0, wrong_width), Status::kInvalidArgument);

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(source->Open(&ctx));
  DataChunk output;
  auto produced = source->NextBatch(&ctx, &output, 10);
  ASSERT_TRUE(produced.HasValue());
  ASSERT_TRUE(produced.Value());
  ASSERT_EQ(output.Size(), 2U);
  EXPECT_EQ(output.RowAt(0), Row({Value(1)}));
  EXPECT_EQ(output.RowAt(1), Row({Value(2)}));
}

TEST(PipelineP3aTest, BufferedIntSortGathersPayloadInStableOrder) {
  const Schema schema("t", {Column("key", ValueType::kInt64),
                            Column("payload", ValueType::kVarChar)});
  DataChunk first(schema);
  first.Append(Row({Value(2), Value("first two")}));
  first.Append(Row({Value(), Value("null")}));
  DataChunk second(schema);
  second.Append(Row({Value(2), Value("second two")}));
  second.Append(Row({Value(-1), Value("negative")}));
  const std::vector<Row> expected = {
      Row({Value("negative")}), Row({Value("first two")}),
      Row({Value("second two")}), Row({Value("null")})};

  for (const bool request_spill : {false, true}) {
    SCOPED_TRACE(request_spill);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocSortSink sink(
        {{.expression = ColumnValueExp("key"), .nulls_first = false}}, schema,
        std::nullopt, 0, "BufferedSort");
    sink.SetOutputProjection({1}, Schema("t", {schema.GetColumn(1)}));
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    ASSERT_SUCCESS(sink.Consume(&ctx, 0, first));
    if (request_spill) {
      ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
    }
    ASSERT_SUCCESS(sink.Consume(&ctx, 0, second));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(source->Open(&ctx));
    DataChunk output;
    std::vector<Row> actual;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, produced,
                            source->NextBatch(&ctx, &output, 2));
      if (!produced) {
        break;
      }
      ASSERT_LE(output.Size(), 2U);
      for (size_t i = 0; i < output.Size(); ++i) {
        actual.push_back(output.RowAt(i));
      }
    }

    EXPECT_EQ(actual, expected);
    EXPECT_EQ(source->Describe().find("columnar INT64") != std::string::npos,
              !request_spill);
  }
}

TEST(PipelineP3aTest, OocGroupAggSinkSpillsCombinableDistinctAndHandlesSkew) {
  OpBudgetOverrideGuard guard(64ULL << 10);

  Schema schema("g",
                {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
                 Column("pad", ValueType::kVarChar)});
  // Empty scalar aggregate must produce 1 row: (0, NULL).
  {
    auto c_agg = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                       nullptr, false);
    auto s_agg = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("v"), false);
    Schema out_s("out", {Column("c", ValueType::kInt64),
                         Column("s", ValueType::kInt64)});
    auto agg_sink = std::make_shared<OocGroupAggSink>(
        schema, std::vector<Expression>{},
        std::vector<const AggregateExpression*>{c_agg.get(), s_agg.get()},
        out_s);
    PipelineGraph g;
    g.output_schema = out_s;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "EmptyScalarAgg",
        .source = std::make_shared<EmptyPipelineSource>(),
        .operators = {},
        .sink = agg_sink,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0][0].AsInt64(), 0);
    EXPECT_TRUE(out[0][1].IsNull());
  }

  // High-cardinality combinable GROUP BY (COUNT, SUM) + heavy skew!
  {
    constexpr int kRows = 6000;
    std::vector<Row> input;
    input.reserve(kRows);
    const std::string pad(100, 'A');
    std::unordered_map<int64_t, int64_t> expected_sum;
    std::unordered_map<int64_t, int64_t> expected_cnt;
    for (int i = 0; i < kRows; ++i) {
      // 70% key = 999 (skew), 30% distinct keys in 7..5999 (1800 keys, exceeds
      // 64KiB).
      const int64_t k = (i % 10 < 7) ? 999 : i;
      const int64_t val = i % 50;
      input.push_back(Row({Value(k), Value(val), Value(std::string(pad))}));
      expected_sum[k] += val;
      ++expected_cnt[k];
    }

    auto cnt = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                     nullptr, false);
    auto sum = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("v"), false);
    Schema out_s("out", {Column("k", ValueType::kInt64),
                         Column("cnt", ValueType::kInt64),
                         Column("sum", ValueType::kInt64)});
    auto agg_sink = std::make_shared<OocGroupAggSink>(
        schema, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<const AggregateExpression*>{cnt.get(), sum.get()}, out_s);
    PipelineGraph g;
    g.output_schema = out_s;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "SpillCombinableGroupAgg",
        .source = std::make_shared<RowVectorSource>(std::move(input)),
        .operators = {},
        .sink = agg_sink,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    ASSERT_EQ(out.size(), expected_cnt.size());
    for (const Row& r : out) {
      const int64_t k = r[0].AsInt64();
      EXPECT_EQ(r[1].AsInt64(), expected_cnt.at(k));
      EXPECT_EQ(r[2].AsInt64(), expected_sum.at(k));
    }
    EXPECT_GT(exec.Metrics().ooc.spill_bytes, 0U);
  }

  // Non-combinable COUNT(DISTINCT v) spilling + skewed group sorted fallback.
  {
    constexpr int kRows = 2500;
    std::vector<Row> input;
    input.reserve(kRows);
    const std::string pad(120, 'D');
    for (int i = 0; i < kRows; ++i) {
      // 80% in heavy key 7 with values i % 37.
      const int64_t k = (i % 5 != 0) ? 7 : i;
      const int64_t v = (k == 7) ? (i % 37) : (i % 3);
      input.push_back(Row({Value(k), Value(v), Value(std::string(pad))}));
    }
    auto cd = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp("v"), /*distinct=*/true);
    Schema out_s("out", {Column("k", ValueType::kInt64),
                         Column("cd", ValueType::kInt64)});
    auto agg_sink = std::make_shared<OocGroupAggSink>(
        schema, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<const AggregateExpression*>{cd.get()}, out_s);
    PipelineGraph g;
    g.output_schema = out_s;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "CountDistinctSkewAgg",
        .source = std::make_shared<RowVectorSource>(std::move(input)),
        .operators = {},
        .sink = agg_sink,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    std::unordered_map<int64_t, int64_t> got;
    for (const Row& r : out) {
      got[r[0].AsInt64()] = r[1].AsInt64();
    }
    EXPECT_EQ(got.at(7), 37);
    EXPECT_EQ(got.size(), 501U);  // group 7 + 500 distinct non-heavy keys
    EXPECT_GT(exec.Metrics().ooc.skew_fallbacks, 0U);
  }
}

TEST(PipelineP3aTest, FilteredHashProbeSwitchKeepsOrderAndDuplicateChains) {
  const auto direct =
      JitInt64Kernels::CompileFilterHashProbe(BinaryOperation::kGreaterThan);
  const auto compact =
      JitInt64Kernels::CompileFilter(BinaryOperation::kGreaterThan);
  const Schema probe_schema("p", {Column("key", ValueType::kInt64),
                                  Column("keep", ValueType::kInt64)});
  const Schema build_schema("b", {Column("key", ValueType::kInt64),
                                  Column("tag", ValueType::kInt64)});
  const Schema projected_schema("pp", {Column("keep", ValueType::kInt64),
                                       Column("key", ValueType::kInt64)});
  const Expression compare =
      BinaryExpressionExp(ColumnValueExp("keep"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0})));
  const Expression filter = BinaryExpressionExp(
      compare, BinaryOperation::kAnd,
      UnaryExpressionExp(ColumnValueExp("key"), UnaryOperation::kIsNotNull));
  OocHashJoinSpec spec;
  spec.left_schema = projected_schema;
  spec.right_schema = build_schema;
  spec.left_cols = {1};
  spec.right_cols = {0};
  spec.dynamic_filter = true;
  auto join = std::make_shared<OocHashJoinContext>(std::move(spec));

  std::vector<Row> build;
  build.emplace_back(Row({Value(7), Value(101)}));
  build.emplace_back(Row({Value(7), Value(102)}));
  for (int64_t i = 20; i < 150; ++i) {
    build.emplace_back(Row({Value(i), Value(-i)}));
  }

  constexpr int64_t kMiss = 10000;
  std::vector<DataChunk> chunks;
  for (size_t i = 0; i < 66; ++i) {
    DataChunk batch;
    batch.Reset(probe_schema, 1024);
    for (size_t row = 0; row < 1024; ++row) {
      batch.Append(Row({Value(kMiss), Value(row == 0 ? 1 : 0)}));
    }
    chunks.push_back(std::move(batch));
  }
  DataChunk sparse;
  sparse.Reset(probe_schema, 13);
  for (size_t row = 0; row < 13; ++row) {
    const bool hit = row == 1 || row == 5 || row == 12;
    sparse.Append(Row({Value(hit ? 7 : kMiss), Value(hit ? 1 : 0)}));
  }
  chunks.push_back(std::move(sparse));
  DataChunk dense;
  dense.Reset(probe_schema, 1024);
  for (size_t row = 0; row < 1024; ++row) {
    dense.Append(Row({Value(row == 15 ? 7 : kMiss), Value(2)}));
  }
  chunks.push_back(std::move(dense));
  DataChunk nullable;
  nullable.Reset(probe_schema, 3);
  nullable.Append(Row({Value(7), Value()}));
  nullable.Append(Row({Value(), Value(3)}));
  nullable.Append(Row({Value(7), Value(3)}));
  chunks.push_back(std::move(nullable));

  auto probe_source = std::make_shared<OocAdaptiveHashProbeSource>(
      join, std::make_shared<ChunkVectorSource>(std::move(chunks), "Probe"),
      std::vector<std::shared_ptr<PipelineOperator>>{
          std::make_shared<FilterOp>(filter, probe_schema),
          std::make_shared<ProjectOp>(
              std::vector<NamedExpression>{{"keep", ColumnValueExp("keep")},
                                           {"key", ColumnValueExp("key")}},
              probe_schema),
          std::make_shared<RenameOp>("p", "pp")});
  PipelineGraph graph;
  graph.output_schema = projected_schema + build_schema;
  graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Build",
      .source = std::make_shared<RowVectorSource>(std::move(build)),
      .operators = {},
      .sink = std::make_shared<OocHashBuildSink>(join),
      .output_binding = nullptr,
  });
  graph.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Probe",
      .source = probe_source,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor executor(nullptr, std::move(graph));
  const auto rows = DrainExecutor(&executor);
  ASSERT_TRUE(executor.GetStatus().ok()) << executor.GetStatus();
  ASSERT_EQ(rows.size(), 10U);
  EXPECT_EQ(join->dynamic_filter_probe_rows, 1094U);
  EXPECT_EQ(join->dynamic_filter_rejected, 1089U);
  constexpr std::array<int64_t, 5> kProbeTags{1, 1, 1, 2, 3};
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(rows[i][0].AsInt64(), kProbeTags[i / 2]);
    EXPECT_EQ(rows[i][1].AsInt64(), 7);
    EXPECT_EQ(rows[i][3].AsInt64(), 101 + static_cast<int64_t>(i % 2));
  }
  if (direct && compact &&
      ::tinylamb::platform::GetEnv("TINYLAMB_FILTER_HASH_PROBE") == nullptr) {
    std::ostringstream explain;
    probe_source->DumpExplain(explain, 0);
    EXPECT_NE(explain.str().find(
                  "FilteredHashProbe direct_batches=3 compact_batches=1"),
              std::string::npos)
        << explain.str();
  }
}

TEST(PipelineP3aTest, OocGroupAggSinkSpillsSharedChildMultiDistinctInO1Ram) {
  // Multiple DISTINCT aggregates sharing the same child expression
  // (e.g. COUNT(DISTINCT v), SUM(DISTINCT v), AVG(DISTINCT v)) plus a
  // non-distinct sibling must use the O(1)-RAM sorted skew fallback instead of
  // failing with TooBigData under a tight 16 KiB operator budget.
  const Schema in_schema("t", {Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out",
      {Column("cd", ValueType::kInt64), Column("sd", ValueType::kInt64),
       Column("ad", ValueType::kDouble), Column("cnt", ValueType::kInt64)});
  std::vector<Expression> aggs = {
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("v"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kCount, Expression()),
  };
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(16384, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  OocGroupAggSink sink(in_schema, {}, std::move(aggs), out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  constexpr int64_t kDistinctVals = 400;
  for (int rep = 0; rep < 3; ++rep) {
    DataChunk chunk;
    chunk.Initialize(in_schema, kDistinctVals);
    for (int64_t v = 1; v <= kDistinctVals; ++v) {
      chunk.Append(Row({Value(v)}));
    }
    ASSERT_SUCCESS(sink.Consume(&ctx, 0, chunk));
  }
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(out_src->Open(&ctx));
  std::vector<Row> rows;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, out_src->NextBatch(&ctx, &out_chunk, 64));
    if (!has) {
      break;
    }
    for (size_t r = 0; r < out_chunk.Size(); ++r) {
      rows.push_back(out_chunk.RowAt(r));
    }
  }
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].AsInt64(), kDistinctVals);
  EXPECT_EQ(rows[0][1].AsInt64(), kDistinctVals * (kDistinctVals + 1) / 2);
  EXPECT_DOUBLE_EQ(rows[0][2].AsDouble(),
                   static_cast<double>(kDistinctVals + 1) / 2.0);
  EXPECT_EQ(rows[0][3].AsInt64(), kDistinctVals * 3);
}

TEST(PipelineP3aTest, OocGroupAggSinkSpillsGroupedMultiDistinctInO1Ram) {
  const Schema in_schema(
      "t", {Column("g", ValueType::kInt64), Column("t", ValueType::kVarChar),
            Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out",
      {Column("g", ValueType::kInt64), Column("ct", ValueType::kInt64),
       Column("sv", ValueType::kInt64), Column("mv", ValueType::kInt64)});
  std::vector<Expression> group_keys = {ColumnValueExp("g")};
  std::vector<Expression> aggs = {
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("t"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v"),
                             /*distinct=*/false),
  };
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(16384, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  OocGroupAggSink sink(in_schema, std::move(group_keys), std::move(aggs),
                       out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));

  constexpr int64_t kDistinctPerGroup = 350;
  for (int rep = 0; rep < 2; ++rep) {
    DataChunk chunk;
    chunk.Initialize(in_schema, (kDistinctPerGroup * 2) + 1);
    for (int64_t g = 1; g <= 2; ++g) {
      for (int64_t i = 1; i <= kDistinctPerGroup; ++i) {
        chunk.Append(Row({Value(g), Value("str_" + std::to_string(i)),
                          Value((g * 1000) + i)}));
      }
    }
    chunk.Append(Row({Value(int64_t{3}), Value(), Value()}));
    ASSERT_SUCCESS(sink.Consume(&ctx, 0, chunk));
  }

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(out_src->Open(&ctx));
  std::vector<Row> rows;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, out_src->NextBatch(&ctx, &out_chunk, 64));
    if (!has) {
      break;
    }
    for (size_t r = 0; r < out_chunk.Size(); ++r) {
      rows.push_back(out_chunk.RowAt(r));
    }
  }

  std::ranges::sort(rows, [](const Row& a, const Row& b) {
    return a[0].AsInt64() < b[0].AsInt64();
  });
  ASSERT_EQ(rows.size(), 3U);
  for (int64_t g = 1; g <= 2; ++g) {
    const Row& r = rows[static_cast<size_t>(g - 1)];
    EXPECT_EQ(r[0].AsInt64(), g);
    EXPECT_EQ(r[1].AsInt64(), kDistinctPerGroup);
    const int64_t want_sum = (kDistinctPerGroup * g * 1000) +
                             (kDistinctPerGroup * (kDistinctPerGroup + 1) / 2);
    EXPECT_EQ(r[2].AsInt64(), want_sum);
    EXPECT_EQ(r[3].AsInt64(), (g * 1000) + kDistinctPerGroup);
  }
  EXPECT_EQ(rows[2][0].AsInt64(), 3);
  EXPECT_EQ(rows[2][1].AsInt64(), 0);
  EXPECT_TRUE(rows[2][2].IsNull());
  EXPECT_TRUE(rows[2][3].IsNull());
}

TEST(PipelineP3aTest, OocGroupAggSinkSpillsGroupedMultiDistinctAllNullGroup) {
  const Schema in_schema(
      "t", {Column("g", ValueType::kInt64), Column("t", ValueType::kVarChar),
            Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out", {Column("g", ValueType::kInt64), Column("ct", ValueType::kInt64),
              Column("sv", ValueType::kInt64)});
  std::vector<Expression> group_keys = {ColumnValueExp("g")};
  std::vector<Expression> aggs = {
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("t"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"),
                             /*distinct=*/true),
  };
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(16384, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  OocGroupAggSink sink(in_schema, std::move(group_keys), std::move(aggs),
                       out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));

  constexpr int64_t kDistinctVals = 400;
  DataChunk chunk;
  chunk.Initialize(in_schema, kDistinctVals + 2);
  for (int64_t i = 1; i <= kDistinctVals; ++i) {
    chunk.Append(Row(
        {Value(int64_t{1}), Value("payload_" + std::to_string(i)), Value(i)}));
  }
  chunk.Append(Row({Value(int64_t{2}), Value(), Value()}));
  chunk.Append(Row({Value(int64_t{2}), Value(), Value()}));
  ASSERT_SUCCESS(sink.Consume(&ctx, 0, chunk));

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(out_src->Open(&ctx));
  std::vector<Row> rows;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, out_src->NextBatch(&ctx, &out_chunk, 64));
    if (!has) {
      break;
    }
    for (size_t r = 0; r < out_chunk.Size(); ++r) {
      rows.push_back(out_chunk.RowAt(r));
    }
  }

  std::ranges::sort(rows, [](const Row& a, const Row& b) {
    return a[0].AsInt64() < b[0].AsInt64();
  });
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0].AsInt64(), 1);
  EXPECT_EQ(rows[0][1].AsInt64(), kDistinctVals);
  EXPECT_EQ(rows[0][2].AsInt64(), kDistinctVals * (kDistinctVals + 1) / 2);
  EXPECT_EQ(rows[1][0].AsInt64(), 2);
  EXPECT_EQ(rows[1][1].AsInt64(), 0);
  EXPECT_TRUE(rows[1][2].IsNull());
}

TEST(PipelineP3aTest,
     OocGroupAggSinkSpilledDumpExplainReportsDeferredBeforeDrainAndCountAfter) {
  const Schema in_schema(
      "t", {Column("g", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema("out", {Column("g", ValueType::kInt64),
                                  Column("cnt", ValueType::kInt64)});
  std::vector<Expression> group_keys = {ColumnValueExp("g")};
  std::vector<Expression> aggs = {
      AggregateExpressionExp(AggregationType::kCount, Expression()),
  };
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  const ScopeExit reset_spill(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(1 << 20, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  OocGroupAggSink sink(in_schema, std::move(group_keys), std::move(aggs),
                       out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  for (int rep = 0; rep < 3; ++rep) {
    DataChunk chunk;
    chunk.Initialize(in_schema, 500);
    for (int64_t i = 0; i < 500; ++i) {
      chunk.Append(Row({Value(i % 7), Value(i)}));
    }
    ASSERT_SUCCESS(sink.Consume(&ctx, 0, chunk));
  }

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  std::ostringstream pre_drain;
  sink.DumpExplain(pre_drain, 0);

  EXPECT_NE(pre_drain.str().find("(groups=deferred, input_rows=1500)"),
            std::string::npos)
      << pre_drain.str();
  EXPECT_EQ(pre_drain.str().find("(groups=0,"), std::string::npos)
      << pre_drain.str();

  ASSERT_SUCCESS(out_src->Open(&ctx));
  size_t total_rows = 0;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has, out_src->NextBatch(&ctx, &out_chunk, 64));
    if (!has) {
      break;
    }
    total_rows += out_chunk.Size();
  }
  EXPECT_EQ(total_rows, 7U);

  std::ostringstream post_drain;
  sink.DumpExplain(post_drain, 0);

  EXPECT_NE(post_drain.str().find("(groups=7, input_rows=1500)"),
            std::string::npos)
      << post_drain.str();
}

TEST(PipelineP3aTest, SinklessQueryTakesZeroGrantAndRunsWhenPoolExhausted) {
  auto db_or = Database::Create("p3a_sinkless_" + RandomString());
  ASSERT_TRUE(db_or.HasValue());
  auto db = db_or.MoveValue();
  Schema sc("t", {Column("a", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, sc).HasValue());
    Table tbl = db->GetTable(ctx, "t").MoveValue();
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{4} << 20);
  const size_t query_ceiling =
      budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  ASSERT_GT(query_ceiling, 0U);
  // Exhaust the entire query pool so any grant-requiring query would queue.
  ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kQuery, query_ceiling));

  TransactionContext ctx = db->BeginContext();
  Table scan_tbl = db->GetTable(ctx, "t").MoveValue();
  Plan scan_plan = std::make_shared<FullScanPlan>(
      scan_tbl, TableStatistics(scan_tbl.GetSchema()));
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(scan_plan, ctx));

  EXPECT_EQ(graph.estimated_grant_bytes, 0U);
  EXPECT_EQ(graph.min_grant_bytes, 0U);

  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk chunk;
  size_t total_rows = 0;
  while (exec.NextBatch(&chunk) > 0) {
    total_rows += chunk.Size();
  }
  EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(total_rows, 16U);

  budget.Release(MemoryPoolKind::kQuery, query_ceiling);
  budget.ResetForTest(0);
}

TEST(PipelineP3aTest, ParallelBlockingSinksMatchSerialInMemoryAndSpill) {
  auto make_rows = [](size_t count) {
    std::vector<Row> rows;
    rows.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      const auto k = static_cast<int64_t>((i * 37 + 13) % 97);
      const auto v = static_cast<int64_t>(i % 500);
      rows.emplace_back(std::vector<Value>{
          Value(k), Value(v), Value("s_" + std::to_string(k % 19))});
    }
    return rows;
  };
  auto make_chunks = [&](size_t total_rows, size_t batch_size) {
    const std::vector<Row> all = make_rows(total_rows);
    std::vector<DataChunk> chunks;
    for (size_t i = 0; i < all.size(); i += batch_size) {
      DataChunk c;
      const size_t end = std::min(all.size(), i + batch_size);
      for (size_t j = i; j < end; ++j) {
        c.Append(all[j]);
      }
      chunks.push_back(std::move(c));
    }
    return chunks;
  };
  auto canonical_rows = [](const std::vector<Row>& rows) {
    std::vector<std::string> out;
    out.reserve(rows.size());
    for (const Row& r : rows) {
      out.push_back(r.ToString());
    }
    std::sort(out.begin(), out.end());
    return out;
  };

  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});

  const ScopeExit reset_spill(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });

  for (const bool force_spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(force_spill);

    // 1. OocSortSink (with FilterOp + ProjectOp)
    auto run_sort = [&](size_t requested_dop, size_t* seen_workers,
                        size_t* seen_dop) {
      auto src = std::make_shared<ChunkVectorSource>(make_chunks(2400, 64),
                                                     "SortInput");
      Expression pred = BinaryExpressionExp(
          ColumnValueExp("v"), BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(Value(int64_t{50})));
      auto filter = std::make_shared<FilterOp>(pred, schema);
      EXPECT_TRUE(filter->IsParallelSafe());
      std::vector<NamedExpression> proj_exprs;
      proj_exprs.emplace_back("k", ColumnValueExp("k"));
      proj_exprs.emplace_back("v", ColumnValueExp("v"));
      auto project = std::make_shared<ProjectOp>(std::move(proj_exprs), schema);
      EXPECT_TRUE(project->IsParallelSafe());

      Schema proj_schema("p", {Column("k", ValueType::kInt64),
                               Column("v", ValueType::kInt64)});
      auto sink = std::make_shared<OocSortSink>(
          std::vector<OocSortSink::KeySpec>{
              OocSortSink::KeySpec{.expression = ColumnValueExp("k"),
                                   .ascending = true},
              OocSortSink::KeySpec{.expression = ColumnValueExp("v"),
                                   .ascending = false}},
          proj_schema, std::nullopt, 0, "ParallelSort");
      EXPECT_TRUE(sink->SupportsParallelConsume());

      PipelineGraph g;
      g.output_schema = proj_schema;
      g.requested_dop = requested_dop;
      g.estimated_grant_bytes = size_t{16} << 20;
      g.min_grant_bytes = size_t{1} << 20;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "SortStage",
                                       .source = src,
                                       .operators = {filter, project},
                                       .sink = sink,
                                       .output_binding = nullptr});

      PipelineExecutor exec(nullptr, std::move(g));
      std::vector<Row> out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      *seen_workers = sink->WorkerCount();
      *seen_dop = exec.Metrics().effective_dop;
      return out;
    };

    size_t sort_w1 = 0, sort_d1 = 0, sort_w4 = 0, sort_d4 = 0;
    const std::vector<Row> sort_serial = run_sort(1, &sort_w1, &sort_d1);
    const std::vector<Row> sort_parallel = run_sort(4, &sort_w4, &sort_d4);
    EXPECT_EQ(sort_w1, 1U);
    EXPECT_EQ(sort_d1, 1U);
    EXPECT_GE(sort_w4, 2U);
    EXPECT_GE(sort_d4, 2U);
    ASSERT_EQ(sort_serial.size(), sort_parallel.size());
    for (size_t i = 0; i < sort_serial.size(); ++i) {
      EXPECT_EQ(sort_serial[i].ToString(), sort_parallel[i].ToString())
          << "force_spill=" << force_spill << " idx=" << i;
    }

    // 2. OocDistinctSink
    auto run_distinct = [&](size_t requested_dop, size_t* seen_workers,
                            size_t* seen_dop) {
      auto src = std::make_shared<ChunkVectorSource>(make_chunks(2400, 64),
                                                     "DistinctInput");
      auto sink = std::make_shared<OocDistinctSink>(
          schema, std::vector<slot_t>{0, 2}, "ParallelDistinct");
      EXPECT_TRUE(sink->SupportsParallelConsume());

      PipelineGraph g;
      g.output_schema = schema;
      g.requested_dop = requested_dop;
      g.estimated_grant_bytes = size_t{16} << 20;
      g.min_grant_bytes = size_t{1} << 20;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "DistinctStage",
                                       .source = src,
                                       .operators = {},
                                       .sink = sink,
                                       .output_binding = nullptr});

      PipelineExecutor exec(nullptr, std::move(g));
      std::vector<Row> out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      *seen_workers = sink->WorkerCount();
      *seen_dop = exec.Metrics().effective_dop;
      return out;
    };

    size_t dist_w1 = 0, dist_d1 = 0, dist_w4 = 0, dist_d4 = 0;
    const std::vector<Row> dist_serial = run_distinct(1, &dist_w1, &dist_d1);
    const std::vector<Row> dist_parallel = run_distinct(4, &dist_w4, &dist_d4);
    EXPECT_GE(dist_w4, 2U);
    EXPECT_GE(dist_d4, 2U);
    // Distinct keys (k, s) must match 1-to-1 regardless of worker order.
    auto extract_ks = [](const std::vector<Row>& rows) {
      std::vector<std::string> out;
      out.reserve(rows.size());
      for (const Row& r : rows) {
        out.push_back(r[0].AsString() + "|" + r[2].AsString());
      }
      std::sort(out.begin(), out.end());
      return out;
    };
    EXPECT_EQ(extract_ks(dist_serial), extract_ks(dist_parallel))
        << "force_spill=" << force_spill;

    // 3. OocGroupAggSink
    auto run_group_agg = [&](size_t requested_dop, size_t* seen_workers,
                             size_t* seen_dop) {
      auto src = std::make_shared<ChunkVectorSource>(make_chunks(2400, 64),
                                                     "GroupAggInput");
      Schema out_schema("g", {Column("k", ValueType::kInt64),
                              Column("cnt", ValueType::kInt64),
                              Column("sum_v", ValueType::kInt64)});
      auto sink = std::make_shared<OocGroupAggSink>(
          schema, std::vector<Expression>{ColumnValueExp("k")},
          std::vector<Expression>{
              AggregateExpressionExp(AggregationType::kCount,
                                     ColumnValueExp("*")),
              AggregateExpressionExp(AggregationType::kSum,
                                     ColumnValueExp("v"))},
          out_schema, "ParallelGroupAgg");
      EXPECT_TRUE(sink->SupportsParallelConsume());

      PipelineGraph g;
      g.output_schema = out_schema;
      g.requested_dop = requested_dop;
      g.estimated_grant_bytes = size_t{16} << 20;
      g.min_grant_bytes = size_t{1} << 20;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "GroupAggStage",
                                       .source = src,
                                       .operators = {},
                                       .sink = sink,
                                       .output_binding = nullptr});

      PipelineExecutor exec(nullptr, std::move(g));
      std::vector<Row> out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      *seen_workers = sink->WorkerCount();
      *seen_dop = exec.Metrics().effective_dop;
      return out;
    };

    size_t agg_w1 = 0, agg_d1 = 0, agg_w4 = 0, agg_d4 = 0;
    const std::vector<Row> agg_serial = run_group_agg(1, &agg_w1, &agg_d1);
    const std::vector<Row> agg_parallel = run_group_agg(4, &agg_w4, &agg_d4);
    EXPECT_GE(agg_w4, 2U);
    EXPECT_GE(agg_d4, 2U);
    EXPECT_EQ(canonical_rows(agg_serial), canonical_rows(agg_parallel))
        << "force_spill=" << force_spill;

    // 4. OocHashBuildSink + OocAdaptiveHashProbeSource
    auto run_hash_join = [&](size_t requested_dop, size_t* seen_workers,
                             size_t* seen_dop) {
      Schema left_s("l", {Column("lk", ValueType::kInt64),
                          Column("lv", ValueType::kInt64)});
      Schema right_s("r", {Column("rk", ValueType::kInt64),
                           Column("rv", ValueType::kInt64)});
      std::vector<DataChunk> build_chunks;
      for (int64_t base = 0; base < 1600; base += 64) {
        DataChunk c;
        for (int64_t i = base; i < base + 64; ++i) {
          c.Append(Row({Value(i % 200), Value(i)}));
        }
        build_chunks.push_back(std::move(c));
      }
      std::vector<DataChunk> probe_chunks;
      for (int64_t base = 0; base < 400; base += 64) {
        DataChunk c;
        for (int64_t i = base; i < std::min<int64_t>(400, base + 64); ++i) {
          c.Append(Row({Value(i % 250), Value(i * 10)}));
        }
        probe_chunks.push_back(std::move(c));
      }

      OocHashJoinSpec spec;
      spec.left_cols = {0};
      spec.right_cols = {0};
      spec.left_schema = left_s;
      spec.right_schema = right_s;
      spec.kind = JoinKind::kInner;
      spec.build_left = false;
      spec.dynamic_filter = true;

      auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
      auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "Build");
      EXPECT_TRUE(build_sink->SupportsParallelConsume());
      auto build_src = std::make_shared<ChunkVectorSource>(
          std::move(build_chunks), "BuildInput");
      auto probe_src = std::make_shared<ChunkVectorSource>(
          std::move(probe_chunks), "ProbeInput");
      auto join_src = std::make_shared<OocAdaptiveHashProbeSource>(
          jctx, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{},
          "HashJoin");

      PipelineGraph g;
      g.output_schema = Schema(
          "j",
          {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64),
           Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
      g.requested_dop = requested_dop;
      g.estimated_grant_bytes = size_t{16} << 20;
      g.min_grant_bytes = size_t{1} << 20;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "HashBuild",
                                       .source = build_src,
                                       .operators = {},
                                       .sink = build_sink,
                                       .output_binding = nullptr});
      g.stages.push_back(PipelineStage{.id = 1,
                                       .name = "HashProbe",
                                       .source = join_src,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});

      PipelineExecutor exec(nullptr, std::move(g));
      std::vector<Row> out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      *seen_workers = build_sink->WorkerCount();
      *seen_dop = exec.Metrics().effective_dop;
      return out;
    };

    size_t hj_w1 = 0, hj_d1 = 0, hj_w4 = 0, hj_d4 = 0;
    const std::vector<Row> hj_serial = run_hash_join(1, &hj_w1, &hj_d1);
    const std::vector<Row> hj_parallel = run_hash_join(4, &hj_w4, &hj_d4);
    EXPECT_GE(hj_w4, 2U);
    EXPECT_GE(hj_d4, 2U);
    EXPECT_EQ(canonical_rows(hj_serial), canonical_rows(hj_parallel))
        << "force_spill=" << force_spill;
  }
}

TEST(PipelineP3aTest, ParallelBlockingStageStaysSerialForDistinctOnAndLimitOp) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto make_chunks = []() {
    std::vector<DataChunk> chunks;
    for (int64_t b = 0; b < 512; b += 64) {
      DataChunk c;
      for (int64_t i = b; i < b + 64; ++i) {
        c.Append(Row({Value(i % 10), Value(i)}));
      }
      chunks.push_back(std::move(c));
    }
    return chunks;
  };

  // DISTINCT ON depends on input order -> must stay at dop=1.
  {
    auto src = std::make_shared<ChunkVectorSource>(make_chunks(), "Input");
    auto sink = std::make_shared<OocDistinctSink>(
        schema, std::vector<slot_t>{}, "DistinctOn",
        std::vector<Expression>{ColumnValueExp("k")});
    EXPECT_FALSE(sink->SupportsParallelConsume());

    PipelineGraph g;
    g.output_schema = schema;
    g.requested_dop = 4;
    g.estimated_grant_bytes = size_t{16} << 20;
    g.min_grant_bytes = size_t{1} << 20;
    g.stages.push_back(PipelineStage{.id = 0,
                                     .name = "DistinctOnStage",
                                     .source = src,
                                     .operators = {},
                                     .sink = sink,
                                     .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.size(), 10U);
    EXPECT_EQ(sink->WorkerCount(), 1U);
    EXPECT_EQ(exec.Metrics().effective_dop, 1U);
  }

  // Stateful LimitOp in stage operators -> must stay at dop=1 even with a
  // parallel-capable OocSortSink.
  {
    auto src = std::make_shared<ChunkVectorSource>(make_chunks(), "Input");
    auto limit_op = std::make_shared<LimitOp>(25, 5, true);
    EXPECT_FALSE(limit_op->IsParallelSafe());
    auto sink = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{OocSortSink::KeySpec{
            .expression = ColumnValueExp("v"), .ascending = true}},
        schema, std::nullopt, 0, "SortAfterLimit");
    EXPECT_TRUE(sink->SupportsParallelConsume());

    PipelineGraph g;
    g.output_schema = schema;
    g.requested_dop = 4;
    g.estimated_grant_bytes = size_t{16} << 20;
    g.min_grant_bytes = size_t{1} << 20;
    g.stages.push_back(PipelineStage{.id = 0,
                                     .name = "LimitSortStage",
                                     .source = src,
                                     .operators = {limit_op},
                                     .sink = sink,
                                     .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    ASSERT_EQ(out.size(), 25U);
    EXPECT_EQ(out.front()[1].AsInt64(), 5);
    EXPECT_EQ(out.back()[1].AsInt64(), 29);
    EXPECT_EQ(sink->WorkerCount(), 1U);
    EXPECT_EQ(exec.Metrics().effective_dop, 1U);
  }
}

TEST(PipelineP3aTest,
     OocGroupAggSinkUngroupedDoubleSumAvgMatchesSequentialOrder) {
  const Schema in_schema("t", {Column("x", ValueType::kDouble)});
  const Schema out_schema("out", {Column("s", ValueType::kDouble),
                                  Column("a", ValueType::kDouble)});

  auto run_chunk = [&](const DataChunk& chunk) -> Row {
    std::vector<Expression> aggs = {
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x")),
        AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("x")),
    };
    auto grant_or =
        QueryMemoryCoordinator::Global().AcquireGrant(1ULL << 20, 0);
    EXPECT_TRUE(grant_or.HasValue());
    PipelineContext ctx(nullptr, grant_or.MoveValue(), 1);
    OocGroupAggSink sink(in_schema, {}, std::move(aggs), out_schema);
    EXPECT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
    EXPECT_EQ(sink.Consume(&ctx, 0, chunk), Status::kSuccess);
    auto src_or = sink.Finalize(&ctx);
    EXPECT_TRUE(src_or.HasValue());
    auto src = src_or.MoveValue();
    EXPECT_EQ(src->Open(&ctx), Status::kSuccess);
    DataChunk out_chunk;
    auto has_or = src->NextBatch(&ctx, &out_chunk, 16);
    EXPECT_TRUE(has_or.HasValue());
    EXPECT_TRUE(has_or.Value());
    EXPECT_EQ(out_chunk.Size(), 1U);
    return out_chunk.RowAt(0);
  };

  DataChunk no_null_chunk;
  no_null_chunk.Initialize(in_schema, 1000);
  for (int i = 0; i < 250; ++i) {
    no_null_chunk.Append(Row({Value(1e16)}));
    no_null_chunk.Append(Row({Value(1.0)}));
    no_null_chunk.Append(Row({Value(-1e16)}));
    no_null_chunk.Append(Row({Value(1.0)}));
  }
  DataChunk with_null_chunk;
  with_null_chunk.Initialize(in_schema, 65);
  for (int i = 0; i < 16; ++i) {
    with_null_chunk.Append(Row({Value(1e16)}));
    with_null_chunk.Append(Row({Value(1.0)}));
    with_null_chunk.Append(Row({Value(-1e16)}));
    with_null_chunk.Append(Row({Value(1.0)}));
  }
  with_null_chunk.Append(Row({Value()}));

  const Row no_null_out = run_chunk(no_null_chunk);
  const Row with_null_out = run_chunk(with_null_chunk);

  EXPECT_DOUBLE_EQ(no_null_out[0].AsDouble(), 1.0);
  EXPECT_DOUBLE_EQ(no_null_out[1].AsDouble(), 0.001);
  EXPECT_DOUBLE_EQ(with_null_out[0].AsDouble(), 1.0);
  EXPECT_DOUBLE_EQ(with_null_out[1].AsDouble(), 1.0 / 64.0);
}

TEST(PipelineP3aTest,
     OocGroupAggSinkSkewDistinctDoublePreservesFirstSeenOrder) {
  const Schema in_schema(
      "t", {Column("g", ValueType::kInt64), Column("x", ValueType::kDouble)});

  {
    const Schema out_schema(
        "out",
        {Column("g", ValueType::kInt64), Column("sx", ValueType::kDouble),
         Column("sdx", ValueType::kDouble), Column("adx", ValueType::kDouble)});
    std::vector<Expression> group_keys = {ColumnValueExp("g")};
    std::vector<Expression> aggs = {
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"),
                               /*distinct=*/false),
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"),
                               /*distinct=*/true),
        AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("x"),
                               /*distinct=*/true),
    };
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(4096, 0));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocGroupAggSink sink(in_schema, std::move(group_keys), std::move(aggs),
                         out_schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk;
    chunk.Initialize(in_schema, 601);
    for (int64_t g = 1; g <= 2; ++g) {
      for (int rep = 0; rep < 100; ++rep) {
        chunk.Append(Row({Value(g), Value(1e16)}));
        chunk.Append(Row({Value(g), Value(-1e16)}));
        chunk.Append(Row({Value(g), Value(1.0)}));
      }
    }
    chunk.Append(Row({Value(int64_t{3}), Value()}));

    ASSERT_SUCCESS(sink.Consume(&ctx, 0, chunk));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(out_src->Open(&ctx));
    std::vector<Row> rows;
    DataChunk out_chunk;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, has,
                            out_src->NextBatch(&ctx, &out_chunk, 64));
      if (!has) {
        break;
      }
      for (size_t r = 0; r < out_chunk.Size(); ++r) {
        rows.push_back(out_chunk.RowAt(r));
      }
    }

    std::ranges::sort(rows, [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    ASSERT_EQ(rows.size(), 3U);
    for (size_t i = 0; i < 2; ++i) {
      EXPECT_EQ(rows[i][0].AsInt64(), static_cast<int64_t>(i + 1));
      EXPECT_DOUBLE_EQ(rows[i][1].AsDouble(), 1.0);
      EXPECT_DOUBLE_EQ(rows[i][2].AsDouble(), 1.0);
      EXPECT_DOUBLE_EQ(rows[i][3].AsDouble(), 1.0 / 3.0);
    }
    EXPECT_EQ(rows[2][0].AsInt64(), 3);
    EXPECT_TRUE(rows[2][1].IsNull());
    EXPECT_TRUE(rows[2][2].IsNull());
    EXPECT_TRUE(rows[2][3].IsNull());
  }

  {
    const Schema out_schema("out", {Column("sx", ValueType::kDouble),
                                    Column("sdx", ValueType::kDouble),
                                    Column("adx", ValueType::kDouble)});
    std::vector<Expression> aggs = {
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"),
                               /*distinct=*/false),
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"),
                               /*distinct=*/true),
        AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("x"),
                               /*distinct=*/true),
    };
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(4096, 0));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocGroupAggSink sink(in_schema, {}, std::move(aggs), out_schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk;
    chunk.Initialize(in_schema, 300);
    for (int rep = 0; rep < 100; ++rep) {
      chunk.Append(Row({Value(int64_t{1}), Value(1e16)}));
      chunk.Append(Row({Value(int64_t{1}), Value(-1e16)}));
      chunk.Append(Row({Value(int64_t{1}), Value(1.0)}));
    }

    ASSERT_SUCCESS(sink.Consume(&ctx, 0, chunk));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(out_src->Open(&ctx));
    DataChunk out_chunk;
    ASSIGN_OR_ASSERT_FAIL(bool, has, out_src->NextBatch(&ctx, &out_chunk, 16));

    ASSERT_TRUE(has);
    ASSERT_EQ(out_chunk.Size(), 1U);
    EXPECT_DOUBLE_EQ(out_chunk.RowAt(0)[0].AsDouble(), 1.0);
    EXPECT_DOUBLE_EQ(out_chunk.RowAt(0)[1].AsDouble(), 1.0);
    EXPECT_DOUBLE_EQ(out_chunk.RowAt(0)[2].AsDouble(), 1.0 / 3.0);
  }
}

TEST(PipelineP3aTest,
     OocDistinctSinkSpilledCaseInsensitiveColumnDeduplicatesPeers) {
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("t", {ci_col});
  auto ci_val = [](const char* s) {
    return Value(s).WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive));
  };
  DataChunk chunk;
  chunk.Initialize(schema, 6);
  for (const char* s : {"A", "B", "a", "b", "A", "c"}) {
    chunk.Append(Row({ci_val(s)}));
  }

  auto run_distinct = [&](std::vector<slot_t> key_cols,
                          bool preserve_order) -> std::vector<std::string> {
    auto grant_or = QueryMemoryCoordinator::Global().AcquireGrant(64, 0);
    EXPECT_TRUE(grant_or.HasValue());
    PipelineContext ctx(nullptr, grant_or.MoveValue(), 1);
    OocDistinctSink sink(schema, std::move(key_cols), "DistinctCI", {},
                         preserve_order);
    EXPECT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
    EXPECT_EQ(sink.Consume(&ctx, 0, chunk), Status::kSuccess);
    auto src_or = sink.Finalize(&ctx);
    EXPECT_TRUE(src_or.HasValue());
    auto src = src_or.MoveValue();
    EXPECT_EQ(src->Open(&ctx), Status::kSuccess);
    std::vector<std::string> out;
    DataChunk out_chunk;
    while (true) {
      auto has_or = src->NextBatch(&ctx, &out_chunk, 16);
      EXPECT_TRUE(has_or.HasValue());
      if (!has_or.Value()) {
        break;
      }
      for (size_t r = 0; r < out_chunk.Size(); ++r) {
        out.emplace_back(out_chunk.RowAt(r)[0].value.varchar_value);
      }
    }
    return out;
  };

  std::vector<std::string> plain_out = run_distinct({}, false);
  std::vector<std::string> ordered_out = run_distinct({0}, true);

  ASSERT_EQ(plain_out.size(), 3U);
  std::ranges::sort(plain_out);
  EXPECT_EQ(plain_out, (std::vector<std::string>{"A", "B", "c"}));
  EXPECT_EQ(ordered_out, (std::vector<std::string>{"A", "B", "c"}));
}

}  // namespace
}  // namespace tinylamb
