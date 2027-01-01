/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/pipeline_p3b_test.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/set_operation.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/pipeline_state.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/jit.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/named_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/statement.hpp"
#include "expression/tier_c0.hpp"
#include "expression/window_function_expression.hpp"
#include "index/index_schema.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/sql_engine.hpp"
#include "type/collation.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {
using namespace pipeline_p3b_test;
using namespace pipeline_tile_test;

TEST(PipelineP3bTest, ArrayAggKeepsTimestampShapedVarCharAsString) {
  const Value zoned("2024-01-02 12:34:56+00");
  const AggregateExpression agg(AggregationType::kArrayAgg,
                                ColumnValueExp("v"));
  const Schema schema("w", {Column("v", ValueType::kVarChar)});
  relational_detail::AggregateAccumulator values(&agg, &schema);
  relational_detail::AggregateAccumulator nulls(&agg, &schema);
  ASSERT_EQ(values.Add(Value()), Status::kSuccess);
  ASSERT_EQ(values.Add(zoned), Status::kSuccess);
  ASSERT_EQ(nulls.Add(Value()), Status::kSuccess);

  ASSIGN_OR_ASSERT_FAIL(Value, array, values.TryFinish());
  ASSIGN_OR_ASSERT_FAIL(Value, all_null, nulls.TryFinish());

  ASSERT_TRUE(array.IsArray());
  ASSERT_TRUE(all_null.IsArray());
  EXPECT_EQ(array.ArrayElementSqlType(), "STRING");
  EXPECT_EQ(all_null.ArrayElementSqlType(), "STRING");
}

TEST(PipelineP3bTest, ArrayAggRetainsTemporalDomainsThroughWindowSpill) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_array_" + RandomString()));
  auto reader = db->BeginReadOnlyContext();
  const Value zoned("2024-01-02 12:34:56+00");
  const Expression arg = ColumnValueExp("v");
  const AggregateExpression agg(AggregationType::kArrayAgg, arg);
  const auto call =
      MakeWindowCall("ARRAY_AGG", {arg},
                     {{.expression = ColumnValueExp("k"), .ascending = true}},
                     WindowFrameUnit::kRows,
                     {.type = WindowFrameBoundType::kUnboundedPreceding},
                     {.type = WindowFrameBoundType::kCurrentRow}, true);
  const std::vector<NamedExpression> outputs{{"a", call}};
  const int64_t ts_sec = (ParseDateDays("2024-01-02") * kSecondsPerDay) +
                         (12 * 3600) + (34 * 60) + 56;
  const std::vector<std::pair<std::string, Value>> cases{
      {"DATE", Value::DateFromDays(1)},
      {"TIME", Value::TimeFromNanos(((12 * 3600LL) + (34 * 60) + 56) *
                                    kNanosPerSecond)},
      {"DATETIME", Value::Datetime({ts_sec, 0, 0})},
      {"TIMESTAMP", Value::Timestamp({ts_sec, 0, 0})},
      {"INTERVAL",
       Value::Interval({0, 0, (3600LL + (2 * 60) + 3) * kNanosPerSecond})},
      {"STRING", zoned}};
  for (const auto& [name, value] : cases) {
    SCOPED_TRACE(name);
    const auto col = Column::OfRuntimeSqlTypeName(name);
    ASSERT_TRUE(col);
    const Schema schema("w", {Column("k", ValueType::kInt64),
                              col->Projected(ColumnName("", "v")),
                              Column("pad", ValueType::kVarChar)});
    const Schema result =
        schema + Schema("out", {Column("a", ValueType::kArray)});
    std::vector<Row> rows;
    for (int i = 0; i < 32; ++i)
      rows.push_back(
          Row({Value(i), i ? value : Value(), Value(std::string(1024, 'p'))}));

    relational_detail::AggregateAccumulator group(&agg, &schema);
    ASSERT_EQ(group.Add(value), Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(Value, aggregated, group.TryFinish());
    std::vector<Value> frames;
    ASSERT_EQ(relational_detail::ComputeOneWindow(
                  reader, call->AsWindowFunctionCallExpression(), rows, schema,
                  nullptr, {}, &frames),
              Status::kSuccess);
    const TestKnobsGuard budget(16ULL << 10, true);
    auto sink = std::make_shared<OocWindowSink>(schema, result, outputs, false,
                                                true, 16ULL << 10);
    Status status;
    PipelineExecutionMetrics metrics;
    const auto spilled =
        ExecuteSink(result, rows, sink, &status, &metrics, &reader);

    ASSERT_TRUE(aggregated.IsArray());
    EXPECT_EQ(aggregated.ArrayElementSqlType(), name);
    ASSERT_EQ(status, Status::kSuccess);
    ASSERT_EQ(spilled.size(), rows.size());
    ASSERT_EQ(frames.size(), rows.size());
    EXPECT_GT(metrics.ooc.spill_bytes, 0U);
    for (const auto& row : spilled) {
      const size_t k = row[0].AsInt64();
      ASSERT_LT(k, frames.size());
      ASSERT_TRUE(frames[k].IsArray());
      ASSERT_TRUE(row[3].IsArray());
      EXPECT_EQ(frames[k].ArrayElementSqlType(), name);
      EXPECT_EQ(row[3].ArrayElementSqlType(), name);
      EXPECT_EQ(row[3].ArrayElements(), frames[k].ArrayElements());
    }
  }
  ASSERT_EQ(reader.Abort(), Status::kSuccess);
  db->DeleteAll();
}

std::shared_ptr<OocCrossJoinContext> CrossResidual(Expression predicate) {
  auto cross = std::make_shared<OocCrossJoinContext>();
  cross->left_width = cross->right_width = 1;
  cross->left_schema = Schema("l", {Column("x", ValueType::kInt64)});
  cross->right_schema = Schema("r", {Column("y", ValueType::kInt64)});
  cross->combined_schema = cross->left_schema + cross->right_schema;
  cross->output_schema = cross->combined_schema;
  cross->BindResidual(std::move(predicate));
  return cross;
}

TEST(PipelineP3bTest, CrossPairsUseIndependentSelectionsAndOrderedReplay) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  using enum BinaryOperation;
  const auto x = ColumnValueExp("x");
  const auto positive =
      BinaryExpressionExp(x, kGreaterThan, ConstantValueExp(Value(0)));
  const auto root = BinaryExpressionExp(
      FunctionCallExp("sqrt", {ColumnValueExp("y")}), kEquals, x);
  auto cross = CrossResidual(BinaryExpressionExp(positive, kAnd, root));
  ASSERT_TRUE(cross->pair_predicate);
  DataChunk left(cross->left_schema), right(cross->right_schema);
  for (auto v : {Value(2), Value(-1), Value()}) left.Append(Row({v}));
  for (auto v : {Value(-1), Value(4)}) right.Append(Row({v}));
  left.SetSelection(std::array<uint32_t, 4>{1, 0, 2, 0});
  right.SetSelection(std::array<uint32_t, 4>{0, 1, 1, 1});

  TileArena match_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView left_t, right_t;
  ASSERT_EQ(TileViewFromDataChunk(left, match_arena, &left_t),
            Status::kSuccess);
  ASSERT_EQ(TileViewFromDataChunk(right, match_arena, &right_t),
            Status::kSuccess);
  BatchExpression::RowEvaluator evaluator(cross->pair_predicate.get());
  for (uint32_t i = 0; i < left_t.Size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(std::optional<bool>, selected,
                          evaluator.Match(left_t, i, right_t, i));
    ASSIGN_OR_ASSERT_FAIL(std::optional<bool>, rows,
                          evaluator.Match(left.RowAt(i), right.RowAt(i)));
    ASSERT_TRUE(selected.has_value());
    EXPECT_EQ(*selected, i == 1 || i == 3);
    EXPECT_EQ(rows, selected);
  }

  auto reversed = CrossResidual(BinaryExpressionExp(root, kAnd, positive));
  ASSERT_TRUE(reversed->pair_predicate);
  BatchExpression::RowEvaluator strict(reversed->pair_predicate.get());
  EXPECT_EQ(strict.Match(left_t, 0, right_t, 0).GetStatus(),
            Status::kInvalidArgument);
  ASSIGN_OR_ASSERT_FAIL(
      bool, inner, reversed->PairPasses(left.RowAt(0), right.RowAt(0), strict));
  EXPECT_FALSE(inner);
  reversed->kind = JoinKind::kLeftOuter;
  EXPECT_EQ(
      reversed->PairPasses(left.RowAt(0), right.RowAt(0), strict).GetStatus(),
      Status::kInvalidArgument);
}

TEST(PipelineP3bTest, CrossPairBindsBareRightColumnAsStage) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  auto cross = CrossResidual(ColumnValueExp("y"));
  ASSERT_TRUE(cross->pair_predicate);
  ASSERT_TRUE(cross->pair_predicate->UsesStage());
  BatchExpression::RowEvaluator evaluator(cross->pair_predicate.get());
  const Row left({Value(0)});

  ASSIGN_OR_ASSERT_FAIL(std::optional<bool>, hit,
                        evaluator.Match(left, Row({Value(1)})));
  ASSIGN_OR_ASSERT_FAIL(std::optional<bool>, miss,
                        evaluator.Match(left, Row({Value()})));

  EXPECT_EQ(hit, true);
  EXPECT_EQ(miss, false);
}

TEST(PipelineP3bTest, LazyCrossResidualPromotesEachWorkerAfterSelection) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const TestKnobsGuard knobs(4ULL << 20);
  auto cross = CrossResidual(
      BinaryExpressionExp(FunctionCallExp("sqrt", {ColumnValueExp("y")}),
                          BinaryOperation::kEquals, ColumnValueExp("x")));
  DataChunk left(cross->left_schema);
  left.Append(Row({Value(2)}), RowPosition(9, 3));
  constexpr size_t batches = 20;
  std::vector<DataChunk> chunks;
  std::vector<uint32_t> selected(kDefaultVectorSize);
  for (size_t i = 0; i < selected.size(); ++i)
    selected[i] = std::array<uint32_t, 4>{1, 2, 3, 1}[i % 4];
  for (size_t i = 0; i < 2 * batches; ++i) {
    auto& chunk = chunks.emplace_back(cross->right_schema);
    for (const Value& value : {Value(-1), Value(4), Value(), Value(9)})
      chunk.Append(Row({value}));
    chunk.SetSelection(selected);
  }
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 2);
  OocLazyCrossJoinSource join(
      cross,
      {MakeTestTileSource(std::vector<DataChunk>{left}),
       {},
       cross->left_schema},
      {MakeTestTileSource(chunks), {}, cross->right_schema});
  ASSERT_TRUE(join.SupportsParallelPull());
  ASSERT_EQ(join.OpenParallel(&ctx, 2), Status::kSuccess);

  size_t expected_jit = 0;
  size_t total_rows = 0;
  for (size_t worker : {0U, 1U}) {
    // Evict cached kernels between workers so worker 1 exercises the shared
    // R4b row counter rather than a process-wide JIT cache hit.
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    DataChunk out;
    for (size_t i = 1; i <= batches; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          bool, got,
          TestNextChunkParallel(join, &ctx, worker, &out, kDefaultVectorSize));
      ASSERT_TRUE(got);
      ASSERT_EQ(out.Size(), kDefaultVectorSize / 2);
      EXPECT_EQ(out.PositionAt(0), RowPosition(9, 3));
      EXPECT_EQ(out.RowAt(0)[0], Value(2));
      EXPECT_EQ(out.RowAt(out.Size() - 1)[1], Value(4));
      total_rows += kDefaultVectorSize;
      if (JitInt64Kernels::Available() &&
          !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
          total_rows >=
              std::min(JitDefaultThresholdRows(), JitEarlyPromotionRows()))
        ++expected_jit;
    }
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          TestNextChunkParallel(join, &ctx, worker, &out, 1));
    EXPECT_FALSE(more);
    std::ostringstream plan;
    join.DumpExplain(plan, 0);
    if (expected_jit)
      EXPECT_NE(plan.str().find("jit_residual_batches=" +
                                std::to_string(expected_jit) + "\n"),
                std::string::npos)
          << plan.str();
    else
      EXPECT_EQ(plan.str().find("jit_residual_batches="), std::string::npos);
  }
}

TEST(PipelineP3bTest, LazyCrossResidualReplaysOnlyRequestedPairs) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const TestKnobsGuard knobs(4ULL << 20);
  using enum BinaryOperation;
  const auto x = ColumnValueExp("x");
  const auto match = BinaryExpressionExp(FunctionCallExp("sqrt", {x}), kEquals,
                                         ColumnValueExp("y"));
  for (bool tolerant : {false, true}) {
    auto cross = CrossResidual(
        tolerant ? BinaryExpressionExp(
                       match, kAnd,
                       BinaryExpressionExp(x, kGreaterThan,
                                           ConstantValueExp(Value(0))))
                 : match);
    DataChunk left(cross->left_schema);
    for (auto v : {Value(-1), Value(4), Value(), Value(4)})
      left.Append(Row({v}));
    left.SetSelection(std::array<uint32_t, 4>{1, 0, 2, 3});
    OocLazyCrossJoinSource join(
        cross,
        {MakeTestTileSource(std::vector<DataChunk>{left}),
         {},
         cross->left_schema},
        {std::make_shared<RowVectorSource>(std::vector<Row>{Row({Value(2)})}),
         {},
         cross->right_schema});
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    ASSERT_EQ(join.OpenParallel(&ctx, 1), Status::kSuccess);
    DataChunk out;

    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          TestNextChunkParallel(join, &ctx, 0, &out, 1));

    ASSERT_TRUE(got);
    ASSERT_EQ(out.Size(), 1U);
    EXPECT_EQ(out.RowAt(0)[0], Value(4));
    auto next = TestNextChunkParallel(join, &ctx, 0, &out, 3);
    if (!tolerant) {
      EXPECT_EQ(next.GetStatus(), Status::kInvalidArgument);
      EXPECT_TRUE(out.Empty());
      continue;
    }
    ASSERT_TRUE(next.HasValue()) << next.GetStatus();
    ASSERT_TRUE(next.Value());
    ASSERT_EQ(out.Size(), 1U);
    EXPECT_EQ(out.RowAt(0)[0], Value(4));
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          TestNextChunkParallel(join, &ctx, 0, &out, 1));
    EXPECT_FALSE(more);
  }
}

TEST(PipelineP3bTest, LazyCrossVolatileResidualReplaysPrefetchedLeftSerially) {
  using enum BinaryOperation;
  auto cross = CrossResidual(BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), kEquals, ColumnValueExp("y")),
      kOr,
      BinaryExpressionExp(FunctionCallExp("rand", {}), kLessThan,
                          ConstantValueExp(Value(0.0)))));
  const std::vector<Row> rows{Row({Value(5)})};
  OocLazyCrossJoinSource join(
      cross, {std::make_shared<RowVectorSource>(rows), {}, cross->left_schema},
      {std::make_shared<RowVectorSource>(rows), {}, cross->right_schema});
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 2);
  ASSERT_EQ(join.OpenParallel(&ctx, 2), Status::kSuccess);
  DataChunk out;

  ASSIGN_OR_ASSERT_FAIL(bool, got,
                        TestNextChunkParallel(join, &ctx, 0, &out, 1));

  ASSERT_TRUE(got);
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_EQ(out.RowAt(0), Row({Value(5), Value(5)}));
  ASSIGN_OR_ASSERT_FAIL(bool, more,
                        TestNextChunkParallel(join, &ctx, 1, &out, 1));
  EXPECT_FALSE(more);
}

TEST(PipelineP3bTest, OocWindowSkewPartitionStreamingAndRejectsNonStreaming) {
  const std::string prefix = "p3b_win_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  TransactionContext txn = db->BeginContext();

  Schema in_schema(
      "w", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  constexpr int kRows = 2500;
  std::vector<Row> input;
  input.reserve(kRows);
  const std::string pad(256, 'W');
  for (int i = 0; i < kRows; ++i) {
    // Include ties in `k` so RANK / DENSE_RANK / PERCENT_RANK / CUME_DIST
    // peer groups are all exercised under OOC skew streaming.
    const int64_t k = (kRows - 1 - i) / 3;
    const int64_t v = (i % 7 == 0) ? 0 : ((i % 19) - 5);
    Value val = (i % 13 == 0) ? Value() : Value(v);
    input.push_back(Row({Value(k), val, Value(std::string(pad))}));
  }

  std::vector<WindowOrderTerm> order_k{
      WindowOrderTerm{.expression = ColumnValueExp("k"), .ascending = true}};
  WindowFrameBound two_prec{.type = WindowFrameBoundType::kOffsetPreceding,
                            .offset = ConstantValueExp(Value(int64_t{2}))};
  WindowFrameBound two_foll{.type = WindowFrameBoundType::kOffsetFollowing,
                            .offset = ConstantValueExp(Value(int64_t{2}))};
  WindowFrameBound unb_prec{.type = WindowFrameBoundType::kUnboundedPreceding,
                            .offset = nullptr};
  WindowFrameBound cur_row{.type = WindowFrameBoundType::kCurrentRow,
                           .offset = nullptr};

  std::vector<NamedExpression> outputs;
  outputs.emplace_back("rn", MakeWindowCall("ROW_NUMBER", {}, order_k));
  outputs.emplace_back("rk", MakeWindowCall("RANK", {}, order_k));
  outputs.emplace_back("drk", MakeWindowCall("DENSE_RANK", {}, order_k));
  outputs.emplace_back("prk", MakeWindowCall("PERCENT_RANK", {}, order_k));
  outputs.emplace_back("cdist", MakeWindowCall("CUME_DIST", {}, order_k));
  outputs.emplace_back(
      "nt7",
      MakeWindowCall("NTILE", {ConstantValueExp(Value(int64_t{7}))}, order_k));
  outputs.emplace_back(
      "lag2",
      MakeWindowCall("LAG",
                     {ColumnValueExp("v"), ConstantValueExp(Value(int64_t{2})),
                      ConstantValueExp(Value(int64_t{-1}))},
                     order_k));
  outputs.emplace_back(
      "lead2",
      MakeWindowCall("LEAD",
                     {ColumnValueExp("v"), ConstantValueExp(Value(int64_t{2})),
                      ConstantValueExp(Value(int64_t{-1}))},
                     order_k));
  outputs.emplace_back(
      "pref_sum",
      MakeWindowCall("SUM", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, unb_prec, cur_row, true));
  outputs.emplace_back(
      "win_cnt",
      MakeWindowCall("COUNT", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, two_foll, true));
  outputs.emplace_back(
      "win_min",
      MakeWindowCall("MIN", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, two_foll, true));
  outputs.emplace_back(
      "win_max",
      MakeWindowCall("MAX", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, two_foll, true));
  outputs.emplace_back(
      "win_fv",
      MakeWindowCall("FIRST_VALUE", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, two_foll, true));
  outputs.emplace_back(
      "win_lv",
      MakeWindowCall("LAST_VALUE", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, two_foll, true));

  Schema out_schema =
      in_schema +
      Schema(
          "w_out",
          {Column("rn", ValueType::kInt64), Column("rk", ValueType::kInt64),
           Column("drk", ValueType::kInt64), Column("prk", ValueType::kDouble),
           Column("cdist", ValueType::kDouble),
           Column("nt7", ValueType::kInt64), Column("lag2", ValueType::kInt64),
           Column("lead2", ValueType::kInt64),
           Column("pref_sum", ValueType::kInt64),
           Column("win_cnt", ValueType::kInt64),
           Column("win_min", ValueType::kInt64),
           Column("win_max", ValueType::kInt64),
           Column("win_fv", ValueType::kInt64),
           Column("win_lv", ValueType::kInt64)});

  // 1. Unbounded oracle run (fits in RAM, ComputeOneWindow).
  std::vector<Row> expected;
  {
    TestKnobsGuard oracle_guard(size_t{64} << 20);
    auto sink = std::make_shared<OocWindowSink>(in_schema, out_schema, outputs,
                                                /*preserve_input_order=*/true,
                                                /*spill_capable_plan=*/true);
    Status st;
    expected = ExecuteSink(out_schema, input, sink, &st, nullptr, &txn);
    ASSERT_EQ(st.GetCode(), StatusCode::kSuccess);
    ASSERT_EQ(expected.size(), static_cast<size_t>(kRows));
    EXPECT_FALSE(sink->Spilled());
  }

  // 2. Tight 96 KiB budget -> forces OOC single-partition skew stream!
  std::vector<Row> actual;
  {
    TestKnobsGuard tight_guard(96ULL << 10);
    auto sink = std::make_shared<OocWindowSink>(in_schema, out_schema, outputs,
                                                /*preserve_input_order=*/true,
                                                /*spill_capable_plan=*/true);
    Status st;
    PipelineExecutionMetrics metrics;
    actual = ExecuteSink(out_schema, input, sink, &st, &metrics, &txn);
    ASSERT_EQ(st.GetCode(), StatusCode::kSuccess) << st.GetMessage();
    EXPECT_TRUE(sink->Spilled());
    EXPECT_LT(sink->PeakResidentRows(), static_cast<size_t>(kRows));
    EXPECT_GT(metrics.ooc.spill_bytes, 0U);
    ASSERT_EQ(actual.size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
      ASSERT_TRUE(RowsApproxEqual(expected[i], actual[i]))
          << "Mismatch at row " << i << ": expected=" << expected[i]
          << " actual=" << actual[i];
    }
  }

  // 3. Unbounded ARRAY_AGG on an overflowing single partition whose single
  //    materialized array exceeds the memory budget must fail explicitly with
  //    kTooBigData rather than OOM.
  {
    TestKnobsGuard tight_guard(96ULL << 10);
    std::vector<NamedExpression> arr_out;
    arr_out.emplace_back(
        "arr",
        MakeWindowCall(
            "ARRAY_AGG", {ColumnValueExp("v")}, order_k, WindowFrameUnit::kRows,
            unb_prec,
            WindowFrameBound{.type = WindowFrameBoundType::kUnboundedFollowing,
                             .offset = nullptr},
            true));
    Schema arr_schema =
        in_schema + Schema("arr_out", {Column("arr", ValueType::kVarChar)});
    auto sink = std::make_shared<OocWindowSink>(in_schema, arr_schema, arr_out,
                                                /*preserve_input_order=*/false,
                                                /*spill_capable_plan=*/true);
    Status st;
    std::vector<Row> out =
        ExecuteSink(arr_schema, input, sink, &st, nullptr, &txn);
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(st.GetCode(), StatusCode::kTooBigData);
  }
  EXPECT_EQ(Status::kSuccess, txn.txn_.Abort());
}

TEST(PipelineP3bTest, OocWindowSkewSlidingAggregatesStayIncremental) {
  const std::string prefix = "p3b_win_slide_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  TransactionContext txn = db->BeginContext();

  Schema in_schema(
      "w", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  constexpr int kRows = 2500;
  std::vector<Row> input;
  input.reserve(kRows);
  const std::string pad(256, 'W');
  for (int i = 0; i < kRows; ++i) {
    const int64_t v = (i % 7 == 0) ? 0 : ((i % 19) - 5);
    Value val = (i % 13 == 0) ? Value() : Value(v);
    input.push_back(Row({Value(i), val, Value(std::string(pad))}));
  }

  std::vector<WindowOrderTerm> order_k{
      WindowOrderTerm{.expression = ColumnValueExp("k"), .ascending = true}};
  WindowFrameBound two_prec{.type = WindowFrameBoundType::kOffsetPreceding,
                            .offset = ConstantValueExp(Value(int64_t{2}))};
  WindowFrameBound five_foll{.type = WindowFrameBoundType::kOffsetFollowing,
                             .offset = ConstantValueExp(Value(int64_t{5}))};
  WindowFrameBound one_prec{.type = WindowFrameBoundType::kOffsetPreceding,
                            .offset = ConstantValueExp(Value(int64_t{1}))};
  WindowFrameBound one_foll{.type = WindowFrameBoundType::kOffsetFollowing,
                            .offset = ConstantValueExp(Value(int64_t{1}))};

  // Sliding ROWS frames cover SlidingMinMax (MIN/MAX), direct positional
  // evaluation (FIRST/LAST/NTH_VALUE), the rebuild loop with early exit
  // (ANY_VALUE), and the invertible bit/logical counters; the RANGE frame
  // exercises the deque RANGE sliding path.
  std::vector<NamedExpression> outputs;
  outputs.emplace_back(
      "win_min",
      MakeWindowCall("MIN", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, five_foll, true));
  outputs.emplace_back(
      "win_max",
      MakeWindowCall("MAX", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, five_foll, true));
  outputs.emplace_back(
      "win_fv",
      MakeWindowCall("FIRST_VALUE", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, five_foll, true));
  outputs.emplace_back(
      "win_lv",
      MakeWindowCall("LAST_VALUE", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, five_foll, true));
  outputs.emplace_back(
      "win_nth",
      MakeWindowCall("NTH_VALUE",
                     {ColumnValueExp("v"), ConstantValueExp(Value(int64_t{3}))},
                     order_k, WindowFrameUnit::kRows, two_prec, five_foll,
                     true));
  outputs.emplace_back(
      "win_any",
      MakeWindowCall("ANY_VALUE", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, five_foll, true));
  outputs.emplace_back(
      "win_band",
      MakeWindowCall("BIT_AND", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, five_foll, true));
  outputs.emplace_back(
      "win_bor",
      MakeWindowCall("BIT_OR", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, five_foll, true));
  outputs.emplace_back(
      "win_land",
      MakeWindowCall("LOGICAL_AND", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, five_foll, true));
  outputs.emplace_back(
      "win_lor",
      MakeWindowCall("LOGICAL_OR", {ColumnValueExp("v")}, order_k,
                     WindowFrameUnit::kRows, two_prec, five_foll, true));
  outputs.emplace_back("r_min", MakeWindowCall("MIN", {ColumnValueExp("v")},
                                               order_k, WindowFrameUnit::kRange,
                                               one_prec, one_foll, true));

  Schema out_schema =
      in_schema + Schema("w_out", {Column("win_min", ValueType::kInt64),
                                   Column("win_max", ValueType::kInt64),
                                   Column("win_fv", ValueType::kInt64),
                                   Column("win_lv", ValueType::kInt64),
                                   Column("win_nth", ValueType::kInt64),
                                   Column("win_any", ValueType::kInt64),
                                   Column("win_band", ValueType::kInt64),
                                   Column("win_bor", ValueType::kInt64),
                                   Column("win_land", ValueType::kInt64),
                                   Column("win_lor", ValueType::kInt64),
                                   Column("r_min", ValueType::kInt64)});

  std::vector<Row> expected;
  {
    TestKnobsGuard oracle_guard(size_t{64} << 20);
    auto sink = std::make_shared<OocWindowSink>(in_schema, out_schema, outputs,
                                                /*preserve_input_order=*/true,
                                                /*spill_capable_plan=*/true);
    Status st;
    expected = ExecuteSink(out_schema, input, sink, &st, nullptr, &txn);
    ASSERT_EQ(st.GetCode(), StatusCode::kSuccess);
    ASSERT_EQ(expected.size(), static_cast<size_t>(kRows));
    EXPECT_FALSE(sink->Spilled());
  }

  std::vector<Row> actual;
  {
    TestKnobsGuard tight_guard(96ULL << 10);
    auto sink = std::make_shared<OocWindowSink>(in_schema, out_schema, outputs,
                                                /*preserve_input_order=*/true,
                                                /*spill_capable_plan=*/true);
    Status st;
    PipelineExecutionMetrics metrics;
    actual = ExecuteSink(out_schema, input, sink, &st, &metrics, &txn);
    ASSERT_EQ(st.GetCode(), StatusCode::kSuccess) << st.GetMessage();
    EXPECT_TRUE(sink->Spilled());
    EXPECT_LT(sink->PeakResidentRows(), static_cast<size_t>(kRows));
    EXPECT_GT(metrics.ooc.spill_bytes, 0U);
    ASSERT_EQ(actual.size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
      ASSERT_TRUE(RowsApproxEqual(expected[i], actual[i]))
          << "Mismatch at row " << i << ": expected=" << expected[i]
          << " actual=" << actual[i];
    }
  }
  EXPECT_EQ(Status::kSuccess, txn.txn_.Abort());
}

TEST(PipelineP3bTest, SpilledWindowExtremaAcrossWideFrames) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("wide_extrema_" + RandomString()));
  auto reader = db->BeginReadOnlyContext();
  constexpr size_t n = 4099;
  const TestKnobsGuard budget(96ULL << 10);
  const auto v = ColumnValueExp("v");
  const std::vector<WindowOrderTerm> order{{.expression = ColumnValueExp("k"),
                                            .ascending = true,
                                            .nulls_first = std::nullopt}};
  using E = WindowFrameExclusion;
  for (auto exclude : {E::kNone, E::kCurrentRow, E::kGroup, E::kTies}) {
    SCOPED_TRACE(static_cast<int>(exclude));
    for (auto unit : {WindowFrameUnit::kRows, WindowFrameUnit::kRange,
                      WindowFrameUnit::kGroups}) {
      SCOPED_TRACE(static_cast<int>(unit));
      const bool peers = unit != WindowFrameUnit::kRows;
      // A 4096-row interior visits the parent of 64 complete leaf blocks.
      const int preceding = unit == WindowFrameUnit::kGroups ? 2048
                            : peers                          ? 769
                                                             : 1541;
      const auto type = peers ? ValueType::kDate : ValueType::kInt64;
      const Schema input("w",
                         {Column("k", ValueType::kInt64), Column("v", type)});
      const Schema output =
          input + Schema("out", {Column("low", type), Column("high", type)});
      const WindowFrameBound start{
          .type = WindowFrameBoundType::kOffsetPreceding,
          .offset = ConstantValueExp(Value(preceding))};
      const WindowFrameBound end{
          .type = peers ? WindowFrameBoundType::kOffsetFollowing
                        : WindowFrameBoundType::kOffsetPreceding,
          .offset = ConstantValueExp(Value(3))};
      auto extreme = [&](const char* name) {
        auto expr = MakeWindowCall(name, {v}, order, unit, start, end, true);
        std::static_pointer_cast<WindowFunctionCallExpression>(expr)
            ->exclusion = exclude;
        return expr;
      };
      const std::vector<NamedExpression> outputs{{"low", extreme("MIN")},
                                                 {"high", extreme("MAX")}};
      auto typed = [peers](int64_t x) {
        return peers ? Value::DateFromDays(x) : Value(x);
      };
      // One partition. Duplicate extrema cross a block boundary, and the
      // NULL run covers full ROWS and RANGE frames. The last peer is alone.
      std::vector<std::optional<int64_t>> values(n);
      for (size_t i = 0; i < n; ++i) {
        if ((i < 1600 || i >= 3200) && i % 17 != 0)
          values[i] = static_cast<int64_t>(i / 3) - 700;
      }
      values[63] = values[64] = peers ? -3000 : INT64_MIN;
      values[127] = values[128] = peers ? 3000 : INT64_MAX;
      if (peers) values[n - 2] = 5000;
      values.back() = peers ? -4000 : INT64_MIN;
      std::vector<Row> rows;
      rows.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        const auto key = static_cast<int64_t>(peers ? i / 2 : i);
        rows.emplace_back(
            Row({Value(key), values[i] ? typed(*values[i]) : Value()}));
      }
      // Exercise both the final streaming reader and input-order restoration.
      std::reverse(rows.begin(), rows.end());
      auto sink =
          std::make_shared<OocWindowSink>(input, output, outputs,
                                          /*preserve_input_order=*/peers,
                                          /*spill_capable_plan=*/true);
      Status status;
      PipelineExecutionMetrics metrics;

      const auto actual = ExecuteSink(output, std::move(rows), sink, &status,
                                      &metrics, &reader);

      ASSERT_EQ(status, Status::kSuccess) << status.GetMessage();
      ASSERT_EQ(actual.size(), n);
      EXPECT_TRUE(sink->Spilled());
      EXPECT_LT(sink->PeakResidentRows(), n);
      EXPECT_GT(metrics.ooc.spill_bytes, 0U);
      for (size_t i = 0; i < n; ++i) {
        SCOPED_TRACE(i);
        // Compute the clipped half-open frame independently of the scanners.
        const size_t pos = peers ? i / 2 : i;
        const size_t lo =
            (peers ? 2 : 1) * (pos - std::min<size_t>(pos, preceding));
        const size_t hi =
            peers ? std::min(n, 2 * (pos + 4)) : i - std::min<size_t>(i, 2);
        std::optional<int64_t> low, high;
        for (size_t j = lo; j < hi; ++j) {
          const bool same = peers ? i / 2 == j / 2 : i == j;
          if ((exclude == E::kCurrentRow && i == j) ||
              (exclude == E::kGroup && same) ||
              (exclude == E::kTies && same && i != j) || !values[j])
            continue;
          if (!low || *values[j] < *low) low = values[j];
          if (!high || *values[j] > *high) high = values[j];
        }
        const auto& row = actual[peers ? n - i - 1 : i];
        ASSERT_EQ(row[0], Value(static_cast<int64_t>(pos)));
        if (!low) {
          ASSERT_TRUE(row[2].IsNull());
          ASSERT_TRUE(row[3].IsNull());
          continue;
        }
        ASSERT_EQ(row[2].type, type);
        ASSERT_EQ(row[3].type, type);
        ASSERT_EQ(row[2], typed(*low));
        ASSERT_EQ(row[3], typed(*high));
      }
    }
  }
}

TEST(PipelineP3bTest, SpillTransitionRetryKeepsResidentRows) {
  TestKnobsGuard knobs(4ULL << 20);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  Schema schema("input", {Column("k", ValueType::kInt64),
                          Column("v", ValueType::kVarChar)});
  auto aggregate = std::make_shared<AggregateExpression>(
      AggregationType::kArrayAgg, ColumnValueExp("v"), false);
  OocGroupAggSink grouped(schema, {ColumnValueExp("k")}, {aggregate.get()},
                          Schema("out", {Column("k", ValueType::kInt64),
                                         Column("a", ValueType::kArray)}));
  OocDistinctSink distinct(schema, {0}, "Distinct", {}, true);
  auto coordinator = std::make_shared<OocSetOpCoordinator>(
      SetOperationKind::kUnion, schema, std::vector<Schema>{schema, schema});
  OocSetOpInputSink set_op(coordinator, 0, true, nullptr);
  for (PipelineSink* sink :
       std::vector<PipelineSink*>{&grouped, &distinct, &set_op}) {
    SCOPED_TRACE(sink->Describe());
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(false);
    ASSERT_EQ(sink->Init(&ctx, 1), Status::kSuccess);
    DataChunk resident, incoming;
    for (int k = 0; k < 4; ++k) {
      // Deterministic incompressible payload so Zstd outer framing still emits
      // multiple SpillStore writes and trips SetTestSpillIoFailCountdown(2).
      std::string payload(65536, '\0');
      uint64_t rng =
          0x9E3779B97F4A7C15ULL + static_cast<uint64_t>(k) * 1315423911ULL;
      for (size_t off = 0; off < payload.size(); off += sizeof(uint64_t)) {
        rng ^= rng << 13U;
        rng ^= rng >> 7U;
        rng ^= rng << 17U;
        std::memcpy(payload.data() + off, &rng, sizeof(uint64_t));
      }
      resident.Append(Row({Value(k), Value(std::move(payload))}));
    }
    incoming.Append(Row({Value(4), Value("y")}));
    ASSERT_EQ(TestConsumeChunk(*sink, &ctx, 0, resident), Status::kSuccess);
    auto& budget = ProcessMemoryBudget::Global();
    budget.SetTestAlwaysSpill(true);
    budget.SetTestSpillIoFailCountdown(2);
    const Status failed = TestConsumeChunk(*sink, &ctx, 0, incoming);
    budget.SetTestSpillIoFailCountdown(0);
    ASSERT_EQ(failed, Status::kIOError);
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    ASSERT_EQ(TestConsumeChunk(*sink, &ctx, 0, incoming), Status::kSuccess);
    auto source = sink->Finalize(&ctx);
    ASSERT_TRUE(source.HasValue()) << source.GetStatus();
    ASSERT_EQ(source.Value()->Open(&ctx), Status::kSuccess);
    std::vector<int64_t> keys;
    DataChunk out;
    for (;;) {
      auto next = TestNextChunk(*source.Value(), &ctx, &out);
      ASSERT_TRUE(next.HasValue()) << next.GetStatus();
      if (!next.Value()) {
        break;
      }
      for (size_t i = 0; i < out.Size(); ++i) {
        const auto row = out.RowAt(i);
        ASSERT_GT(row.Count(), 0U);
        ASSERT_EQ(row[0].type, ValueType::kInt64);
        keys.push_back(row[0].AsInt64());
      }
    }
    std::ranges::sort(keys);
    EXPECT_EQ(keys, (std::vector<int64_t>{0, 1, 2, 3, 4}));
  }
}

TEST(PipelineP3bTest, WindowCanRetryFirstSorterFinishOnSameSink) {
  TestKnobsGuard knobs(64ULL << 10, true);
  auto db = Database::Create("window_retry_" + RandomString()).MoveValue();
  {
    auto txn = db->BeginContext();
    PipelineContext ctx(&txn, QueryMemoryGrant{});
    Schema schema("in", {Column("k", ValueType::kInt64),
                         Column("v", ValueType::kVarChar)});
    const auto rn = MakeWindowCall(
        "ROW_NUMBER", {},
        {{.expression = ColumnValueExp("k"), .ascending = true}});
    OocWindowSink sink(
        schema, schema + Schema("out", {Column("rn", ValueType::kInt64)}),
        {NamedExpression("rn", rn)}, false, true);
    ASSERT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
    DataChunk input;
    for (int i = 4; i > 0; --i) {
      input.Append(Row({Value(i), Value(std::string(12000, 'x'))}));
    }
    ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, input), Status::kSuccess);
    auto& budget = ProcessMemoryBudget::Global();
    budget.SetTestSpillIoFailCountdown(1);
    const auto failed = sink.Finalize(&ctx);
    budget.SetTestSpillIoFailCountdown(0);
    ASSERT_EQ(failed.GetStatus(), Status::kIOError);
    auto output = sink.Finalize(&ctx);
    ASSERT_TRUE(output.HasValue()) << output.GetStatus();
    ASSERT_EQ(output.Value()->Open(&ctx), Status::kSuccess);
    DataChunk rows;
    int64_t expected = 1;
    for (;;) {
      auto next = TestNextChunk(*output.Value(), &ctx, &rows);
      ASSERT_TRUE(next.HasValue()) << next.GetStatus();
      if (!next.Value()) {
        break;
      }
      for (size_t i = 0; i < rows.Size(); ++i, ++expected) {
        EXPECT_EQ(rows.RowAt(i)[0], Value(expected));
        EXPECT_EQ(rows.RowAt(i)[2], Value(expected));
      }
    }
    EXPECT_EQ(expected, 5);
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest, OocWindowFaultInjectionPropagatesCleanly) {
  const std::string prefix = "p3b_win_fault_" + RandomString();
  auto db_or = Database::Create(prefix);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  TransactionContext txn = db->BeginContext();
  TestKnobsGuard guard(64ULL << 10, /*always_spill=*/false,
                       /*temp_limit_bytes=*/2ULL * SpillStore::kBlockSize);
  Schema schema("wf", {Column("k", ValueType::kInt64),
                       Column("pad", ValueType::kVarChar)});
  std::vector<Row> input;
  input.reserve(1500);
  const std::string pad(256, 'F');
  for (int i = 0; i < 1500; ++i) {
    input.push_back(Row({Value(int64_t{i}), Value(std::string(pad))}));
  }
  std::vector<WindowOrderTerm> order_k{
      WindowOrderTerm{.expression = ColumnValueExp("k"), .ascending = true}};
  std::vector<NamedExpression> outputs;
  outputs.emplace_back("rn", MakeWindowCall("ROW_NUMBER", {}, order_k));
  Schema out_schema =
      schema + Schema("wf_out", {Column("rn", ValueType::kInt64)});
  auto sink = std::make_shared<OocWindowSink>(schema, out_schema, outputs,
                                              /*preserve_input_order=*/false,
                                              /*spill_capable_plan=*/true);
  const std::vector<Row> input_copy = input;
  Status st;
  std::vector<Row> out =
      ExecuteSink(out_schema, std::move(input), sink, &st, nullptr, &txn);
  EXPECT_TRUE(out.empty());
  EXPECT_EQ(st.GetCode(), StatusCode::kNoSpace);
  // "Cleanly" also means the failed sink released its spill/grant resources:
  // an identical sink under a normal budget must still be able to run.
  {
    // The default-constructed guard only resets on destruction; clear the
    // injected limits now so the retry really runs with normal budgets.
    ProcessMemoryBudget::Global().ResetTestKnobs();
    auto retry = std::make_shared<OocWindowSink>(schema, out_schema, outputs,
                                                 /*preserve_input_order=*/false,
                                                 /*spill_capable_plan=*/true);
    Status retry_status;
    std::vector<Row> retry_out = ExecuteSink(out_schema, input_copy, retry,
                                             &retry_status, nullptr, &txn);
    EXPECT_EQ(retry_status, Status::kSuccess);
    EXPECT_FALSE(retry_out.empty());
  }
  EXPECT_EQ(Status::kSuccess, txn.txn_.Abort());
  db->DeleteAll();
}

TEST(PipelineP3bTest, OocGroupAggNonDecomposableSkewReturnsTooBigData) {
  TestKnobsGuard guard(64ULL << 10);
  Schema schema("ga", {Column("grp", ValueType::kInt64),
                       Column("v", ValueType::kVarChar)});
  std::vector<Row> input;
  input.reserve(1200);
  const std::string pad(256, 'A');
  for (int i = 0; i < 1200; ++i) {
    input.push_back(
        Row({Value(int64_t{1}), Value(std::to_string(i) + "_" + pad)}));
  }
  auto arr_agg = std::make_shared<AggregateExpression>(
      AggregationType::kArrayAgg, ColumnValueExp("v"), false);
  arr_agg->SetInnerOrderBy(
      {WindowOrderTerm{.expression = ColumnValueExp("v"), .ascending = true}});
  Schema out_schema("ga_out", {Column("grp", ValueType::kInt64),
                               Column("arr", ValueType::kVarChar)});
  auto sink = std::make_shared<OocGroupAggSink>(
      schema, std::vector<Expression>{ColumnValueExp("grp")},
      std::vector<const AggregateExpression*>{arr_agg.get()}, out_schema);
  Status st;
  std::vector<Row> out = ExecuteSink(out_schema, std::move(input), sink, &st);
  EXPECT_TRUE(out.empty());
  EXPECT_EQ(st.GetCode(), StatusCode::kTooBigData);
}

TEST(PipelineP3bTest, OocGroupAggMixedDistinctSkewReturnsTooBigData) {
  // A filtered COUNT(DISTINCT) cannot take the sorted single-distinct or
  // multi-distinct OOC paths, so its per-group distinct-value set must obey the
  // operator memory budget instead of growing without bound. The skew path
  // charges DistinctRetainedBytes() -- each live set entry's real VARCHAR
  // payload plus node overhead -- rather than a fixed per-entry estimate, so
  // the 256-byte pad below (~300 KiB over 1200 entries) genuinely exercises
  // the byte budget instead of merely tripping a nominal estimate.
  TestKnobsGuard guard(64ULL << 10);
  Schema schema(
      "gdm", {Column("grp", ValueType::kInt64), Column("k", ValueType::kInt64),
              Column("v", ValueType::kVarChar)});
  std::vector<Row> input;
  input.reserve(1200);
  const std::string pad(256, 'M');
  for (int i = 0; i < 1200; ++i) {
    input.push_back(Row({Value(int64_t{1}), Value(int64_t{i}),
                         Value(std::to_string(i) + "_" + pad)}));
  }
  auto cnt_distinct = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("v"), true);
  cnt_distinct->SetWhereFilter(BinaryExpressionExp(
      ColumnValueExp("k"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{0}))));
  auto cnt_distinct_k = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("k"), true);
  Schema out_schema("gdm_out", {Column("grp", ValueType::kInt64),
                                Column("cd", ValueType::kInt64),
                                Column("cdk", ValueType::kInt64)});
  auto sink = std::make_shared<OocGroupAggSink>(
      schema, std::vector<Expression>{ColumnValueExp("grp")},
      std::vector<const AggregateExpression*>{cnt_distinct.get(),
                                              cnt_distinct_k.get()},
      out_schema);
  Status st;
  std::vector<Row> out = ExecuteSink(out_schema, std::move(input), sink, &st);
  EXPECT_TRUE(out.empty());
  EXPECT_EQ(st.GetCode(), StatusCode::kTooBigData);
}

TEST(PipelineP3bTest, OocGroupAggDistinctSetGrowthBillsAndTriggersSpill) {
  TestKnobsGuard guard(64ULL << 10);
  const auto before_spill =
      ProcessMemoryBudget::Global().TelemetrySnapshot().spill_bytes;
  Schema schema("gds", {Column("grp", ValueType::kInt64),
                        Column("v", ValueType::kVarChar)});
  std::vector<Row> input;
  const std::string pad(256, 'D');
  // Each group holds ~34 KiB across both DISTINCT sets (< 64 KiB budget),
  // while 16 groups total ~540 KiB (>> 64 KiB) so the sink must spill.
  constexpr int64_t kGroups = 16;
  constexpr int64_t kPerGroup = 50;
  input.reserve(kGroups * kPerGroup);
  for (int64_t g = 0; g < kGroups; ++g) {
    for (int64_t i = 0; i < kPerGroup; ++i) {
      input.push_back(Row({Value(g), Value(std::to_string(i) + "_" + pad)}));
    }
  }
  auto cnt_distinct = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("v"), true);
  // Add a filtered sibling COUNT(DISTINCT) so the sink takes the combinable
  // PipelineGroupTable path rather than single-distinct sort reduction.
  auto cnt_distinct_f = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("v"), true);
  cnt_distinct_f->SetWhereFilter(BinaryExpressionExp(
      ColumnValueExp("grp"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{0}))));
  Schema out_schema("gds_out", {Column("grp", ValueType::kInt64),
                                Column("cd1", ValueType::kInt64),
                                Column("cd2", ValueType::kInt64)});
  auto sink = std::make_shared<OocGroupAggSink>(
      schema, std::vector<Expression>{ColumnValueExp("grp")},
      std::vector<const AggregateExpression*>{cnt_distinct.get(),
                                              cnt_distinct_f.get()},
      out_schema);
  Status st;
  std::vector<Row> out = ExecuteSink(out_schema, std::move(input), sink, &st);
  ASSERT_EQ(st, Status::kSuccess) << st.GetMessage();
  ASSERT_EQ(out.size(), static_cast<size_t>(kGroups));
  for (const Row& r : out) {
    EXPECT_EQ(r[1].AsInt64(), kPerGroup);
    EXPECT_EQ(r[2].AsInt64(), kPerGroup);
  }
  EXPECT_GT(ProcessMemoryBudget::Global().TelemetrySnapshot().spill_bytes,
            before_spill);
}

TEST(PipelineP3bTest, OocGroupAggSingleDistinctSkewStripsAndStaysExact) {
  // A lone plain COUNT/SUM/AVG(DISTINCT col) takes the sorted skew path
  // with a DISTINCT-stripped accumulator: adjacent dedup feeds each
  // distinct value once, keeping per-group state O(1) while preserving
  // exact DISTINCT semantics (duplicates and NULLs handled).
  TestKnobsGuard guard(64ULL << 10);
  Schema schema("gds",
                {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
                 Column("pad", ValueType::kVarChar)});
  constexpr int kRows = 2500;
  std::vector<Row> input;
  input.reserve(kRows);
  const std::string pad(120, 'T');
  std::unordered_map<int64_t, std::unordered_set<int64_t>> expected_distinct;
  for (int i = 0; i < kRows; ++i) {
    // 80% heavy key 7 (skew), 20% light keys; v cycles i % 37 with
    // periodic NULLs so dedup and NULL-skipping are both exercised.
    const int64_t k = (i % 5 != 0) ? 7 : i;
    const bool is_null = (i % 11 == 0);
    const int64_t v = i % 37;
    input.push_back(
        Row({Value(k), is_null ? Value() : Value(v), Value(std::string(pad))}));
    auto& distinct_vals = expected_distinct[k];
    if (!is_null) {
      distinct_vals.insert(v);
    }
  }
  ASSERT_GT(expected_distinct.size(), 1U);

  struct AggCase {
    AggregationType type;
    ValueType out_type;
  };
  const std::array<AggCase, 3> cases = {{
      {.type = AggregationType::kCount, .out_type = ValueType::kInt64},
      {.type = AggregationType::kSum, .out_type = ValueType::kInt64},
      {.type = AggregationType::kAvg, .out_type = ValueType::kDouble},
  }};
  for (const auto& tc : cases) {
    auto agg =
        std::make_shared<AggregateExpression>(tc.type, ColumnValueExp("v"),
                                              /*distinct=*/true);
    Schema out_schema("gds_out", {Column("k", ValueType::kInt64),
                                  Column("agg", tc.out_type)});
    auto sink = std::make_shared<OocGroupAggSink>(
        schema, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<const AggregateExpression*>{agg.get()}, out_schema);
    Status st;
    const std::vector<Row> out =
        ExecuteSink(out_schema, input, sink, &st, nullptr, nullptr);
    ASSERT_EQ(st, Status::kSuccess);
    ASSERT_EQ(out.size(), expected_distinct.size());
    for (const Row& r : out) {
      const auto it = expected_distinct.find(r[0].AsInt64());
      ASSERT_NE(it, expected_distinct.end());
      if (it->second.empty()) {
        // A group whose every input was NULL: COUNT is 0, SUM/AVG NULL.
        if (tc.type == AggregationType::kCount) {
          EXPECT_EQ(r[1].AsInt64(), 0);
        } else {
          EXPECT_TRUE(r[1].IsNull());
        }
        continue;
      }
      int64_t sum = 0;
      for (const int64_t d : it->second) {
        sum += d;
      }
      const double avg =
          static_cast<double>(sum) / static_cast<double>(it->second.size());
      switch (tc.type) {
        case AggregationType::kCount:
          EXPECT_EQ(r[1].AsInt64(), static_cast<int64_t>(it->second.size()));
          break;
        case AggregationType::kSum:
          EXPECT_EQ(r[1].AsInt64(), sum);
          break;
        case AggregationType::kAvg:
          EXPECT_NEAR(r[1].AsDouble(), avg, 1e-9);
          break;
        default:
          FAIL() << "unexpected aggregate type";
      }
    }
  }
}

TEST(PipelineP3bTest, OocGroupAggSinkNonCombinableFinalizeReleasesGrant) {
  TestKnobsGuard knobs(16ULL << 20);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  Schema schema("input", {Column("k", ValueType::kInt64),
                          Column("v", ValueType::kVarChar)});
  Schema out_schema(
      "out", {Column("k", ValueType::kInt64), Column("a", ValueType::kArray)});
  auto aggregate = std::make_shared<AggregateExpression>(
      AggregationType::kArrayAgg, ColumnValueExp("v"), false);
  OocGroupAggSink sink(schema, {ColumnValueExp("k")}, {aggregate.get()},
                       out_schema);
  ASSERT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
  DataChunk chunk;
  for (int64_t i = 0; i < 16; ++i) {
    chunk.Append(Row({Value(i % 4), Value(std::string(4096, 'a'))}));
  }

  ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, chunk), Status::kSuccess);
  EXPECT_GT(ctx.grant.UsedBytes(), 0U);
  auto source = sink.Finalize(&ctx);

  ASSERT_TRUE(source.HasValue()) << source.GetStatus();
  EXPECT_GT(ctx.grant.UsedBytes(), 0U);
  ASSERT_EQ(source.Value()->Open(&ctx), Status::kSuccess);
  size_t total_rows = 0;
  DataChunk out;
  for (;;) {
    auto next = TestNextChunk(*source.Value(), &ctx, &out);
    ASSERT_TRUE(next.HasValue()) << next.GetStatus();
    if (!next.Value()) {
      break;
    }
    total_rows += out.Size();
  }
  EXPECT_EQ(total_rows, 4U);
  source.Value().reset();
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, OocGroupAggStructKeysAndAggregatesCanonicalUnderSpill) {
  TestKnobsGuard knobs(16ULL << 10, true);
  Schema in_schema("sg_in", {Column("g", ValueType::kStruct),
                             Column("x", ValueType::kStruct)});
  const double nan_val = std::numeric_limits<double>::quiet_NaN();
  const auto make_key = [](Value tag, Value score, Value opt) {
    return Value::Struct(
        {{"nested", Value::Struct({{"tag", std::move(tag)},
                                   {"score", std::move(score)}})},
         {"opt", std::move(opt)}});
  };
  const Value ci_upper = Value("Alpha").WithCollation(
      static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Value ci_lower = Value("alpha").WithCollation(
      static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Value k1a = make_key(ci_upper, Value(-0.0), Value());
  const Value k1b = make_key(ci_lower, Value(+0.0), Value());
  const Value k2a = make_key(Value("Beta"), Value(nan_val), Value(int64_t{7}));
  const Value k2b = make_key(Value("Beta"), Value(nan_val), Value(int64_t{7}));
  const Value k3 = make_key(Value(), Value(1.5), Value());
  const Value k4;
  const Value k5 = make_key(Value("Gamma"), Value(2.0), Value(int64_t{1}));
  const Value k6 = make_key(Value("gamma"), Value(2.0), Value(int64_t{1}));

  std::vector<Row> input;
  input.reserve(96);
  for (int rep = 0; rep < 12; ++rep) {
    const Value x_low = Value::Struct({{"id", Value(int64_t{10 + (rep % 3)})}});
    const Value x_high =
        Value::Struct({{"id", Value(int64_t{100 + (rep % 3)})}});
    input.push_back(Row({k1a, x_low}));
    input.push_back(Row({k1b, (rep % 2 == 0) ? Value() : x_high}));
    input.push_back(Row({k2a, x_low}));
    input.push_back(Row({k2b, x_high}));
    input.push_back(Row({k3, x_low}));
    input.push_back(Row({k4, x_high}));
    input.push_back(Row({k5, x_low}));
    input.push_back(Row({k6, x_high}));
  }

  auto cnt_x = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("x"), false);
  auto any_x = std::make_shared<AggregateExpression>(
      AggregationType::kAnyValue, ColumnValueExp("x"), false);
  auto min_x = std::make_shared<AggregateExpression>(
      AggregationType::kMin, ColumnValueExp("x"), false);
  auto max_x = std::make_shared<AggregateExpression>(
      AggregationType::kMax, ColumnValueExp("x"), false);
  Schema out_schema(
      "sg_out",
      {Column("g", ValueType::kStruct), Column("cnt", ValueType::kInt64),
       Column("any_x", ValueType::kStruct), Column("min_x", ValueType::kStruct),
       Column("max_x", ValueType::kStruct)});
  auto sink = std::make_shared<OocGroupAggSink>(
      in_schema, std::vector<Expression>{ColumnValueExp("g")},
      std::vector<const AggregateExpression*>{cnt_x.get(), any_x.get(),
                                              min_x.get(), max_x.get()},
      out_schema);

  Status st;
  PipelineExecutionMetrics metrics;
  std::vector<Row> out =
      ExecuteSink(out_schema, input, sink, &st, &metrics, nullptr);

  ASSERT_EQ(st, Status::kSuccess) << st.GetMessage();
  EXPECT_GT(metrics.ooc.spill_bytes, 0U);
  ASSERT_EQ(out.size(), 6U);
  int64_t k1_cnt = 0;
  int64_t k2_cnt = 0;
  int64_t k3_cnt = 0;
  int64_t k4_cnt = 0;
  int64_t k5_cnt = 0;
  int64_t k6_cnt = 0;
  for (const Row& r : out) {
    ASSERT_FALSE(r[2].IsNull());
    ASSERT_FALSE(r[3].IsNull());
    ASSERT_FALSE(r[4].IsNull());
    if (r[0].IsNull()) {
      k4_cnt = r[1].AsInt64();
      EXPECT_EQ(r[3].StructFields()[0].second.AsInt64(), 100);
      EXPECT_EQ(r[4].StructFields()[0].second.AsInt64(), 102);
      continue;
    }
    const auto& nested = r[0].StructFields()[0].second.StructFields();
    const Value& tag = nested[0].second;
    const Value& score = nested[1].second;
    if (tag.IsNull()) {
      k3_cnt = r[1].AsInt64();
      EXPECT_EQ(r[3].StructFields()[0].second.AsInt64(), 10);
      EXPECT_EQ(r[4].StructFields()[0].second.AsInt64(), 12);
    } else if ((tag.AsStringView() == "Alpha" ||
                tag.AsStringView() == "alpha") &&
               CollationOf(tag) == Collation::kCaseInsensitive &&
               score.AsDouble() == 0.0) {
      EXPECT_FALSE(std::signbit(score.AsDouble()));
      k1_cnt = r[1].AsInt64();
      EXPECT_EQ(r[3].StructFields()[0].second.AsInt64(), 10);
      EXPECT_EQ(r[4].StructFields()[0].second.AsInt64(), 102);
    } else if (tag.AsStringView() == "Beta" && std::isnan(score.AsDouble())) {
      k2_cnt = r[1].AsInt64();
      EXPECT_EQ(r[3].StructFields()[0].second.AsInt64(), 10);
      EXPECT_EQ(r[4].StructFields()[0].second.AsInt64(), 102);
    } else if (tag.AsStringView() == "Gamma") {
      k5_cnt = r[1].AsInt64();
      EXPECT_EQ(r[3].StructFields()[0].second.AsInt64(), 10);
      EXPECT_EQ(r[4].StructFields()[0].second.AsInt64(), 12);
    } else if (tag.AsStringView() == "gamma") {
      k6_cnt = r[1].AsInt64();
      EXPECT_EQ(r[3].StructFields()[0].second.AsInt64(), 100);
      EXPECT_EQ(r[4].StructFields()[0].second.AsInt64(), 102);
    } else {
      FAIL() << "Unexpected canonical struct group key: " << r[0];
    }
  }
  EXPECT_EQ(k1_cnt, 18);
  EXPECT_EQ(k2_cnt, 24);
  EXPECT_EQ(k3_cnt, 12);
  EXPECT_EQ(k4_cnt, 12);
  EXPECT_EQ(k5_cnt, 12);
  EXPECT_EQ(k6_cnt, 12);

  auto dcnt_x = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("x"), true);
  Schema distinct_out_schema("sg_dout", {Column("g", ValueType::kStruct),
                                         Column("dcnt", ValueType::kInt64)});
  auto dsink = std::make_shared<OocGroupAggSink>(
      in_schema, std::vector<Expression>{ColumnValueExp("g")},
      std::vector<const AggregateExpression*>{dcnt_x.get()},
      distinct_out_schema);
  Status dst;
  std::vector<Row> dout =
      ExecuteSink(distinct_out_schema, input, dsink, &dst, nullptr, nullptr);

  ASSERT_EQ(dst, Status::kSuccess) << dst.GetMessage();
  ASSERT_EQ(dout.size(), 6U);
  for (const Row& r : dout) {
    if (r[0].IsNull()) {
      EXPECT_EQ(r[1].AsInt64(), 3);
      continue;
    }
    const auto& nested = r[0].StructFields()[0].second.StructFields();
    const Value& tag = nested[0].second;
    if (!tag.IsNull() &&
        (tag.AsStringView() == "Alpha" || tag.AsStringView() == "alpha" ||
         tag.AsStringView() == "Beta")) {
      EXPECT_EQ(r[1].AsInt64(), 6);
    } else {
      EXPECT_EQ(r[1].AsInt64(), 3);
    }
  }
}

TEST(PipelineP3bTest,
     OocMultiIndexCoveringSpillsWithGuardReleasedBeforeFinish) {
  const std::string db_name = "p3b_ooc17_mic_" + RandomString();
  auto db_or = Database::Create(db_name);
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("k1", ValueType::kInt64),
            Column("k2", ValueType::kInt64), Column("tag", ValueType::kInt64)});
  {
    TransactionContext w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, schema).HasValue());
    ASSERT_EQ(db->CreateIndex(
                  w, "t",
                  IndexSchema("idx_t_k1", {1}, {0, 3}, IndexMode::kNonUnique)),
              Status::kSuccess);
    ASSERT_EQ(db->CreateIndex(
                  w, "t",
                  IndexSchema("idx_t_k2", {2}, {0, 3}, IndexMode::kNonUnique)),
              Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "t"));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_TRUE(
          tbl.Insert(w.txn_, Row({Value(i), Value(i), Value(i), Value(i * 10)}))
              .HasValue());
    }
    ASSERT_EQ(w.PreCommit(), Status::kSuccess);
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  const std::vector<OocIndexRange> participants{
      OocIndexRange{.index = &tbl.GetIndex(0),
                    .begin_key = {Value(int64_t{20})},
                    .end_key = {Value(int64_t{349})}},
      OocIndexRange{.index = &tbl.GetIndex(1),
                    .begin_key = {Value(int64_t{50})},
                    .end_key = {Value(int64_t{379})}},
  };
  const std::vector<slot_t> covered_slots{0, 1, 2, 3};

  {
    TestKnobsGuard tight(4096, true);
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    OocMultiIndexCoveringSource src(&tbl, participants, Expression{},
                                    covered_slots, schema);

    ASSERT_EQ(src.Open(&ctx), Status::kSuccess);
    EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    {
      auto wg0 = ro.txn_.AcquireIndexWriteGuard(tbl.GetIndex(0).Root());
      auto wg1 = ro.txn_.AcquireIndexWriteGuard(tbl.GetIndex(1).Root());
      (void)wg0;
      (void)wg1;
    }
    std::unordered_set<int64_t> ids;
    DataChunk chunk;
    for (;;) {
      auto next = TestNextChunk(src, &ctx, &chunk, kDefaultVectorSize);
      ASSERT_TRUE(next.HasValue()) << next.GetStatus();
      if (!next.Value()) {
        break;
      }
      for (size_t r = 0; r < chunk.Size(); ++r) {
        const Row row = chunk.RowAt(r);
        EXPECT_EQ(row[3].AsInt64(), row[0].AsInt64() * 10);
        ids.insert(row[0].AsInt64());
      }
      chunk.Reset();
    }

    EXPECT_EQ(ids.size(), 300U);
    for (int64_t i = 50; i <= 349; ++i) {
      EXPECT_TRUE(ids.contains(i));
    }
  }

  {
    TestKnobsGuard unlimited(0, false);
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    OocMultiIndexCoveringSource src(&tbl, participants, Expression{},
                                    covered_slots, schema);

    ASSERT_EQ(src.Open(&ctx), Status::kSuccess);
    size_t count = 0;
    DataChunk chunk;
    for (;;) {
      auto next = TestNextChunk(src, &ctx, &chunk, kDefaultVectorSize);
      ASSERT_TRUE(next.HasValue()) << next.GetStatus();
      if (!next.Value()) {
        break;
      }
      count += chunk.Size();
      chunk.Reset();
    }

    EXPECT_EQ(count, 300U);
  }

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3bTest,
     BitmapAndMultiIndexCoveringIgnorePostSnapshotCommittedInsertWithIntent) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("ooc_mvcc_scan_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("k1", ValueType::kInt64),
            Column("k2", ValueType::kInt64), Column("p", ValueType::kInt64)});
  {
    TransactionContext w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, schema).HasValue());
    ASSERT_EQ(db->CreateIndex(
                  w, "t",
                  IndexSchema("idx_t_k1", {1}, {0, 3}, IndexMode::kNonUnique)),
              Status::kSuccess);
    ASSERT_EQ(db->CreateIndex(
                  w, "t",
                  IndexSchema("idx_t_k2", {2}, {0, 3}, IndexMode::kNonUnique)),
              Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "t"));
    ASSERT_TRUE(
        tbl.Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{10}),
                                Value(int64_t{10}), Value(int64_t{100})}))
            .HasValue());
    ASSERT_EQ(w.PreCommit(), Status::kSuccess);
  }

  TransactionContext t0 = db->BeginContext();
  TransactionContext t1 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t1_tbl, db->GetTable(t1, "t"));
  const RowPosition t1_pos =
      t1_tbl
          .Insert(t1.txn_, Row({Value(int64_t{2}), Value(int64_t{10}),
                                Value(int64_t{10}), Value(int64_t{200})}))
          .MoveValue();
  ASSERT_EQ(t1.PreCommit(), Status::kSuccess);

  ASSERT_TRUE(t0.txn_.TryAddWriteSet(t1_pos));
  ASSIGN_OR_ASSERT_FAIL(Table, t0_tbl, db->GetTable(t0, "t"));
  ASSERT_FALSE(t0.txn_.IndexKeysMayBeStale(t0_tbl.GetIndex(0).Root()));
  ASSERT_FALSE(t0.txn_.IndexKeysMayBeStale(t0_tbl.GetIndex(1).Root()));
  const std::vector<OocIndexRange> ranges{
      OocIndexRange{.index = &t0_tbl.GetIndex(0),
                    .begin_key = {Value(int64_t{10})},
                    .end_key = {Value(int64_t{10})}},
      OocIndexRange{.index = &t0_tbl.GetIndex(1),
                    .begin_key = {Value(int64_t{10})},
                    .end_key = {Value(int64_t{10})}},
  };
  const auto collect_ids = [&](PipelineSource* src) {
    PipelineContext ctx(&t0, QueryMemoryGrant{});
    EXPECT_EQ(src->Open(&ctx), Status::kSuccess);
    std::vector<int64_t> ids;
    DataChunk chunk;
    for (;;) {
      auto next = TestNextChunk(*src, &ctx, &chunk, kDefaultVectorSize);
      EXPECT_TRUE(next.HasValue()) << next.GetStatus();
      if (!next.HasValue() || !next.Value()) {
        break;
      }
      for (size_t r = 0; r < chunk.Size(); ++r) {
        ids.push_back(chunk.RowAt(r)[0].AsInt64());
      }
      chunk.Reset();
    }
    return ids;
  };
  OocBitmapScanSource bitmap(&t0_tbl, ranges, /*is_and=*/true, Expression{},
                             schema);
  OocMultiIndexCoveringSource covering(&t0_tbl, ranges, Expression{},
                                       std::vector<slot_t>{0, 1, 2, 3}, schema);

  const std::vector<int64_t> bitmap_ids = collect_ids(&bitmap);
  const std::vector<int64_t> covering_ids = collect_ids(&covering);

  EXPECT_EQ(bitmap_ids, (std::vector<int64_t>{1}));
  EXPECT_EQ(covering_ids, (std::vector<int64_t>{1}));
  EXPECT_EQ(t0.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, OocSetOpPrefixHashRespectsCollationAndDynamicWidening) {
  const auto consume_chunk = [](OocSetOpCoordinator& coord,
                                PipelineContext* ctx, size_t source_idx,
                                const DataChunk& chunk) -> Status {
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
    return coord.ConsumeFromSource(ctx, source_idx, tile);
  };
  const auto drain_setop = [](OocSetOpCoordinator* coord,
                              PipelineContext* ctx) {
    auto src_or = coord->Finalize(ctx);
    EXPECT_TRUE(src_or.HasValue()) << src_or.GetStatus();
    std::vector<Row> rows;
    if (!src_or.HasValue()) {
      return rows;
    }
    EXPECT_EQ(src_or.Value()->Open(ctx), Status::kSuccess);
    DataChunk out;
    for (;;) {
      auto next = TestNextChunk(*src_or.Value(), ctx, &out, kDefaultVectorSize);
      EXPECT_TRUE(next.HasValue()) << next.GetStatus();
      if (!next.HasValue() || !next.Value()) {
        break;
      }
      for (size_t r = 0; r < out.Size(); ++r) {
        rows.push_back(out.RowAt(r));
      }
      out.Reset();
    }
    return rows;
  };

  {
    TestKnobsGuard knobs(4096, true);
    Schema cs_schema("cs", {Column("s", ValueType::kVarChar)});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocSetOpCoordinator coord(SetOperationKind::kExcept, cs_schema,
                              {cs_schema, cs_schema});
    DataChunk left;
    left.Append(Row({Value("Alpha")}));
    left.Append(Row({Value("Beta")}));
    for (int i = 0; i < 60; ++i) {
      left.Append(Row({Value("left_" + std::to_string(i))}));
    }
    DataChunk right;
    right.Append(Row({Value("alpha")}));
    right.Append(Row({Value("Beta")}));

    ASSERT_EQ(consume_chunk(coord, &ctx, 0, left), Status::kSuccess);
    ASSERT_EQ(consume_chunk(coord, &ctx, 1, right), Status::kSuccess);
    const std::vector<Row> out = drain_setop(&coord, &ctx);

    EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    bool saw_alpha = false;
    bool saw_beta = false;
    for (const Row& r : out) {
      if (r[0].AsStringView() == "Alpha") {
        saw_alpha = true;
      } else if (r[0].AsStringView() == "Beta") {
        saw_beta = true;
      }
    }
    EXPECT_TRUE(saw_alpha);
    EXPECT_FALSE(saw_beta);
    EXPECT_EQ(out.size(), 61U);
  }

  {
    TestKnobsGuard knobs(4096, true);
    Column ci_col("s", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Schema ci_schema("ci", {ci_col});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocSetOpCoordinator coord(SetOperationKind::kIntersect, ci_schema,
                              {ci_schema, ci_schema});
    DataChunk left;
    left.Append(Row({Value("Alpha")}));
    for (int i = 0; i < 60; ++i) {
      left.Append(Row({Value("only_l_" + std::to_string(i))}));
    }
    DataChunk right;
    right.Append(Row({Value("alpha")}));

    ASSERT_EQ(consume_chunk(coord, &ctx, 0, left), Status::kSuccess);
    ASSERT_EQ(consume_chunk(coord, &ctx, 1, right), Status::kSuccess);
    const std::vector<Row> out = drain_setop(&coord, &ctx);

    EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_TRUE(out[0][0].AsStringView() == "Alpha" ||
                out[0][0].AsStringView() == "alpha")
        << out[0][0];
  }

  {
    TestKnobsGuard knobs(2048, false);
    Schema cs_schema("dyn", {Column("s", ValueType::kVarChar)});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocSetOpCoordinator coord(SetOperationKind::kIntersect, cs_schema,
                              {cs_schema, cs_schema});
    DataChunk left;
    left.Append(Row({Value("Alpha")}));
    for (int i = 0; i < 150; ++i) {
      left.Append(Row(
          {Value("pad_" + std::to_string(i) + "_" + std::string(128, 'p'))}));
    }
    DataChunk right;
    right.Append(Row({Value("alpha").WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive))}));

    ASSERT_EQ(consume_chunk(coord, &ctx, 0, left), Status::kSuccess);
    ASSERT_EQ(consume_chunk(coord, &ctx, 1, right), Status::kSuccess);
    const std::vector<Row> out = drain_setop(&coord, &ctx);

    EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_TRUE(out[0][0].AsStringView() == "Alpha" ||
                out[0][0].AsStringView() == "alpha")
        << out[0][0];
  }
}

TEST(PipelineP3bTest,
     ExternalSorterMergeGeometryAndWideRowBatchingUnderTightBudget) {
  {
    SpillStore store;
    ExternalSorter::Options opts;
    opts.spill_store = &store;
    opts.memory_budget_bytes = 256ULL << 10;
    opts.keys = {OocSortKey{.column_index = 0, .ascending = true}};
    auto sorter = std::make_unique<ExternalSorter>(opts);
    const std::string narrow_pad(2048, 'n');
    const std::string wide_pad(72ULL << 10, 'w');
    for (int64_t i = 0; i < 900; ++i) {
      ASSERT_EQ(sorter->AddRow(
                    Row({Value(1000 - i), Value(std::string(narrow_pad))})),
                Status::kSuccess);
    }
    const std::array<int64_t, 4> wide_keys{{5, 250, 500, 9999}};
    for (int64_t wk : wide_keys) {
      ASSERT_EQ(sorter->AddRow(Row({Value(wk), Value(std::string(wide_pad))})),
                Status::kSuccess);
    }

    ASSERT_EQ(sorter->Finish(), Status::kSuccess);
    EXPECT_TRUE(sorter->Spilled());
    EXPECT_GE(sorter->MergePasses(), 1U);
    size_t out_count = 0;
    int64_t prev_key = std::numeric_limits<int64_t>::min();
    size_t wide_seen = 0;
    Row row;
    for (;;) {
      auto next = sorter->NextRow(&row);
      ASSERT_TRUE(next.HasValue()) << next.GetStatus();
      if (!next.Value()) {
        break;
      }
      const int64_t key = row[0].AsInt64();
      EXPECT_GE(key, prev_key);
      prev_key = key;
      if (row[1].AsStringView().size() == wide_pad.size()) {
        ++wide_seen;
      } else {
        EXPECT_EQ(row[1].AsStringView().size(), narrow_pad.size());
      }
      ++out_count;
    }

    EXPECT_EQ(out_count, 904U);
    EXPECT_EQ(wide_seen, 4U);
    sorter.reset();
    EXPECT_EQ(store.Stats().live_segments, 0U);
  }

  {
    SpillStore store;
    ExternalSorter::Options opts;
    opts.spill_store = &store;
    opts.memory_budget_bytes = 64ULL << 10;
    opts.keys = {OocSortKey{.column_index = 0, .ascending = true}};
    auto sorter = std::make_unique<ExternalSorter>(opts);
    const std::string narrow_pad(512, 'm');
    const std::string wide_pad(70ULL << 10, 'z');
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_EQ(
          sorter->AddRow(Row({Value(250 - i), Value(std::string(narrow_pad))})),
          Status::kSuccess);
    }
    ASSERT_EQ(
        sorter->AddRow(Row({Value(int64_t{1}), Value(std::string(wide_pad))})),
        Status::kSuccess);
    ASSERT_EQ(sorter->AddRow(
                  Row({Value(int64_t{999}), Value(std::string(wide_pad))})),
              Status::kSuccess);

    ASSERT_EQ(sorter->Finish(), Status::kSuccess);
    EXPECT_TRUE(sorter->Spilled());
    EXPECT_GE(sorter->MergePasses(), 1U);
    size_t out_count = 0;
    int64_t prev_key = std::numeric_limits<int64_t>::min();
    size_t wide_seen = 0;
    Row row;
    for (;;) {
      auto next = sorter->NextRow(&row);
      ASSERT_TRUE(next.HasValue()) << next.GetStatus();
      if (!next.Value()) {
        break;
      }
      const int64_t key = row[0].AsInt64();
      EXPECT_GE(key, prev_key);
      prev_key = key;
      if (row[1].AsStringView().size() == wide_pad.size()) {
        ++wide_seen;
      }
      ++out_count;
    }

    EXPECT_EQ(out_count, 202U);
    EXPECT_EQ(wide_seen, 2U);
    sorter.reset();
    EXPECT_EQ(store.Stats().live_segments, 0U);
  }
}

TEST(PipelineP3bTest,
     PipelineContextSubqueryExecutorOverridesDirectExecuteQuery) {
  const std::string prefix = "p3b_subq_fn_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  TransactionContext txn = db->BeginContext();
  const Schema outer_schema("o", {Column("id", ValueType::kInt64)});
  const Schema inner_schema("i", {Column("y", ValueType::kInt64)});
  const Schema out_schema(
      "o", {Column("id", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto dummy_query = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression("y", ConstantValueExp(Value(int64_t{1})))},
      std::vector<std::string>{"missing_nonexistent_table"}, nullptr);

  int apply_calls = 0;
  PipelineContext apply_ctx(&txn, QueryMemoryGrant{});
  apply_ctx.subquery_executor = [&](TransactionContext& /*tx*/,
                                    const SelectStatement& /*stmt*/,
                                    const relational_detail::Scope* outer)
      -> StatusOr<relational_detail::Relation> {
    ++apply_calls;
    relational_detail::Relation rel;
    rel.schema = inner_schema;
    const int64_t id = (outer != nullptr && outer->row != nullptr)
                           ? (*outer->row)[0].AsInt64()
                           : 0;
    rel.rows.push_back(Row({Value(id * 100)}));
    return rel;
  };
  OocApplySource apply(
      OocSetOpInputStream{
          .source = std::make_shared<RowVectorSource>(std::vector<Row>{
              Row({Value(int64_t{3})}), Row({Value(int64_t{7})})}),
          .operators = {},
          .schema = outer_schema,
      },
      std::nullopt, outer_schema, dummy_query, "i", nullptr, JoinKind::kInner,
      out_schema);

  ASSERT_EQ(apply.Open(&apply_ctx), Status::kSuccess);
  std::vector<Row> apply_out;
  while (true) {
    DataChunk batch;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          TestNextChunk(apply, &apply_ctx, &batch, 16));
    if (!got) {
      break;
    }
    for (size_t r = 0; r < batch.Size(); ++r) {
      apply_out.push_back(batch.RowAt(r));
    }
  }

  EXPECT_EQ(apply_calls, 2);
  ASSERT_EQ(apply_out.size(), 2U);
  EXPECT_EQ(apply_out[0], Row({Value(int64_t{3}), Value(int64_t{300})}));
  EXPECT_EQ(apply_out[1], Row({Value(int64_t{7}), Value(int64_t{700})}));

  int binds = 0;
  PipelineContext::SubqueryExecuteFn scope;
  scope.bind = [&](TransactionContext&, const SelectStatement&, HighRegion&,
                   const Schema&,
                   HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
    ++binds;
    LambOp values;
    values.op = HighOp::kValues;
    values.schema = inner_schema;
    values.attrs = std::make_shared<const std::vector<Row>>(
        std::vector<Row>{Row({Value(42)})});
    return std::make_shared<HighProgram>(HighProgram::Tail{std::move(values)});
  };
  auto plan = std::make_shared<RecursiveCtePlan>(nullptr, "r_cte", dummy_query,
                                                 std::nullopt, inner_schema);
  auto high = PipelineLowering::Bind(plan, txn, {}, {}, scope);
  PipelineGraph graph;
  ASSERT_EQ(PipelineLowering::LowerHigh(high, txn, &graph), Status::kSuccess);
  ASSERT_EQ(graph.loops.size(), 1u);
  const auto& anchor = graph.loops.front()->anchor;
  ASSERT_NE(anchor.target, nullptr);
  ASSERT_EQ(anchor.target->stages.size(), 1u);
  const auto* source = anchor.target->stages.front().source.get();

  for (int run = 0; run < 2; ++run) {
    ASSIGN_OR_ASSERT_FAIL(relational_detail::Relation, result,
                          anchor.Invoke(txn, nullptr));
    ASSERT_EQ(result.InMemoryRows().size(), 1u);
    EXPECT_EQ(result.InMemoryRows()[0], Row({Value(42)}));
    EXPECT_EQ(anchor.target->stages.front().source.get(), source);
  }
  PipelineExecutor cte(&txn, std::move(graph));
  Row row;
  ASSERT_TRUE(cte.Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(42)}));
  EXPECT_FALSE(cte.Next(&row, nullptr));
  ASSERT_EQ(cte.GetStatus(), Status::kSuccess);
  EXPECT_EQ(binds, 1);
  EXPECT_EQ(txn.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, GroupIdsReserveEmptySlotsAcrossWorkerMerges) {
  constexpr uint64_t limit = std::numeric_limits<uint32_t>::max();
  constexpr uint64_t worker = uint64_t{1} << 31;
  constexpr uint64_t large = std::numeric_limits<uint64_t>::max();

  EXPECT_TRUE(PipelineGroupTable::FitsGroupIds(limit - 1, 1));
  EXPECT_TRUE(PipelineGroupTable::FitsGroupIds(limit, 0));
  EXPECT_FALSE(PipelineGroupTable::FitsGroupIds(limit, 1));
  EXPECT_TRUE(PipelineGroupTable::FitsGroupIds(worker, worker - 1));
  EXPECT_FALSE(PipelineGroupTable::FitsGroupIds(worker, worker));
  EXPECT_FALSE(PipelineGroupTable::FitsGroupIds(0, limit + 1));
  EXPECT_FALSE(PipelineGroupTable::FitsGroupIds(large, 1));
  EXPECT_FALSE(PipelineGroupTable::FitsGroupIds(1, large));
}

TEST(PipelineP3bTest, CompactGroupIdsExpireOnMidBatchPrefixFlush) {
  TestKnobsGuard knobs(64ULL << 10);
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(4ULL << 20));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  const Schema schema(
      "s", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  const Schema result(
      "out", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar),
              Column("n", ValueType::kInt64)});
  OocGroupAggSink sink(schema, {ColumnValueExp("k"), ColumnValueExp("v")},
                       std::vector<Expression>{AggregateExpressionExp(
                           AggregationType::kCount, ColumnValueExp("k"))},
                       result);
  ASSERT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
  DataChunk input(schema);
  // The short pair owns ID zero. Neither arena key replaces the cached pair,
  // but inserting the second forces a reset and reuses ID zero.
  input.Append(Row({Value(1), Value("a")}));
  input.Append(Row({Value(1), Value(std::string(40000, 'b'))}));
  input.Append(Row({Value(1), Value(std::string(40000, 'c'))}));
  input.Append(Row({Value(1), Value("a")}));

  ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, input), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));
  ASSERT_EQ(source->Open(&ctx), Status::kSuccess);
  DataChunk output;
  std::unordered_map<std::string, int64_t> counts;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(
        bool, got, TestNextChunk(*source, &ctx, &output, kDefaultVectorSize));
    if (!got) break;
    for (size_t i = 0; i < output.Size(); ++i) {
      const Row row = output.RowAt(i);
      ASSERT_TRUE(
          counts.emplace(row[1].value.varchar_value, row[2].AsInt64()).second);
    }
  }

  ASSERT_EQ(counts.size(), 3U);
  EXPECT_EQ(counts["a"], 2);
  EXPECT_EQ(counts[std::string(40000, 'b')], 1);
  EXPECT_EQ(counts[std::string(40000, 'c')], 1);
}

TEST(PipelineP3bTest, GroupAggSpillScatterBoundsAndReleasesVariableKeys) {
  const Schema schema(
      "s", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  DataChunk input(schema);
  std::unordered_set<std::string> keys;
  for (int i = 0; i < 100; ++i) {
    auto key = std::string(i == 50 ? 10000 : 36, 'a') + std::to_string(i);
    keys.insert(key);
    input.Append(Row({Value(std::move(key)), Value(1)}));
  }
  constexpr size_t grant_bytes = 4ULL << 20;
  enum class Mode { kBuffered, kNoGrant, kTinyOperator };
  for (auto mode : {Mode::kBuffered, Mode::kNoGrant, Mode::kTinyOperator}) {
    SCOPED_TRACE(static_cast<int>(mode));
    const size_t budget = mode == Mode::kTinyOperator ? 16384 : 131072;
    TestKnobsGuard knobs(budget, /*always_spill=*/true);
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(grant_bytes));
    PipelineContext ctx(nullptr, std::move(grant), 2);
    {
      OocGroupAggSink sink(schema, {ColumnValueExp("k")},
                           std::vector<Expression>{AggregateExpressionExp(
                               AggregationType::kSum, ColumnValueExp("v"))},
                           schema);
      ASSERT_EQ(sink.Init(&ctx, 2), Status::kSuccess);
      for (size_t wi = 0; wi < 2; ++wi)
        ASSERT_EQ(TestConsumeChunk(sink, &ctx, wi, input), Status::kSuccess);
      ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
      const size_t held =
          mode == Mode::kNoGrant ? grant_bytes - ctx.grant.UsedBytes() : 0;
      ASSERT_TRUE(ctx.grant.TryConsume(held));
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics);

      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                            sink.Finalize(&ctx));
      ctx.grant.ReleaseConsumed(held);

      // MA-7 unions spilled worker leaves by shared root_bucket without
      // allocating the legacy ShardBatch scatter buffer, keeping Finalize
      // peak below budget / 4 in all modes (including kBuffered).
      EXPECT_LT(metrics.Snapshot().op_peak_bytes, budget / 4);
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      EXPECT_GT(ctx.spill_store.Stats().live_segments, 0U);
      ASSERT_EQ(source->Open(&ctx), Status::kSuccess);
      auto unseen = keys;
      DataChunk output;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(
            bool, got,
            TestNextChunk(*source, &ctx, &output, kDefaultVectorSize));
        if (!got) break;
        for (size_t i = 0; i < output.Size(); ++i) {
          const Row row = output.RowAt(i);
          ASSERT_EQ(unseen.erase(std::string(row[0].value.varchar_value)), 1U);
          EXPECT_EQ(row[1], Value(2));
        }
      }
      EXPECT_TRUE(unseen.empty());
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
  }
}

TEST(PipelineP3bTest, RawGroupFoldPreservesOrderAcrossPartitions) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema result(
      "o", {Column("k", ValueType::kInt64), Column("s", ValueType::kDouble),
            Column("m", ValueType::kDouble)});
  constexpr size_t budget = 64ULL << 20;
  std::vector<Row> reference;
  for (size_t dop : {1U, 2U}) {
    TestKnobsGuard knobs(budget);
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(budget));
    PipelineContext ctx(nullptr, std::move(grant), dop);
    OocGroupAggSink sink(
        schema, {ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kStddevSamp,
                                   ColumnValueExp("v")),
            AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v"))},
        result);
    ASSERT_TRUE(sink.SupportsParallelConsume());
    ASSERT_EQ(sink.Init(&ctx, 1), Status::kSuccess);
    EXPECT_TRUE(sink.CompactCapableForTest());
    for (int i = 0; i < 9; ++i) {
      DataChunk chunk(schema);
      for (int j = 0; j < 1024; ++j) {
        const int k = j % 127;
        chunk.Append(Row(
            {k ? Value(k) : Value(), k ? Value(INT64_MAX - j - i) : Value()}));
      }
      ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, chunk), Status::kSuccess);
    }
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);

    ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ASSERT_EQ(source->Open(&ctx), Status::kSuccess);
    DataChunk output;
    std::vector<Row> rows;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            TestNextChunk(*source, &ctx, &output, 31));
      if (!got) break;
      for (size_t i = 0; i < output.Size(); ++i)
        rows.push_back(output.RowAt(i));
    }

    ASSERT_EQ(rows.size(), 127U);
    EXPECT_TRUE(rows.front()[1].IsNull());
    if (dop == 1)
      reference = std::move(rows);
    else {
      EXPECT_EQ(rows, reference);
      EXPECT_LT(metrics.Snapshot().op_peak_bytes, 4ULL << 20);
    }
  }
}

TEST(PipelineP3bTest, CompactRadixMergeReservesBeforePublishingWideSums) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  constexpr size_t groups = 3 * kDefaultVectorSize;
  // Enough for the worker tables and the merge, but not a second charge
  // for the already resident tables.
  constexpr size_t grant_bytes = 1ULL << 20;
  enum class Mode { kAdmit, kLimitedTopK, kDenyGrant, kDenyBudget };
  for (auto mode : {Mode::kAdmit, Mode::kLimitedTopK, Mode::kDenyGrant,
                    Mode::kDenyBudget}) {
    SCOPED_TRACE(static_cast<int>(mode));
    const bool limited = mode == Mode::kLimitedTopK;
    TestKnobsGuard knobs(limited                     ? 640ULL << 10
                         : mode == Mode::kDenyBudget ? 416ULL << 10
                                                     : grant_bytes);
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(grant_bytes));
    PipelineContext ctx(nullptr, std::move(grant), 2);
    {
      OocGroupAggSink sink(schema, {ColumnValueExp("k")},
                           std::vector<Expression>{AggregateExpressionExp(
                               AggregationType::kSum, ColumnValueExp("v"))},
                           schema);
      // 640 KiB holds two input tables and a subset of the 8 (4 * DOP)
      // destinations. Preserve one winner per partition, not per worker.
      if (limited)
        sink.SetTopKHint({.keys = {{.agg_output_slot = 0}}, .keep_count = 1});
      ASSERT_EQ(sink.Init(&ctx, 2), Status::kSuccess);
      // Overlap every key. One worker's partial is outside INT64 until
      // the other worker's contribution is merged.
      for (size_t start = 0; start < groups; start += kDefaultVectorSize) {
        for (int64_t value : std::array<int64_t, 3>{INT64_MAX, 1, -1}) {
          DataChunk chunk(schema);
          for (size_t i = 0; i < kDefaultVectorSize; ++i)
            chunk.Append(
                Row({Value(static_cast<int64_t>(start + i)), Value(value)}));
          ASSERT_EQ(TestConsumeChunk(sink, &ctx, value < 0 ? 1 : 0, chunk),
                    Status::kSuccess);
        }
      }
      ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
      const size_t resident = ctx.grant.UsedBytes();
      ASSERT_GT(resident, 0U);
      const size_t held = mode == Mode::kDenyGrant ? grant_bytes - resident : 0;
      ASSERT_TRUE(ctx.grant.TryConsume(held));
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics);

      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                            sink.Finalize(&ctx));
      ctx.grant.ReleaseConsumed(held);

      EXPECT_EQ(metrics.Snapshot().op_peak_bytes > resident,
                mode == Mode::kAdmit || limited)
          << "resident=" << resident
          << " op_peak=" << metrics.Snapshot().op_peak_bytes;
      EXPECT_LT(ctx.grant.UsedBytes(), resident);
      ASSERT_EQ(src->Open(&ctx), Status::kSuccess);
      DataChunk output;
      std::vector<bool> seen(groups);
      size_t rows = 0;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(
            bool, got, TestNextChunk(*src, &ctx, &output, kDefaultVectorSize));
        if (!got) break;
        for (size_t i = 0; i < output.Size(); ++i) {
          const auto row = output.RowAt(i);
          ASSERT_EQ(row[0].type, ValueType::kInt64);
          const auto key = static_cast<size_t>(row[0].value.int_value);
          ASSERT_LT(key, groups);
          ASSERT_FALSE(seen[key]);
          seen[key] = true;
          ASSERT_EQ(row[1], Value(INT64_MAX));
          ++rows;
        }
      }
      if (limited) {
        // R16 cross-partition fence prunes partitions strictly worse than an
        // earlier partition's winner, leaving 1..8 survivors including key 0.
        EXPECT_GE(rows, 1U);
        EXPECT_LE(rows, 8U);
        EXPECT_TRUE(seen[0]);
      } else {
        EXPECT_EQ(rows, groups);
      }
      EXPECT_EQ(metrics.Snapshot().spill_bytes, 0U);
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest, GroupAggSelectedScalarFastPathAndCompactChunks) {
  const std::string prefix = "p3b_agg_fast_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  TransactionContext txn = db->BeginContext();

  // Exercise parallel multi-worker CompactState radix merge ->
  // ChunkVectorSource.
  const Schema grp_in(
      "g", {Column("k", ValueType::kInt64), Column("i", ValueType::kInt64),
            Column("d", ValueType::kDouble)});
  const Schema grp_out(
      "go", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
             Column("si", ValueType::kInt64), Column("ad", ValueType::kDouble),
             Column("mi", ValueType::kInt64)});
  std::vector<Expression> grp_aggs{
      AggregateExpressionExp(AggregationType::kCount, Expression()),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("i")),
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("d")),
      AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("i"))};
  OocGroupAggSink compact_sink(grp_in, {ColumnValueExp("k")}, grp_aggs, grp_out,
                               "CompactParallelChunks");
  PipelineContext gctx(&txn, QueryMemoryGrant(), 4);
  ASSERT_EQ(compact_sink.Init(&gctx, 4), Status::kSuccess);
  constexpr int64_t kNumKeys = 4500;
  for (size_t w = 0; w < 4; ++w) {
    DataChunk chunk(grp_in, kDefaultVectorSize);
    for (int64_t k = 0; k <= kNumKeys; ++k) {
      Value kv = (k == kNumKeys) ? Value() : Value(k);
      chunk.Append(Row({kv, Value(static_cast<int64_t>(w + 1)),
                        Value(static_cast<double>(k + 1) * 0.25)}));
      if (chunk.Size() == kDefaultVectorSize) {
        ASSERT_EQ(TestConsumeChunk(compact_sink, &gctx, w, chunk),
                  Status::kSuccess);
        chunk.Reset(grp_in, kDefaultVectorSize);
      }
    }
    if (!chunk.Empty()) {
      ASSERT_EQ(TestConsumeChunk(compact_sink, &gctx, w, chunk),
                Status::kSuccess);
    }
  }
  ASSERT_EQ(compact_sink.Combine(&gctx), Status::kSuccess);
  auto src_or = compact_sink.Finalize(&gctx);
  ASSERT_TRUE(src_or.HasValue()) << src_or.GetStatus();
  std::shared_ptr<PipelineSource> out_src = src_or.MoveValue();
  EXPECT_TRUE(out_src->SupportsParallelPull());
  ASSERT_EQ(out_src->Open(&gctx), Status::kSuccess);

  std::unordered_map<int64_t, Row> by_key;
  std::optional<Row> null_row;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(
        bool, got,
        TestNextChunk(*out_src, &gctx, &out_chunk, kDefaultVectorSize));
    if (!got) {
      break;
    }
    for (size_t r = 0; r < out_chunk.Size(); ++r) {
      Row row = out_chunk.RowAt(r);
      if (row[0].IsNull()) {
        null_row = std::move(row);
      } else {
        by_key.emplace(row[0].AsInt64(), std::move(row));
      }
    }
    out_chunk.Reset();
  }

  ASSERT_EQ(by_key.size(), static_cast<size_t>(kNumKeys));
  ASSERT_TRUE(null_row.has_value());
  EXPECT_EQ((*null_row)[1], Value(int64_t{4}));
  EXPECT_EQ((*null_row)[2], Value(int64_t{10}));
  EXPECT_EQ((*null_row)[4], Value(int64_t{1}));
  EXPECT_EQ(by_key.at(7)[1], Value(int64_t{4}));
  EXPECT_EQ(by_key.at(7)[2], Value(int64_t{10}));
  EXPECT_NEAR(by_key.at(7)[3].AsDouble(), 2.0, 1e-9);
  EXPECT_EQ(by_key.at(7)[4], Value(int64_t{1}));
  EXPECT_EQ(txn.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, WindowSinkRowNumberLimitTopKMatchesUnpushed) {
  const std::string prefix = "p3b_win_topk_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  TransactionContext txn = db->BeginContext();

  const Schema in_schema("f", {Column("id", ValueType::kInt64),
                               Column("lo_key", ValueType::kInt64),
                               Column("val1", ValueType::kInt64)});
  const Schema out_schema =
      in_schema + Schema("w", {Column("rn", ValueType::kInt64)});
  auto rn_call = std::make_shared<WindowFunctionCallExpression>();
  rn_call->function = "ROW_NUMBER";
  rn_call->partition_by = {ColumnValueExp("lo_key")};
  rn_call->order_by = {
      WindowOrderTerm{.expression = ColumnValueExp("val1"), .ascending = false},
      WindowOrderTerm{.expression = ColumnValueExp("id"), .ascending = true}};
  const std::vector<NamedExpression> outputs{NamedExpression("rn", rn_call)};

  std::vector<Row> input_rows;
  for (int64_t i = 0; i < 400; ++i) {
    Value pkey = (i % 17 == 0) ? Value() : Value(i % 8);
    input_rows.push_back(
        Row({Value(i), pkey, Value(static_cast<int64_t>((i * 37) % 50))}));
  }

  auto run_window = [&](std::optional<size_t> rn_limit, size_t budget_override,
                        bool force_selection_chunks) -> std::vector<Row> {
    TestKnobsGuard guard(budget_override);
    auto sink = std::make_shared<OocWindowSink>(in_schema, out_schema, outputs,
                                                /*preserve_input_order=*/false,
                                                /*spill_capable_plan=*/true);
    if (rn_limit.has_value()) {
      EXPECT_TRUE(sink->TryEnableRankingLimit(0, *rn_limit));
    }
    PipelineContext ctx(&txn, QueryMemoryGrant(), 1);
    EXPECT_EQ(sink->Init(&ctx, 1), Status::kSuccess);
    for (size_t base = 0; base < input_rows.size(); base += 64) {
      const size_t end = std::min(input_rows.size(), base + 64);
      DataChunk chunk(in_schema, (end - base) + 4);
      std::vector<uint32_t> sel;
      if (force_selection_chunks) {
        chunk.Append(Row({Value(int64_t{-999}), Value(int64_t{-999}),
                          Value(int64_t{-999})}));
        for (size_t idx = base; idx < end; ++idx) {
          sel.push_back(static_cast<uint32_t>(chunk.Size()));
          chunk.Append(input_rows[idx]);
        }
        chunk.SetSelection(sel);
      } else {
        for (size_t idx = base; idx < end; ++idx) {
          chunk.Append(input_rows[idx]);
        }
      }
      EXPECT_EQ(TestConsumeChunk(*sink, &ctx, 0, chunk), Status::kSuccess);
    }
    auto src_or = sink->Finalize(&ctx);
    EXPECT_TRUE(src_or.HasValue()) << src_or.GetStatus();
    std::vector<Row> result;
    std::shared_ptr<PipelineSource> src = src_or.MoveValue();
    EXPECT_EQ(src->Open(&ctx), Status::kSuccess);
    DataChunk out_chunk;
    while (true) {
      auto got = TestNextChunk(*src, &ctx, &out_chunk, kDefaultVectorSize);
      EXPECT_TRUE(got.HasValue()) << got.GetStatus();
      if (!got.HasValue() || !got.Value()) {
        break;
      }
      for (size_t r = 0; r < out_chunk.Size(); ++r) {
        result.push_back(out_chunk.RowAt(r));
      }
      out_chunk.Reset();
    }
    if (budget_override == 0 && rn_limit.has_value()) {
      EXPECT_LE(sink->PeakResidentRows(), 9U * (*rn_limit));
    }
    return result;
  };

  const std::vector<Row> full = run_window(std::nullopt, 0, false);
  auto by_id = [](const Row& a, const Row& b) {
    return a[0].AsInt64() < b[0].AsInt64();
  };
  auto expected_for = [&](int64_t k) {
    std::vector<Row> out;
    for (const Row& r : full) {
      if (r[3].AsInt64() <= k) {
        out.push_back(r);
      }
    }
    std::sort(out.begin(), out.end(), by_id);
    return out;
  };

  for (const size_t k : {size_t{5}, size_t{1}, size_t{0}}) {
    std::vector<Row> pushed = run_window(k, 0, true);
    std::sort(pushed.begin(), pushed.end(), by_id);
    EXPECT_EQ(pushed, expected_for(static_cast<int64_t>(k))) << "k=" << k;
  }
  std::vector<Row> ooc_pushed = run_window(5, 4096, true);
  std::sort(ooc_pushed.begin(), ooc_pushed.end(), by_id);
  EXPECT_EQ(ooc_pushed, expected_for(5));
  EXPECT_EQ(txn.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, SqlEngineWindowRowNumberTopKMatchesOracle) {
  const std::string prefix = "p3b_sql_win_topk_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  TransactionContext txn = db->BeginContext();
  ASSERT_EQ(
      eng.Execute(txn,
                  "CREATE TABLE fact (id INT64, lo_key INT64, val1 INT64);")
          .GetStatus(),
      Status::kSuccess);
  for (int64_t i = 0; i < 60; ++i) {
    const std::string sql = "INSERT INTO fact VALUES (" + std::to_string(i) +
                            ", " + std::to_string(i % 4) + ", " +
                            std::to_string((i * 19) % 25) + ");";
    ASSERT_EQ(eng.Execute(txn, sql).GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);

  TransactionContext ro = db->BeginContext();
  const std::string full_sql =
      "SELECT id, lo_key, val1, rn FROM ("
      "  SELECT id, lo_key, val1, "
      "         ROW_NUMBER() OVER (PARTITION BY lo_key ORDER BY val1 DESC, id "
      "ASC) AS rn "
      "  FROM fact WHERE val1 >= 10"
      ") w ORDER BY lo_key ASC, rn ASC;";
  ASSIGN_OR_ASSERT_FAIL(QueryResult, full_res, eng.Execute(ro, full_sql));
  const std::vector<Row> full_rows = full_res.Collect();

  auto check_bound = [&](const std::string& pred, int64_t exact_target,
                         int64_t max_rn) {
    const std::string q =
        "SELECT id, lo_key, val1, rn FROM ("
        "  SELECT id, lo_key, val1, "
        "         ROW_NUMBER() OVER (PARTITION BY lo_key ORDER BY val1 DESC, "
        "id ASC) AS rn "
        "  FROM fact WHERE val1 >= 10"
        ") w WHERE " +
        pred + " ORDER BY lo_key ASC, rn ASC;";
    ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, eng.Execute(ro, q));
    const std::vector<Row> actual = qr.Collect();
    std::vector<Row> expected;
    for (const Row& r : full_rows) {
      const int64_t rn = r[3].AsInt64();
      if (exact_target >= 0 ? (rn == exact_target) : (rn <= max_rn)) {
        expected.push_back(r);
      }
    }
    EXPECT_EQ(actual, expected) << pred;
  };

  check_bound("rn <= 3", -1, 3);
  check_bound("rn < 3", -1, 2);
  check_bound("2 >= rn", -1, 2);
  check_bound("rn = 2", 2, 2);
  check_bound("rn <= 0", -1, 0);
  EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST(PipelineP3bTest, PipelineCallSharedScalarExtendedTypesAndByteCap) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("pipe_call_ss_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto txn = db->BeginReadOnlyContext();
  const Schema outer_schema("t", {Column("id", ValueType::kInt64)});

  auto make_target = [](const Schema& sc, Value v,
                        std::shared_ptr<std::atomic<size_t>> pulls) {
    struct CountingValueSource final : PipelineSource {
      Schema schema;
      Value val;
      std::shared_ptr<std::atomic<size_t>> counter;
      bool done{false};
      CountingValueSource(Schema s, Value v_in,
                          std::shared_ptr<std::atomic<size_t>> c)
          : schema(std::move(s)), val(std::move(v_in)), counter(std::move(c)) {}
      Status Open(PipelineContext*) override {
        done = false;
        return Status::kSuccess;
      }
      StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                              size_t) override {
        if (done) return false;
        done = true;
        counter->fetch_add(1, std::memory_order_relaxed);
        DataChunk tmp(schema, 1);
        tmp.Append(Row({val}));
        RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
        return true;
      }
      [[nodiscard]] std::string Describe() const override {
        return "CountingValueSource";
      }
    };
    auto g = std::make_shared<PipelineGraph>();
    g->output_schema = sc;
    auto src = std::make_shared<CountingValueSource>(sc, std::move(v),
                                                     std::move(pulls));
    g->stages.push_back(PipelineStage{
        .id = 0,
        .name = "Scalar",
        .source = src,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    auto plan = std::make_shared<PipelineStatePlan>();
    const size_t slot = plan->Declare(src);
    plan->initialize.push_back(
        {.run = [slot, src](PipelineSlots& s) { s.values[slot] = src; }});
    plan->BindStage(g->stages.front());
    g->state_plan = std::move(plan);
    g->CompileRegionControl();
    return g;
  };

  struct Case {
    const char* name;
    ValueType type;
    Value value;
    bool expect_cached;
  };
  const std::string big_str(size_t{65} << 10, 'Z');
  const std::vector<Case> cases{
      {"numeric", ValueType::kNumeric,
       Value::Numeric(Numeric128::FromInt64(12340, 3)), true},
      {"varchar_ci", ValueType::kVarChar,
       Value(std::string("MixedCase"))
           .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive)),
       true},
      {"bytes_nul", ValueType::kBytes,
       Value::Bytes(std::string_view("a\0b", 3)), true},
      {"timestamp", ValueType::kTimestamp,
       Value::Timestamp({1700000000, 123, 0}), true},
      {"datetime", ValueType::kDatetime, Value::Datetime({1700000000, 456, 0}),
       true},
      {"time", ValueType::kTime, Value::TimeFromNanos(3661000000000LL), true},
      {"interval", ValueType::kInterval, Value::Interval({1, 2, 3}), true},
      {"neg_zero", ValueType::kDouble, Value(-0.0), true},
      {"oversized_varchar", ValueType::kVarChar, Value(std::string(big_str)),
       false},
  };

  struct ParallelSubqueryOp final : PipelineOperator {
    std::shared_ptr<SelectStatement> stmt;
    Schema in_schema;
    explicit ParallelSubqueryOp(std::shared_ptr<SelectStatement> s, Schema sc)
        : stmt(std::move(s)), in_schema(std::move(sc)) {}
    [[nodiscard]] bool IsParallelSafe() const noexcept override { return true; }
    [[nodiscard]] std::unique_ptr<PipelineOperator> CloneForWorker()
        const override {
      return std::make_unique<ParallelSubqueryOp>(stmt, in_schema);
    }
    Status ProcessTile(PipelineContext*, const TileView& input,
                       TileArena& arena, TileView* output, bool*) override {
      output->Reset();
      auto* eval = ActiveThreadEvaluationContext();
      if (!eval) return Status::kRuntimeError;
      DataChunk tmp;
      for (uint32_t i = 0; i < input.Size(); ++i) {
        const Row r = input.RowAt(i);
        ASSIGN_OR_RETURN(EvaluationContext::SubqueryResult, res,
                         eval->RunSubqueryWithSchema(*stmt, &r, &in_schema));
        if (res.values.size() != 1) return Status::kRuntimeError;
        tmp.Append(Row({res.values.front()}));
      }
      return TileViewFromDataChunk(tmp, arena, output);
    }
    [[nodiscard]] std::string Describe() const override {
      return "ParallelSubqueryOp";
    }
  };

  struct CollectingSink final : PipelineSink {
    Schema schema;
    std::mutex mu;
    std::vector<Row> rows;
    explicit CollectingSink(Schema s) : schema(std::move(s)) {}
    [[nodiscard]] bool SupportsParallelConsume() const noexcept override {
      return true;
    }
    Status Init(PipelineContext*, size_t) override { return Status::kSuccess; }
    Status ConsumeTile(PipelineContext*, size_t,
                       const TileView& input) override {
      std::scoped_lock lock(mu);
      for (uint32_t i = 0; i < input.Size(); ++i)
        rows.push_back(input.RowAt(i));
      return Status::kSuccess;
    }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext*) override {
      return std::shared_ptr<PipelineSource>(
          std::make_shared<RowVectorSource>(std::move(rows)));
    }
    [[nodiscard]] std::string Describe() const override {
      return "CollectingSink";
    }
  };

  struct TwoWorkerSource final : PipelineSource {
    Schema schema;
    std::atomic<size_t> next_worker{0};
    explicit TwoWorkerSource(Schema s) : schema(std::move(s)) {}
    [[nodiscard]] bool SupportsParallelPull() const noexcept override {
      return true;
    }
    [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
      return true;
    }
    Status Open(PipelineContext*) override { return Status::kSuccess; }
    Status OpenParallel(PipelineContext*, size_t) override {
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    StatusOr<bool> NextTileParallel(PipelineContext*, size_t worker_id,
                                    TileArena& arena, TileView* out,
                                    size_t) override {
      const size_t mask = size_t{1} << worker_id;
      if ((next_worker.fetch_or(mask, std::memory_order_relaxed) & mask) != 0) {
        return false;
      }
      DataChunk tmp(schema, 1);
      tmp.Append(Row({Value(static_cast<int64_t>(worker_id))}));
      RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
      return true;
    }
    [[nodiscard]] std::string Describe() const override {
      return "TwoWorkerSource";
    }
  };

  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{8} << 20, 0, 0, false);
  const ScopeExit restore([&] {
    budget.ApplyConfigForTest(ProcessMemoryBudget::ComputeConfigFromEnv(),
                              true);
  });
  for (const auto& tc : cases) {
    SCOPED_TRACE(tc.name);
    auto stmt = std::make_shared<SelectStatement>();
    auto binding = std::make_shared<PipelineCall>();
    binding->root = 1;
    binding->cacheable = true;
    auto pulls = std::make_shared<std::atomic<size_t>>(0);
    const Schema sub_sc("s", {Column("v", tc.type)});
    auto calls = std::make_shared<PipelineCalls>();
    calls->Add(stmt, PipelineCalls::Entry{
                         .binding = binding,
                         .target = make_target(sub_sc, tc.value, pulls)});
    PipelineGraph g;
    g.requested_dop = 2;
    g.output_schema = Schema("o", {Column("v", tc.type)});
    g.subquery_executor.calls = calls;
    auto sink = std::make_shared<CollectingSink>(g.output_schema);
    auto op = std::make_shared<ParallelSubqueryOp>(stmt, outer_schema);
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Work",
        .source = std::make_shared<TwoWorkerSource>(outer_schema),
        .operators = {std::move(op)},
        .sink = sink,
        .output_binding = nullptr,
    });
    QueryMemoryCoordinator coord(&budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{1} << 20));
    {
      PipelineExecutor exec(&txn, std::move(g), std::move(grant));
      const auto rows = DrainExecutor(&exec);
      ASSERT_EQ(exec.GetStatus(), Status::kSuccess) << exec.GetStatus();
      ASSERT_EQ(rows.size(), 2U);
      for (const Row& r : rows) {
        ASSERT_EQ(r[0].type, tc.type);
        if (tc.type == ValueType::kDouble) {
          EXPECT_EQ(std::bit_cast<uint64_t>(r[0].AsDouble()),
                    std::bit_cast<uint64_t>(-0.0));
        } else if (tc.type == ValueType::kNumeric) {
          EXPECT_EQ(r[0].AsNumeric().Scale(), tc.value.AsNumeric().Scale());
          EXPECT_EQ(r[0].AsNumeric().RawLo(), tc.value.AsNumeric().RawLo());
        } else if (tc.type == ValueType::kVarChar) {
          EXPECT_EQ(r[0].Collation(), tc.value.Collation());
          EXPECT_EQ(r[0].value.varchar_value, tc.value.value.varchar_value);
        } else {
          EXPECT_EQ(r[0], tc.value);
        }
      }
      if (tc.expect_cached) {
        EXPECT_EQ(pulls->load(), 1U);
      } else {
        EXPECT_EQ(pulls->load(), 2U);
      }
    }
    EXPECT_EQ(budget.QueryUsed(), 0U);
  }
  ASSERT_EQ(txn.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, PipelineCallExecuteCallEarlyStopAndGrantLimit) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("pipe_call_stop_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto txn = db->BeginReadOnlyContext();
  const Schema outer_schema("t", {Column("k", ValueType::kInt64)});
  const Schema sub_schema("s", {Column("v", ValueType::kInt64)});

  struct MultiBatchSource final : PipelineSource {
    Schema schema;
    std::vector<std::vector<Row>> batches;
    bool fail_on_second{false};
    size_t idx{0};
    std::shared_ptr<std::atomic<size_t>> pulled;
    MultiBatchSource(Schema s, std::vector<std::vector<Row>> b, bool fail2,
                     std::shared_ptr<std::atomic<size_t>> p)
        : schema(std::move(s)),
          batches(std::move(b)),
          fail_on_second(fail2),
          pulled(std::move(p)) {}
    Status Open(PipelineContext*) override {
      idx = 0;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                            size_t) override {
      if (idx >= batches.size()) return false;
      pulled->fetch_add(1, std::memory_order_relaxed);
      if (fail_on_second && idx == 1) {
        return StatusError(StatusCode::kRuntimeError, "boom on batch 2");
      }
      DataChunk tmp(schema, batches[idx].size());
      for (const Row& r : batches[idx]) tmp.Append(r);
      RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
      ++idx;
      return true;
    }
    [[nodiscard]] std::string Describe() const override {
      return "MultiBatchSource";
    }
  };

  auto run_shape = [&](PipelineCall::ResultShape shape,
                       std::vector<std::vector<Row>> batches,
                       bool fail_on_second, bool exists_expr,
                       size_t* batches_pulled) -> StatusOr<std::vector<Row>> {
    auto stmt = std::make_shared<SelectStatement>();
    auto binding = std::make_shared<PipelineCall>();
    binding->root = 1;
    binding->result_shape = shape;
    auto pulled = std::make_shared<std::atomic<size_t>>(0);
    auto target = std::make_shared<PipelineGraph>();
    target->output_schema = sub_schema;
    auto src = std::make_shared<MultiBatchSource>(
        sub_schema, std::move(batches), fail_on_second, pulled);
    target->stages.push_back(PipelineStage{
        .id = 0,
        .name = "Sub",
        .source = src,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    auto plan = std::make_shared<PipelineStatePlan>();
    const size_t slot = plan->Declare(src);
    plan->initialize.push_back(
        {.run = [slot, src](PipelineSlots& s) { s.values[slot] = src; }});
    plan->BindStage(target->stages.front());
    target->state_plan = std::move(plan);
    target->CompileRegionControl();
    auto calls = std::make_shared<PipelineCalls>();
    calls->Add(stmt,
               PipelineCalls::Entry{.binding = binding, .target = target});
    PipelineGraph g;
    g.output_schema = sub_schema;
    g.subquery_executor.calls = calls;
    Expression expr = exists_expr ? QueryExpressionExp(stmt, nullptr, true)
                                  : QueryExpressionExp(stmt);
    auto proj = std::make_shared<ProjectOp>(
        std::vector<NamedExpression>{{"v", std::move(expr)}}, outer_schema);
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Root",
        .source = std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(int64_t{1})})}),
        .operators = {std::move(proj)},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(&txn, std::move(g), QueryMemoryGrant{});
    auto rows = DrainExecutor(&exec);
    *batches_pulled = pulled->load();
    if (!exec.GetStatus().ok()) return exec.GetStatus();
    return rows;
  };

  size_t pulled = 0;
  // EXISTS stops after batch 1 (never pulls failing batch 2 or batch 3).
  auto ex_rows_or =
      run_shape(PipelineCall::ResultShape::kExists,
                {{Row({Value(10)})}, {Row({Value(20)})}, {Row({Value(30)})}},
                /*fail_on_second=*/true, /*exists_expr=*/true, &pulled);
  ASSERT_TRUE(ex_rows_or.HasValue()) << ex_rows_or.GetStatus();
  const std::vector<Row> ex_rows = ex_rows_or.MoveValue();
  EXPECT_EQ(pulled, 1U);
  ASSERT_EQ(ex_rows.size(), 1U);
  EXPECT_EQ(ex_rows[0][0].AsInt64(), 1);

  // EXISTS on empty returns FALSE.
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, ex_empty,
      run_shape(PipelineCall::ResultShape::kExists, {}, false, true, &pulled));
  ASSERT_EQ(ex_empty.size(), 1U);
  EXPECT_EQ(ex_empty[0][0].AsInt64(), 0);

  // kSingle: 0 rows -> NULL, 1 row -> value, 2+ rows -> immediate error
  // without pulling batch 3, batch 2 error -> propagated.
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, s0,
      run_shape(PipelineCall::ResultShape::kSingle, {}, false, false, &pulled));
  ASSERT_EQ(s0.size(), 1U);
  EXPECT_TRUE(s0[0][0].IsNull());

  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, s1,
                        run_shape(PipelineCall::ResultShape::kSingle,
                                  {{Row({Value(42)})}}, false, false, &pulled));
  ASSERT_EQ(s1.size(), 1U);
  EXPECT_EQ(s1[0][0].AsInt64(), 42);

  const auto s2 =
      run_shape(PipelineCall::ResultShape::kSingle,
                {{Row({Value(1)})}, {Row({Value(2)})}, {Row({Value(3)})}},
                false, false, &pulled);
  ASSERT_FALSE(s2.HasValue());
  EXPECT_EQ(s2.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(std::string(s2.GetStatus().GetMessage())
                .find("Scalar subquery produced more than one row"),
            std::string::npos);
  EXPECT_EQ(pulled, 2U);

  const auto serr =
      run_shape(PipelineCall::ResultShape::kSingle,
                {{Row({Value(1)})}, {Row({Value(2)})}}, true, false, &pulled);
  ASSERT_FALSE(serr.HasValue());
  EXPECT_NE(std::string(serr.GetStatus().GetMessage()).find("boom on batch 2"),
            std::string::npos);

  // Grant denial on ExecuteCall out.values returns kMemoryLimitExceeded.
  {
    auto& budget = ProcessMemoryBudget::Global();
    budget.ResetForTest(size_t{4} << 20, 0, 0, false);
    const ScopeExit restore([&] {
      budget.ApplyConfigForTest(ProcessMemoryBudget::ComputeConfigFromEnv(),
                                true);
    });
    auto stmt = std::make_shared<SelectStatement>();
    auto binding = std::make_shared<PipelineCall>();
    binding->root = 2;
    auto calls = std::make_shared<PipelineCalls>();
    calls->Add(stmt,
               PipelineCalls::Entry{.binding = binding, .target = nullptr});
    PipelineGraph g;
    g.output_schema = Schema("o", {Column("v", ValueType::kVarChar)});
    g.subquery_executor.calls = calls;
    g.subquery_executor.execute = [](TransactionContext&,
                                     const SelectStatement&,
                                     const relational_detail::Scope*)
        -> StatusOr<relational_detail::Relation> {
      relational_detail::Relation rel;
      rel.schema = Schema("s", {Column("v", ValueType::kVarChar)});
      rel.rows.push_back(Row({Value(std::string(size_t{20} << 10, 'x'))}));
      return rel;
    };
    auto proj = std::make_shared<ProjectOp>(
        std::vector<NamedExpression>{{"v", QueryExpressionExp(stmt)}},
        outer_schema);
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Root",
        .source = std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(int64_t{1})})}),
        .operators = {std::move(proj)},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    QueryMemoryCoordinator coord(&budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(128));
    {
      PipelineExecutor exec(&txn, std::move(g), std::move(grant));
      (void)DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    }
    EXPECT_EQ(budget.QueryUsed(), 0U);
  }

  ASSERT_EQ(txn.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, SubqueryCacheDoesNotAliasNegZeroCollationOrShape) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("pipe_call_alias_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto txn = db->BeginReadOnlyContext();
  const Schema outer_schema(
      "t", {Column("d", ValueType::kDouble), Column("s", ValueType::kVarChar)});
  auto stmt = std::make_shared<SelectStatement>();
  auto binding = std::make_shared<PipelineCall>();
  binding->root = 7;
  binding->outer_width = 2;
  binding->cacheable = true;
  binding->captures.push_back({0, ColumnName("t", "d")});
  binding->captures.push_back({1, ColumnName("t", "s")});
  auto calls = std::make_shared<PipelineCalls>();
  calls->Add(stmt, PipelineCalls::Entry{.binding = binding, .target = nullptr});
  size_t executed = 0;
  PipelineGraph g;
  g.output_schema = Schema("o", {Column("v", ValueType::kInt64)});
  g.subquery_executor.calls = calls;
  g.subquery_executor.execute = [&](TransactionContext&, const SelectStatement&,
                                    const relational_detail::Scope* outer)
      -> StatusOr<relational_detail::Relation> {
    ++executed;
    relational_detail::Relation rel;
    rel.schema = Schema("s", {Column("v", ValueType::kInt64)});
    rel.rows.push_back(Row({Value(static_cast<int64_t>(executed))}));
    (void)outer;
    return rel;
  };
  std::vector<Row> inputs{
      Row({Value(0.0), Value(std::string("a"))}),
      Row({Value(-0.0), Value(std::string("a"))}),
      Row({Value(0.0), Value(std::string("a"))
                           .WithCollation(static_cast<uint8_t>(
                               Collation::kCaseInsensitive))}),
      Row({Value(0.0), Value::Bytes("a")}),
      Row({Value(0.0), Value(std::string("a"))}),
  };
  auto proj = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{{"v", QueryExpressionExp(stmt)}},
      outer_schema);
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Root",
      .source = std::make_shared<RowVectorSource>(std::move(inputs)),
      .operators = {std::move(proj)},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor exec(&txn, std::move(g), QueryMemoryGrant{});
  const auto rows = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(executed, 4U);
  EXPECT_EQ(rows[0][0].AsInt64(), 1);
  EXPECT_EQ(rows[1][0].AsInt64(), 2);
  EXPECT_EQ(rows[2][0].AsInt64(), 3);
  EXPECT_EQ(rows[3][0].AsInt64(), 4);
  EXPECT_EQ(rows[4][0].AsInt64(), 1);
  ASSERT_EQ(txn.Abort(), Status::kSuccess);
}

TEST(PipelineP3bTest, GroupedAggStageOnePassDenseMissBufDemoteSpillAndSqlE2E) {
  const ScopedEnvVar jit_thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const ScopedEnvVar jit_disable("TINYLAMB_DISABLE_STAGE_JIT", nullptr);
  const bool has_jit = JitInt64Kernels::Available();

  auto make_sink = [](const Schema& in_sc, const Schema& out_sc,
                      bool with_minmax) {
    std::vector<Expression> gkeys{ColumnValueExp("k")};
    std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kCount, nullptr),
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v1")),
        AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v2")),
    };
    if (with_minmax) {
      aggs.push_back(
          AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v2")));
      aggs.push_back(
          AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v1")));
    }
    return std::make_unique<OocGroupAggSink>(in_sc, std::move(gkeys),
                                             std::move(aggs), out_sc);
  };

  auto drain_sink = [](OocGroupAggSink& sink, PipelineContext& ctx) {
    auto src_or = sink.Finalize(&ctx);
    EXPECT_EQ(src_or.GetStatus(), Status::kSuccess);
    auto src = src_or.MoveValue();
    EXPECT_EQ(src->Open(&ctx), Status::kSuccess);
    std::vector<Row> rows;
    DataChunk chunk;
    while (true) {
      auto more = TestNextChunk(*src, &ctx, &chunk, 1024);
      EXPECT_EQ(more.GetStatus(), Status::kSuccess);
      if (!more.HasValue() || !more.Value()) break;
      for (size_t r = 0; r < chunk.Size(); ++r) rows.push_back(chunk.RowAt(r));
    }
    return rows;
  };

  const Schema in_sc(
      "t", {Column("k", ValueType::kInt64), Column("v1", ValueType::kInt64),
            Column("v2", ValueType::kDouble)});
  const Schema out_full(
      "o",
      {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
       Column("s1", ValueType::kInt64), Column("a2", ValueType::kDouble),
       Column("mn2", ValueType::kDouble), Column("mx1", ValueType::kInt64)});
  const Schema out_basic(
      "o", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("s1", ValueType::kInt64), Column("a2", ValueType::kDouble)});

  // 1. 1-pass K2 DenseArray + L11 miss_rows + NULL key + duplicate misses +
  // TwoSum->ExactF64Sum promotion + NaN resume + selection mapping.
  {
    auto sink = make_sink(in_sc, out_full, /*with_minmax=*/true);
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(64ULL << 20));
    PipelineContext ctx(nullptr, std::move(grant), 32ULL << 20, {});
    ASSERT_EQ(sink->Init(&ctx, 1), Status::kSuccess);

    DataChunk b1(in_sc, 64);
    b1.Append(Row({Value(int64_t{5}), Value(int64_t{10}), Value(1e16)}));
    b1.Append(Row({Value(int64_t{5}), Value(int64_t{20}), Value(1.0)}));
    b1.Append(Row({Value(int64_t{5}), Value(int64_t{30}), Value(-1e16)}));
    b1.Append(Row({Value(int64_t{7}), Value(int64_t{100}), Value(2.5)}));
    b1.Append(Row({Value(int64_t{7}), Value(int64_t{200}),
                   Value(std::numeric_limits<double>::quiet_NaN())}));
    b1.Append(Row({Value(int64_t{7}), Value(int64_t{300}), Value(0.5)}));
    b1.Append(Row({Value(), Value(int64_t{40}), Value(4.0)}));
    b1.Append(Row({Value(), Value(int64_t{60}), Value(6.0)}));
    b1.Append(Row({Value(int64_t{9}), Value(), Value()}));
    b1.Append(Row({Value(int64_t{9}), Value(int64_t{11}), Value(3.0)}));
    ASSERT_EQ(TestConsumeChunk(*sink, &ctx, 0, b1), Status::kSuccess);

    // Second batch with selection vector hitting all existing dense groups.
    DataChunk b2(in_sc, 8);
    b2.Append(Row({Value(int64_t{999}), Value(int64_t{999}), Value(999.0)}));
    b2.Append(Row({Value(int64_t{5}), Value(int64_t{40}), Value(3.0)}));
    b2.Append(Row({Value(), Value(int64_t{50}), Value(5.0)}));
    b2.Append(Row({Value(int64_t{999}), Value(int64_t{999}), Value(999.0)}));
    b2.Append(Row({Value(int64_t{9}), Value(int64_t{22}), Value(5.0)}));
    TileArena wire = MakePipelineWireArena();
    TileView tile2;
    TileBuilder tb;
    tb.ResetUntyped(wire, b2.ColumnCount(), static_cast<uint32_t>(b2.Size()),
                    /*keep_positions=*/false, /*exact_capacity=*/true);
    for (size_t r = 0; r < b2.Size(); ++r) {
      ASSERT_EQ(tb.AppendRow(b2.RowAt(r), RowPosition{}), Status::kSuccess);
    }
    ASSERT_EQ(tb.Finish(&tile2), Status::kSuccess);
    std::array<uint32_t, 3> sel{1, 2, 4};
    tile2.SetSelection(sel.data(), static_cast<uint32_t>(sel.size()));
    ASSERT_EQ(sink->ConsumeTile(&ctx, 0, tile2), Status::kSuccess);

    const auto rows = drain_sink(*sink, ctx);

    std::ostringstream exp;
    sink->DumpExplain(exp, 0);
    if (has_jit) {
      EXPECT_NE(exp.str().find("jit_group_agg="), std::string::npos)
          << exp.str();
    }
    ASSERT_EQ(rows.size(), 4U);
    bool seen_5 = false, seen_7 = false, seen_9 = false, seen_null = false;
    for (const Row& r : rows) {
      if (r[0].IsNull()) {
        seen_null = true;
        EXPECT_EQ(r[1].AsInt64(), 3);
        EXPECT_EQ(r[2].AsInt64(), 150);
        EXPECT_DOUBLE_EQ(r[3].AsDouble(), 5.0);
        EXPECT_DOUBLE_EQ(r[4].AsDouble(), 4.0);
        EXPECT_EQ(r[5].AsInt64(), 60);
      } else if (r[0].AsInt64() == 5) {
        seen_5 = true;
        EXPECT_EQ(r[1].AsInt64(), 4);
        EXPECT_EQ(r[2].AsInt64(), 100);
        EXPECT_DOUBLE_EQ(r[3].AsDouble(), 1.0);
        EXPECT_DOUBLE_EQ(r[4].AsDouble(), -1e16);
        EXPECT_EQ(r[5].AsInt64(), 40);
      } else if (r[0].AsInt64() == 7) {
        seen_7 = true;
        EXPECT_EQ(r[1].AsInt64(), 3);
        EXPECT_EQ(r[2].AsInt64(), 600);
        EXPECT_TRUE(std::isnan(r[3].AsDouble()));
        EXPECT_TRUE(std::isnan(r[4].AsDouble()));
        EXPECT_EQ(r[5].AsInt64(), 300);
      } else if (r[0].AsInt64() == 9) {
        seen_9 = true;
        EXPECT_EQ(r[1].AsInt64(), 3);
        EXPECT_EQ(r[2].AsInt64(), 33);
        EXPECT_DOUBLE_EQ(r[3].AsDouble(), 4.0);
        EXPECT_DOUBLE_EQ(r[4].AsDouble(), 3.0);
        EXPECT_EQ(r[5].AsInt64(), 22);
      }
    }
    EXPECT_TRUE(seen_5 && seen_7 && seen_9 && seen_null);
    sink.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 2. INT64_MAX boundary + INT64_MIN out-of-domain DemoteDenseToHash mid-tile.
  {
    auto sink = make_sink(in_sc, out_basic, /*with_minmax=*/false);
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(64ULL << 20));
    PipelineContext ctx(nullptr, std::move(grant), 32ULL << 20, {});
    ASSERT_EQ(sink->Init(&ctx, 1), Status::kSuccess);

    constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
    constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
    DataChunk batch(in_sc, 16);
    batch.Append(Row({Value(kMax - 5), Value(int64_t{10}), Value(1.0)}));
    batch.Append(Row({Value(kMax - 5), Value(int64_t{20}), Value(3.0)}));
    batch.Append(Row({Value(kMax), Value(int64_t{30}), Value(5.0)}));
    batch.Append(Row({Value(kMin), Value(int64_t{40}), Value(7.0)}));
    batch.Append(Row({Value(kMin + 1), Value(int64_t{50}), Value(9.0)}));
    batch.Append(Row({Value(kMax), Value(int64_t{70}), Value(15.0)}));
    batch.Append(Row({Value(kMin), Value(int64_t{60}), Value(13.0)}));
    batch.Append(Row({Value(), Value(int64_t{99}), Value(11.0)}));
    ASSERT_EQ(TestConsumeChunk(*sink, &ctx, 0, batch), Status::kSuccess);

    const auto rows = drain_sink(*sink, ctx);

    ASSERT_EQ(rows.size(), 5U);
    std::unordered_map<int64_t, std::pair<int64_t, int64_t>> got;
    bool seen_null = false;
    for (const Row& r : rows) {
      if (r[0].IsNull()) {
        seen_null = true;
        EXPECT_EQ(r[1].AsInt64(), 1);
        EXPECT_EQ(r[2].AsInt64(), 99);
        EXPECT_DOUBLE_EQ(r[3].AsDouble(), 11.0);
      } else {
        got[r[0].AsInt64()] = {r[1].AsInt64(), r[2].AsInt64()};
      }
    }
    EXPECT_TRUE(seen_null);
    EXPECT_EQ(got[kMax - 5], (std::pair<int64_t, int64_t>{2, 30}));
    EXPECT_EQ(got[kMax], (std::pair<int64_t, int64_t>{2, 100}));
    EXPECT_EQ(got[kMin], (std::pair<int64_t, int64_t>{2, 100}));
    EXPECT_EQ(got[kMin + 1], (std::pair<int64_t, int64_t>{1, 50}));
    sink.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 3. Mid-drain FlushCompactInto (OOC spill) during 1-pass miss_rows drain.
  {
    auto sink = make_sink(in_sc, out_basic, /*with_minmax=*/false);
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(64ULL << 20));
    // 24 KiB budget: TryActivateDense reserves 16 KiB (kMinDenseSpan=4096),
    // leaving ~8 KiB so inserting ~250 distinct missed keys in one batch forces
    // FlushCompactInto mid-drain of stack_miss_buf without losing/duplicating.
    PipelineContext ctx(nullptr, std::move(grant), 24ULL << 10, {});
    ASSERT_EQ(sink->Init(&ctx, 1), Status::kSuccess);

    DataChunk batch(in_sc, 600);
    for (int64_t i = 0; i < 600; ++i) {
      const int64_t key = (i % 3 == 0) ? 0 : (1 + (i % 250));
      batch.Append(Row({Value(key), Value(int64_t{1}), Value(2.0)}));
    }
    ASSERT_EQ(TestConsumeChunk(*sink, &ctx, 0, batch), Status::kSuccess);

    const auto rows = drain_sink(*sink, ctx);

    std::unordered_map<int64_t, int64_t> expected;
    for (int64_t i = 0; i < 600; ++i) {
      const int64_t key = (i % 3 == 0) ? 0 : (1 + (i % 250));
      expected[key] += 1;
    }
    ASSERT_EQ(rows.size(), expected.size());
    int64_t total = 0;
    for (const Row& r : rows) {
      const int64_t k = r[0].AsInt64();
      ASSERT_TRUE(expected.contains(k));
      EXPECT_EQ(r[1].AsInt64(), expected[k]);
      EXPECT_EQ(r[2].AsInt64(), expected[k]);
      EXPECT_DOUBLE_EQ(r[3].AsDouble(), 2.0);
      total += r[1].AsInt64();
    }
    EXPECT_EQ(total, 600);
    sink.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // 4. Real-SQL E2E matching groupby_low_card shape.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create("p3b_b2_dense_" + RandomString()));
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    SqlEngine eng(*db);
    {
      TransactionContext w = db->BeginContext();
      auto ct = eng.Execute(
          w, "CREATE TABLE b2_fact (lo_key INT64, val1 INT64, val2 DOUBLE)");
      ASSERT_TRUE(ct.HasValue()) << eng.LastError();
      ct.Value().Drain();
      std::string ins = "INSERT INTO b2_fact VALUES ";
      for (int i = 0; i < 320; ++i) {
        if (i > 0) ins += ",";
        const int key = i % 16;
        const int v1 = 800 + (i % 400);
        ins += "(" + std::to_string(key) + "," + std::to_string(v1) + "," +
               std::to_string(static_cast<double>(key) + 0.5) + ")";
      }
      auto ir = eng.Execute(w, ins);
      ASSERT_TRUE(ir.HasValue()) << eng.LastError();
      ir.Value().Drain();
      ASSERT_EQ(w.PreCommit(), Status::kSuccess);
    }

    const std::string sql =
        "SELECT lo_key, COUNT(*) AS c, SUM(val1) AS s1, AVG(val2) AS a2 "
        "FROM b2_fact WHERE val1 >= 1000 GROUP BY lo_key ORDER BY lo_key ASC";
    std::vector<Row> rows;
    std::string explain;
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto r = eng.Execute(ro, sql);
      ASSERT_TRUE(r.HasValue()) << eng.LastError();
      rows = r.Value().Collect();
      auto er = eng.Execute(ro, "EXPLAIN ANALYZE " + sql);
      ASSERT_TRUE(er.HasValue()) << eng.LastError();
      for (const Row& line : er.Value().Collect()) {
        explain += std::string(line[0].value.varchar_value) + "\n";
      }
    }

    std::unordered_map<int64_t, std::pair<int64_t, int64_t>> oracle;
    for (int i = 0; i < 320; ++i) {
      const int v1 = 800 + (i % 400);
      if (v1 >= 1000) {
        auto& e = oracle[i % 16];
        e.first += 1;
        e.second += v1;
      }
    }
    ASSERT_EQ(rows.size(), oracle.size());
    for (const Row& r : rows) {
      const int64_t k = r[0].AsInt64();
      ASSERT_TRUE(oracle.contains(k));
      EXPECT_EQ(r[1].AsInt64(), oracle[k].first);
      EXPECT_EQ(r[2].AsInt64(), oracle[k].second);
      EXPECT_DOUBLE_EQ(r[3].AsDouble(), static_cast<double>(k) + 0.5);
    }
    EXPECT_NE(explain.find("legacy_source_ms=0"), std::string::npos) << explain;
    if (has_jit) {
      EXPECT_NE(explain.find("jit_group_agg="), std::string::npos) << explain;
    }
  }
}

TEST(PipelineP3bTest, WindowK15SortTieBreakLongVarCharAndTrailingKey) {
  const std::string prefix = "p3b_k15_win_tb_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  TransactionContext txn = db->BeginContext();
  ASSERT_EQ(eng.Execute(txn,
                        "CREATE TABLE t (id INT64, p INT64, s STRING, "
                        "tie INT64);")
                .GetStatus(),
            Status::kSuccess);

  const std::string shared_14 = "shared_prefix_";
  std::string values_sql = "INSERT INTO t VALUES ";
  struct InputItem {
    int64_t id;
    int64_t p;
    std::string s;
    int64_t tie;
  };
  std::vector<InputItem> items;
  items.reserve(1200);
  for (int i = 0; i < 1200; ++i) {
    const int64_t p = i % 2;
    const int bucket = (i * 37) % 10;
    const std::string s = shared_14 + std::to_string(bucket / 2);
    const int64_t tie = 100 - (i % 13);
    items.push_back({i, p, s, tie});
    if (i > 0) values_sql += ", ";
    values_sql += "(" + std::to_string(i) + ", " + std::to_string(p) + ", '" +
                  s + "', " + std::to_string(tie) + ")";
  }
  values_sql += ";";
  ASSIGN_OR_ASSERT_FAIL(QueryResult, ins_res, eng.Execute(txn, values_sql));
  EXPECT_EQ(ins_res.AffectedRows(), 1200) << eng.LastError();
  ASSERT_EQ(ins_res.GetStatus(), Status::kSuccess) << eng.LastError();
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);

  auto parse_metric = [](const std::string& explain,
                         const char* key) -> int64_t {
    const size_t pos = explain.find(key);
    if (pos == std::string::npos) return -1;
    const char* start = explain.c_str() + pos + std::strlen(key);
    char* end = nullptr;
    const long long val = std::strtoll(start, &end, 10);
    return end == start ? -1 : static_cast<int64_t>(val);
  };
  const std::string query =
      "SELECT id, p, s, tie, "
      "ROW_NUMBER() OVER (PARTITION BY p ORDER BY s ASC, tie DESC, id ASC) "
      "AS rn FROM t ORDER BY p ASC, rn ASC;";

  std::vector<Row> jit_rows;
  std::string jit_explain;
  {
    const ScopedEnvVar enable_jit("TINYLAMB_DISABLE_STAGE_JIT", nullptr);
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, er,
                          eng.Execute(ro, "EXPLAIN ANALYZE " + query));
    for (const Row& line : er.Collect()) {
      jit_explain += std::string(line[0].value.varchar_value) + "\n";
    }
    ASSERT_EQ(er.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, eng.Execute(ro, query));
    jit_rows = res.Collect();
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  std::vector<Row> c0_rows;
  std::string c0_explain;
  {
    const ScopedEnvVar disable_jit("TINYLAMB_DISABLE_STAGE_JIT", "1");
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, er,
                          eng.Execute(ro, "EXPLAIN ANALYZE " + query));
    for (const Row& line : er.Collect()) {
      c0_explain += std::string(line[0].value.varchar_value) + "\n";
    }
    ASSERT_EQ(er.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, eng.Execute(ro, query));
    c0_rows = res.Collect();
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
  }

  std::sort(items.begin(), items.end(),
            [](const InputItem& a, const InputItem& b) {
              if (a.p != b.p) return a.p < b.p;
              if (a.s != b.s) return a.s < b.s;
              if (a.tie != b.tie) return a.tie > b.tie;
              return a.id < b.id;
            });

  ASSERT_EQ(jit_rows.size(), items.size());
  EXPECT_EQ(jit_rows, c0_rows);
  // One-shot finalize gates CompileSortStage on n >= kOneShotSortJitMinRows
  // (1M), matching OocSortSink; this 1200-row sort must skip sync compilation.
  EXPECT_EQ(parse_metric(jit_explain, "jit_compiles="), 0) << jit_explain;
  EXPECT_EQ(parse_metric(c0_explain, "jit_compiles="), 0) << c0_explain;
  int64_t expected_rn = 1;
  for (size_t i = 0; i < items.size(); ++i) {
    if (i > 0 && items[i].p != items[i - 1].p) {
      expected_rn = 1;
    }
    EXPECT_EQ(jit_rows[i][0].AsInt64(), items[i].id);
    EXPECT_EQ(jit_rows[i][1].AsInt64(), items[i].p);
    EXPECT_EQ(jit_rows[i][2].AsStringView(), items[i].s);
    EXPECT_EQ(jit_rows[i][3].AsInt64(), items[i].tie);
    EXPECT_EQ(jit_rows[i][4].AsInt64(), expected_rn);
    ++expected_rn;
  }
}

TEST(PipelineP3bTest, TopNK15SharedFenceJitAndDisableParity) {
  const std::string prefix = "p3b_k15_topn_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  TransactionContext txn = db->BeginContext();
  ASSERT_EQ(eng.Execute(txn, "CREATE TABLE t (id INT64, k INT64, p INT64);")
                .GetStatus(),
            Status::kSuccess);
  constexpr int kTotalRows = 16384;
  for (int base = 0; base < kTotalRows; base += 1024) {
    std::string sql = "INSERT INTO t VALUES ";
    for (int i = 0; i < 1024; ++i) {
      const int id = base + i;
      const int64_t k = 0;
      const int64_t p = (id * 31) % 17;
      if (i > 0) sql += ", ";
      sql += "(" + std::to_string(id) + ", " + std::to_string(k) + ", " +
             std::to_string(p) + ")";
    }
    sql += ";";
    ASSIGN_OR_ASSERT_FAIL(QueryResult, ins, eng.Execute(txn, sql));
    ASSERT_EQ(ins.AffectedRows(), 1024) << eng.LastError();
    ASSERT_EQ(ins.GetStatus(), Status::kSuccess) << eng.LastError();
  }
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);

  auto parse_metric = [](const std::string& explain,
                         const char* key) -> int64_t {
    const size_t pos = explain.find(key);
    if (pos == std::string::npos) return -1;
    const char* start = explain.c_str() + pos + std::strlen(key);
    char* end = nullptr;
    const long long val = std::strtoll(start, &end, 10);
    return end == start ? -1 : static_cast<int64_t>(val);
  };
  const std::string query =
      "SELECT id, k, p FROM t ORDER BY k ASC, p DESC, id ASC LIMIT 25;";

  std::vector<Row> jit_rows;
  std::string jit_explain;
  {
    const ScopedEnvVar enable_jit("TINYLAMB_DISABLE_STAGE_JIT", nullptr);
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, er,
                          eng.Execute(ro, "EXPLAIN ANALYZE " + query));
    for (const Row& line : er.Collect()) {
      jit_explain += std::string(line[0].value.varchar_value) + "\n";
    }
    ASSERT_EQ(er.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, eng.Execute(ro, query));
    jit_rows = res.Collect();
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
  }
  std::vector<Row> c0_rows;
  std::string c0_explain;
  {
    const ScopedEnvVar disable_jit("TINYLAMB_DISABLE_STAGE_JIT", "1");
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, er,
                          eng.Execute(ro, "EXPLAIN ANALYZE " + query));
    for (const Row& line : er.Collect()) {
      c0_explain += std::string(line[0].value.varchar_value) + "\n";
    }
    ASSERT_EQ(er.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, eng.Execute(ro, query));
    c0_rows = res.Collect();
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
  }

  ASSERT_EQ(jit_rows.size(), 25U);
  EXPECT_EQ(jit_rows, c0_rows);
  EXPECT_GT(parse_metric(jit_explain, "fence_skipped="), 0) << jit_explain;
  EXPECT_GT(parse_metric(c0_explain, "fence_skipped="), 0) << c0_explain;
  if (JitInt64Kernels::Available()) {
    EXPECT_GT(parse_metric(jit_explain, "jit_compiles="), 0) << jit_explain;
  }
  EXPECT_EQ(parse_metric(c0_explain, "jit_compiles="), 0) << c0_explain;
}

TEST(PipelineP3bTest, TopNK15SkipsSyncCompileBelowMinRows) {
  const std::string prefix = "p3b_k15_topn_min_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  TransactionContext txn = db->BeginContext();
  ASSERT_EQ(eng.Execute(txn,
                        "CREATE TABLE t (id INT64, k1 INT64, k2 INT64, "
                        "k3 INT64);")
                .GetStatus(),
            Status::kSuccess);
  constexpr int kTotalRows = 3072;
  for (int base = 0; base < kTotalRows; base += 1024) {
    std::string sql = "INSERT INTO t VALUES ";
    for (int i = 0; i < 1024; ++i) {
      const int id = base + i;
      const int64_t k1 = 0;
      const int64_t k2 = (id * 31) % 17;
      const int64_t k3 = (id * 13) % 11;
      if (i > 0) sql += ", ";
      sql += "(" + std::to_string(id) + ", " + std::to_string(k1) + ", " +
             std::to_string(k2) + ", " + std::to_string(k3) + ")";
    }
    sql += ";";
    ASSIGN_OR_ASSERT_FAIL(QueryResult, ins, eng.Execute(txn, sql));
    ASSERT_EQ(ins.AffectedRows(), 1024) << eng.LastError();
    ASSERT_EQ(ins.GetStatus(), Status::kSuccess) << eng.LastError();
  }
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
  auto parse_metric = [](const std::string& explain,
                         const char* key) -> int64_t {
    const size_t pos = explain.find(key);
    if (pos == std::string::npos) return -1;
    const char* start = explain.c_str() + pos + std::strlen(key);
    char* end = nullptr;
    const long long val = std::strtoll(start, &end, 10);
    return end == start ? -1 : static_cast<int64_t>(val);
  };
  const std::string query =
      "SELECT id, k1, k2, k3 FROM t "
      "ORDER BY k1 ASC, k2 DESC, k3 ASC, id ASC LIMIT 25;";

  std::string explain;
  std::vector<Row> rows;
  {
    const ScopedEnvVar single_thread("TINYLAMB_MAX_THREADS", "1");
    const ScopedEnvVar enable_jit("TINYLAMB_DISABLE_STAGE_JIT", nullptr);
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, er,
                          eng.Execute(ro, "EXPLAIN ANALYZE " + query));
    for (const Row& line : er.Collect()) {
      explain += std::string(line[0].value.varchar_value) + "\n";
    }
    ASSERT_EQ(er.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, eng.Execute(ro, query));
    rows = res.Collect();
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
  }

  ASSERT_EQ(rows.size(), 25U);
  EXPECT_GT(parse_metric(explain, "fence_skipped="), 0) << explain;
  EXPECT_EQ(parse_metric(explain, "jit_compiles="), 0) << explain;
}

TEST(PipelineP3bTest, TopNK15OracleAllKeyTypesAndEmbeddedNul) {
  const std::string prefix = "p3b_k15_oracle_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  TransactionContext txn = db->BeginContext();
  ASSERT_EQ(eng.Execute(txn,
                        "CREATE TABLE t (id INT64, s STRING, d DOUBLE, "
                        "dec NUMERIC(12, 2));")
                .GetStatus(),
            Status::kSuccess);
  const std::array<std::string, 8> strs{
      "NULL",
      "CONCAT('0123456789abcdef', CODE_POINTS_TO_STRING([0]), 'a')",
      "CONCAT('0123456789abcdef', CODE_POINTS_TO_STRING([0]), 'z')",
      "'0123456789abcdef_a'",
      "'0123456789abcdef_z'",
      "'0123456789abcde0_x'",
      "'0123456789abcdeg_x'",
      "''",
  };
  const std::array<std::string, 7> dbls{
      "NULL", "IEEE_DIVIDE(0.0, 0.0)", "IEEE_DIVIDE(-1.0, 0.0)", "-0.0", "0.0",
      "1.5",  "IEEE_DIVIDE(1.0, 0.0)",
  };
  const std::array<std::string, 5> decs{
      "NULL", "-123.45", "-0.01", "0.00", "999.99",
  };
  constexpr int kRows = 1200;
  for (int base = 0; base < kRows; base += 400) {
    std::string sql = "INSERT INTO t VALUES ";
    for (int i = 0; i < 400; ++i) {
      const int id = base + i;
      if (i > 0) sql += ", ";
      sql += "(" + std::to_string(id) + ", " + strs[(id * 5) % strs.size()] +
             ", " + dbls[(id * 3) % dbls.size()] + ", " +
             decs[(id * 7) % decs.size()] + ")";
    }
    sql += ";";
    ASSIGN_OR_ASSERT_FAIL(QueryResult, ins, eng.Execute(txn, sql));
    ASSERT_EQ(ins.AffectedRows(), 400) << eng.LastError();
    ASSERT_EQ(ins.GetStatus(), Status::kSuccess) << eng.LastError();
  }
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);

  TransactionContext ro = db->BeginContext();
  const std::vector<std::string> order_clauses{
      "ORDER BY s ASC NULLS FIRST, d DESC NULLS LAST, dec ASC NULLS LAST, "
      "id ASC",
      "ORDER BY s DESC NULLS LAST, d ASC NULLS FIRST, dec DESC NULLS FIRST, "
      "id ASC",
      "ORDER BY d ASC NULLS FIRST, s ASC NULLS LAST, id ASC",
      "ORDER BY dec DESC NULLS LAST, s DESC NULLS FIRST, id ASC",
  };
  for (const std::string& oc : order_clauses) {
    const std::string full_sql = "SELECT id, s, d, dec FROM t " + oc + ";";
    ASSIGN_OR_ASSERT_FAIL(QueryResult, full_res, eng.Execute(ro, full_sql));
    const std::vector<Row> full_rows = full_res.Collect();
    ASSERT_EQ(full_res.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSERT_EQ(full_rows.size(), static_cast<size_t>(kRows));
    for (const size_t lim : {size_t{1}, size_t{7}, size_t{20}}) {
      const std::string lim_sql = "SELECT id, s, d, dec FROM t " + oc +
                                  " LIMIT " + std::to_string(lim) + ";";
      ASSIGN_OR_ASSERT_FAIL(QueryResult, lim_res, eng.Execute(ro, lim_sql));
      const std::vector<Row> lim_rows = lim_res.Collect();
      ASSERT_EQ(lim_res.GetStatus(), Status::kSuccess) << eng.LastError();
      ASSERT_EQ(lim_rows.size(), lim) << oc << " limit=" << lim;
      for (size_t i = 0; i < lim; ++i) {
        EXPECT_EQ(lim_rows[i][0], full_rows[i][0])
            << oc << " limit=" << lim << " row=" << i;
        EXPECT_EQ(lim_rows[i][1], full_rows[i][1])
            << oc << " limit=" << lim << " row=" << i;
        EXPECT_EQ(lim_rows[i][3], full_rows[i][3])
            << oc << " limit=" << lim << " row=" << i;
        const Value& ld = lim_rows[i][2];
        const Value& fd = full_rows[i][2];
        if (ld.IsNull() || fd.IsNull()) {
          EXPECT_EQ(ld.IsNull(), fd.IsNull())
              << oc << " limit=" << lim << " row=" << i;
        } else if (std::isnan(ld.AsDouble()) || std::isnan(fd.AsDouble())) {
          EXPECT_EQ(std::isnan(ld.AsDouble()), std::isnan(fd.AsDouble()))
              << oc << " limit=" << lim << " row=" << i;
        } else {
          EXPECT_DOUBLE_EQ(ld.AsDouble(), fd.AsDouble())
              << oc << " limit=" << lim << " row=" << i;
        }
      }
    }
  }
  EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
}

TEST(PipelineP3bTest, L24PartitionOwnedParallelBuildUsesFourXPartitions) {
  TestKnobsGuard knobs(64ULL << 20);
  QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(32ULL << 20, 32ULL << 20, 50));
  PipelineContext ctx(nullptr, std::move(grant));
  const Schema schema(
      "in", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64),
              Column("s", ValueType::kInt64)});
  auto cnt = AggregateExpressionExp(AggregationType::kCount, nullptr);
  auto sum = AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  OocGroupAggSink sink(schema, {ColumnValueExp("k")},
                       std::vector<Expression>{cnt, sum}, out_schema);
  constexpr size_t kWorkers = 4;
  ASSERT_EQ(sink.Init(&ctx, kWorkers), Status::kSuccess);

  std::unordered_map<int64_t, std::pair<int64_t, int64_t>> oracle;
  for (size_t w = 0; w < kWorkers; ++w) {
    DataChunk chunk(schema, 2000);
    for (int64_t i = 0; i < 2000; ++i) {
      const int64_t k = (i * 17 + static_cast<int64_t>(w)) % 1500;
      const int64_t v = (i % 97) - 48;
      chunk.Append(Row({Value(k), Value(v)}));
      auto& e = oracle[k];
      e.first += 1;
      e.second += v;
    }
    ASSERT_EQ(TestConsumeChunk(sink, &ctx, w, chunk), Status::kSuccess);
  }
  ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  ASSERT_EQ(src->Open(&ctx), Status::kSuccess);

  std::ostringstream dumped;
  sink.DumpExplain(dumped, 0);
  const std::string explain = dumped.str();
  EXPECT_NE(explain.find("compact_merge_width=16"), std::string::npos)
      << explain;
  EXPECT_TRUE(explain.find("write_plan=partition_owned(P=16)") !=
                  std::string::npos ||
              explain.find("write_plan=reserved_range") != std::string::npos)
      << explain;

  size_t seen_groups = 0;
  DataChunk out;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out));
    if (!got) break;
    for (size_t r = 0; r < out.Size(); ++r) {
      const int64_t k = out.ColumnAt(0).ValueAt(r).AsInt64();
      ASSERT_TRUE(oracle.contains(k));
      EXPECT_EQ(out.ColumnAt(1).ValueAt(r).AsInt64(), oracle[k].first);
      EXPECT_EQ(out.ColumnAt(2).ValueAt(r).AsInt64(), oracle[k].second);
      ++seen_groups;
    }
  }
  EXPECT_EQ(seen_groups, oracle.size());
}

TEST(PipelineP3bTest, RadixMergeFanoutScalesWithPartialGroups) {
  const size_t l24_4t = OocGroupAggSink::RadixPartCountForTest(4, 6000);
  const size_t small_8t = OocGroupAggSink::RadixPartCountForTest(8, 128000);
  const size_t medium_8t = OocGroupAggSink::RadixPartCountForTest(8, 524288);
  const size_t large_8t = OocGroupAggSink::RadixPartCountForTest(8, 2000000);
  const size_t large_2t = OocGroupAggSink::RadixPartCountForTest(2, 2000000);
  const size_t huge_8t = OocGroupAggSink::RadixPartCountForTest(8, 60000000);
  const size_t topk_8t =
      OocGroupAggSink::RadixPartCountForTest(8, 2000000, 16384);
  const size_t max_8t = OocGroupAggSink::RadixPartCountForTest(8, SIZE_MAX);

  EXPECT_EQ(l24_4t, 16U);
  EXPECT_EQ(small_8t, 32U);
  EXPECT_EQ(medium_8t, 32U);
  EXPECT_EQ(large_8t, 128U);
  EXPECT_EQ(large_2t, 128U);
  EXPECT_EQ(huge_8t, 1024U);
  EXPECT_EQ(topk_8t, 32U);
  EXPECT_EQ(max_8t, 1024U);
  for (size_t groups = 1; groups < (size_t{1} << 40); groups = groups * 3 + 1) {
    const size_t parts = OocGroupAggSink::RadixPartCountForTest(8, groups);
    EXPECT_TRUE(std::has_single_bit(parts)) << groups;
    EXPECT_GE(parts, 4U) << groups;
    EXPECT_LE(parts, 1024U) << groups;
    EXPECT_TRUE(parts == 1024U || groups / parts <= 16384U) << groups;
  }
}

// Each key lands in two of four workers, so the merge sees ~1.2M partial
// groups and fans out to P = 128 (past the 4 * DOP cap). Results must match
// an oracle for long (retained-arena) and short VARCHAR keys, NULL keys and
// wide exact sums, and every grant byte must come back once the output and
// the sink are gone.
enum class WideRadixMode : uint8_t {
  kAdmit,   // ample grant: one merge wave
  kNarrow,  // no spare grant: the plan narrows to several waves
  kRefuse,  // fixed operator budget: the serial merge spills instead
};

struct WideRadixRun {
  std::string explain;
  uint64_t retained_arenas{0};
  size_t used_after_release{0};
  size_t oracle_groups{0};
  size_t mismatches{0};
};

void RunWideRadixMerge(WideRadixMode mode, WideRadixRun* run) {
  const Schema schema(
      "in", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar),
             Column("v", ValueType::kDouble)});
  const Schema out_schema(
      "out",
      {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar),
       Column("cnt", ValueType::kInt64), Column("sum", ValueType::kDouble)});
  constexpr size_t kWorkers = 4;
  constexpr int64_t kKeys = 600000;
  auto key_value = [](int64_t k) { return k % 997 == 0 ? Value() : Value(k); };
  auto str_value = [](int64_t k) {
    if (k % 3 == 2) return Value();
    return Value(k % 3 == 0 ? "retained-long-key-" + std::to_string(k)
                            : std::to_string(k));
  };
  auto oracle_key = [](const Value& k, const Value& s) {
    return (k.IsNull() ? std::string("N") : std::to_string(k.AsInt64())) + "|" +
           (s.IsNull() ? std::string("N") : "s" + s.AsString());
  };
  std::optional<TestKnobsGuard> knobs;
  if (mode == WideRadixMode::kRefuse) knobs.emplace(size_t{64} << 20);
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{1} << 30));
  PipelineContext ctx(nullptr, std::move(grant), kWorkers);
  auto cnt = AggregateExpressionExp(AggregationType::kCount, nullptr);
  auto sum = AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  auto sink = std::make_unique<OocGroupAggSink>(
      schema, std::vector<Expression>{ColumnValueExp("k"), ColumnValueExp("s")},
      std::vector<Expression>{cnt, sum}, out_schema);
  ASSERT_SUCCESS(sink->Init(&ctx, kWorkers));
  std::unordered_map<std::string, std::pair<int64_t, int64_t>> oracle;
  for (size_t w = 0; w < kWorkers; ++w) {
    DataChunk chunk(schema, kDefaultVectorSize);
    auto append = [&](int64_t k, double v, int64_t exact) {
      chunk.Append(Row({key_value(k), str_value(k), Value(v)}));
      auto& e = oracle[oracle_key(key_value(k), str_value(k))];
      e.first += 1;
      e.second += exact;
    };
    for (int64_t k = 0; k < kKeys; ++k) {
      const auto home = static_cast<size_t>(k) % kWorkers;
      if (home != w && (home + 1) % kWorkers != w) continue;
      const int64_t v = (k % 7) - 3;
      append(k, static_cast<double>(v), v);
      if (k % 64 == 0 && home == w) {
        append(k, 1e300, 0);
        append(k, -1e300, 0);
      }
      if (chunk.Size() + 3 > kDefaultVectorSize) {
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, w, chunk));
        chunk.Reset(schema, kDefaultVectorSize);
      }
    }
    ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, w, chunk));
  }
  ASSERT_SUCCESS(sink->Combine(&ctx));
  const size_t held = mode == WideRadixMode::kNarrow
                          ? ctx.grant.GrantedBytes() - ctx.grant.UsedBytes()
                          : 0;
  ASSERT_TRUE(ctx.grant.TryConsume(held));

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink->Finalize(&ctx));
  ctx.grant.ReleaseConsumed(held);
  std::ostringstream dumped;
  sink->DumpExplain(dumped, 0);
  run->explain = dumped.str();
  run->retained_arenas = sink->RetainedKeyArenas();
  ASSERT_SUCCESS(src->Open(&ctx));
  std::unordered_map<std::string, std::pair<int64_t, double>> seen;
  DataChunk out;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out));
    if (!got) break;
    for (size_t r = 0; r < out.Size(); ++r) {
      const Row row = out.RowAt(r);
      ASSERT_TRUE(seen.emplace(oracle_key(row[0], row[1]),
                               std::pair{row[2].AsInt64(), row[3].AsDouble()})
                      .second);
    }
  }
  src.reset();
  sink.reset();

  run->used_after_release = ctx.grant.UsedBytes();
  run->oracle_groups = oracle.size();
  run->mismatches = oracle.size() > seen.size() ? oracle.size() - seen.size()
                                                : seen.size() - oracle.size();
  for (const auto& [key, expected] : oracle) {
    const auto it = seen.find(key);
    if (it == seen.end() || it->second.first != expected.first ||
        it->second.second != static_cast<double>(expected.second)) {
      ++run->mismatches;
    }
  }
}

size_t ExplainMergeWidth(const std::string& explain) {
  const std::string tag = "compact_merge_width=";
  const size_t at = explain.find(tag);
  return at == std::string::npos
             ? 0
             : static_cast<size_t>(std::stoul(explain.substr(at + tag.size())));
}

TEST(PipelineP3bTest, RadixMergeFansOutPastDopCapWithExactResults) {
  WideRadixRun admit;
  WideRadixRun narrow;

  ASSERT_NO_FATAL_FAILURE(RunWideRadixMerge(WideRadixMode::kAdmit, &admit));
  ASSERT_NO_FATAL_FAILURE(RunWideRadixMerge(WideRadixMode::kNarrow, &narrow));

  for (const WideRadixRun* run : {&admit, &narrow}) {
    EXPECT_NE(run->explain.find("write_plan=partition_owned(P=128)"),
              std::string::npos)
        << run->explain;
    EXPECT_EQ(run->retained_arenas, 4U);
    EXPECT_GT(run->oracle_groups, size_t{500000});
    EXPECT_EQ(run->mismatches, 0U);
    EXPECT_EQ(run->used_after_release, 0U);
  }
  EXPECT_EQ(ExplainMergeWidth(admit.explain), 128U) << admit.explain;
  EXPECT_GT(ExplainMergeWidth(narrow.explain), 0U) << narrow.explain;
  EXPECT_LT(ExplainMergeWidth(narrow.explain), 128U) << narrow.explain;
}

TEST(PipelineP3bTest, RadixMergeRefusedPastDopCapFallsBackExactly) {
  WideRadixRun refuse;

  ASSERT_NO_FATAL_FAILURE(RunWideRadixMerge(WideRadixMode::kRefuse, &refuse));

  EXPECT_EQ(refuse.explain.find("compact_merge_width="), std::string::npos)
      << refuse.explain;
  EXPECT_EQ(refuse.explain.find("write_plan=partition_owned"),
            std::string::npos)
      << refuse.explain;
  EXPECT_EQ(refuse.retained_arenas, 0U);
  EXPECT_GT(refuse.oracle_groups, size_t{500000});
  EXPECT_EQ(refuse.mismatches, 0U);
  EXPECT_EQ(refuse.used_after_release, 0U);
}

TEST(PipelineP3bTest, R18SkewHotKeySplitAbsorbsHotKeysUnderSpill) {
  TestKnobsGuard knobs(16ULL << 20);
  QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      coord.AcquireGrant(size_t{256} << 10, size_t{256} << 10, 50));
  PipelineContext ctx(nullptr, std::move(grant));
  const Schema schema(
      "in", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64),
              Column("s", ValueType::kInt64)});
  auto cnt = AggregateExpressionExp(AggregationType::kCount, nullptr);
  auto sum = AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  OocGroupAggSink sink(schema, {ColumnValueExp("k")},
                       std::vector<Expression>{cnt, sum}, out_schema);
  ASSERT_EQ(sink.Init(&ctx, 1), Status::kSuccess);

  std::unordered_map<int64_t, std::pair<int64_t, int64_t>> oracle;
  int64_t null_cnt = 0;
  int64_t null_sum = 0;
  int64_t next_cold = 1000;
  for (int t = 0; t < 24; ++t) {
    DataChunk chunk(schema, 256);
    for (int i = 0; i < 256; ++i) {
      const int64_t v = (t * 256 + i) % 31 - 15;
      if (i % 10 == 0) {
        if (i % 30 == 0) {
          chunk.Append(Row({Value{}, Value(v)}));
          null_cnt += 1;
          null_sum += v;
        } else {
          const int64_t hk = (i % 20 == 0) ? 0 : 1;
          chunk.Append(Row({Value(hk), Value(v)}));
          oracle[hk].first += 1;
          oracle[hk].second += v;
        }
      } else {
        const int64_t ck = next_cold++;
        chunk.Append(Row({Value(ck), Value(v)}));
        oracle[ck].first += 1;
        oracle[ck].second += v;
      }
    }
    ASSERT_EQ(TestConsumeChunk(sink, &ctx, 0, chunk), Status::kSuccess);
  }
  ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  ASSERT_EQ(src->Open(&ctx), Status::kSuccess);

  std::ostringstream dumped;
  sink.DumpExplain(dumped, 0);
  const std::string explain = dumped.str();
  EXPECT_NE(explain.find("r18_hot_rows="), std::string::npos) << explain;

  size_t seen_groups = 0;
  bool seen_null = false;
  DataChunk out;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out));
    if (!got) break;
    for (size_t r = 0; r < out.Size(); ++r) {
      const Value kv = out.ColumnAt(0).ValueAt(r);
      if (kv.IsNull()) {
        EXPECT_FALSE(seen_null);
        seen_null = true;
        EXPECT_EQ(out.ColumnAt(1).ValueAt(r).AsInt64(), null_cnt);
        EXPECT_EQ(out.ColumnAt(2).ValueAt(r).AsInt64(), null_sum);
      } else {
        const int64_t k = kv.AsInt64();
        ASSERT_TRUE(oracle.contains(k));
        EXPECT_EQ(out.ColumnAt(1).ValueAt(r).AsInt64(), oracle[k].first);
        EXPECT_EQ(out.ColumnAt(2).ValueAt(r).AsInt64(), oracle[k].second);
      }
      ++seen_groups;
    }
  }
  EXPECT_TRUE(seen_null);
  EXPECT_EQ(seen_groups, oracle.size() + 1U);
}

TEST(PipelineP3bTest,
     OocSortSinkTupleK15MultiKeyVarCharParallelAndSpillFallback) {
  constexpr size_t kRows = 2048;
  const Schema schema(
      "tsort",
      {Column("id", ValueType::kInt64), Column("k1", ValueType::kInt64),
       Column("k2", ValueType::kVarChar), Column("k3", ValueType::kDouble)});
  const std::string p_base = "PREFIX12BYTE";
  const std::vector<std::string> strs{p_base + "_alpha",
                                      p_base + "_beta",
                                      p_base + std::string("\0x", 2),
                                      p_base + std::string("\0y", 2),
                                      "short",
                                      ""};
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    Value k1 =
        (i % 13 == 0) ? Value() : Value(static_cast<int64_t>((i * 7) % 19) - 9);
    Value k2 = (i % 17 == 0) ? Value()
                             : Value(std::string(strs[(i * 3) % strs.size()]));
    Value k3;
    if (i % 29 == 0) {
      k3 = Value();
    } else if (i % 29 == 1) {
      k3 = Value(nan);
    } else if (i % 29 == 2) {
      k3 = Value(-0.0);
    } else if (i % 29 == 3) {
      k3 = Value(+0.0);
    } else if (i % 29 == 4) {
      k3 = Value(inf);
    } else if (i % 29 == 5) {
      k3 = Value(-inf);
    } else {
      k3 = Value(static_cast<double>(static_cast<int64_t>(i % 11) - 5) * 0.5);
    }
    rows.emplace_back(Row({Value(static_cast<int64_t>(i)), std::move(k1),
                           std::move(k2), std::move(k3)}));
  }

  std::vector<OocSortSink::KeySpec> keys{
      {.expression = ColumnValueExp("k1"),
       .ascending = true,
       .nulls_first = true,
       .column_slot = 1},
      {.expression = ColumnValueExp("k2"),
       .ascending = false,
       .nulls_first = false,
       .column_slot = 2},
      {.expression = ColumnValueExp("k3"),
       .ascending = true,
       .nulls_first = false,
       .column_slot = 3},
      {.expression = ColumnValueExp("id"),
       .ascending = true,
       .nulls_first = true,
       .column_slot = 0},
  };
  auto run_sort = [&](size_t dop, size_t budget_bytes, bool force_spill,
                      std::vector<Row>* out_rows, bool* spilled_out) {
    const ScopedEnvVar spill_guard("TINYLAMB_ALWAYS_SPILL",
                                   force_spill ? "1" : nullptr);
    TestKnobsGuard knobs(std::max<size_t>(budget_bytes, 16ULL << 20));
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(budget_bytes, budget_bytes, 50));
    PipelineContext ctx(nullptr, std::move(grant));
    OocSortSink sink(keys, schema, /*limit=*/std::nullopt, /*offset=*/0, "Sort",
                     /*with_ties=*/false);
    ASSERT_EQ(sink.Init(&ctx, dop), Status::kSuccess);
    for (size_t base = 0; base < rows.size(); base += 256) {
      const size_t end = std::min(rows.size(), base + 256);
      DataChunk chunk(schema, 256);
      for (size_t i = base; i < end; ++i) {
        chunk.Append(rows[i]);
      }
      const size_t wid = (base / 256) % dop;
      ASSERT_EQ(TestConsumeChunk(sink, &ctx, wid, chunk), Status::kSuccess);
    }
    ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_EQ(src->Open(&ctx), Status::kSuccess);
    *spilled_out = sink.Spilled();
    out_rows->clear();
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out));
      if (!got) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        out_rows->push_back(out.RowAt(r));
      }
    }
  };

  std::vector<Row> ref_rows;
  std::vector<Row> tuple_1t;
  std::vector<Row> tuple_4t;
  std::vector<Row> tight_4t;
  bool ref_spilled = false;
  bool t1_spilled = false;
  bool t4_spilled = false;
  bool tight_spilled = false;
  run_sort(1, size_t{64} << 20, true, &ref_rows, &ref_spilled);
  run_sort(1, size_t{64} << 20, false, &tuple_1t, &t1_spilled);
  run_sort(4, size_t{64} << 20, false, &tuple_4t, &t4_spilled);
  run_sort(4, size_t{64} << 10, false, &tight_4t, &tight_spilled);

  ASSERT_EQ(ref_rows.size(), kRows);
  ASSERT_EQ(tuple_1t.size(), kRows);
  ASSERT_EQ(tuple_4t.size(), kRows);
  ASSERT_EQ(tight_4t.size(), kRows);
  EXPECT_FALSE(t1_spilled);
  EXPECT_FALSE(t4_spilled);
  EXPECT_EQ(tuple_1t, ref_rows);
  EXPECT_EQ(tuple_4t, ref_rows);
  EXPECT_EQ(tight_4t, ref_rows);
}

TEST(PipelineP3bTest, ParachuteFkInnerJoinPrunesReopensAndInvalidatesOnDml) {
  const std::string prefix = "p3b_parachute_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] {
    if (db != nullptr) db->DeleteAll();
  });
  auto run_exec = [](Database& d, const std::string& sql) {
    SqlEngine eng(d);
    TransactionContext txn = d.BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, eng.Execute(txn, sql));
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    if (sql.starts_with("INSERT") || sql.starts_with("UPDATE") ||
        sql.starts_with("DELETE")) {
      (void)res.AffectedRows();
    } else {
      (void)res.Collect();
    }
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
  };
  auto run_query = [](Database& d, const std::string& sql,
                      std::vector<Row>* rows_out, std::string* explain_out) {
    SqlEngine eng(d);
    TransactionContext ro = d.BeginReadOnlyContext();
    if (explain_out != nullptr) {
      explain_out->clear();
      ASSIGN_OR_ASSERT_FAIL(QueryResult, er,
                            eng.Execute(ro, "EXPLAIN ANALYZE " + sql));
      for (const Row& line : er.Collect()) {
        *explain_out += std::string(line[0].value.varchar_value) + "\n";
      }
      ASSERT_EQ(er.GetStatus(), Status::kSuccess) << eng.LastError();
    }
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, eng.Execute(ro, sql));
    *rows_out = res.Collect();
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  };
  auto parse_parachute_rows_skipped =
      [](const std::string& explain) -> int64_t {
    const std::string key = "Parachute(";
    const size_t p = explain.find(key);
    if (p == std::string::npos) return -1;
    const std::string rkey = "rows_skipped=";
    const size_t rp = explain.find(rkey, p);
    if (rp == std::string::npos) return -1;
    return std::stoll(explain.substr(rp + rkey.size()));
  };
  auto compact_in_order = [](Database& d,
                             const std::vector<std::string>& tables) {
    for (const std::string& tbl : tables) {
      TransactionContext cctx = d.BeginContext();
      ASSERT_EQ(d.CompactTableToTlcs(cctx, tbl, /*write_checkpoint=*/false,
                                     /*refresh_statistics=*/false),
                Status::kSuccess)
          << tbl;
      ASSERT_EQ(cctx.PreCommit(), Status::kSuccess);
    }
    ASSERT_EQ(d.WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus(),
              Status::kSuccess);
  };

  run_exec(*db,
           "CREATE TABLE pf_d1 (id INT64 PRIMARY KEY, r1 INT64 NOT NULL, "
           "v1 INT64 NOT NULL);");
  run_exec(*db,
           "CREATE TABLE pf_d2 (id INT64 PRIMARY KEY, r2 INT64 NOT NULL, "
           "v2 INT64 NOT NULL);");
  run_exec(*db,
           "CREATE TABLE pf_fact (id INT64 PRIMARY KEY, "
           "d1_id INT64 NOT NULL REFERENCES pf_d1(id), "
           "d2_id INT64 NOT NULL REFERENCES pf_d2(id), "
           "amt INT64 NOT NULL);");
  constexpr int kDim = 40;
  constexpr int kFact = 1600;
  {
    std::string sql = "INSERT INTO pf_d1 VALUES ";
    for (int i = 0; i < kDim; ++i) {
      if (i > 0) sql += ", ";
      sql += "(" + std::to_string(i) + "," + std::to_string(i % 20) + "," +
             std::to_string((i % 17) + 1) + ")";
    }
    run_exec(*db, sql + ";");
  }
  {
    std::string sql = "INSERT INTO pf_d2 VALUES ";
    for (int i = 0; i < kDim; ++i) {
      if (i > 0) sql += ", ";
      sql += "(" + std::to_string(i) + "," + std::to_string(i % 20) + "," +
             std::to_string((i % 23) + 1) + ")";
    }
    run_exec(*db, sql + ";");
  }
  for (int base = 0; base < kFact; base += 400) {
    std::string sql = "INSERT INTO pf_fact VALUES ";
    for (int i = 0; i < 400; ++i) {
      const int id = base + i;
      if (i > 0) sql += ", ";
      sql += "(" + std::to_string(id) + "," + std::to_string((id * 7) % kDim) +
             "," + std::to_string((id * 11 + id / 20) % kDim) + "," +
             std::to_string((id % 97) + 1) + ")";
    }
    run_exec(*db, sql + ";");
  }
  const std::string query =
      "SELECT COUNT(*), SUM(f.amt + d1.v1 + d2.v2) "
      "FROM pf_fact f JOIN pf_d1 d1 ON f.d1_id = d1.id "
      "JOIN pf_d2 d2 ON f.d2_id = d2.id "
      "WHERE d1.r1 = 0 AND d2.r2 = 0;";
  const std::string empty_query =
      "SELECT COUNT(*) FROM pf_fact f JOIN pf_d1 d1 ON f.d1_id = d1.id "
      "WHERE d1.r1 IN (999, 1000);";

  std::vector<Row> ref_rows;
  run_exec(*db, "ANALYZE TABLE pf_d1;");
  run_exec(*db, "ANALYZE TABLE pf_d2;");
  run_exec(*db, "ANALYZE TABLE pf_fact;");
  run_query(*db, query, &ref_rows, nullptr);
  ASSERT_EQ(ref_rows.size(), 1U);
  ASSERT_GT(ref_rows[0][0].value.int_value, 0);
  compact_in_order(*db, {"pf_d1", "pf_d2", "pf_fact"});
  std::vector<Row> pruned_rows;
  std::string explain;
  run_query(*db, query, &pruned_rows, &explain);
  EXPECT_EQ(pruned_rows, ref_rows);
  EXPECT_GT(parse_parachute_rows_skipped(explain), 0) << explain;

  std::vector<Row> empty_rows;
  std::string empty_explain;
  run_query(*db, empty_query, &empty_rows, &empty_explain);
  ASSERT_EQ(empty_rows.size(), 1U);
  EXPECT_EQ(empty_rows[0][0].value.int_value, 0);
  EXPECT_TRUE(empty_explain.find("EmptyBuildShortCircuit") !=
                  std::string::npos ||
              parse_parachute_rows_skipped(empty_explain) == kFact)
      << empty_explain;

  db.reset();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db2,
                        Database::Create(prefix));
  db = std::move(db2);
  std::vector<Row> reopen_rows;
  std::string reopen_explain;
  run_query(*db, query, &reopen_rows, &reopen_explain);
  EXPECT_EQ(reopen_rows, ref_rows);
  EXPECT_GT(parse_parachute_rows_skipped(reopen_explain), 0) << reopen_explain;

  run_exec(*db, "INSERT INTO pf_fact VALUES (9999, 0, 0, 100);");
  std::vector<Row> after_child_ins;
  std::string child_ins_explain;
  run_query(*db, query, &after_child_ins, &child_ins_explain);
  EXPECT_EQ(after_child_ins[0][0].value.int_value,
            ref_rows[0][0].value.int_value + 1);
  EXPECT_EQ(parse_parachute_rows_skipped(child_ins_explain), -1)
      << child_ins_explain;

  compact_in_order(*db, {"pf_fact"});
  std::vector<Row> recompacted_rows;
  std::string recompacted_explain;
  run_query(*db, query, &recompacted_rows, &recompacted_explain);
  EXPECT_EQ(recompacted_rows, after_child_ins);
  EXPECT_GT(parse_parachute_rows_skipped(recompacted_explain), 0)
      << recompacted_explain;

  run_exec(*db, "UPDATE pf_d1 SET r1 = 0 WHERE id = 14;");
  std::vector<Row> after_parent_upd;
  std::string parent_upd_explain;
  run_query(*db, query, &after_parent_upd, &parent_upd_explain);
  EXPECT_GT(after_parent_upd[0][0].value.int_value,
            after_child_ins[0][0].value.int_value);
  EXPECT_EQ(parse_parachute_rows_skipped(parent_upd_explain), 1520)
      << parent_upd_explain;

  run_exec(*db, "UPDATE pf_d2 SET r2 = 0 WHERE id = 1;");
  std::vector<Row> after_both_upd;
  std::string both_upd_explain;
  run_query(*db, query, &after_both_upd, &both_upd_explain);
  EXPECT_GE(after_both_upd[0][0].value.int_value,
            after_parent_upd[0][0].value.int_value);
  EXPECT_EQ(parse_parachute_rows_skipped(both_upd_explain), -1)
      << both_upd_explain;
}

TEST(PipelineP3bTest, ParachuteSkipsOuterAntiAndNonEnforcedFk) {
  const std::string prefix = "p3b_parachute_neg_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  auto run_exec = [&](const std::string& sql) {
    SqlEngine eng(*db);
    TransactionContext txn = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, eng.Execute(txn, sql));
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    if (sql.starts_with("INSERT") || sql.starts_with("UPDATE") ||
        sql.starts_with("DELETE")) {
      (void)res.AffectedRows();
    } else {
      (void)res.Collect();
    }
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
  };
  auto run_query = [&](const std::string& sql, std::vector<Row>* rows_out,
                       std::string* explain_out) {
    SqlEngine eng(*db);
    TransactionContext ro = db->BeginReadOnlyContext();
    explain_out->clear();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, er,
                          eng.Execute(ro, "EXPLAIN ANALYZE " + sql));
    for (const Row& line : er.Collect()) {
      *explain_out += std::string(line[0].value.varchar_value) + "\n";
    }
    ASSERT_EQ(er.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, eng.Execute(ro, sql));
    *rows_out = res.Collect();
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSERT_EQ(ro.PreCommit(), Status::kSuccess);
  };

  run_exec("CREATE TABLE p (id INT64 PRIMARY KEY, r1 INT64 NOT NULL);");
  run_exec(
      "CREATE TABLE c_fk (id INT64 PRIMARY KEY, "
      "p_id INT64 NOT NULL REFERENCES p(id), amt INT64 NOT NULL);");
  run_exec(
      "CREATE TABLE c_nf (id INT64 PRIMARY KEY, "
      "p_id INT64 NOT NULL, amt INT64 NOT NULL);");
  for (int i = 0; i < 20; ++i) {
    run_exec("INSERT INTO p VALUES (" + std::to_string(i) + "," +
             std::to_string(i % 10) + ");");
  }
  {
    std::string fk_sql = "INSERT INTO c_fk VALUES ";
    std::string nf_sql = "INSERT INTO c_nf VALUES ";
    for (int i = 0; i < 200; ++i) {
      if (i > 0) {
        fk_sql += ", ";
        nf_sql += ", ";
      }
      const std::string tup = "(" + std::to_string(i) + "," +
                              std::to_string(i % 20) + "," +
                              std::to_string(i + 1) + ")";
      fk_sql += tup;
      nf_sql += tup;
    }
    run_exec(fk_sql + ";");
    run_exec(nf_sql + ";");
  }
  for (const std::string& tbl : {"p", "c_fk", "c_nf"}) {
    TransactionContext cctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(cctx, tbl, /*write_checkpoint=*/false,
                                     /*refresh_statistics=*/false),
              Status::kSuccess);
    ASSERT_EQ(cctx.PreCommit(), Status::kSuccess);
  }

  std::vector<Row> left_rows;
  std::string left_explain;
  run_query(
      "SELECT COUNT(*) FROM c_fk LEFT OUTER JOIN p "
      "ON c_fk.p_id = p.id AND p.r1 = 0;",
      &left_rows, &left_explain);
  std::vector<Row> anti_rows;
  std::string anti_explain;
  run_query(
      "SELECT COUNT(*) FROM c_fk WHERE NOT EXISTS "
      "(SELECT 1 FROM p WHERE p.id = c_fk.p_id AND p.r1 = 0);",
      &anti_rows, &anti_explain);
  std::vector<Row> nf_rows;
  std::string nf_explain;
  run_query(
      "SELECT COUNT(*) FROM c_nf JOIN p ON c_nf.p_id = p.id WHERE p.r1 = 0;",
      &nf_rows, &nf_explain);

  EXPECT_EQ(left_rows[0][0].value.int_value, 200);
  EXPECT_EQ(left_explain.find("Parachute("), std::string::npos) << left_explain;
  EXPECT_EQ(anti_rows[0][0].value.int_value, 180);
  EXPECT_EQ(anti_explain.find("Parachute("), std::string::npos) << anti_explain;
  EXPECT_EQ(nf_rows[0][0].value.int_value, 20);
  EXPECT_EQ(nf_explain.find("Parachute("), std::string::npos) << nf_explain;
}

TEST(PipelineP3bTest, ParachuteTlcsPinFastPathPrunesBlocksAndRows) {
  const std::string prefix = "p3b_parachute_pin_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] {
    if (db != nullptr) db->DeleteAll();
  });
  {
    SqlEngine eng(*db);
    TransactionContext txn = db->BeginContext();
    ASSERT_EQ(
        eng.Execute(txn, "CREATE TABLE pin_p (id INT64 PRIMARY KEY, r1 INT64);")
            .GetStatus(),
        Status::kSuccess);
    ASSERT_EQ(eng.Execute(txn,
                          "CREATE TABLE pin_c (id INT64 PRIMARY KEY, "
                          "p_id INT64 REFERENCES pin_p(id), amt INT64);")
                  .GetStatus(),
              Status::kSuccess);
    std::string p_sql = "INSERT INTO pin_p VALUES ";
    for (int i = 0; i < 40; ++i) {
      if (i > 0) p_sql += ", ";
      p_sql += "(" + std::to_string(i) + "," + std::to_string(i % 20) + ")";
    }
    ASSIGN_OR_ASSERT_FAIL(QueryResult, p_ins, eng.Execute(txn, p_sql + ";"));
    ASSERT_EQ(p_ins.AffectedRows(), 40) << eng.LastError();
    ASSERT_EQ(p_ins.GetStatus(), Status::kSuccess) << eng.LastError();
    std::string c_sql = "INSERT INTO pin_c VALUES ";
    for (int i = 0; i < 800; ++i) {
      if (i > 0) c_sql += ", ";
      c_sql += "(" + std::to_string(i) + "," + std::to_string((i * 7) % 40) +
               "," + std::to_string(i) + ")";
    }
    ASSIGN_OR_ASSERT_FAIL(QueryResult, c_ins, eng.Execute(txn, c_sql + ";"));
    ASSERT_EQ(c_ins.AffectedRows(), 800) << eng.LastError();
    ASSERT_EQ(c_ins.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
  }
  for (const std::string& tbl : {"pin_p", "pin_c"}) {
    TransactionContext cctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(cctx, tbl, /*write_checkpoint=*/false,
                                     /*refresh_statistics=*/false),
              Status::kSuccess);
    ASSERT_EQ(cctx.PreCommit(), Status::kSuccess);
  }
  ASSERT_EQ(db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus(),
            Status::kSuccess);
  db.reset();
  const ScopedEnvVar tiny_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db2,
                        Database::Create(prefix));
  db = std::move(db2);

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, parent_tbl, db->GetTable(ro, "pin_p"));
  ASSIGN_OR_ASSERT_FAIL(Table, child_tbl, db->GetTable(ro, "pin_c"));
  auto backing = child_tbl.GetBackingTlcsStore();
  ASSERT_NE(backing, nullptr);
  ASSERT_TRUE(backing->IsPaged());
  auto run_pin_scan = [&](int64_t r1_target, size_t* seen_out,
                          std::string* explain_out) {
    ParallelTableScanSource scan(&child_tbl, child_tbl.GetSchema());
    scan.SetCapturePositions(false);
    scan.AddParachuteFilterSpec(ParallelTableScanSource::ParachuteScanSpec{
        .child_fk_col = 1,
        .parent_table = &parent_tbl,
        .parent_first_pid = parent_tbl.FirstPageId(),
        .parent_pk_col = 0,
        .parent_attr_col = 1,
        .fk_is_unsigned = false,
        .pk_is_unsigned = false,
        .attr_is_unsigned = false,
        .predicates = {ParachutePredicate{.kind = ParachutePredKind::kCompare,
                                          .op = BinaryOperation::kEquals,
                                          .value = r1_target,
                                          .is_unsigned = false}},
    });
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    auto counter = std::make_shared<RuntimeFactCounter>();
    scan.SetRuntimeFactCounter(counter);
    ASSERT_EQ(scan.OpenParallel(&ctx, 1), Status::kSuccess);
    EXPECT_GT(counter->rf_attach_count.load(std::memory_order_acquire), 0U);
    TileArena arena(nullptr);
    TileView tile;
    *seen_out = 0;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            scan.NextTileParallel(&ctx, 0, arena, &tile, 1024));
      if (!got) break;
      const auto& ids = tile.Col(0);
      const auto* id_vals = static_cast<const int64_t*>(ids.data);
      for (uint32_t i = 0; i < tile.Size(); ++i) {
        const uint32_t phys = tile.MapRow(i);
        const int64_t id = id_vals[phys];
        EXPECT_EQ(((id * 7) % 40) % 20, r1_target);
        ++(*seen_out);
      }
    }
    std::ostringstream exp;
    scan.DumpExplain(exp, 0);
    *explain_out = exp.str();
  };
  size_t seen = 0;
  std::string explain;
  run_pin_scan(0, &seen, &explain);
  size_t empty_seen = 0;
  std::string empty_explain;
  run_pin_scan(999, &empty_seen, &empty_explain);
  EXPECT_EQ(ro.PreCommit(), Status::kSuccess);

  EXPECT_EQ(seen, 40U);
  EXPECT_NE(explain.find("tlcs_pin=true"), std::string::npos) << explain;
  EXPECT_NE(explain.find("rows_skipped=760"), std::string::npos) << explain;
  EXPECT_EQ(empty_seen, 0U);
  EXPECT_NE(empty_explain.find("tlcs_pin=true"), std::string::npos)
      << empty_explain;
  EXPECT_NE(empty_explain.find("blocks_skipped="), std::string::npos)
      << empty_explain;
  EXPECT_NE(empty_explain.find("rows_skipped=800"), std::string::npos)
      << empty_explain;
  EXPECT_EQ(empty_explain.find("blocks_skipped=0,"), std::string::npos)
      << empty_explain;
}

TEST(PipelineP3bTest, ParachuteSkipsAllOnesAllowMaskFilter) {
  const std::string prefix = "p3b_parachute_noop_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  {
    SqlEngine eng(*db);
    TransactionContext txn = db->BeginContext();
    ASSERT_EQ(
        eng.Execute(txn, "CREATE TABLE np_p (id INT64 PRIMARY KEY, r1 INT64);")
            .GetStatus(),
        Status::kSuccess);
    ASSERT_EQ(eng.Execute(txn,
                          "CREATE TABLE np_c (id INT64 PRIMARY KEY, "
                          "p_id INT64 REFERENCES np_p(id));")
                  .GetStatus(),
              Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, p_ins,
        eng.Execute(txn, "INSERT INTO np_p VALUES (1, 10), (2, 20);"));
    ASSERT_EQ(p_ins.AffectedRows(), 2) << eng.LastError();
    ASSERT_EQ(p_ins.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, c_ins,
        eng.Execute(txn, "INSERT INTO np_c VALUES (1, 1), (2, 2);"));
    ASSERT_EQ(c_ins.AffectedRows(), 2) << eng.LastError();
    ASSERT_EQ(c_ins.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
  }
  for (const std::string& tbl : {"np_p", "np_c"}) {
    TransactionContext cctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(cctx, tbl, /*write_checkpoint=*/false,
                                     /*refresh_statistics=*/false),
              Status::kSuccess);
    ASSERT_EQ(cctx.PreCommit(), Status::kSuccess);
  }
  ASSERT_EQ(db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus(),
            Status::kSuccess);
  db.reset();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db2,
                        Database::Create(prefix));
  db = std::move(db2);
  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, parent_tbl, db->GetTable(ro, "np_p"));
  ASSIGN_OR_ASSERT_FAIL(Table, child_tbl, db->GetTable(ro, "np_c"));
  ASSERT_NE(child_tbl.GetBackingTlcsStore(), nullptr);
  ParallelTableScanSource scan(&child_tbl, child_tbl.GetSchema());
  scan.SetCapturePositions(false);
  scan.AddParachuteFilterSpec(ParallelTableScanSource::ParachuteScanSpec{
      .child_fk_col = 1,
      .parent_table = &parent_tbl,
      .parent_first_pid = parent_tbl.FirstPageId(),
      .parent_pk_col = 0,
      .parent_attr_col = 1,
      .fk_is_unsigned = false,
      .pk_is_unsigned = false,
      .attr_is_unsigned = false,
      .predicates = {ParachutePredicate{.kind = ParachutePredKind::kCompare,
                                        .op = BinaryOperation::kIsDistinctFrom,
                                        .value = 10,
                                        .is_unsigned = false}},
  });
  PipelineContext ctx(&ro, QueryMemoryGrant{});
  ASSERT_EQ(scan.OpenParallel(&ctx, 1), Status::kSuccess);
  TileArena arena(nullptr);
  TileView tile;
  size_t seen = 0;

  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          scan.NextTileParallel(&ctx, 0, arena, &tile, 1024));
    if (!got) break;
    seen += tile.Size();
  }
  std::ostringstream exp;
  scan.DumpExplain(exp, 0);
  const std::string explain = exp.str();
  EXPECT_EQ(ro.PreCommit(), Status::kSuccess);

  EXPECT_EQ(seen, 2U);
  EXPECT_EQ(explain.find("parachute"), std::string::npos) << explain;
}

TEST(PipelineP3bTest, ParachuteRejectsIncompleteUnionAllParentOrigin) {
  const std::string prefix = "p3b_parachute_union_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  {
    SqlEngine eng(*db);
    TransactionContext txn = db->BeginContext();
    ASSERT_EQ(
        eng.Execute(txn, "CREATE TABLE u_p (id INT64 PRIMARY KEY, r1 INT64);")
            .GetStatus(),
        Status::kSuccess);
    ASSERT_EQ(eng.Execute(txn,
                          "CREATE TABLE u_f (id INT64 PRIMARY KEY, "
                          "p_id INT64 REFERENCES u_p(id), amt INT64);")
                  .GetStatus(),
              Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, ip,
        eng.Execute(txn, "INSERT INTO u_p VALUES (0, 0), (1, 1);"));
    ASSERT_EQ(ip.AffectedRows(), 2) << eng.LastError();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, ifact,
        eng.Execute(txn, "INSERT INTO u_f VALUES (0, 0, 10), (1, 1, 20);"));
    ASSERT_EQ(ifact.AffectedRows(), 2) << eng.LastError();
    ASSERT_EQ(txn.PreCommit(), Status::kSuccess);
  }
  for (const std::string& tbl : {"u_p", "u_f"}) {
    TransactionContext cctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(cctx, tbl, /*write_checkpoint=*/false,
                                     /*refresh_statistics=*/false),
              Status::kSuccess);
    ASSERT_EQ(cctx.PreCommit(), Status::kSuccess);
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, p_tbl, db->GetTable(ro, "u_p"));
  ASSIGN_OR_ASSERT_FAIL(Table, f_tbl, db->GetTable(ro, "u_f"));
  Plan p_scan = std::make_shared<FullScanPlan>(
      p_tbl, TableStatistics(p_tbl.GetSchema()),
      std::vector<IntegerPeekCompare>{
          IntegerPeekCompare{1, BinaryOperation::kEquals, 0}});
  Plan p_val = std::make_shared<ValuesPlan>(
      p_tbl.GetSchema(), std::vector<Row>{Row({Value(1), Value(0)})});
  Plan u_plan = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{p_scan, p_val}, SetOperationKind::kUnionAll);
  Plan f_scan =
      std::make_shared<FullScanPlan>(f_tbl, TableStatistics(f_tbl.GetSchema()));
  Plan join = std::make_shared<ProductPlan>(
      f_scan, std::vector<ColumnName>{ColumnName("u_f", "p_id")}, u_plan,
      std::vector<ColumnName>{ColumnName("u_p", "id")});
  PipelineLoweringOptions opts;
  opts.capture_explain = true;
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(join, ro, opts));
  DataChunk chunk;
  std::vector<int64_t> seen_ids;
  while (exec->NextBatch(&chunk, 64) > 0) {
    for (size_t r = 0; r < chunk.Size(); ++r) {
      seen_ids.push_back(chunk.RowAt(r)[0].value.int_value);
    }
  }
  std::ostringstream exp;
  exec->Dump(exp, 0);

  std::ranges::sort(seen_ids);
  EXPECT_EQ(seen_ids, (std::vector<int64_t>{0, 1}));
  EXPECT_EQ(exp.str().find("Parachute("), std::string::npos) << exp.str();

  Plan p_const = std::make_shared<ProjectionPlan>(
      std::make_shared<FullScanPlan>(p_tbl, TableStatistics(p_tbl.GetSchema())),
      std::vector<NamedExpression>{
          NamedExpression("id", ConstantValueExp(Value(1))),
          NamedExpression("r1", ConstantValueExp(Value(0)))});
  Plan u_const_plan = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{p_scan, p_const}, SetOperationKind::kUnionAll);
  Plan join_const = std::make_shared<ProductPlan>(
      f_scan, std::vector<ColumnName>{ColumnName("u_f", "p_id")}, u_const_plan,
      std::vector<ColumnName>{ColumnName("u_p", "id")});
  ASSIGN_OR_ASSERT_FAIL(
      Executor, exec_const,
      PipelineLowering::LowerToExecutor(join_const, ro, opts));
  std::vector<int64_t> seen_const_ids;
  while (exec_const->NextBatch(&chunk, 64) > 0) {
    for (size_t r = 0; r < chunk.Size(); ++r) {
      seen_const_ids.push_back(chunk.RowAt(r)[0].value.int_value);
    }
  }
  std::ostringstream exp_const;
  exec_const->Dump(exp_const, 0);
  EXPECT_EQ(ro.PreCommit(), Status::kSuccess);

  std::ranges::sort(seen_const_ids);
  EXPECT_EQ(seen_const_ids, (std::vector<int64_t>{0, 1, 1}));
  EXPECT_EQ(exp_const.str().find("Parachute("), std::string::npos)
      << exp_const.str();
}

TEST(PipelineP3bTest, CompactStateNumericAndUnsignedParityOverflowAndSpill) {
  auto parse_num = [](std::string_view s, uint8_t scale = 9) {
    auto r = Numeric128::Parse(s, Numeric128::kMaxPrecision, scale);
    EXPECT_TRUE(r.HasValue()) << s;
    return Value::Numeric(r.Value());
  };

  // 1. Grouped NUMERIC SUM/AVG/MIN/MAX across mixed scales, parallel merge,
  //    and spill.
  const Schema n_in(
      "n", {Column("k", ValueType::kInt64), Column("v", ValueType::kNumeric)});
  const Schema n_out(
      "no",
      {Column("k", ValueType::kInt64), Column("s", ValueType::kNumeric),
       Column("a", ValueType::kNumeric), Column("mn", ValueType::kNumeric),
       Column("mx", ValueType::kNumeric)});
  const std::vector<Row> n_rows{
      Row({Value(int64_t{1}), parse_num("12.34", 2)}),
      Row({Value(int64_t{1}), parse_num("0.005", 3)}),
      Row({Value(int64_t{1}), Value()}),
      Row({Value(int64_t{2}), parse_num("-10.25", 2)}),
      Row({Value(int64_t{2}), parse_num("30.25", 2)}),
  };
  auto make_num_aggs = []() {
    return std::vector<Expression>{
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
        AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v")),
        AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v")),
        AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v")),
    };
  };
  for (bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    TestKnobsGuard guard(spill ? size_t{16} << 10 : 0, spill);
    auto sink = std::make_shared<OocGroupAggSink>(
        n_in, std::vector<Expression>{ColumnValueExp("k")}, make_num_aggs(),
        n_out, "CompactNum");
    sink->SetGroupEstimate(2, n_rows.size());
    EXPECT_GT(sink->PreferredGrantBytes(2), 0U);
    Status st;
    std::vector<Row> got = ExecuteSink(n_out, n_rows, sink, &st);
    ASSERT_EQ(st, Status::kSuccess);
    std::ranges::sort(got, [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    ASSERT_EQ(got.size(), 2U);
    EXPECT_EQ(got[0][1], parse_num("12.345", 3));
    EXPECT_EQ(got[0][2], parse_num("6.1725", 4));
    EXPECT_EQ(got[0][3], parse_num("0.005", 3));
    EXPECT_EQ(got[0][4], parse_num("12.34", 2));
    EXPECT_EQ(got[1][1], parse_num("20.00", 2));
    EXPECT_EQ(got[1][2], parse_num("10", 0));
    EXPECT_EQ(got[1][3], parse_num("-10.25", 2));
    EXPECT_EQ(got[1][4], parse_num("30.25", 2));
  }

  // 1b. >10^38 intermediate overflow under kNone fails identically to AggAcc,
  //     while kPartial defers via WideNumericSum across flush/spill and resets
  //     wide_numerics cleanly.
  const Schema nw_out(
      "nwo",
      {Column("k", ValueType::kInt64), Column("s", ValueType::kNumeric),
       Column("mn", ValueType::kNumeric), Column("mx", ValueType::kNumeric)});
  const std::vector<Row> nw_rows{
      Row({Value(int64_t{2}),
           parse_num("90000000000000000000000000000000000000", 0)}),
      Row({Value(int64_t{2}),
           parse_num("90000000000000000000000000000000000000", 0)}),
      Row({Value(int64_t{2}),
           parse_num("-90000000000000000000000000000000000000", 0)}),
      Row({Value(int64_t{2}), parse_num("1", 0)}),
  };
  for (bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    TestKnobsGuard guard(spill ? size_t{16} << 10 : 0, spill);
    auto sink = std::make_shared<OocGroupAggSink>(
        n_in, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
            AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v")),
            AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v")),
        },
        nw_out, "CompactNumWideNone");
    Status st;
    (void)ExecuteSink(nw_out, nw_rows, sink, &st);
    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
  }
  for (bool request_spill : {false, true}) {
    SCOPED_TRACE(request_spill);
    auto p_sum = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("v"), /*distinct=*/false);
    p_sum->SetPartialMode(PartialAggMode::kPartial);
    const Schema p_out(
        "np", {Column("k", ValueType::kInt64), Column("s", ValueType::kBytes)});
    PipelineContext pctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink psink(n_in, {ColumnValueExp("k")}, {Expression(p_sum)},
                          p_out, "CompactNumWidePartial");
    ASSERT_SUCCESS(psink.Init(&pctx, 1));
    DataChunk first(n_in, 2);
    first.Append(nw_rows[0]);
    first.Append(nw_rows[1]);
    DataChunk second(n_in, 2);
    second.Append(nw_rows[2]);
    second.Append(nw_rows[3]);
    ASSERT_SUCCESS(TestConsumeChunk(psink, &pctx, 0, first));
    if (request_spill) {
      ASSERT_SUCCESS(psink.OnSpillRequested(&pctx));
    }
    ASSERT_SUCCESS(TestConsumeChunk(psink, &pctx, 0, second));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, psrc,
                          psink.Finalize(&pctx));
    ASSERT_SUCCESS(psrc->Open(&pctx));
    std::vector<Row> partial_rows;
    DataChunk pchunk;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunk(*psrc, &pctx, &pchunk, 1024));
      if (!more) break;
      for (size_t i = 0; i < pchunk.Size(); ++i) {
        partial_rows.push_back(pchunk.RowAt(i));
      }
    }
    psrc.reset();

    auto f_sum = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("s"), /*distinct=*/false);
    f_sum->SetPartialMode(PartialAggMode::kFinal);
    const Schema f_out("nf", {Column("k", ValueType::kInt64),
                              Column("s", ValueType::kNumeric)});
    auto fsink = std::make_shared<OocGroupAggSink>(
        p_out, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{Expression(f_sum)}, f_out,
        "CompactNumWideFinal");
    Status f_st;
    const std::vector<Row> got = ExecuteSink(f_out, partial_rows, fsink, &f_st);
    ASSERT_EQ(f_st, Status::kSuccess);
    ASSERT_EQ(got.size(), 1U);
    EXPECT_EQ(got[0][1],
              parse_num("90000000000000000000000000000000000001", 0));
  }

  // 1c. Distinct kDec128 / mixed-scale NUMERIC rows in one group without AVG
  //     must never be run-folded as equal (B1 regression).
  const Expression num_expr =
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kAdd,
                          ConstantValueExp(parse_num("0.01", 2)));
  const Schema nr_out(
      "nro",
      {Column("k", ValueType::kInt64), Column("s", ValueType::kNumeric),
       Column("mn", ValueType::kNumeric), Column("mx", ValueType::kNumeric)});
  const std::vector<Row> nr_rows{
      Row({Value(int64_t{1}), parse_num("10000000000000000001.1", 1)}),
      Row({Value(int64_t{1}), parse_num("20000000000000000002.22", 2)}),
      Row({Value(int64_t{1}), parse_num("30000000000000000003.333", 3)}),
      Row({Value(int64_t{1}), parse_num("40000000000000000004.4444", 4)}),
      Row({Value(int64_t{1}), parse_num("40000000000000000004.4444", 4)}),
  };
  for (bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    TestKnobsGuard guard(spill ? size_t{16} << 10 : 0, spill);
    auto sink = std::make_shared<OocGroupAggSink>(
        n_in, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kSum, num_expr),
            AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v")),
            AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v")),
        },
        nr_out, "CompactNumDistinctRuns");
    Status st;
    const std::vector<Row> got = ExecuteSink(nr_out, nr_rows, sink, &st);
    ASSERT_EQ(st, Status::kSuccess);
    ASSERT_EQ(got.size(), 1U);
    EXPECT_EQ(got[0][1], parse_num("140000000000000000015.5918", 4));
    EXPECT_EQ(got[0][2], parse_num("10000000000000000001.1", 1));
    EXPECT_EQ(got[0][3], parse_num("40000000000000000004.4444", 4));
  }

  // 2. Grouped unsigned INT64 SUM/AVG/MIN/MAX above INT64_MAX, overflow
  //    check above UINT64_MAX, and valid AVG(UINT64_MAX, UINT64_MAX) under
  //    both spill=false and spill=true.
  Column ucol("u", ValueType::kInt64);
  ucol.SetUnsigned(true);
  const Schema u_in("u", {Column("k", ValueType::kInt64), ucol});
  const Schema u_out("uo", {Column("k", ValueType::kInt64), ucol,
                            Column("a", ValueType::kDouble), ucol, ucol});
  const uint64_t hi = (uint64_t{1} << 63) + 10ULL;
  const std::vector<Row> u_rows{
      Row({Value(int64_t{1}), Value(static_cast<int64_t>(hi)).WithUnsigned()}),
      Row({Value(int64_t{1}), Value(int64_t{5}).WithUnsigned()}),
  };
  auto u_sink = std::make_shared<OocGroupAggSink>(
      u_in, std::vector<Expression>{ColumnValueExp("k")},
      std::vector<Expression>{
          AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("u")),
          AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("u")),
          AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("u")),
          AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("u")),
      },
      u_out, "CompactUInt");
  Status u_st;
  const std::vector<Row> u_got = ExecuteSink(u_out, u_rows, u_sink, &u_st);
  ASSERT_EQ(u_st, Status::kSuccess);
  ASSERT_EQ(u_got.size(), 1U);
  EXPECT_TRUE(u_got[0][1].IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(u_got[0][1].value.int_value), hi + 5ULL);
  EXPECT_DOUBLE_EQ(u_got[0][2].AsDouble(),
                   (static_cast<double>(hi) + 5.0) / 2.0);
  EXPECT_EQ(static_cast<uint64_t>(u_got[0][3].value.int_value), 5ULL);
  EXPECT_EQ(static_cast<uint64_t>(u_got[0][4].value.int_value), hi);

  const Schema ov_out("ov", {Column("k", ValueType::kInt64), ucol});
  const Schema ua_out(
      "ua", {Column("k", ValueType::kInt64), Column("a", ValueType::kDouble)});
  const Row u_max_row({Value(int64_t{1}),
                       Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned()});
  const Row u_one_row({Value(int64_t{1}), Value(int64_t{1}).WithUnsigned()});
  for (bool request_spill : {false, true}) {
    SCOPED_TRACE(request_spill);
    {
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      OocGroupAggSink ovf_sink(
          u_in, {ColumnValueExp("k")},
          {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("u"))},
          ov_out, "CompactUIntOvf");
      ASSERT_SUCCESS(ovf_sink.Init(&ctx, 1));
      DataChunk c1(u_in, 1);
      c1.Append(u_max_row);
      DataChunk c2(u_in, 1);
      c2.Append(u_one_row);
      ASSERT_SUCCESS(TestConsumeChunk(ovf_sink, &ctx, 0, c1));
      if (request_spill) {
        ASSERT_SUCCESS(ovf_sink.OnSpillRequested(&ctx));
      }
      Status st = TestConsumeChunk(ovf_sink, &ctx, 0, c2);
      if (st == Status::kSuccess) {
        auto src_or = ovf_sink.Finalize(&ctx);
        if (!src_or.HasValue()) {
          st = src_or.GetStatus();
        } else {
          ASSERT_SUCCESS(src_or.Value()->Open(&ctx));
          DataChunk out;
          auto more_or = TestNextChunk(*src_or.Value(), &ctx, &out, 1024);
          if (!more_or.HasValue()) st = more_or.GetStatus();
        }
      }
      EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity);
    }
    {
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      OocGroupAggSink avg_sink(
          u_in, {ColumnValueExp("k")},
          {AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("u"))},
          ua_out, "CompactUIntAvgMax");
      ASSERT_SUCCESS(avg_sink.Init(&ctx, 1));
      DataChunk c1(u_in, 1);
      c1.Append(u_max_row);
      DataChunk c2(u_in, 1);
      c2.Append(u_max_row);
      ASSERT_SUCCESS(TestConsumeChunk(avg_sink, &ctx, 0, c1));
      if (request_spill) {
        ASSERT_SUCCESS(avg_sink.OnSpillRequested(&ctx));
      }
      ASSERT_SUCCESS(TestConsumeChunk(avg_sink, &ctx, 0, c2));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                            avg_sink.Finalize(&ctx));
      ASSERT_SUCCESS(src->Open(&ctx));
      DataChunk out;
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 1024));
      ASSERT_TRUE(more);
      ASSERT_EQ(out.Size(), 1U);
      EXPECT_DOUBLE_EQ(out.RowAt(0)[1].AsDouble(),
                       static_cast<double>(UINT64_MAX));
    }
  }
}

TEST(PipelineP3bTest, DictAsciiOnlyCiScanFilterAndFallbackParity) {
  const std::string prefix = "p3b_dict_ci_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  const uint8_t ci_tag = static_cast<uint8_t>(Collation::kCaseInsensitive);
  const uint8_t bin_tag = static_cast<uint8_t>(Collation::kBinary);
  Column c_id("id", ValueType::kInt64);
  Column c_ascii("s_ascii", ValueType::kVarChar);
  c_ascii.SetCollation(ci_tag);
  Column c_utf8("s_utf8", ValueType::kVarChar);
  c_utf8.SetCollation(ci_tag);
  Column c_bin("s_bin", ValueType::kVarChar);
  c_bin.SetCollation(bin_tag);
  const Schema sc("dci", {c_id, c_ascii, c_utf8, c_bin});
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, sc));
    const std::array<const char*, 4> ascii_vals = {"alpha", "Alpha", "ALPHA",
                                                   "beta"};
    const std::array<const char*, 4> utf8_vals = {"caf\xC3\xA9", "CAF\xC3\xA9",
                                                  "alpha", "beta"};
    for (int64_t i = 0; i < 64; ++i) {
      const char* av = ascii_vals[i & 3];
      const char* uv = utf8_vals[i & 3];
      ASSERT_EQ(
          tbl.Insert(w.txn_, Row({Value(i), Value(av).WithCollation(ci_tag),
                                  Value(uv).WithCollation(ci_tag),
                                  Value(av).WithCollation(bin_tag)}))
              .GetStatus(),
          Status::kSuccess);
    }
    ASSERT_EQ(w.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext cctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(cctx, "dci", /*write_checkpoint=*/false,
                                     /*refresh_statistics=*/false),
              Status::kSuccess);
    ASSERT_EQ(cctx.PreCommit(), Status::kSuccess);
  }
  ASSERT_EQ(db->WriteCheckpoint(/*allow_auto_compaction=*/false).GetStatus(),
            Status::kSuccess);
  db.reset();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db2,
                        Database::Create(prefix));
  db = std::move(db2);
  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "dci"));
  ASSERT_NE(tbl.GetBackingTlcsStore(), nullptr);

  auto count_scan = [&](const std::string& col_name, const Value& rhs,
                        bool expect_simple) {
    const Expression pred =
        BinaryExpressionExp(ColumnValueExp(col_name), BinaryOperation::kEquals,
                            ConstantValueExp(rhs));
    std::vector<Expression> preds = {pred};
    auto compiled =
        relational_detail::CompileScanFilter(preds, tbl.GetSchema());
    EXPECT_EQ(!compiled.simple.empty(), expect_simple);
    if (!compiled.simple.empty()) {
      EXPECT_TRUE(compiled.simple[0].plain_string_payload);
    }
    auto worker_progs =
        relational_detail::CompileWorkerFilter(compiled, tbl.GetSchema());
    ParallelTableScanSource scan(&tbl, tbl.GetSchema());
    scan.SetCapturePositions(false);
    scan.SetRowFilter(preds, std::move(compiled), std::move(worker_progs));
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    EXPECT_EQ(scan.OpenParallel(&ctx, 1), Status::kSuccess);
    TileArena arena(nullptr);
    TileView tile;
    size_t seen = 0;
    while (true) {
      auto got = scan.NextTileParallel(&ctx, 0, arena, &tile, 1024);
      EXPECT_TRUE(got.HasValue());
      if (!got.HasValue() || !got.Value()) break;
      seen += tile.Size();
    }
    return seen;
  };

  const size_t n_ascii_plain = count_scan("s_ascii", Value("alpha"), true);
  const size_t n_ascii_ci =
      count_scan("s_ascii", Value("alpha").WithCollation(ci_tag), false);
  const size_t n_utf8_plain = count_scan("s_utf8", Value("caf\xC3\xA9"), true);
  const size_t n_utf8_ci =
      count_scan("s_utf8", Value("caf\xC3\xA9").WithCollation(ci_tag), false);
  const size_t n_bin_plain = count_scan("s_bin", Value("alpha"), true);
  const size_t n_bin =
      count_scan("s_bin", Value("alpha").WithCollation(bin_tag), false);
  EXPECT_EQ(ro.PreCommit(), Status::kSuccess);

  EXPECT_EQ(n_ascii_plain, 48U);
  EXPECT_EQ(n_ascii_ci, 48U);
  EXPECT_EQ(n_utf8_plain, 32U);
  EXPECT_EQ(n_utf8_ci, 32U);
  EXPECT_EQ(n_bin_plain, 16U);
  EXPECT_EQ(n_bin, 16U);
}

TEST(PipelineP3bTest, HighCardAggColumnarSpillUnionAndCompactLeafMerge) {
  const Schema in_schema(
      "in", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kVarChar),
             Column("v", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const Schema out_schema(
      "out",
      {Column("k1", ValueType::kInt64), Column("k2", ValueType::kVarChar),
       Column("cnt", ValueType::kInt64), Column("s", ValueType::kInt64),
       Column("a", ValueType::kDouble), Column("mn", ValueType::kDouble),
       Column("mx", ValueType::kDouble)});
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kCount, nullptr),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v")),
      AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("d")),
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("d"))};
  struct Acc {
    int64_t cnt{0};
    int64_t sum{0};
    double mn{0.0};
    double mx{0.0};
  };
  std::map<std::pair<std::optional<int64_t>, std::optional<std::string>>, Acc>
      oracle;
  std::vector<DataChunk> worker_chunks[2];
  for (int wi = 0; wi < 2; ++wi) {
    for (int t = 0; t < 6; ++t) {
      DataChunk chunk(in_schema, 256);
      for (int i = 0; i < 256; ++i) {
        const int idx = t * 256 + i;
        const int grp = (idx % 30 == 0) ? (idx % 3) : (100 + idx);
        const bool null_k1 = (grp % 97 == 0);
        const bool null_k2 = (grp % 53 == 0);
        const std::string k2 =
            (grp % 2 == 0) ? ("s" + std::to_string(grp))
                           : ("long_key_payload_" + std::to_string(grp));
        const int64_t v = (wi + 1) * ((idx % 17) - 8);
        const double d = static_cast<double>((idx % 29) - 14) * 0.25;
        chunk.Append(Row({null_k1 ? Value{} : Value(int64_t{grp}),
                          null_k2 ? Value{} : Value(std::string(k2)), Value(v),
                          Value(d)}));
        auto key = std::make_pair(
            null_k1 ? std::nullopt : std::optional<int64_t>(grp),
            null_k2 ? std::nullopt : std::optional<std::string>(k2));
        Acc& a = oracle[key];
        if (a.cnt == 0) {
          a.mn = d;
          a.mx = d;
        } else {
          a.mn = std::min(a.mn, d);
          a.mx = std::max(a.mx, d);
        }
        a.cnt += 1;
        a.sum += v;
      }
      worker_chunks[wi].push_back(std::move(chunk));
    }
  }

  TestKnobsGuard knobs(size_t{256} << 10);
  QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      coord.AcquireGrant(size_t{256} << 10, size_t{256} << 10, 50));
  PipelineContext ctx(nullptr, std::move(grant), 2);
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics);
  OocGroupAggSink sink(in_schema, {ColumnValueExp("k1"), ColumnValueExp("k2")},
                       aggs, out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 2));
  for (int wi = 0; wi < 2; ++wi) {
    for (const DataChunk& chunk : worker_chunks[wi]) {
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, wi, chunk));
    }
  }
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  const size_t spilled_segments = ctx.spill_store.Stats().live_segments;
  ASSERT_SUCCESS(src->Open(&ctx));
  size_t seen = 0;
  DataChunk out;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out, 512));
    if (!got) break;
    for (size_t r = 0; r < out.Size(); ++r) {
      const Row row = out.RowAt(r);
      auto key = std::make_pair(
          row[0].IsNull() ? std::nullopt
                          : std::optional<int64_t>(row[0].AsInt64()),
          row[1].IsNull()
              ? std::nullopt
              : std::optional<std::string>(row[1].value.varchar_value));
      auto it = oracle.find(key);
      ASSERT_NE(it, oracle.end());
      EXPECT_EQ(row[2].AsInt64(), it->second.cnt);
      EXPECT_EQ(row[3].AsInt64(), it->second.sum);
      EXPECT_DOUBLE_EQ(row[4].AsDouble(),
                       static_cast<double>(it->second.sum) /
                           static_cast<double>(it->second.cnt));
      EXPECT_DOUBLE_EQ(row[5].AsDouble(), it->second.mn);
      EXPECT_DOUBLE_EQ(row[6].AsDouble(), it->second.mx);
      ++seen;
    }
  }

  EXPECT_EQ(seen, oracle.size());
  EXPECT_GT(spilled_segments, 0U);
  EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, CompactAggHavingLimitOverflowAndSpilledTopK) {
  const Schema in_schema(
      "in", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(
        in_schema, {ColumnValueExp("k")},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        out_schema);
    sink.SetHavingPredicate(
        BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0}))));
    sink.SetOutputLimit(1);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_schema, 4);
    chunk.Append(Row({Value(int64_t{1}), Value(int64_t{10})}));
    chunk.Append(Row({Value(int64_t{2}), Value(INT64_MAX)}));
    chunk.Append(Row({Value(int64_t{2}), Value(int64_t{1})}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    auto src_or = sink.Finalize(&ctx);
    Status st = src_or.GetStatus();
    if (st.ok()) {
      std::shared_ptr<PipelineSource> src = src_or.MoveValue();
      st = src->Open(&ctx);
      DataChunk out;
      while (st.ok()) {
        auto more = TestNextChunk(*src, &ctx, &out, 64);
        st = more.GetStatus();
        if (more.HasValue() && !more.Value()) break;
      }
    }

    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity);
  }
  {
    TestKnobsGuard knobs(size_t{64} << 10, /*always_spill=*/true);
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{256} << 10, size_t{256} << 10, 50));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocGroupAggSink sink(
        in_schema, {ColumnValueExp("k")},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        out_schema);
    sink.SetTopKHint({.keys = {{.agg_output_slot = 1, .ascending = false},
                               {.agg_output_slot = 0, .ascending = true}},
                      .keep_count = 3});
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_schema, 200);
    for (int i = 0; i < 200; ++i) {
      chunk.Append(Row({Value(int64_t{i}), Value(int64_t{i * 3})}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<std::pair<int64_t, int64_t>> got;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 64));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        got.emplace_back(out.RowAt(r)[0].AsInt64(), out.RowAt(r)[1].AsInt64());
      }
    }

    ASSERT_EQ(got.size(), 3U);
    EXPECT_EQ(got[0], std::make_pair(int64_t{199}, int64_t{597}));
    EXPECT_EQ(got[1], std::make_pair(int64_t{198}, int64_t{594}));
    EXPECT_EQ(got[2], std::make_pair(int64_t{197}, int64_t{591}));
  }
}

TEST(PipelineP3bTest, CompactAggCompositeAndVarcharPrefetchParity) {
  const Schema in_schema(
      "in", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kVarChar),
             Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out",
      {Column("k1", ValueType::kInt64), Column("k2", ValueType::kVarChar),
       Column("cnt", ValueType::kInt64), Column("s", ValueType::kInt64)});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocGroupAggSink sink(
      in_schema, {ColumnValueExp("k1"), ColumnValueExp("k2")},
      {AggregateExpressionExp(AggregationType::kCount, nullptr),
       AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
      out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  constexpr int kGroups = 12000;
  for (int pass = 0; pass < 2; ++pass) {
    for (int start = 0; start < kGroups; start += 1024) {
      const int end = std::min(kGroups, start + 1024);
      DataChunk chunk(in_schema, static_cast<size_t>(end - start));
      for (int g = start; g < end; ++g) {
        chunk.Append(
            Row({Value(int64_t{g}), Value("pf_key_" + std::to_string(g)),
                 Value(int64_t{pass + 1})}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    }
  }
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(src->Open(&ctx));
  size_t seen = 0;
  int64_t total_sum = 0;
  DataChunk out;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out, 1024));
    if (!got) break;
    for (size_t r = 0; r < out.Size(); ++r) {
      const Row row = out.RowAt(r);
      EXPECT_EQ(row[2].AsInt64(), 2);
      EXPECT_EQ(row[3].AsInt64(), 3);
      total_sum += row[3].AsInt64();
      ++seen;
    }
  }

  EXPECT_EQ(seen, static_cast<size_t>(kGroups));
  EXPECT_EQ(total_sum, int64_t{kGroups} * 3);
}

TEST(PipelineP3bTest, CompactLeafMergeCanonicalDoubleAndMaxRowsOver1024) {
  {
    const Schema in_schema("in", {Column("d", ValueType::kDouble),
                                  Column("v", ValueType::kInt64)});
    const Schema out_schema("out", {Column("d", ValueType::kDouble),
                                    Column("cnt", ValueType::kInt64),
                                    Column("s", ValueType::kInt64)});
    const std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kCount, nullptr),
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))};
    const double nan_a = std::bit_cast<double>(uint64_t{0x7ff8000000000001ULL});
    const double nan_b = std::bit_cast<double>(uint64_t{0x7ff8000000000002ULL});
    TestKnobsGuard knobs(size_t{64} << 10, /*always_spill=*/true);
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{256} << 10, size_t{256} << 10, 50));
    PipelineContext ctx(nullptr, std::move(grant), 2);
    OocGroupAggSink sink(in_schema, {ColumnValueExp("d")}, aggs, out_schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    DataChunk w0(in_schema, 4);
    w0.Append(Row({Value(+0.0), Value(int64_t{1})}));
    w0.Append(Row({Value(nan_a), Value(int64_t{10})}));
    DataChunk w1(in_schema, 4);
    w1.Append(Row({Value(-0.0), Value(int64_t{2})}));
    w1.Append(Row({Value(nan_b), Value(int64_t{20})}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, w0));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 1, w1));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t seen = 0;
    bool saw_zero = false;
    bool saw_nan = false;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out, 64));
      if (!got) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        const Row row = out.RowAt(r);
        const double d = row[0].AsDouble();
        if (std::isnan(d)) {
          saw_nan = true;
          EXPECT_EQ(row[1].AsInt64(), 2);
          EXPECT_EQ(row[2].AsInt64(), 30);
        } else {
          saw_zero = true;
          EXPECT_EQ(d, 0.0);
          EXPECT_EQ(row[1].AsInt64(), 2);
          EXPECT_EQ(row[2].AsInt64(), 3);
        }
        ++seen;
      }
    }

    EXPECT_EQ(seen, 2U);
    EXPECT_TRUE(saw_zero);
    EXPECT_TRUE(saw_nan);
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
  {
    const Schema in_schema(
        "in", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema out_schema("out", {Column("k", ValueType::kInt64),
                                    Column("s", ValueType::kInt64)});
    constexpr int kGroups = 2500;
    TestKnobsGuard knobs(size_t{256} << 10, /*always_spill=*/true);
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{256} << 10, size_t{256} << 10, 50));
    PipelineContext ctx(nullptr, std::move(grant), 2);
    OocGroupAggSink sink(
        in_schema, {ColumnValueExp("k")},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        out_schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    for (int wi = 0; wi < 2; ++wi) {
      for (int start = 0; start < kGroups; start += 500) {
        DataChunk chunk(in_schema, 500);
        for (int g = start; g < start + 500; ++g) {
          chunk.Append(Row({Value(int64_t{g}), Value(int64_t{g + wi + 1})}));
        }
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, wi, chunk));
      }
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::unordered_map<int64_t, int64_t> seen_sums;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out, 2048));
      if (!got) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        const Row row = out.RowAt(r);
        seen_sums.emplace(row[0].AsInt64(), row[1].AsInt64());
      }
    }

    ASSERT_EQ(seen_sums.size(), static_cast<size_t>(kGroups));
    for (int g = 0; g < kGroups; ++g) {
      auto it = seen_sums.find(g);
      ASSERT_NE(it, seen_sums.end());
      EXPECT_EQ(it->second, int64_t{2} * g + 3);
    }
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest,
     CompactAggSingleConjunctHavingAndMultiDistinctSpilledTopK) {
  {
    const Schema in_schema(
        "in", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema out_schema("out", {Column("k", ValueType::kInt64),
                                    Column("s", ValueType::kInt64)});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(
        in_schema, {ColumnValueExp("k")},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        out_schema);
    sink.SetHavingPredicate(
        BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{15}))));
    sink.SetOutputLimit(2);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_schema, 5);
    chunk.Append(Row({Value(int64_t{1}), Value{}}));
    chunk.Append(Row({Value(int64_t{2}), Value(int64_t{10})}));
    chunk.Append(Row({Value(int64_t{3}), Value(int64_t{20})}));
    chunk.Append(Row({Value(int64_t{4}), Value(int64_t{30})}));
    chunk.Append(Row({Value(int64_t{5}), Value(int64_t{40})}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<std::pair<int64_t, int64_t>> got;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 64));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        got.emplace_back(out.RowAt(r)[0].AsInt64(), out.RowAt(r)[1].AsInt64());
      }
    }

    ASSERT_EQ(got.size(), 2U);
    for (const auto& [k, s] : got) {
      EXPECT_GE(k, 3);
      EXPECT_GT(s, 15);
    }
  }
  {
    const Schema in_schema(
        "in", {Column("k", ValueType::kInt64), Column("d1", ValueType::kInt64),
               Column("d2", ValueType::kInt64)});
    const Schema out_schema(
        "out", {Column("k", ValueType::kInt64), Column("c1", ValueType::kInt64),
                Column("c2", ValueType::kInt64)});
    const std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("d1"),
                               /*is_distinct=*/true),
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("d2"),
                               /*is_distinct=*/true)};
    TestKnobsGuard knobs(size_t{64} << 10, /*always_spill=*/true);
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{256} << 10, size_t{256} << 10, 50));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocGroupAggSink sink(in_schema, {ColumnValueExp("k")}, aggs, out_schema);
    sink.SetTopKHint({.keys = {{.agg_output_slot = 0, .ascending = false}},
                      .keep_count = 3});
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_schema, 128);
    for (int i = 0; i < 64; ++i) {
      const int k = i % 16;
      chunk.Append(Row(
          {Value(int64_t{k}), Value(int64_t{i % 5}), Value(int64_t{i % 3})}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<int64_t> keys;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 64));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        keys.push_back(out.RowAt(r)[0].AsInt64());
      }
    }

    ASSERT_GE(keys.size(), 3U);
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest, NonCombinableParallelConsumeAndSpillIsRaceFree) {
  const Schema in_schema(
      "in", {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const Schema out_schema(
      "out", {Column("k", ValueType::kInt64), Column("cd", ValueType::kInt64)});
  const std::vector<Expression> aggs{AggregateExpressionExp(
      AggregationType::kCount, ColumnValueExp("d"), /*is_distinct=*/true)};
  constexpr size_t kWorkers = 4;
  constexpr int kGroups = 8;
  constexpr int kRowsPerWorker = 200;
  std::vector<DataChunk> chunks(kWorkers);
  for (size_t wi = 0; wi < kWorkers; ++wi) {
    DataChunk chunk(in_schema, kRowsPerWorker);
    for (int i = 0; i < kRowsPerWorker; ++i) {
      chunk.Append(Row({Value(int64_t{i % kGroups}),
                        Value(int64_t{(static_cast<int>(wi) * 5 + i) % 10})}));
    }
    chunks[wi] = std::move(chunk);
  }
  TestKnobsGuard knobs(size_t{256} << 10, /*always_spill=*/true);
  QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      coord.AcquireGrant(size_t{256} << 10, size_t{256} << 10, 50));
  PipelineContext ctx(nullptr, std::move(grant), kWorkers);
  OocGroupAggSink sink(in_schema, {ColumnValueExp("k")}, aggs, out_schema);
  EXPECT_TRUE(sink.SupportsParallelConsume());
  ASSERT_SUCCESS(sink.Init(&ctx, kWorkers));
  ASSERT_SUCCESS(RunParallelTasks(kWorkers, [&](size_t wi) -> Status {
    Status st = TestConsumeChunk(sink, &ctx, wi, chunks[wi]);
    if (st.ok() && wi == 0) {
      st = sink.OnSpillRequested(&ctx, wi);
    }
    return st;
  }));
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(src->Open(&ctx));
  std::unordered_map<int64_t, int64_t> got;
  DataChunk out;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 64));
    if (!more) break;
    for (size_t r = 0; r < out.Size(); ++r) {
      const Row row = out.RowAt(r);
      got.emplace(row[0].AsInt64(), row[1].AsInt64());
    }
  }

  ASSERT_EQ(got.size(), static_cast<size_t>(kGroups));
  for (int k = 0; k < kGroups; ++k) {
    std::unordered_set<int64_t> expected;
    for (size_t wi = 0; wi < kWorkers; ++wi) {
      for (int i = 0; i < kRowsPerWorker; ++i) {
        if (i % kGroups == k) {
          expected.insert((static_cast<int>(wi) * 5 + i) % 10);
        }
      }
    }
    EXPECT_EQ(got[k], static_cast<int64_t>(expected.size()));
  }
  EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest,
     FreeJoinReleasesStateAndGrantImmediatelyAtFinalWorkerEof) {
  OocFreeJoinSpec spec;
  spec.num_vars = 2;
  const Schema a_sc("a", {Column("x", ValueType::kInt64)});
  const Schema b_sc(
      "b", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Schema c_sc("c", {Column("y", ValueType::kInt64)});
  spec.atoms.push_back({.schema = a_sc, .key_vars = {0}, .key_slots = {0}});
  spec.atoms.push_back(
      {.schema = b_sc, .key_vars = {0, 1}, .key_slots = {0, 1}});
  spec.atoms.push_back({.schema = c_sc, .key_vars = {1}, .key_slots = {0}});
  spec.levels.push_back({.vars = {0}, .cover_atom = 1, .probe_atoms = {0}});
  spec.levels.push_back({.vars = {1}, .cover_atom = 1, .probe_atoms = {2}});
  spec.output_map = {{0, 0}, {1, 1}, {2, 0}};

  for (const bool force_spill : {false, true}) {
    auto state = std::make_shared<OocFreeJoinState>(spec);
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{256} << 10, size_t{256} << 10, 50));
    PipelineContext ctx(nullptr, std::move(grant), 2);
    DataChunk ca(a_sc, 4);
    DataChunk cb(b_sc, 4);
    DataChunk cc(c_sc, 4);
    for (int64_t i = 0; i < 4; ++i) {
      ca.Append(Row({Value(i)}));
      cb.Append(Row({Value(i), Value(i + 10)}));
      cc.Append(Row({Value(i + 10)}));
    }
    const DataChunk chunks[3] = {ca, cb, cc};
    for (size_t a = 0; a < 3; ++a) {
      OocFreeJoinAtomSink sink(state, a);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunks[a]));
      if (force_spill && a == 0) {
        ASSERT_SUCCESS(sink.OnSpillRequested(&ctx, 0));
      }
      ASSERT_SUCCESS(sink.Finalize(&ctx).GetStatus());
    }
    OocFreeJoinSource src(state, "FreeJoinEof");
    ASSERT_SUCCESS(src.OpenParallel(&ctx, 2));
    // Out-of-range worker_id must fail even in fallback mode (B2).
    TileArena err_arena(nullptr);
    TileView err_tile;
    EXPECT_EQ(src.NextTileParallel(&ctx, 2, err_arena, &err_tile, 8)
                  .GetStatus()
                  .GetCode(),
              StatusCode::kInvalidArgument);
    std::atomic<size_t> seen{0};
    ASSERT_SUCCESS(RunParallelTasks(2, [&](size_t wid) -> Status {
      TileArena arena(nullptr);
      TileView tile;
      while (true) {
        arena.Reset();
        ASSIGN_OR_RETURN(bool, got,
                         src.NextTileParallel(&ctx, wid, arena, &tile, 8));
        if (!got) break;
        seen.fetch_add(tile.Size(), std::memory_order_relaxed);
      }
      return Status::kSuccess;
    }));

    EXPECT_EQ(seen.load(), 4U);
    EXPECT_TRUE(state->released.load(std::memory_order_acquire));
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest, BuildLeftInt64MarkSemiAntiVectorizedProbeWithDupAndNull) {
  const Schema l_sc(
      "l", {Column("k", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema r_sc("r", {Column("k", ValueType::kInt64)});
  const auto run_join = [&](JoinKind kind, std::vector<Row>* rows) {
    rows->clear();
    OocHashJoinSpec spec;
    spec.left_schema = l_sc;
    spec.right_schema = r_sc;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = kind;
    spec.build_left = true;
    spec.mark_null_aware = false;
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocHashBuildSink build(jc, "BuildLeftTest");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    DataChunk left(l_sc, 5);
    left.Append(Row({Value(int64_t{1}), Value(int64_t{10})}));
    left.Append(Row({Value(int64_t{1}), Value(int64_t{11})}));
    left.Append(Row({Value(int64_t{1000000}), Value(int64_t{20})}));
    left.Append(Row({Value{}, Value(int64_t{30})}));
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, left));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, dummy,
                          build.Finalize(&ctx));
    (void)dummy;

    DataChunk right(r_sc, 4);
    right.Append(Row({Value(int64_t{1})}));
    right.Append(Row({Value(int64_t{99})}));
    right.Append(Row({Value{}}));
    auto probe_src = MakeTestTileSource(
        std::vector<DataChunk>{std::move(right)}, "RightProbe");
    OocAdaptiveHashProbeSource probe(jc, probe_src, {}, "ProbeTest");
    ASSERT_SUCCESS(probe.Open(&ctx));
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(probe, &ctx, &out, 64));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        rows->push_back(out.RowAt(r));
      }
    }
    EXPECT_GT(jc->probe_stats.jit_probe_batches, 0U);
    EXPECT_EQ(jc->probe_stats.actual_probe_rows, 3U);
  };

  std::vector<Row> mark_rows;
  run_join(JoinKind::kMark, &mark_rows);
  ASSERT_EQ(mark_rows.size(), 4U);
  std::vector<std::pair<int64_t, int64_t>> marks;
  for (const Row& r : mark_rows) {
    marks.emplace_back(r[1].AsInt64(), r[2].AsInt64());
  }
  std::ranges::sort(marks);
  EXPECT_EQ(marks, (std::vector<std::pair<int64_t, int64_t>>{
                       {10, 1}, {11, 1}, {20, 0}, {30, 0}}));

  std::vector<Row> semi_rows;
  run_join(JoinKind::kSemi, &semi_rows);
  std::vector<int64_t> semi_vals;
  for (const Row& r : semi_rows) semi_vals.push_back(r[1].AsInt64());
  std::ranges::sort(semi_vals);
  EXPECT_EQ(semi_vals, (std::vector<int64_t>{10, 11}));

  std::vector<Row> anti_rows;
  run_join(JoinKind::kAnti, &anti_rows);
  std::vector<int64_t> anti_vals;
  for (const Row& r : anti_rows) anti_vals.push_back(r[1].AsInt64());
  std::ranges::sort(anti_vals);
  EXPECT_EQ(anti_vals, (std::vector<int64_t>{20, 30}));
}

TEST(PipelineP3bTest,
     SingleWorkerCompactHavingLimitPreservesOverflowAndChunks) {
  {
    const Schema in_sc("h", {Column("k", ValueType::kInt64)});
    const Schema out_sc(
        "ho", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64)});
    OocGroupAggSink sink(in_sc, std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kCount, ColumnValueExp("*"))},
                         out_sc, "R3HavingLimit");
    sink.SetHavingPredicate(BinaryExpressionExp(
        ColumnValueExp("c"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{2}))));
    sink.SetOutputLimit(2);
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{4} << 20, size_t{4} << 20, 50));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_sc, 2060);
    for (int64_t k = 0; k <= 1503; ++k) {
      chunk.Append(Row({Value(k)}));
      if (k >= 1501) chunk.Append(Row({Value(k)}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<int64_t> keys;
    TileArena arena(nullptr);
    TileView tile;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, src->NextTile(&ctx, arena, &tile, 1024));
      if (!got) break;
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        keys.push_back(tile.RowAt(r)[0].AsInt64());
      }
    }

    ASSERT_EQ(keys.size(), 2U);
    EXPECT_GE(keys[0], 1501);
    EXPECT_GE(keys[1], 1501);
  }
  {
    const Schema in_sc(
        "ho", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema out_sc(
        "hoo", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
                Column("c", ValueType::kInt64)});
    OocGroupAggSink sink(
        in_sc, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
            AggregateExpressionExp(AggregationType::kCount,
                                   ColumnValueExp("*"))},
        out_sc, "R3Overflow");
    sink.SetHavingPredicate(BinaryExpressionExp(
        ColumnValueExp("c"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{2}))));
    sink.SetOutputLimit(1);
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{4} << 20, size_t{4} << 20, 50));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_sc, 16);
    chunk.Append(Row({Value(int64_t{0}), Value(int64_t{1})}));
    chunk.Append(Row({Value(int64_t{0}), Value(int64_t{2})}));
    chunk.Append(
        Row({Value(int64_t{1}), Value(std::numeric_limits<int64_t>::max())}));
    chunk.Append(Row({Value(int64_t{1}), Value(int64_t{1})}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));

    EXPECT_EQ(sink.Finalize(&ctx).GetStatus().GetCode(),
              StatusCode::kIsInfinity);
  }
  {
    const Schema in_sc("hs", {Column("k", ValueType::kInt64)});
    const Schema out_sc("hso", {Column("k", ValueType::kInt64),
                                Column("c", ValueType::kInt64)});
    OocGroupAggSink sink(in_sc, std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kCount, ColumnValueExp("*"))},
                         out_sc, "R3SparseHavingLimit");
    sink.SetHavingPredicate(BinaryExpressionExp(
        ColumnValueExp("c"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{2}))));
    sink.SetOutputLimit(3);
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coord.AcquireGrant(size_t{4} << 20, size_t{4} << 20, 50));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_sc, 3100);
    for (int64_t k = 0; k < 3072; ++k) {
      chunk.Append(Row({Value(k)}));
      if (k % 1024 == 0) chunk.Append(Row({Value(k)}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t total_rows = 0;
    TileArena arena(nullptr);
    TileView tile;
    while (true) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got, src->NextTile(&ctx, arena, &tile, 1024));
      if (!got) break;
      EXPECT_FALSE(tile.HasSelection());
      EXPECT_EQ(tile.PhysicalSize(), tile.Size());
      EXPECT_EQ(tile.Size(), 1U);
      total_rows += tile.Size();
    }

    EXPECT_EQ(total_rows, 3U);
  }
}

TEST(PipelineP3bTest,
     PartitionLeafSetAdoptFromAndAdoptGrantCachePreserveBilling) {
  QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      coord.AcquireGrant(size_t{1} << 20, size_t{1} << 20, 50));
  SpillStore store;
  auto hash_fn = [](const Row& r) {
    return static_cast<uint64_t>(r[0].AsInt64());
  };
  RecursivePartitioner::Options opts;
  opts.spill_store = &store;
  opts.memory_budget_bytes = size_t{256} << 10;
  opts.grant = &grant;
  RecursivePartitioner p1(opts, hash_fn);
  RecursivePartitioner p2(opts, hash_fn);
  ASSERT_SUCCESS(p1.AddRow(Row({Value(int64_t{1})})));
  ASSERT_SUCCESS(p2.AddRow(Row({Value(int64_t{2})})));
  PartitionLeafSet s1(&store);
  PartitionLeafSet s2(&store);
  ASSERT_SUCCESS(p1.Finalize(&s1));
  ASSERT_SUCCESS(p2.Finalize(&s2));
  PartitionLeafSet dst(&store);
  ASSERT_SUCCESS(dst.AdoptFrom(std::move(s1)));
  ASSERT_SUCCESS(dst.AdoptFrom(std::move(s2)));
  QueryMemoryGrant::LocalBatchCache res_cache(&grant, 0);
  ASSERT_TRUE(res_cache.Reserve(128));
  ASSIGN_OR_ASSERT_FAIL(int32_t, res_idx,
                        dst.AdoptGrantCache(std::move(res_cache)));
  PartitionLeaf res_leaf;
  res_leaf.in_memory = true;
  res_leaf.row_count = 1;
  res_leaf.estimated_bytes = 128;
  res_leaf.memory_rows.push_back(Row({Value(int64_t{3})}));
  res_leaf.cache_index = res_idx;
  dst.leaves.push_back(std::move(res_leaf));

  PartitionLeafSet moved(std::move(dst));
  EXPECT_GT(grant.UsedBytes(), 0U);
  const size_t before_drop = grant.UsedBytes();
  moved.DropLeaf(2);
  EXPECT_LT(grant.UsedBytes(), before_drop);
  moved.DropAll();

  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, RecursivePartitionerProducerIdAndInitialBitOffset) {
  QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      coord.AcquireGrant(size_t{1} << 20, size_t{1} << 20, 50));
  SpillStore store;
  RecursivePartitioner::Options opts;
  opts.spill_store = &store;
  opts.memory_budget_bytes = size_t{16} << 10;
  opts.grant = &grant;
  opts.force_spill = true;
  opts.fixed_root_fanout_bits = 2;
  opts.initial_bit_offset = 4;
  opts.producer_id = 7;
  RecursivePartitioner part(
      opts, [](const Row& r) { return HashInt64(r[0].AsInt64()); });
  for (int64_t i = 0; i < 1500; ++i) {
    ASSERT_SUCCESS(part.AddRow(Row({Value(i), Value(std::string(32, 'x'))})));
  }
  PartitionLeafSet leaves(&store);
  ASSERT_SUCCESS(part.Finalize(&leaves));

  ASSERT_GT(leaves.leaves.size(), 4U);
  for (const PartitionLeaf& lf : leaves.leaves) {
    EXPECT_TRUE(lf.has_root_bucket);
    EXPECT_EQ(lf.producer_id, 7U);
    EXPECT_EQ(lf.root_fanout_bits, 2U);
  }
}

TEST(PipelineP3bTest, GroupAggDictU16AndWeightedPreserveExactResults) {
  constexpr uint32_t kDictSize = 300;
  constexpr uint32_t kRows = 602;
  TileArena arena(nullptr);
  ASSIGN_OR_ASSERT_FAIL(StringSlice*, dict_vals,
                        arena.AllocTypedPadded<StringSlice>(kDictSize, false));
  for (uint32_t d = 0; d < kDictSize; ++d) {
    const std::string s =
        d == 0 ? "short" : ("dict_entry_long_payload_" + std::to_string(d));
    ASSIGN_OR_ASSERT_FAIL(StringSlice, sl, arena.StoreSlice(s));
    dict_vals[d] = sl;
  }
  ASSIGN_OR_ASSERT_FAIL(uint16_t*, codes,
                        arena.AllocTypedPadded<uint16_t>(kRows, false));
  ASSIGN_OR_ASSERT_FAIL(
      uint64_t*, null_bm,
      arena.AllocTypedPadded<uint64_t>((kRows + 63) / 64, true));
  for (uint32_t r = 0; r < kRows; ++r) {
    if (r >= kRows - 2) {
      codes[r] = 0;
      tile_detail::SetNullBit(null_bm, r);
    } else {
      codes[r] = static_cast<uint16_t>(r % kDictSize);
    }
  }
  TileColumnView kcol;
  kcol.data = codes;
  kcol.null_bm = null_bm;
  kcol.null_count = 2;
  kcol.phys_rows = kRows;
  kcol.logical_type = ValueType::kVarChar;
  kcol.phys_type = PhysType::FromLogical(ValueType::kVarChar);
  kcol.encoding = TileEncoding::kDict;
  kcol.repr = {.alignment = kTileAlignBytes,
               .tail_padding_bytes = kTileTailPadBytes,
               .slice_zero_padded = true};
  kcol.meta.dict = {.values = dict_vals,
                    .dict_size = kDictSize,
                    .code_bytes = 2,
                    .ordered = false,
                    .dict_id = 9001,
                    .gen = 1};
  TileView tile;
  tile.SetColumns(kRows, {kcol});
  const Schema in_sc("d", {Column("k", ValueType::kVarChar)});
  const Schema out_sc(
      "do", {Column("k", ValueType::kVarChar), Column("c", ValueType::kInt64)});
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);

  {
    OocGroupAggSink sink(in_sc, std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kCount, ColumnValueExp("*"))},
                         out_sc, "DictU16");
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    int64_t total = 0;
    size_t groups = 0;
    TileArena out_arena(nullptr);
    TileView out_tile;
    while (true) {
      out_arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            src->NextTile(&ctx, out_arena, &out_tile, 1024));
      if (!got) break;
      groups += out_tile.Size();
      for (uint32_t r = 0; r < out_tile.Size(); ++r) {
        total += out_tile.RowAt(r)[1].AsInt64();
      }
    }
    EXPECT_EQ(groups, static_cast<size_t>(kDictSize) + 1U);
    EXPECT_EQ(total, static_cast<int64_t>(kRows));
    std::ostringstream explain_oss;
    sink.DumpExplain(explain_oss, 0);
    EXPECT_NE(explain_oss.str().find("[dict_groupby_rows=602]"),
              std::string::npos)
        << explain_oss.str();
  }
  {
    std::vector<uint32_t> weights(kRows, 3);
    OocGroupAggSink sink(in_sc, std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kCount, ColumnValueExp("*"))},
                         out_sc, "DictU16Weighted");
    sink.BindReduction(HighRows{0},
                       HighMultiplicity{0, HighMultiplicity::Use::kRuns},
                       nullptr);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    ASSIGN_OR_ASSERT_FAIL(bool, ok,
                          sink.TryConsumeWeightedTile(&ctx, 0, tile, weights));
    EXPECT_TRUE(ok);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    int64_t total = 0;
    TileArena out_arena(nullptr);
    TileView out_tile;
    while (true) {
      out_arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            src->NextTile(&ctx, out_arena, &out_tile, 1024));
      if (!got) break;
      for (uint32_t r = 0; r < out_tile.Size(); ++r) {
        total += out_tile.RowAt(r)[1].AsInt64();
      }
    }
    EXPECT_EQ(total, static_cast<int64_t>(kRows) * 3);
    std::ostringstream explain_oss;
    sink.DumpExplain(explain_oss, 0);
    EXPECT_NE(explain_oss.str().find("[dict_groupby_rows=602]"),
              std::string::npos)
        << explain_oss.str();
  }
}

TEST(PipelineP3bTest, GroupJoinNumericAndUInt64StayOnFastPath) {
  const Schema l_sc("l", {Column("k", ValueType::kInt64)});
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  Column su_col("su", ValueType::kInt64);
  su_col.SetUnsigned(true);
  const Schema r_sc("r", {Column("k", ValueType::kInt64),
                          Column("n", ValueType::kNumeric), u_col});
  OocHashJoinSpec spec;
  spec.left_schema = l_sc;
  spec.right_schema = r_sc;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.kind = JoinKind::kInner;
  spec.build_left = true;
  auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
  OocHashBuildSink build(jc, "GjBuild");
  ASSERT_SUCCESS(build.Init(&ctx, 1));
  DataChunk left(l_sc, 4);
  left.Append(Row({Value(int64_t{1})}));
  left.Append(Row({Value(int64_t{2})}));
  ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, left));
  ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());

  constexpr uint64_t kHighU64 = (uint64_t{1} << 63) + 5ULL;
  DataChunk right(r_sc, 4);
  right.Append(
      Row({Value(int64_t{1}), Value::Numeric(Numeric128::FromInt64(15, 1)),
           Value(int64_t{10}).WithUnsigned()}));
  right.Append(
      Row({Value(int64_t{1}), Value::Numeric(Numeric128::FromInt64(25, 1)),
           Value(int64_t{20}).WithUnsigned()}));
  right.Append(
      Row({Value(int64_t{2}), Value::Numeric(Numeric128::FromInt64(50, 1)),
           Value(static_cast<int64_t>(kHighU64)).WithUnsigned()}));
  auto probe_src = std::make_shared<OocAdaptiveHashProbeSource>(
      jc, MakeTestTileSource(std::vector<DataChunk>{std::move(right)}, "R"),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "GjProbe");
  probe_src->EnableBuildRowIdEmission(true);
  const Schema join_sc(
      "j", {Column("lk", ValueType::kInt64), Column("rk", ValueType::kInt64),
            Column("n", ValueType::kNumeric), u_col});
  Column mu_col("mu", ValueType::kInt64);
  mu_col.SetUnsigned(true);
  Column xu_col("xu", ValueType::kInt64);
  xu_col.SetUnsigned(true);
  const Schema out_sc(
      "o",
      {Column("lk", ValueType::kInt64), Column("sn", ValueType::kNumeric),
       Column("mn", ValueType::kNumeric), Column("xn", ValueType::kNumeric),
       Column("an", ValueType::kNumeric), su_col, mu_col, xu_col,
       Column("au", ValueType::kDouble)});
  OocGroupAggSink sink(
      join_sc, std::vector<Expression>{ColumnValueExp("lk")},
      std::vector<Expression>{
          AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("n")),
          AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("n")),
          AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("n")),
          AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("n")),
          AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("u")),
          AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("u")),
          AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("u")),
          AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("u"))},
      out_sc, "GjAgg");
  sink.SetGroupJoinSource(jc, probe_src, {0}, /*is_inner=*/true,
                          /*allow_null_pad=*/false);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  ASSERT_SUCCESS(probe_src->Open(&ctx));
  TileArena arena(nullptr);
  TileView tile;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          probe_src->NextTile(&ctx, arena, &tile, 64));
    if (!got) break;
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
  }
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(out_src->Open(&ctx));
  std::vector<std::tuple<int64_t, std::string, std::string, std::string,
                         std::string, uint64_t, uint64_t, uint64_t, double>>
      got_rows;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, got, out_src->NextTile(&ctx, arena, &tile, 64));
    if (!got) break;
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      const Row row = tile.RowAt(r);
      got_rows.emplace_back(
          row[0].AsInt64(), row[1].AsNumeric().ToString(),
          row[2].AsNumeric().ToString(), row[3].AsNumeric().ToString(),
          row[4].AsNumeric().ToString(),
          static_cast<uint64_t>(row[5].AsInt64()),
          static_cast<uint64_t>(row[6].AsInt64()),
          static_cast<uint64_t>(row[7].AsInt64()), row[8].AsDouble());
    }
  }
  std::ranges::sort(got_rows);

  EXPECT_GT(sink.GroupJoinFastRows(), 0U);
  ASSERT_EQ(got_rows.size(), 2U);
  EXPECT_EQ(got_rows[0],
            std::make_tuple(int64_t{1}, std::string("40"), std::string("15"),
                            std::string("25"), std::string("20"), 30ULL, 10ULL,
                            20ULL, 15.0));
  EXPECT_EQ(got_rows[1],
            std::make_tuple(int64_t{2}, std::string("50"), std::string("50"),
                            std::string("50"), std::string("50"), kHighU64,
                            kHighU64, kHighU64, static_cast<double>(kHighU64)));
}

Column CiTextColumn(const char* name) {
  Column column(name, ValueType::kVarChar);
  column.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  return column;
}

Value CiText(std::string text) {
  return Value(std::move(text))
      .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
}

// A hash join feeding GROUP BY on a case-insensitive build column. Joined rows
// are (fk, v, k, region). ConsumeDetached() feeds joined rows that carry no
// surrogate or build-row IDs, which forces the sink onto its row path.
struct CiJoinAggHarness {
  enum class Route { kSurrogate, kGroupJoin };

  CiJoinAggHarness(Route route, const std::vector<Row>& dim_rows,
                   const std::vector<Row>& fact_rows, size_t worker_count,
                   size_t agg_grant_bytes)
      : workers(worker_count) {
    const bool surrogate = route == Route::kSurrogate;
    const Column key =
        surrogate ? Column("k", ValueType::kInt64) : CiTextColumn("k");
    const Column fact_key =
        surrogate ? Column("fk", ValueType::kInt64) : CiTextColumn("fk");
    const Schema dim("d", {key, CiTextColumn("region")});
    OocHashJoinSpec spec;
    spec.left_schema = Schema("f", {fact_key, Column("v", ValueType::kInt64)});
    spec.right_schema = dim;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kInner;
    spec.build_left = false;
    if (surrogate) {
      spec.surrogate_dim_spec = OocHashJoinSpec::SurrogateDimSpec{
          .build_cols = {1},
          .collations = {Collation::kCaseInsensitive},
          .max_distinct = 65536,
          .l2_budget_bytes = size_t{1} << 20,
          .allow_null_pad_slot = false};
    }
    jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build_grant = coord.AcquireGrant(size_t{8} << 20, size_t{64} << 10);
    EXPECT_SUCCESS(build_grant.GetStatus());
    build_ctx.emplace(nullptr, build_grant.MoveValue(), workers);
    auto agg_grant = coord.AcquireGrant(agg_grant_bytes, agg_grant_bytes);
    EXPECT_SUCCESS(agg_grant.GetStatus());
    agg_ctx.emplace(nullptr, agg_grant.MoveValue(), workers);

    build.emplace(jc, "CiBuild");
    EXPECT_SUCCESS(build->Init(&*build_ctx, 1));
    DataChunk dim_chunk(dim, dim_rows.size());
    for (const Row& row : dim_rows) dim_chunk.Append(row);
    EXPECT_SUCCESS(TestConsumeChunk(*build, &*build_ctx, 0, dim_chunk));
    EXPECT_SUCCESS(build->Combine(&*build_ctx));
    EXPECT_SUCCESS(build->Finalize(&*build_ctx).GetStatus());

    // One tile, so a single worker can pull every fact row.
    DataChunk facts(jc->spec.left_schema, fact_rows.size());
    for (const Row& row : fact_rows) facts.Append(row);
    probe = std::make_shared<OocAdaptiveHashProbeSource>(
        jc, MakeTestTileSource({facts}, "Fact"),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "CiProbe");
    joined = Schema("j", {fact_key, Column("v", ValueType::kInt64), key,
                          CiTextColumn("region")});
    const Expression v = ColumnValueExp("v");
    std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kSum, v)};
    std::vector<Column> out{CiTextColumn("g"), Column("s", ValueType::kInt64)};
    if (surrogate) {
      // BIT_OR keeps the sink off CompactState, which declines this key.
      aggs.push_back(AggregateExpressionExp(AggregationType::kBitOr, v));
      out.emplace_back("b", ValueType::kInt64);
    }
    agg.emplace(
        joined,
        std::vector<Expression>{ColumnValueExp(surrogate ? "region" : "k")},
        std::move(aggs), Schema("o", std::move(out)), "CiAgg");
    if (surrogate) {
      probe->EnableSurrogateIdEmission(true);
      agg->SetSurrogateDimSource(jc, probe);
    } else {
      probe->EnableBuildRowIdEmission(true);
      agg->SetGroupJoinSource(jc, probe, {0}, /*is_inner=*/true,
                              /*allow_null_pad=*/false);
    }
    EXPECT_SUCCESS(agg->Init(&*agg_ctx, workers));
    EXPECT_SUCCESS(workers > 1 ? probe->OpenParallel(&*build_ctx, workers)
                               : probe->Open(&*build_ctx));
  }

  // Sink worker 0 consumes every joined tile. Probe worker 0 emits the
  // resident tile and its IDs. A spilled join shares its partitions among all
  // probe workers, and carries no IDs.
  void ConsumeProbe() {
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    for (size_t w = 0; w < workers; ++w) {
      while (true) {
        arena.Reset();
        auto got =
            workers > 1
                ? probe->NextTileParallel(&*build_ctx, w, arena, &tile, 512)
                : probe->NextTile(&*build_ctx, arena, &tile, 512);
        ASSERT_SUCCESS(got.GetStatus());
        if (!got.Value()) break;
        ASSERT_SUCCESS(agg->ConsumeTile(&*agg_ctx, 0, tile));
      }
    }
  }

  void ConsumeDetached(size_t worker, const std::vector<Row>& rows) {
    DataChunk chunk(joined, rows.size());
    for (const Row& row : rows) chunk.Append(row);
    ASSERT_SUCCESS(TestConsumeChunk(*agg, &*agg_ctx, worker, chunk));
  }

  // Output rows ordered by their case-folded key.
  std::vector<std::pair<std::string, int64_t>> Finish() {
    std::vector<std::pair<std::string, int64_t>> rows;
    EXPECT_SUCCESS(agg->Combine(&*agg_ctx));
    auto source = agg->Finalize(&*agg_ctx);
    EXPECT_SUCCESS(source.GetStatus());
    if (!source.HasValue()) return rows;
    EXPECT_SUCCESS(source.Value()->Open(&*agg_ctx));
    DataChunk chunk;
    while (true) {
      auto got = TestNextChunk(*source.Value(), &*agg_ctx, &chunk);
      EXPECT_SUCCESS(got.GetStatus());
      if (!got.HasValue() || !got.Value()) break;
      for (size_t r = 0; r < chunk.Size(); ++r) {
        const Row row = chunk.RowAt(r);
        rows.emplace_back(std::string(row[0].AsStringView()), row[1].AsInt64());
      }
    }
    std::ranges::sort(rows, {}, [](const auto& row) {
      std::string folded = row.first;
      std::ranges::transform(folded, folded.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
      });
      return folded;
    });
    return rows;
  }

  size_t workers;
  QueryMemoryCoordinator coord{nullptr};
  std::shared_ptr<OocHashJoinContext> jc;
  std::optional<PipelineContext> build_ctx;
  std::optional<PipelineContext> agg_ctx;
  std::optional<OocHashBuildSink> build;
  std::shared_ptr<OocAdaptiveHashProbeSource> probe;
  Schema joined;
  std::optional<OocGroupAggSink> agg;
};

using CiGroups = std::vector<std::pair<std::string, int64_t>>;

TEST(PipelineP3bTest, GroupJoinDemotionKeepsOneGroupPerCaseInsensitiveKey) {
  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    CiJoinAggHarness h(CiJoinAggHarness::Route::kGroupJoin,
                       {Row({CiText("AbC"), CiText("r1")}),
                        Row({CiText("Zed"), CiText("r2")})},
                       {Row({CiText("abc"), Value(int64_t{1})}),
                        Row({CiText("ABC"), Value(int64_t{2})}),
                        Row({CiText("zED"), Value(int64_t{4})})},
                       /*workers=*/1, size_t{4} << 20);

    h.ConsumeProbe();
    ASSERT_EQ(h.agg->GroupJoinFastRows(), 3U);
    if (spill) {
      ASSERT_SUCCESS(h.agg->OnSpillRequested(&*h.agg_ctx));
    }
    h.ConsumeDetached(
        0,
        {Row({CiText("aBC"), Value(int64_t{8}), CiText("AbC"), CiText("r1")}),
         Row({CiText("abC"), Value(int64_t{16}), CiText("AbC"),
              CiText("r1")})});

    EXPECT_EQ(h.Finish(), (CiGroups{{"AbC", 27}, {"Zed", 4}}));
    EXPECT_EQ(h.agg->GroupJoinFastRows(), 3U);
  }
}

TEST(PipelineP3bTest, SurrogateFallbackKeepsOneGroupPerCaseInsensitiveKey) {
  const std::vector<Row> dims{Row({Value(int64_t{1}), CiText("AbC")}),
                              Row({Value(int64_t{2}), CiText("aBC")}),
                              Row({Value(int64_t{3}), CiText("Zed")})};
  {
    CiJoinAggHarness h(CiJoinAggHarness::Route::kSurrogate, dims,
                       {Row({Value(int64_t{1}), Value(int64_t{1})}),
                        Row({Value(int64_t{2}), Value(int64_t{2})}),
                        Row({Value(int64_t{3}), Value(int64_t{4})})},
                       /*workers=*/1, size_t{4} << 20);
    h.ConsumeProbe();
    ASSERT_EQ(h.agg->SurrogateFastRows(), 3U);
    ASSERT_EQ(h.agg->SurrogateGroupsCreated(), 2U);

    h.ConsumeDetached(0, {Row({Value(int64_t{2}), Value(int64_t{8}),
                               Value(int64_t{2}), CiText("aBC")})});

    EXPECT_EQ(h.Finish(), (CiGroups{{"AbC", 11}, {"Zed", 4}}));
  }
  {
    // 'AbC' owns the surrogate ID, but no joined row carries it.
    CiJoinAggHarness h(CiJoinAggHarness::Route::kSurrogate, dims,
                       {Row({Value(int64_t{2}), Value(int64_t{2})})},
                       /*workers=*/1, size_t{4} << 20);

    h.ConsumeProbe();

    ASSERT_EQ(h.agg->SurrogateFastRows(), 1U);
    EXPECT_EQ(h.Finish(), (CiGroups{{"aBC", 2}}));
  }
}

TEST(PipelineP3bTest, SurrogateMidTileFlushKeepsOneGroupPerCaseInsensitiveKey) {
  constexpr int64_t kKeys = 128;
  const auto region = [](int64_t i, char fill) {
    return "R_" + std::to_string(1000 + i) + "_" + std::string(1024, fill);
  };
  std::vector<Row> dims;
  std::vector<Row> facts;
  for (int64_t i = 0; i < kKeys * 2; ++i) {
    // Dimension i and i + kKeys differ only in case.
    dims.push_back(
        Row({Value(i), CiText(region(i % kKeys, i < kKeys ? 'X' : 'x'))}));
    facts.push_back(Row({Value(i), Value(i + 1)}));
  }
  CiJoinAggHarness h(CiJoinAggHarness::Route::kSurrogate, dims, facts,
                     /*workers=*/1, size_t{128} << 10);

  h.ConsumeProbe();
  const CiGroups groups = h.Finish();

  EXPECT_GT(h.agg->SurrogateFastRows(), 0U);
  EXPECT_LT(h.agg->SurrogateFastRows(), static_cast<uint64_t>(kKeys * 2));
  ASSERT_EQ(groups.size(), static_cast<size_t>(kKeys));
  for (int64_t i = 0; i < kKeys; ++i) {
    const auto& [key, sum] = groups[static_cast<size_t>(i)];
    EXPECT_TRUE(key == region(i, 'X') || key == region(i, 'x')) << i;
    EXPECT_EQ(sum, 2 * (i + 1) + kKeys) << i;
  }
}

TEST(PipelineP3bTest, MixedRouteWorkersMergeOneGroupPerCaseInsensitiveKey) {
  for (const bool always_spill : {false, true}) {
    SCOPED_TRACE(always_spill);
    const TestKnobsGuard knobs(size_t{16} << 20, always_spill);
    {
      CiJoinAggHarness h(CiJoinAggHarness::Route::kSurrogate,
                         {Row({Value(int64_t{1}), CiText("AbC")}),
                          Row({Value(int64_t{2}), CiText("aBC")})},
                         {Row({Value(int64_t{1}), Value(int64_t{1})}),
                          Row({Value(int64_t{2}), Value(int64_t{2})})},
                         /*workers=*/2, size_t{4} << 20);
      h.ConsumeProbe();
      h.ConsumeDetached(1, {Row({Value(int64_t{2}), Value(int64_t{4}),
                                 Value(int64_t{2}), CiText("aBC")})});

      const CiGroups groups = h.Finish();

      EXPECT_EQ(h.agg->SurrogateFastRows(), always_spill ? 0U : 2U);
      ASSERT_EQ(groups.size(), 1U);
      EXPECT_TRUE(groups[0].first == "AbC" || groups[0].first == "aBC")
          << groups[0].first;
      EXPECT_EQ(groups[0].second, 7);
    }
    {
      CiJoinAggHarness h(CiJoinAggHarness::Route::kGroupJoin,
                         {Row({CiText("AbC"), CiText("r1")})},
                         {Row({CiText("abc"), Value(int64_t{1})}),
                          Row({CiText("ABC"), Value(int64_t{2})})},
                         /*workers=*/2, size_t{4} << 20);
      h.ConsumeProbe();
      h.ConsumeDetached(1, {Row({CiText("aBC"), Value(int64_t{4}),
                                 CiText("AbC"), CiText("r1")})});

      const CiGroups groups = h.Finish();

      EXPECT_EQ(h.agg->GroupJoinFastRows(), always_spill ? 0U : 2U);
      EXPECT_EQ(groups, (CiGroups{{"AbC", 7}}));
    }
  }
}

TEST(PipelineP3bTest, SqlJoinAggGroupsCaseInsensitiveDimensionAcrossRoutes) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_ci_agg_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  SqlEngine engine(*db);
  const auto run = [&](const std::string& sql) {
    auto txn = db->BeginContext();
    auto result = engine.Execute(txn, sql);
    EXPECT_SUCCESS(result.GetStatus()) << sql;
    std::vector<Row> rows;
    if (result.HasValue()) {
      rows = result.Value().Collect();
      EXPECT_SUCCESS(result.Value().GetStatus()) << sql;
    }
    EXPECT_SUCCESS(txn.PreCommit());
    return rows;
  };
  run("CREATE TABLE ci_dim (k INT64, region STRING COLLATE 'und:ci')");
  run("CREATE TABLE ci_fact (dk INT64, v INT64)");
  run("CREATE TABLE ci_key (name STRING COLLATE 'und:ci', w INT64)");
  run("CREATE TABLE ci_ref (name STRING COLLATE 'und:ci', v INT64)");
  run("INSERT INTO ci_dim VALUES (1, 'AbC'), (2, 'aBC'), (3, 'Zed')");
  run("INSERT INTO ci_key VALUES ('AbC', 100), ('Zed', 200)");
  std::string facts = "INSERT INTO ci_fact VALUES ";
  std::string refs = "INSERT INTO ci_ref VALUES ";
  for (int i = 0; i < 300; ++i) {
    const char* const sep = i == 0 ? "" : ", ";
    facts += sep + ("(" + std::to_string(i % 3 + 1) + ", 1)");
    refs += sep + (i % 3 == 0   ? std::string("('abc', 1)")
                   : i % 3 == 1 ? std::string("('ABC', 1)")
                                : std::string("('zED', 1)"));
  }
  run(facts);
  run(refs);
  run("ANALYZE");
  const std::string dim_query =
      "SELECT d.region, SUM(f.v + d.k), BIT_OR(f.v + d.k) FROM ci_fact f "
      "JOIN ci_dim d ON f.dk = d.k GROUP BY d.region ORDER BY 2";
  // Runs on the surrogate route.
  const std::string distinct_query =
      "SELECT d.region, COUNT(DISTINCT f.v + d.k) FROM ci_fact f "
      "JOIN ci_dim d ON f.dk = d.k GROUP BY d.region ORDER BY 2";
  // Runs on the group-join route.
  const std::string key_query =
      "SELECT k.name, SUM(r.v + k.w), COUNT(*) FROM ci_ref r "
      "JOIN ci_key k ON r.name = k.name GROUP BY k.name ORDER BY 3";

  const auto explain = [&](const std::string& sql) {
    std::string text;
    for (const Row& row : run("EXPLAIN ANALYZE " + sql)) {
      text += std::string(row[0].AsStringView()) + "\n";
    }
    return text;
  };
  // A forced spill (TINYLAMB_ALWAYS_SPILL) disables both routes.
  if (!ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    EXPECT_NE(explain(distinct_query).find("surrogate_dim_rows="),
              std::string::npos)
        << explain(distinct_query);
    EXPECT_NE(explain(key_query).find("group_join_rows="), std::string::npos)
        << explain(key_query);
  }

  for (const bool always_spill : {false, true}) {
    SCOPED_TRACE(always_spill);
    const TestKnobsGuard knobs(0, always_spill);
    const std::vector<Row> by_dim = run(dim_query);
    const std::vector<Row> distinct = run(distinct_query);
    const std::vector<Row> by_key = run(key_query);

    ASSERT_EQ(by_dim.size(), 2U);
    EXPECT_EQ(by_dim[0][0].AsStringView(), "Zed");
    EXPECT_EQ(by_dim[0][1], Value(int64_t{400}));
    EXPECT_TRUE(by_dim[1][0].AsStringView() == "AbC" ||
                by_dim[1][0].AsStringView() == "aBC");
    EXPECT_EQ(by_dim[1][1], Value(int64_t{500}));
    EXPECT_EQ(by_dim[1][2], Value(int64_t{3}));
    ASSERT_EQ(distinct.size(), 2U);
    EXPECT_EQ(distinct[0][0].AsStringView(), "Zed");
    EXPECT_EQ(distinct[0][1], Value(int64_t{1}));
    EXPECT_TRUE(distinct[1][0].AsStringView() == "AbC" ||
                distinct[1][0].AsStringView() == "aBC");
    EXPECT_EQ(distinct[1][1], Value(int64_t{2}));
    ASSERT_EQ(by_key.size(), 2U);
    EXPECT_EQ(by_key[0],
              Row({CiText("Zed"), Value(int64_t{20100}), Value(int64_t{100})}));
    EXPECT_EQ(by_key[0][0].AsStringView(), "Zed");
    EXPECT_EQ(by_key[1][0].AsStringView(), "AbC");
    EXPECT_EQ(by_key[1][1], Value(int64_t{20200}));
    EXPECT_EQ(by_key[1][2], Value(int64_t{200}));
  }
}

TEST(PipelineP3bTest, NonCombinableFoldBillsCaseInsensitiveDisplayKeys) {
  // Keys that differ only in case have equal canonical rows, so the peak gap
  // is exactly what the retained source-case rows add.
  const auto peak_bytes = [](AggregationType type, size_t dop, size_t groups,
                             size_t key_bytes, char fill) {
    const TestKnobsGuard knobs(size_t{256} << 20);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, dop);
    const Schema in("i", {CiTextColumn("k"), Column("v", ValueType::kDouble)});
    const ValueType out_type = type == AggregationType::kArrayAgg
                                   ? ValueType::kArray
                                   : ValueType::kDouble;
    OocGroupAggSink sink(
        in, {ColumnValueExp("k")},
        {AggregateExpressionExp(type, ColumnValueExp("v"))},
        Schema("o", {CiTextColumn("k"), Column("a", out_type)}), "CiBill");
    OocQueryMetrics metrics;
    const OocQueryScope scope(&metrics);
    EXPECT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in, kDefaultVectorSize);
    for (size_t g = 0; g < groups; ++g) {
      chunk.Append(Row(
          {CiText(std::to_string(g + 100000) + std::string(key_bytes, fill)),
           Value(1.5)}));
      if (chunk.Size() == kDefaultVectorSize || g + 1 == groups) {
        EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
        chunk.Reset();
      }
    }
    auto source = sink.Finalize(&ctx);
    EXPECT_SUCCESS(source.GetStatus());
    EXPECT_EQ(sink.OutputGroupsSnapshot(), groups);
    if (source.HasValue()) source.Value().reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    return metrics.Snapshot().op_peak_bytes;
  };

  const size_t serial_lower =
      peak_bytes(AggregationType::kArrayAgg, 1, 16, 8192, 'q');
  const size_t serial_upper =
      peak_bytes(AggregationType::kArrayAgg, 1, 16, 8192, 'Q');
  const size_t parallel_lower =
      peak_bytes(AggregationType::kStddevPop, 2, 8192, 128, 'q');
  const size_t parallel_upper =
      peak_bytes(AggregationType::kStddevPop, 2, 8192, 128, 'Q');

  EXPECT_GE(serial_upper, serial_lower + 16 * 8192);
  EXPECT_GE(parallel_upper, parallel_lower + 8192 * 128);
}

TEST(PipelineP3bTest, F5CompiledWindowInvertibleDabaAndFusedQualifyProject) {
  const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  const std::string db_name = "p3b_f5_win_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit db_cleanup([&] {
    if (db != nullptr) db->DeleteAll();
  });
  SqlEngine engine(*db);

  {
    auto txn = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, cr,
        engine.Execute(txn,
                       "CREATE TABLE w (dept INT64, ord INT64, val INT64, "
                       "dval DOUBLE, payload VARCHAR)"));
    (void)cr.Collect();
    ASSERT_SUCCESS(cr.GetStatus());
    std::ostringstream ins;
    ins << "INSERT INTO w VALUES ";
    constexpr int kParts = 16;
    constexpr int kPerPart = 40;
    bool first = true;
    for (int p = 0; p < kParts; ++p) {
      for (int j = 0; j < kPerPart; ++j) {
        if (!first) ins << ",";
        first = false;
        const int ord = j / 2;  // Ties for RANK / DENSE_RANK.
        const bool is_null = (j % 9 == 0);
        ins << "(" << p << "," << ord << ",";
        if (is_null) {
          ins << "NULL,NULL,";
        } else {
          ins << ((j + 1) * 10) << "," << ((j + 1) * 0.5) << ",";
        }
        ins << "'payload_" << p << "_" << j << "')";
      }
    }
    ASSIGN_OR_ASSERT_FAIL(QueryResult, ir, engine.Execute(txn, ins.str()));
    (void)ir.AffectedRows();
    ASSERT_SUCCESS(ir.GetStatus());
    ASSERT_SUCCESS(txn.PreCommit());
  }

  // 1. Parity of compiled Window (boundary mask, branchless ROW_NUMBER/RANK/
  //    DENSE_RANK/LAG/LEAD, circular-buffer fixed ROWS SUM/COUNT/AVG, DABA
  //    MIN/MAX/SUM(DOUBLE)) + fused post-window QUALIFY/Filter/Project vs AST.
  const std::string q =
      "SELECT dept, ord, rn, rk, dr, lg, ld, s_win, c_win, a_win, mn_win, "
      "mx_win, sd_win FROM ("
      "  SELECT dept, ord, payload, "
      "    ROW_NUMBER() OVER (PARTITION BY dept ORDER BY ord, val) AS rn, "
      "    RANK() OVER (PARTITION BY dept ORDER BY ord) AS rk, "
      "    DENSE_RANK() OVER (PARTITION BY dept ORDER BY ord) AS dr, "
      "    LAG(val, 2, -99) OVER (PARTITION BY dept ORDER BY ord, val) AS lg, "
      "    LEAD(val, 1, -1) OVER (PARTITION BY dept ORDER BY ord, val) AS ld, "
      "    SUM(val) OVER (PARTITION BY dept ORDER BY ord, val "
      "      ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS s_win, "
      "    COUNT(val) OVER (PARTITION BY dept ORDER BY ord, val "
      "      ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS c_win, "
      "    AVG(val) OVER (PARTITION BY dept ORDER BY ord, val "
      "      ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS a_win, "
      "    MIN(val) OVER (PARTITION BY dept ORDER BY ord, val "
      "      ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS mn_win, "
      "    MAX(val) OVER (PARTITION BY dept ORDER BY ord, val "
      "      ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS mx_win, "
      "    SUM(dval) OVER (PARTITION BY dept ORDER BY ord, val "
      "      ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS sd_win "
      "  FROM w"
      ") t WHERE rn <= 3 ORDER BY dept, rn";

  std::vector<Row> jit_rows;
  {
    auto txn = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(txn, q));
    jit_rows = res.Collect();
    ASSERT_SUCCESS(res.GetStatus());
    ASSERT_SUCCESS(txn.PreCommit());
  }
  std::vector<Row> ast_rows;
  {
    const ScopedEnvVar disable_jit("TINYLAMB_DISABLE_STAGE_JIT", "1");
    const ScopedEnvVar ast_tier("TINYLAMB_JIT_TIER", "ast");
    auto txn = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(txn, q));
    ast_rows = res.Collect();
    ASSERT_SUCCESS(res.GetStatus());
    ASSERT_SUCCESS(txn.PreCommit());
  }
  ASSERT_EQ(jit_rows.size(), 48U);
  ASSERT_EQ(jit_rows.size(), ast_rows.size());
  for (size_t i = 0; i < jit_rows.size(); ++i) {
    EXPECT_EQ(jit_rows[i], ast_rows[i]) << "row " << i;
  }

  // 2. Direct TupleCollectionSource QUALIFY filter + live-column pruning check
  //    in both serial and parallel modes.
  const Schema t_schema(
      "t", {Column("id", ValueType::kInt64), Column("p", ValueType::kInt64)});
  const Schema win_schema(
      "tw", {Column("id", ValueType::kInt64), Column("p", ValueType::kInt64),
             Column("rn", ValueType::kInt64)});
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(t_schema));
  auto coll = std::make_shared<ooc::TupleDataCollection>(layout);
  constexpr size_t kRows = 2500;
  TileArena build_arena(nullptr);
  {
    TileColumnWriter::Options opts;
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnWriter, id_w,
        TileColumnWriter::BeginFlat(build_arena, ValueType::kInt64,
                                    PhysType{.kind = PhysTypeKind::kI64}, kRows,
                                    false, opts));
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnWriter, p_w,
        TileColumnWriter::BeginFlat(build_arena, ValueType::kInt64,
                                    PhysType{.kind = PhysTypeKind::kI64}, kRows,
                                    false, opts));
    auto* id_d = static_cast<int64_t*>(id_w.Data());
    auto* p_d = static_cast<int64_t*>(p_w.Data());
    for (size_t i = 0; i < kRows; ++i) {
      id_d[i] = static_cast<int64_t>(i);
      p_d[i] = static_cast<int64_t>(i * 100);
    }
    TileView tile;
    tile.SetColumns(kRows, {id_w.Commit(kRows, 0), p_w.Commit(kRows, 0)});
    ASSERT_TRUE(coll->AppendTile(tile));
  }
  QueryMemoryCoordinator coord;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{16} << 20));
  auto txn = db->BeginReadOnlyContext();
  PipelineContext ctx(&txn, std::move(grant), 2);

  TupleCollectionSource::WindowColumns wc{
      QueryMemoryGrant::LocalBatchCache(&ctx.grant, 0), {}};
  TupleCollectionSource::WindowColumns::Column rn_col;
  rn_col.type = ValueType::kInt64;
  rn_col.ints.resize(kRows);
  rn_col.nulls.assign((kRows + 63U) / 64U, 0);
  for (size_t i = 0; i < kRows; ++i) {
    rn_col.ints[i] = static_cast<int64_t>((i % 25U) + 1U);
  }
  wc.columns.push_back(std::move(rn_col));

  auto src = std::make_shared<TupleCollectionSource>(
      coll, "Window", std::nullopt, std::nullopt, std::move(wc));
  Expression pred = BinaryExpressionExp(ColumnValueExp("rn"),
                                        BinaryOperation::kLessThanEquals,
                                        ConstantValueExp(Value(int64_t{2})));
  LambLiteralFrame lits;
  auto stage = LambFilterStage::Match(pred, win_schema, &lits);
  ASSERT_TRUE(stage.has_value());
  auto flt = std::make_shared<FilterOp>(pred, win_schema, stage);
  ASSERT_TRUE(src->TryAttachFusedQualifyFilter(flt));
  src->SetLiveOutputColumns({0, 2});  // Drop payload column 1.
  EXPECT_TRUE(src->HasFusedQualifyFilter());

  ASSERT_SUCCESS(src->Open(&ctx));
  TileArena pull_arena(nullptr);
  TileView out;
  std::vector<std::pair<int64_t, int64_t>> serial_got;
  while (true) {
    pull_arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          src->NextTile(&ctx, pull_arena, &out, 512));
    if (!got) break;
    ASSERT_EQ(out.ColumnCount(), 3U);
    EXPECT_EQ(out.Col(1).encoding, TileEncoding::kConst);
    for (uint32_t r = 0; r < out.Size(); ++r) {
      serial_got.emplace_back(out.Col(0).ValueAtPhysical(r).AsInt64(),
                              out.Col(2).ValueAtPhysical(r).AsInt64());
    }
  }
  EXPECT_EQ(serial_got.size(), 200U);
  EXPECT_EQ(src->FusedQualifySkippedRows(), kRows - 200U);

  ASSERT_SUCCESS(src->OpenParallel(&ctx, 2));
  std::vector<std::pair<int64_t, int64_t>> par_got;
  for (size_t w = 0; w < 2; ++w) {
    while (true) {
      pull_arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(
          bool, got, src->NextTileParallel(&ctx, w, pull_arena, &out, 512));
      if (!got) break;
      for (uint32_t r = 0; r < out.Size(); ++r) {
        par_got.emplace_back(out.Col(0).ValueAtPhysical(r).AsInt64(),
                             out.Col(2).ValueAtPhysical(r).AsInt64());
      }
    }
  }
  std::ranges::sort(par_got);
  EXPECT_EQ(par_got, serial_got);
}

TEST(PipelineP3bTest, HashJoinCompositeKeyThreeValuedEqualityAndSpill) {
  const Schema s_sc(
      "t", {Column("id", ValueType::kInt64), Column("s", ValueType::kStruct)});
  const Schema a_sc(
      "t", {Column("id", ValueType::kInt64), Column("a", ValueType::kArray)});
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const Value st_ok = Value::Struct({{"x", Value(int64_t{10})}});
  const Value st_ok_renamed = Value::Struct({{"y", Value(int64_t{10})}});
  const Value st_null = Value::Struct({{"x", Value()}});
  const Value st_nested_null = Value::Struct({{"outer", st_null}});
  const Value st_nan = Value::Struct({{"x", Value(qnan)}});
  const Value arr_ok =
      Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64");
  const Value arr_null = Value::Array({Value(int64_t{1}), Value()}, "INT64");
  const Value arr_only_null = Value::Array({Value()}, "INT64");
  const Value arr_nan = Value::Array({Value(qnan)}, "FLOAT64");

  auto run_join = [&](const Schema& sc, const std::vector<Row>& left_rows,
                      const std::vector<Row>& right_rows, JoinKind kind,
                      bool null_safe, bool build_left, bool force_spill) {
    OocHashJoinSpec spec;
    spec.left_schema = sc;
    spec.right_schema = sc;
    spec.left_cols = {1};
    spec.right_cols = {1};
    spec.kind = kind;
    spec.key_null_safe = {null_safe};
    spec.build_left = build_left;
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocHashBuildSink build(jc, "CompBuild");
    EXPECT_SUCCESS(build.Init(&ctx, 1));
    DataChunk bchunk(sc, 16);
    for (const Row& r : (build_left ? left_rows : right_rows)) {
      bchunk.Append(r);
    }
    EXPECT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
    if (force_spill) {
      EXPECT_SUCCESS(build.OnSpillRequested(&ctx));
    }
    auto fin = build.Finalize(&ctx);
    EXPECT_SUCCESS(fin.GetStatus());
    EXPECT_EQ(jc->spilled, force_spill);

    DataChunk pchunk(sc, 16);
    for (const Row& r : (build_left ? right_rows : left_rows)) {
      pchunk.Append(r);
    }
    auto probe_src = MakeTestTileSource(
        std::vector<DataChunk>{std::move(pchunk)}, "CompProbe");
    OocAdaptiveHashProbeSource probe(jc, probe_src, {}, "CompJoin");
    EXPECT_SUCCESS(probe.Open(&ctx));
    std::vector<int64_t> ids;
    DataChunk out;
    for (;;) {
      auto more = TestNextChunk(probe, &ctx, &out, 64);
      EXPECT_SUCCESS(more.GetStatus());
      if (!more.HasValue() || !more.Value()) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        ids.push_back(out.RowAt(r)[0].AsInt64());
      }
    }
    std::ranges::sort(ids);
    return ids;
  };

  const std::vector<Row> st_left = {
      Row({Value(int64_t{1}), st_ok}),
      Row({Value(int64_t{2}), st_null}),
      Row({Value(int64_t{3}), st_nested_null}),
      Row({Value(int64_t{4}), st_nan}),
  };
  const std::vector<Row> st_right = {
      Row({Value(int64_t{101}), st_ok_renamed}),
      Row({Value(int64_t{102}), st_null}),
      Row({Value(int64_t{103}), st_nested_null}),
      Row({Value(int64_t{104}), st_nan}),
  };
  const std::vector<Row> arr_rows = {
      Row({Value(int64_t{1}), arr_ok}),
      Row({Value(int64_t{2}), arr_null}),
      Row({Value(int64_t{3}), arr_only_null}),
      Row({Value(int64_t{4}), arr_nan}),
  };

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill ? "spilled" : "resident");

    EXPECT_EQ(run_join(s_sc, st_left, st_right, JoinKind::kInner, false, false,
                       spill),
              (std::vector<int64_t>{1}));
    EXPECT_EQ(
        run_join(s_sc, st_left, st_right, JoinKind::kSemi, false, false, spill),
        (std::vector<int64_t>{1}));
    EXPECT_EQ(
        run_join(s_sc, st_left, st_right, JoinKind::kSemi, false, true, spill),
        (std::vector<int64_t>{1}));
    EXPECT_EQ(
        run_join(s_sc, st_left, st_right, JoinKind::kAnti, false, false, spill),
        (std::vector<int64_t>{2, 3, 4}));
    EXPECT_EQ(
        run_join(s_sc, st_left, st_right, JoinKind::kAnti, false, true, spill),
        (std::vector<int64_t>{2, 3, 4}));
    EXPECT_EQ(
        run_join(s_sc, st_left, st_right, JoinKind::kInner, true, false, spill),
        (std::vector<int64_t>{1, 2, 3, 4}));

    EXPECT_EQ(run_join(a_sc, arr_rows, arr_rows, JoinKind::kInner, false, false,
                       spill),
              (std::vector<int64_t>{1}));
    EXPECT_EQ(run_join(a_sc, arr_rows, arr_rows, JoinKind::kAnti, false, false,
                       spill),
              (std::vector<int64_t>{2, 3, 4}));
    EXPECT_EQ(run_join(a_sc, arr_rows, arr_rows, JoinKind::kInner, true, false,
                       spill),
              (std::vector<int64_t>{1, 2, 3, 4}));
  }

  for (const Schema& sc : {s_sc, a_sc}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocHashJoinSpec naa;
    naa.left_schema = sc;
    naa.right_schema = sc;
    naa.left_cols = {1};
    naa.right_cols = {1};
    naa.kind = JoinKind::kNullAwareAnti;
    OocHashBuildSink naa_build(
        std::make_shared<OocHashJoinContext>(std::move(naa)), "NaaComp");
    EXPECT_EQ(naa_build.Init(&ctx, 1).GetCode(), StatusCode::kInvalidArgument);

    OocHashJoinSpec mk;
    mk.left_schema = sc;
    mk.right_schema = sc;
    mk.left_cols = {1};
    mk.right_cols = {1};
    mk.kind = JoinKind::kMark;
    mk.mark_null_aware = true;
    OocHashBuildSink mk_build(
        std::make_shared<OocHashJoinContext>(std::move(mk)), "MkComp");
    EXPECT_EQ(mk_build.Init(&ctx, 1).GetCode(), StatusCode::kInvalidArgument);
  }
}

TEST(PipelineP3bTest, PreserveProbeOrderAcrossGraceSpillSkewAndTightGrant) {
  const Schema l_sc(
      "l", {Column("ord", ValueType::kInt64), Column("k", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema r_sc(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("rpad", ValueType::kVarChar)});

  std::vector<Row> left_rows;
  left_rows.reserve(240);
  for (int64_t i = 0; i < 240; ++i) {
    const Value key = (i % 19 == 0) ? Value() : Value((i * 37) % 23);
    left_rows.push_back(Row({Value(i), key, Value(std::string(64, 'L'))}));
  }

  std::vector<Row> right_rows;
  for (int64_t k = 0; k < 20; ++k) {
    const int64_t copies = (k % 4 == 0) ? 3 : ((k % 3 == 0) ? 0 : 1);
    for (int64_t c = 0; c < copies; ++c) {
      right_rows.push_back(
          Row({Value(k), Value((k * 100) + c), Value(std::string(256, 'R'))}));
    }
  }
  right_rows.push_back(Row({Value(), Value(int64_t{-1}), Value("null_key")}));

  auto expected_ords = [&](JoinKind kind) {
    std::vector<int64_t> out;
    for (const Row& lr : left_rows) {
      size_t matches = 0;
      if (!lr[1].IsNull()) {
        for (const Row& rr : right_rows) {
          if (!rr[0].IsNull() && lr[1].AsInt64() == rr[0].AsInt64()) {
            ++matches;
            if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter) {
              out.push_back(lr[0].AsInt64());
            }
          }
        }
      }
      if (kind == JoinKind::kLeftOuter && matches == 0) {
        out.push_back(lr[0].AsInt64());
      } else if (kind == JoinKind::kSemi && matches > 0) {
        out.push_back(lr[0].AsInt64());
      } else if (kind == JoinKind::kAnti && matches == 0) {
        out.push_back(lr[0].AsInt64());
      }
    }
    return out;
  };

  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                              JoinKind::kSemi, JoinKind::kAnti}) {
    for (const bool tight_grant : {false, true}) {
      SCOPED_TRACE(std::string("kind=") +
                   std::to_string(static_cast<int>(kind)) +
                   (tight_grant ? " tight" : " forced_spill"));
      OocHashJoinSpec spec;
      spec.left_schema = l_sc;
      spec.right_schema = r_sc;
      spec.left_cols = {1};
      spec.right_cols = {0};
      spec.kind = kind;
      spec.preserve_probe_order = true;
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));

      QueryMemoryCoordinator coord;
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          coord.AcquireGrant(tight_grant ? (size_t{96} << 10)
                                         : (size_t{2} << 20)));
      PipelineContext ctx(nullptr, std::move(grant), 1);

      OocHashBuildSink build(jc, "OrdBuild");
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      DataChunk bchunk(r_sc, right_rows.size());
      for (const Row& r : right_rows) bchunk.Append(r);
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
      if (!tight_grant) {
        ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
      }
      ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());
      if (!tight_grant) {
        EXPECT_TRUE(jc->spilled);
      }

      DataChunk pchunk(l_sc, left_rows.size());
      for (const Row& r : left_rows) pchunk.Append(r);
      auto probe_src = MakeTestTileSource(
          std::vector<DataChunk>{std::move(pchunk)}, "OrdProbe");
      std::vector<int64_t> got_ords;
      {
        OocAdaptiveHashProbeSource probe(jc, probe_src, {}, "OrdJoin");
        EXPECT_FALSE(probe.SupportsParallelPull());
        ASSERT_SUCCESS(probe.Open(&ctx));
        DataChunk out;
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(probe, &ctx, &out, 32));
          if (!more) break;
          for (size_t r = 0; r < out.Size(); ++r) {
            got_ords.push_back(out.RowAt(r)[0].AsInt64());
          }
        }
      }

      EXPECT_EQ(got_ords, expected_ords(kind));
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    }
  }

  for (const JoinKind bad_kind : {JoinKind::kRightOuter, JoinKind::kFullOuter,
                                  JoinKind::kMark, JoinKind::kSingle}) {
    OocHashJoinSpec bad;
    bad.left_schema = l_sc;
    bad.right_schema = r_sc;
    bad.left_cols = {1};
    bad.right_cols = {0};
    bad.kind = bad_kind;
    bad.preserve_probe_order = true;
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocHashBuildSink sink(std::make_shared<OocHashJoinContext>(std::move(bad)),
                          "BadOrd");
    EXPECT_EQ(sink.Init(&ctx, 1).GetCode(), StatusCode::kInvalidArgument);
  }
}

TEST(PipelineP3bTest, LookupHashFallbackPreservesLeftOrderUnderSpill) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("lookup_fb_ord_" + RandomString()));
  const ScopeExit cleanup_db([&] { db->DeleteAll(); });
  const Schema r_sc(
      "r", {Column("k", ValueType::kInt64), Column("w", ValueType::kInt64)});
  RowPosition update_pos;
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, rt, db->CreateTable(w, r_sc));
    for (int64_t i = 0; i < 160; ++i) {
      ASSIGN_OR_ASSERT_FAIL(RowPosition, pos,
                            rt.Insert(w.txn_, Row({Value(i), Value(i * 10)})));
      if (i == 159) update_pos = pos;
    }
    ASSERT_SUCCESS(db->CreateIndex(w, "r", IndexSchema("idx_rk", {0}, {})));
    ASSERT_SUCCESS(w.PreCommit());
  }

  const Schema l_sc(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> left_rows;
  left_rows.reserve(120);
  for (int64_t i = 0; i < 120; ++i) {
    left_rows.push_back(Row({Value(i), Value(i + 1000)}));
  }

  auto make_lookup_plan = [&](TransactionContext& tx) {
    auto rtbl = tx.GetTable("r").MoveValue();
    auto rst = tx.GetStats("r").MoveValue();
    Plan left = std::make_shared<ValuesPlan>(l_sc, left_rows);
    auto ij = std::make_shared<ProductPlan>(
        left, std::vector<ColumnName>{ColumnName("l", "k")}, *rtbl,
        rtbl->GetIndex(0), std::vector<ColumnName>{ColumnName("r", "k")}, *rst,
        l_sc + r_sc, std::nullopt, JoinKind::kInner);
    EXPECT_TRUE(ij->PreservesLeftOrder());
    return ij;
  };

  // Runtime Open()-time LookupHashFallback: lower while index is clean, then
  // mark the index stale via concurrent uncommitted UPDATE before pulling
  // under AlwaysSpill.
  auto reader_runtime = db->BeginContext();
  Plan plan_runtime = make_lookup_plan(reader_runtime);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, exec_runtime,
      PipelineLowering::LowerToExecutor(plan_runtime, reader_runtime));

  auto writer = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, wt, writer.GetTable("r"));
  ASSERT_SUCCESS(wt->Update(writer.txn_, update_pos,
                            Row({Value(int64_t{999}), Value(int64_t{9990})}))
                     .GetStatus());
  ASSERT_TRUE(reader_runtime.txn_.IndexKeysMayBeStale(wt->GetIndex(0).Root()));

  const bool prev_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  const ScopeExit restore_spill(
      [&] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_spill); });

  std::vector<int64_t> runtime_keys;
  Row row;
  while (exec_runtime->Next(&row)) {
    runtime_keys.push_back(row[0].AsInt64());
  }
  EXPECT_EQ(exec_runtime->GetStatus(), Status::kSuccess);
  ASSERT_EQ(runtime_keys.size(), 120U);
  for (size_t i = 0; i < 120; ++i) {
    EXPECT_EQ(runtime_keys[i], static_cast<int64_t>(i)) << "at index " << i;
  }

  // Lowering-time stale-index fallback under AlwaysSpill.
  auto reader_lower = db->BeginContext();
  Plan plan_lower = make_lookup_plan(reader_lower);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, exec_lower,
      PipelineLowering::LowerToExecutor(plan_lower, reader_lower));
  std::vector<int64_t> lower_keys;
  while (exec_lower->Next(&row)) {
    lower_keys.push_back(row[0].AsInt64());
  }
  EXPECT_EQ(exec_lower->GetStatus(), Status::kSuccess);
  EXPECT_EQ(lower_keys, runtime_keys);

  ASSERT_SUCCESS(reader_lower.Abort());
  ASSERT_SUCCESS(reader_runtime.Abort());
  ASSERT_SUCCESS(writer.Abort());
}

TEST(PipelineP3bTest, RankingTopKColumnarZeroRowConversionsAndParity) {
  const std::string prefix = "p3b_win_col_topk_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  TransactionContext txn = db->BeginContext();
  const ScopeExit txn_cleanup([&] { (void)txn.Abort(); });
  const Schema in_schema(
      "t", {Column("p", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("id", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  const Schema out_schema =
      in_schema + Schema("w", {Column("rn", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(600);
  for (int64_t i = 0; i < 600; ++i) {
    const Value p = (i % 29 == 0) ? Value() : Value(i % 6);
    Value d;
    if (i % 23 == 0) {
      d = Value();
    } else if (i % 31 == 0) {
      d = Value(std::numeric_limits<double>::quiet_NaN());
    } else if (i % 19 == 0) {
      d = Value(-0.0);
    } else {
      d = Value(static_cast<double>((i * 17) % 40) * 0.5);
    }
    const std::string s = (i % 3 == 0)
                              ? ("long_string_payload_" + std::to_string(i))
                              : ("s" + std::to_string(i % 11));
    rows.push_back(Row({p, d, Value(i), Value(std::string(s))}));
  }

  for (const std::string fn : {"ROW_NUMBER", "RANK", "DENSE_RANK"}) {
    SCOPED_TRACE(fn);
    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = fn;
    call->partition_by = {ColumnValueExp("p")};
    call->order_by = {
        WindowOrderTerm{.expression = ColumnValueExp("d"), .ascending = false},
        WindowOrderTerm{.expression = ColumnValueExp("s"), .ascending = true}};
    if (fn == "ROW_NUMBER") {
      call->order_by.push_back(WindowOrderTerm{
          .expression = ColumnValueExp("id"), .ascending = true});
    }
    const std::vector<NamedExpression> outputs{NamedExpression("rn", call)};

    auto run_case = [&](std::optional<size_t> limit, size_t workers,
                        bool always_spill,
                        uint64_t* row_conv_out) -> std::vector<std::string> {
      TestKnobsGuard knobs(size_t{4} << 20, always_spill);
      QueryMemoryCoordinator coord(nullptr);
      auto grant_or = coord.AcquireGrant(size_t{4} << 20);
      EXPECT_TRUE(grant_or.HasValue());
      PipelineContext ctx(&txn, grant_or.MoveValue(), workers);
      OocWindowSink sink(in_schema, out_schema, outputs,
                         /*preserve_input_order=*/false,
                         /*spill_capable_plan=*/true);
      if (limit.has_value()) {
        EXPECT_TRUE(sink.TryEnableRankingLimit(0, *limit));
      }
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics);
      EXPECT_EQ(sink.Init(&ctx, workers), Status::kSuccess);
      for (size_t base = 0; base < rows.size(); base += 64) {
        DataChunk chunk(in_schema, 64);
        for (size_t i = base; i < std::min(rows.size(), base + 64); ++i) {
          chunk.Append(rows[i]);
        }
        EXPECT_EQ(TestConsumeChunk(sink, &ctx, (base / 64) % workers, chunk),
                  Status::kSuccess);
      }
      EXPECT_EQ(sink.Combine(&ctx), Status::kSuccess);
      auto src_or = sink.Finalize(&ctx);
      EXPECT_TRUE(src_or.HasValue());
      auto src = src_or.MoveValue();
      EXPECT_EQ(src->Open(&ctx), Status::kSuccess);
      std::vector<std::string> result;
      DataChunk out;
      for (;;) {
        auto got = TestNextChunk(*src, &ctx, &out, 128);
        EXPECT_TRUE(got.HasValue());
        if (!got.Value()) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          if (out.ColumnAt(4).ValueAt(r).AsInt64() <= 3) {
            std::ostringstream os;
            for (size_t c = 0; c < 5; ++c) {
              const Value v = out.ColumnAt(c).ValueAt(r);
              if (c > 0) os << '|';
              if (v.IsNull()) {
                os << "NULL";
              } else if (v.type == ValueType::kDouble &&
                         std::isnan(v.value.double_value)) {
                os << "NaN";
              } else if (v.type == ValueType::kDouble &&
                         v.value.double_value == 0.0) {
                os << "0";
              } else {
                os << v;
              }
            }
            result.push_back(os.str());
          }
        }
      }
      if (row_conv_out != nullptr) {
        *row_conv_out = metrics.Snapshot().row_conversions;
      }
      src.reset();
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      std::sort(result.begin(), result.end());
      return result;
    };

    const auto expected = run_case(std::nullopt, 1, false, nullptr);
    uint64_t conv_1w = 999;
    uint64_t conv_4w = 999;
    EXPECT_EQ(run_case(3, 1, false, &conv_1w), expected);
    EXPECT_EQ(run_case(3, 4, false, &conv_4w), expected);
    EXPECT_EQ(run_case(3, 2, true, nullptr), expected);
    EXPECT_EQ(conv_1w, 0U);
    EXPECT_EQ(conv_4w, 0U);
  }
}

TEST(PipelineP3bTest, DistinctR17DelegatesToGroupAggZeroRowConversions) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble)});
  {
    OocDistinctSink ordered(schema, {}, "Distinct", {},
                            /*preserve_input_order=*/true);
    OocDistinctSink distinct_on(schema, {0}, "DistinctOn");
    EXPECT_FALSE(ordered.UsingGroupAgg());
    EXPECT_FALSE(distinct_on.UsingGroupAgg());
  }

  for (const bool always_spill : {false, true}) {
    SCOPED_TRACE(always_spill);
    TestKnobsGuard knobs(size_t{2} << 20, always_spill);
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{2} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 4);
    OocDistinctSink sink(schema, {}, "Distinct");
    ASSERT_TRUE(sink.UsingGroupAgg());
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);
    ASSERT_SUCCESS(sink.Init(&ctx, 4));
    for (int w = 0; w < 4; ++w) {
      DataChunk chunk(schema, 256);
      for (int i = 0; i < 200; ++i) {
        const Value k = (i % 25 == 0) ? Value() : Value(int64_t{i % 10});
        Value d;
        if (i % 20 == 0) {
          d = Value();
        } else if (i % 15 == 0) {
          d = Value(std::numeric_limits<double>::quiet_NaN());
        } else if (i % 7 == 0) {
          d = Value((w % 2 == 0) ? -0.0 : 0.0);
        } else {
          d = Value(static_cast<double>(i % 5));
        }
        chunk.Append(Row({k, d}));
      }
      ASSERT_SUCCESS(
          TestConsumeChunk(sink, &ctx, static_cast<size_t>(w), chunk));
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::set<std::pair<std::string, std::string>> got;
    size_t count = 0;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 128));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        const Value kv = out.ColumnAt(0).ValueAt(r);
        const Value dv = out.ColumnAt(1).ValueAt(r);
        const std::string ks =
            kv.IsNull() ? "NULL" : std::to_string(kv.AsInt64());
        std::string ds;
        if (dv.IsNull()) {
          ds = "NULL";
        } else if (std::isnan(dv.value.double_value)) {
          ds = "NaN";
        } else if (dv.value.double_value == 0.0) {
          ds = "0";
        } else {
          ds = std::to_string(static_cast<int>(dv.value.double_value));
        }
        got.emplace(ks, ds);
        ++count;
      }
    }
    EXPECT_EQ(count, got.size());
    EXPECT_GT(count, 0U);
    if (!always_spill) {
      EXPECT_EQ(metrics.Snapshot().row_conversions, 0U);
    }
    std::ostringstream dumped;
    sink.DumpExplain(dumped, 0);
    EXPECT_NE(dumped.str().find("HashDistinct [r17_group_agg=true]"),
              std::string::npos)
        << dumped.str();
  }
}

TEST(PipelineP3bTest, GroupAggL16DirectTopNFusionAndOffsetParity) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  for (const size_t workers : {size_t{1}, size_t{4}}) {
    for (const size_t ngroups : {size_t{5}, size_t{2000}}) {
      SCOPED_TRACE("w=" + std::to_string(workers) +
                   " g=" + std::to_string(ngroups));
      QueryMemoryCoordinator coord(nullptr);
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coord.AcquireGrant(size_t{8} << 20));
      PipelineContext ctx(nullptr, std::move(grant), workers);
      OocGroupAggSink agg(schema, {ColumnValueExp("k")},
                          std::vector<Expression>{AggregateExpressionExp(
                              AggregationType::kSum, ColumnValueExp("s"))},
                          schema);
      auto sort = std::make_shared<OocSortSink>(
          std::vector<OocSortSink::KeySpec>{{.expression = ColumnValueExp("s"),
                                             .ascending = false,
                                             .nulls_first = false,
                                             .column_slot = 1},
                                            {.expression = ColumnValueExp("k"),
                                             .ascending = true,
                                             .nulls_first = true,
                                             .column_slot = 0}},
          schema, /*limit=*/size_t{3}, /*offset=*/size_t{1}, "TopN",
          /*with_ties=*/false);
      agg.SetTopKHint(
          {.keys = {
               {.agg_output_slot = 1, .ascending = false, .nulls_first = false},
               {.agg_output_slot = 0, .ascending = true, .nulls_first = true}},
           .keep_count = 4});
      agg.SetDirectTopNConsumer(sort);

      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics);
      ASSERT_SUCCESS(agg.Init(&ctx, workers));
      for (size_t g = 0; g < ngroups; ++g) {
        DataChunk chunk(schema, 2);
        chunk.Append(Row({Value(static_cast<int64_t>(g)),
                          Value(static_cast<int64_t>(g * 2))}));
        chunk.Append(Row(
            {Value(static_cast<int64_t>(g)), Value(static_cast<int64_t>(g))}));
        ASSERT_SUCCESS(TestConsumeChunk(agg, &ctx, g % workers, chunk));
      }
      ASSERT_SUCCESS(agg.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, agg_src,
                            agg.Finalize(&ctx));
      EXPECT_EQ(agg.L16FusedTopNGroups(), ngroups);
      EXPECT_EQ(sort->L16DirectGroups(), ngroups);
      ASSERT_SUCCESS(sort->Init(&ctx, workers));
      ASSERT_SUCCESS(agg_src->Open(&ctx));
      TileArena wire = MakePipelineWireArena();
      TileView tile;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              agg_src->NextTile(&ctx, wire, &tile, 64));
        if (!more) break;
        ASSERT_SUCCESS(sort->ConsumeTile(&ctx, 0, tile));
      }
      ASSERT_SUCCESS(sort->Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, topn_src,
                            sort->Finalize(&ctx));
      ASSERT_SUCCESS(topn_src->Open(&ctx));
      std::vector<std::pair<int64_t, int64_t>> got;
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(*topn_src, &ctx, &out, 64));
        if (!more) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          got.emplace_back(out.ColumnAt(0).ValueAt(r).AsInt64(),
                           out.ColumnAt(1).ValueAt(r).AsInt64());
        }
      }
      EXPECT_EQ(metrics.Snapshot().row_conversions, 0U);
      ASSERT_EQ(got.size(), 3U);
      EXPECT_EQ(got[0],
                std::make_pair(static_cast<int64_t>(ngroups - 2),
                               static_cast<int64_t>((ngroups - 2) * 3)));
      EXPECT_EQ(got[1],
                std::make_pair(static_cast<int64_t>(ngroups - 3),
                               static_cast<int64_t>((ngroups - 3) * 3)));
      EXPECT_EQ(got[2],
                std::make_pair(static_cast<int64_t>(ngroups - 4),
                               static_cast<int64_t>((ngroups - 4) * 3)));
      std::ostringstream dumped;
      agg.DumpExplain(dumped, 0);
      sort->DumpExplain(dumped, 0);
      EXPECT_NE(dumped.str().find("l16_fused_topn_groups="), std::string::npos);
      EXPECT_NE(dumped.str().find("l16_direct_groups="), std::string::npos);
    }
  }
}

TEST(PipelineP3bTest, GroupAggR16HavingPruneAndOverflowPreservation) {
  const Schema in_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "t", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64),
            Column("s", ValueType::kInt64)});
  const auto cnt_expr =
      AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto sum_expr =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));

  // (a) Single-worker HAVING COUNT(*) > 5 prunes non-matching groups.
  {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{4} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocGroupAggSink sink(in_schema, {ColumnValueExp("k")},
                         std::vector<Expression>{cnt_expr, sum_expr},
                         out_schema);
    sink.SetHavingPredicate(BinaryExpressionExp(
        ColumnValueExp("cnt"), BinaryOperation::kGreaterThan,
        ConstantValueExp(Value(int64_t{5}))));
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_schema, 256);
    for (int64_t g = 0; g < 100; ++g) {
      const int reps = (g < 3) ? 8 : 2;
      for (int r = 0; r < reps; ++r) {
        chunk.Append(Row({Value(g), Value(int64_t{10})}));
      }
    }
    chunk.Append(Row({Value(), Value(int64_t{1})}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    EXPECT_EQ(sink.R16PrunedGroups(), 98U);
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t rows = 0;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 64));
      if (!more) break;
      rows += out.Size();
    }
    EXPECT_EQ(rows, 3U);
    std::ostringstream dumped;
    sink.DumpExplain(dumped, 0);
    EXPECT_NE(dumped.str().find("r16_pruned_groups=98"), std::string::npos);
  }

  // (a2) Exact R16 HAVING prune must still honor output_limit_.
  {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{4} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocGroupAggSink sink(in_schema, {ColumnValueExp("k")},
                         std::vector<Expression>{cnt_expr, sum_expr},
                         out_schema);
    sink.SetHavingPredicate(BinaryExpressionExp(
        ColumnValueExp("cnt"), BinaryOperation::kGreaterThan,
        ConstantValueExp(Value(int64_t{5}))));
    sink.SetOutputLimit(2);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_schema, 256);
    for (int64_t g = 0; g < 100; ++g) {
      const int reps = (g < 5) ? 8 : 2;
      for (int r = 0; r < reps; ++r) {
        chunk.Append(Row({Value(g), Value(int64_t{10})}));
      }
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t rows = 0;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 64));
      if (!more) break;
      rows += out.Size();
    }
    EXPECT_EQ(rows, 2U);
  }

  // (b) SUM overflow in a group pruned by HAVING must still surface
  // kIsInfinity.
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(in_schema, {ColumnValueExp("k")},
                         std::vector<Expression>{cnt_expr, sum_expr},
                         out_schema);
    sink.SetHavingPredicate(BinaryExpressionExp(
        ColumnValueExp("cnt"), BinaryOperation::kGreaterThan,
        ConstantValueExp(Value(int64_t{10}))));
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(in_schema, 4);
    chunk.Append(Row({Value(int64_t{1}), Value(INT64_MAX)}));
    chunk.Append(Row({Value(int64_t{1}), Value(int64_t{1})}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    auto res = sink.Finalize(&ctx);
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kIsInfinity);
  }
}

TEST(PipelineP3bTest, SqlEngineCompositeKeyHashJoinMatchesOracleAndSpill) {
  const std::string prefix = "p3b_comp_hj_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  TransactionContext txn = db->BeginContext();
  ASSERT_EQ(eng.Execute(txn,
                        "CREATE TABLE l (id INT64, a INT64, b INT64, c INT64, "
                        "s STRING, v INT64);")
                .GetStatus(),
            Status::kSuccess);
  ASSERT_EQ(eng.Execute(txn,
                        "CREATE TABLE r (id INT64, a INT64, b INT64, c INT64, "
                        "s STRING, w INT64);")
                .GetStatus(),
            Status::kSuccess);
  const std::array<const char*, 4> tags{"'alpha'", "'beta'", "'gamma'", "NULL"};
  struct LRow {
    int a, b, c, s, v;
  };
  struct RRow {
    int a, b, c, s, w;
  };
  std::vector<LRow> lrows;
  std::vector<RRow> rrows;
  std::string l_sql = "INSERT INTO l VALUES ";
  for (int i = 0; i < 160; ++i) {
    const int la = (i % 17 == 0) ? -1 : (i % 7);
    const int lb = (i % 19 == 0) ? -1 : (i % 5);
    const int lc = i % 3;
    const int ls = (i % 4 == 3) ? -1 : (i % 4);
    lrows.push_back({la, lb, lc, ls, i * 2});
    if (i > 0) l_sql += ", ";
    l_sql += "(" + std::to_string(i) + "," +
             (la < 0 ? "NULL" : std::to_string(la)) + "," +
             (lb < 0 ? "NULL" : std::to_string(lb)) + "," + std::to_string(lc) +
             "," + tags[i % 4] + "," + std::to_string(i * 2) + ")";
  }
  ASSIGN_OR_ASSERT_FAIL(QueryResult, l_ins, eng.Execute(txn, l_sql + ";"));
  ASSERT_EQ(l_ins.AffectedRows(), 160);
  std::string r_sql = "INSERT INTO r VALUES ";
  for (int i = 0; i < 90; ++i) {
    const int ra = (i % 13 == 0) ? -1 : (i % 6);
    const int rb = (i % 23 == 0) ? -1 : (i % 4);
    const int rc = i % 3;
    const int rs = (i % 5 == 0) ? 3 : ((i % 4 == 3) ? -1 : (i % 4));
    rrows.push_back({ra, rb, rc, rs, i * 3});
    if (i > 0) r_sql += ", ";
    r_sql += "(" + std::to_string(i) + "," +
             (ra < 0 ? "NULL" : std::to_string(ra)) + "," +
             (rb < 0 ? "NULL" : std::to_string(rb)) + "," + std::to_string(rc) +
             "," + (i % 5 == 0 ? "'delta'" : tags[i % 4]) + "," +
             std::to_string(i * 3) + ")";
  }
  ASSIGN_OR_ASSERT_FAIL(QueryResult, r_ins, eng.Execute(txn, r_sql + ";"));
  ASSERT_EQ(r_ins.AffectedRows(), 90);
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);

  // Compact to TLCS so `s` is dictionary-encoded for the mixed composite path.
  for (const std::string& tbl : {"l", "r"}) {
    TransactionContext cctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(cctx, tbl, /*write_checkpoint=*/false,
                                     /*refresh_statistics=*/false),
              Status::kSuccess);
    ASSERT_EQ(cctx.PreCommit(), Status::kSuccess);
  }

  // Compute exact brute-force oracle totals for all 7 queries.
  auto eq = [](int x, int y) { return x >= 0 && y >= 0 && x == y; };
  int64_t c0 = 0, lv0 = 0, rw0 = 0, c1 = 0, lv1 = 0, rw1 = 0, c2 = 0, lv2 = 0,
          rw2 = 0, c3 = 0, lv3 = 0, c4 = 0, lv4 = 0, c5 = 0, lv5 = 0, rw5 = 0,
          c6 = 0, lv6 = 0;
  for (const auto& l : lrows) {
    bool hit_ab = false, hit_as = false;
    for (const auto& r : rrows) {
      if (eq(l.a, r.a) && eq(l.b, r.b)) {
        hit_ab = true;
        ++c0;
        lv0 += l.v;
        rw0 += r.w;
        ++c1;
        lv1 += l.v;
        rw1 += r.w;
        if (eq(l.c, r.c)) {
          ++c2;
          lv2 += l.v;
          rw2 += r.w;
        }
      }
      if (eq(l.a, r.a) && eq(l.s, r.s)) {
        hit_as = true;
        ++c5;
        lv5 += l.v;
        rw5 += r.w;
        ++c6;
        lv6 += l.v;
      }
    }
    if (!hit_ab) {
      ++c1;
      lv1 += l.v;
    }
    if (hit_ab) {
      ++c3;
      lv3 += l.v;
    } else {
      ++c4;
      lv4 += l.v;
    }
    if (!hit_as) {
      ++c6;
      lv6 += l.v;
    }
  }
  const std::vector<std::pair<std::string, std::vector<int64_t>>> cases{
      {"SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM l INNER JOIN r ON l.a = r.a "
       "AND l.b = r.b;",
       {c0, lv0, rw0}},
      {"SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM l LEFT JOIN r ON l.a = r.a "
       "AND l.b = r.b;",
       {c1, lv1, rw1}},
      {"SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM l INNER JOIN r ON l.a = r.a "
       "AND l.b = r.b AND l.c = r.c;",
       {c2, lv2, rw2}},
      {"SELECT COUNT(*), SUM(l.v) FROM l WHERE EXISTS (SELECT 1 FROM r WHERE "
       "l.a = r.a AND l.b = r.b);",
       {c3, lv3}},
      {"SELECT COUNT(*), SUM(l.v) FROM l WHERE NOT EXISTS (SELECT 1 FROM r "
       "WHERE l.a = r.a AND l.b = r.b);",
       {c4, lv4}},
      {"SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM l INNER JOIN r ON l.a = r.a "
       "AND l.s = r.s;",
       {c5, lv5, rw5}},
      {"SELECT COUNT(*), SUM(l.v) FROM l LEFT JOIN r ON l.a = r.a AND l.s = "
       "r.s;",
       {c6, lv6}},
  };
  for (const char* tier : {"A", "D"}) {
    const ScopedEnvVar te("TINYLAMB_JIT_TIER", tier);
    const ScopedEnvVar se("TINYLAMB_JIT_SYNC", "1");
    TransactionContext ro = db->BeginContext();
    for (const auto& [q, want] : cases) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, eng.Execute(ro, q));
      const auto rows = qr.Collect();
      ASSERT_EQ(rows.size(), 1U) << q << " tier=" << tier;
      for (size_t k = 0; k < want.size(); ++k) {
        EXPECT_EQ(rows[0][k].value.int_value, want[k])
            << q << " tier=" << tier << " col=" << k;
      }
    }
  }
  if (JitInt64Kernels::Available()) {
    const ScopedEnvVar se("TINYLAMB_JIT_SYNC", "1");
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, ex,
        eng.Execute(ro,
                    "EXPLAIN ANALYZE SELECT SUM(l.v), SUM(r.w) FROM l INNER "
                    "JOIN r ON l.a = r.a AND l.b = r.b;"));
    std::string dump;
    for (const Row& row : ex.Collect()) dump += row.ToString() + "\n";
    EXPECT_NE(dump.find("ht_probe_llvm_rows="), std::string::npos) << dump;
  }
  {
    const ScopedEnvVar sp("TINYLAMB_FORCE_SPILL", "1");
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, eng.Execute(ro, cases[0].first));
    const auto spilled = qr.Collect();
    ASSERT_EQ(spilled.size(), 1U);
    EXPECT_EQ(spilled[0][0].value.int_value, c0);
    EXPECT_EQ(spilled[0][1].value.int_value, lv0);
    EXPECT_EQ(spilled[0][2].value.int_value, rw0);
  }
}

TEST(PipelineP3bTest, SqlEngineWindowDoubleAndExtremumDabaParity) {
  const std::string prefix = "p3b_win_dbl_daba_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  TransactionContext txn = db->BeginContext();
  ASSERT_EQ(eng.Execute(txn,
                        "CREATE TABLE w (g INT64, k INT64, iv INT64, "
                        "dv DOUBLE);")
                .GetStatus(),
            Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(
      QueryResult, w_ins,
      eng.Execute(txn,
                  "INSERT INTO w VALUES "
                  "(0, 1, 10, 1.25), (0, 2, NULL, 2.5), (0, 3, -5, 3.75), "
                  "(0, 3, 20, NULL), (0, 4, 7, 1e16), (0, 5, 3, 1.0), "
                  "(0, 6, 8, -1e16), "
                  "(1, 1, NULL, -0.0), (1, 2, 4, 0.0), (1, 3, 2, 5.0);"));
  ASSERT_EQ(w_ins.AffectedRows(), 10);
  ASSERT_EQ(txn.PreCommit(), Status::kSuccess);

  const std::vector<std::string> queries{
      // Q5 shape: sliding SUM(DOUBLE) ROWS BETWEEN 2 PRECEDING AND CURRENT ROW.
      "SELECT g, k, iv, SUM(dv) OVER (PARTITION BY g ORDER BY k, iv ROWS "
      "BETWEEN 2 PRECEDING AND CURRENT ROW) FROM w ORDER BY g, k, iv;",
      // Exact cancellation via lazy ExactF64Sum promotion + peer ties.
      "SELECT g, k, iv, SUM(dv) OVER (PARTITION BY g ORDER BY k RANGE BETWEEN "
      "UNBOUNDED PRECEDING AND CURRENT ROW) FROM w ORDER BY g, k, iv;",
      // Whole-partition AVG(DOUBLE) + bounded sliding AVG(DOUBLE).
      "SELECT g, k, iv, AVG(dv) OVER (PARTITION BY g), AVG(dv) OVER (PARTITION "
      "BY g ORDER BY k, iv ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w "
      "ORDER BY g, k, iv;",
      // MIN/MAX INT64 & DOUBLE (bounded DABA + unbounded).
      "SELECT g, k, iv, MIN(iv) OVER (PARTITION BY g ORDER BY k, iv ROWS "
      "BETWEEN 1 PRECEDING AND 1 FOLLOWING), MAX(dv) OVER (PARTITION BY g "
      "ORDER BY k, iv ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w ORDER "
      "BY g, k, iv;",
  };
  auto run_all = [&](bool disable_jit, bool force_spill) {
    const ScopedEnvVar dj("TINYLAMB_DISABLE_STAGE_JIT",
                          disable_jit ? "1" : "0");
    const ScopedEnvVar sp("TINYLAMB_FORCE_SPILL", force_spill ? "1" : "0");
    const ScopedEnvVar se("TINYLAMB_JIT_SYNC", "1");
    TransactionContext ro = db->BeginContext();
    std::vector<std::vector<std::string>> out;
    for (const auto& q : queries) {
      auto qr = eng.Execute(ro, q);
      EXPECT_EQ(qr.GetStatus(), Status::kSuccess) << q;
      std::vector<std::string> rs;
      if (qr.GetStatus().ok()) {
        for (const Row& r : qr.Value().Collect()) rs.push_back(r.ToString());
        std::ranges::sort(rs);
      }
      out.push_back(std::move(rs));
    }
    return out;
  };
  const auto jit_res = run_all(/*disable_jit=*/false, /*force_spill=*/false);
  const auto ref_res = run_all(/*disable_jit=*/true, /*force_spill=*/false);
  const auto spill_res = run_all(/*disable_jit=*/false, /*force_spill=*/true);
  ASSERT_EQ(jit_res.size(), queries.size());
  for (size_t i = 0; i < queries.size(); ++i) {
    EXPECT_EQ(jit_res[i], ref_res[i]) << "jit vs ref q=" << i;
    EXPECT_EQ(jit_res[i], spill_res[i]) << "jit vs spill q=" << i;
  }
}

TEST(PipelineP3bTest, GroupAggTopKHintAllowsJoinPartitionChainUnderPressure) {
  const Schema in_s(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_s(
      "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  auto sort_sink = std::make_shared<OocSortSink>(
      std::vector<OocSortSink::KeySpec>{{.expression = ColumnValueExp("s"),
                                         .ascending = false,
                                         .nulls_first = false,
                                         .column_slot = 1}},
      out_s, /*limit=*/size_t{10}, /*offset=*/size_t{0}, "TopN",
      /*with_ties=*/false);
  OocGroupAggSink agg(in_s, {ColumnValueExp("k")},
                      std::vector<Expression>{AggregateExpressionExp(
                          AggregationType::kSum, ColumnValueExp("v"))},
                      out_s, "GroupAgg");
  agg.SetTopKHint(
      {.keys = {{.agg_output_slot = 1, .ascending = false}}, .keep_count = 10});
  agg.SetDirectTopNConsumer(sort_sink);

  const auto part = agg.DescribePartitionChainParticipant();
  ASSERT_TRUE(part.has_value());
  ASSERT_TRUE(part->factory);
  PipelineContext dummy_ctx(nullptr, QueryMemoryGrant{}, 1);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSink>, fresh_base,
                        part->factory(&dummy_ctx, 0, false));
  auto fresh_agg = std::dynamic_pointer_cast<OocGroupAggSink>(fresh_base);
  ASSERT_NE(fresh_agg, nullptr);
  EXPECT_FALSE(fresh_agg->GetTopKHint().has_value());

  agg.SetOutputLimit(5);
  EXPECT_FALSE(agg.DescribePartitionChainParticipant().has_value());

  const std::string db_name = "p3b_l12_topk_1mib_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  {
    TransactionContext tx = db->BeginContext();
    ASSERT_SUCCESS(
        eng.Execute(tx, "CREATE TABLE big_a (id INT64, k INT64, v INT64);")
            .GetStatus());
    ASSERT_SUCCESS(
        eng.Execute(tx, "CREATE TABLE big_b (id INT64, k INT64, v INT64);")
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(tx, "big_a"));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(tx, "big_b"));
    constexpr int64_t kRows = 24000;
    constexpr int64_t kKeys = 12000;
    for (int64_t i = 0; i < kRows; ++i) {
      const Value k = (i % 1009 == 0) ? Value() : Value(i % kKeys);
      ASSERT_SUCCESS(
          ta.Insert(tx.txn_, Row({Value(i), k, Value((i * 7) % 1000 - 300)}))
              .GetStatus());
      ASSERT_SUCCESS(
          tb.Insert(tx.txn_, Row({Value(i), k, Value((i * 11) % 1000 - 300)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(eng.Execute(tx, "ANALYZE TABLE big_a;").GetStatus());
    ASSERT_SUCCESS(eng.Execute(tx, "ANALYZE TABLE big_b;").GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }

  auto run_rows = [&](const std::string& sql) -> std::vector<std::string> {
    TransactionContext ro = db->BeginReadOnlyContext();
    auto qor = eng.Prepare(ro, sql);
    EXPECT_TRUE(qor.HasValue()) << sql << ": " << eng.LastError();
    std::vector<std::string> out;
    if (qor.HasValue()) {
      for (const Row& r : DrainExecutor(qor.Value().get())) {
        out.push_back(r.ToString());
      }
      EXPECT_EQ(qor.Value()->GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
    return out;
  };
  auto run_explain = [&](const std::string& sql) -> std::string {
    TransactionContext ro = db->BeginReadOnlyContext();
    auto eor = eng.Prepare(ro, "EXPLAIN ANALYZE " + sql);
    EXPECT_TRUE(eor.HasValue()) << sql << ": " << eng.LastError();
    std::ostringstream oss;
    if (eor.HasValue()) {
      for (const Row& r : DrainExecutor(eor.Value().get())) {
        oss << r.ToString() << "\n";
      }
      EXPECT_EQ(eor.Value()->GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ro.Abort(), Status::kSuccess);
    return oss.str();
  };
  auto parse_spill_ops = [](const std::string& explain) -> uint64_t {
    const std::string needle = "spill_ops=";
    const size_t pos = explain.find(needle);
    if (pos == std::string::npos) return 0;
    return std::stoull(explain.substr(pos + needle.size()));
  };

  const std::string q_no_limit =
      "SELECT a.k, SUM(a.v + b.v) AS s FROM big_a a JOIN big_b b "
      "ON a.k = b.k GROUP BY a.k;";
  const std::string q_topn =
      "SELECT a.k, SUM(a.v + b.v) AS s FROM big_a a JOIN big_b b "
      "ON a.k = b.k GROUP BY a.k ORDER BY s DESC, a.k ASC LIMIT 10;";
  const std::string q_dist_topn =
      "SELECT DISTINCT a.k FROM big_a a JOIN big_b b "
      "ON a.k = b.k ORDER BY a.k DESC LIMIT 10;";

  const auto ref_topn = run_rows(q_topn);
  const auto ref_dist = run_rows(q_dist_topn);
  const std::string exp_default = run_explain(q_topn);
  EXPECT_EQ(ref_topn.size(), 10U);
  EXPECT_NE(exp_default.find("l16_direct_groups="), std::string::npos)
      << exp_default;

  {
    const ScopedEnvVar mem_guard("TINYLAMB_QUERY_MEMORY_BYTES", "1048576");
    const std::string exp_no_limit = run_explain(q_no_limit);
    const std::string exp_topn = run_explain(q_topn);
    const auto got_topn = run_rows(q_topn);
    const auto got_dist = run_rows(q_dist_topn);
    EXPECT_EQ(got_topn, ref_topn);
    EXPECT_EQ(got_dist, ref_dist);
    EXPECT_NE(exp_topn.find("JoinPartitionChain("), std::string::npos)
        << exp_topn;
    EXPECT_NE(exp_topn.find("partition_chains=1/"), std::string::npos)
        << exp_topn;
    EXPECT_EQ(exp_topn.find("l16_direct_groups="), std::string::npos)
        << exp_topn;
    const uint64_t no_limit_ops = parse_spill_ops(exp_no_limit);
    const uint64_t topn_ops = parse_spill_ops(exp_topn);
    EXPECT_LE(topn_ops, std::max<uint64_t>(no_limit_ops * 2, 256))
        << "no_limit_ops=" << no_limit_ops << " topn_ops=" << topn_ops << "\n"
        << exp_topn;
  }

  {
    const ScopedEnvVar spill_guard("TINYLAMB_ALWAYS_SPILL", "1");
    EXPECT_EQ(run_rows(q_topn), ref_topn);
    EXPECT_EQ(run_rows(q_dist_topn), ref_dist);
  }
}

TEST(PipelineP3bTest, OocConcatSourceColumnarInPlaceWideningAndCollation) {
  // Verify zero-boxing columnar widening in CoerceTileToSchema across
  // INT64->DOUBLE (kConst stays kConst, kFlat signed/unsigned, NULLs),
  // NUMERIC->DOUBLE, INT64->NUMERIC (including INT64_MIN / UINT64_MAX), and
  // VARCHAR collation adoption (including kDict ordered-flag clearing).
  {
    class SingleTileSource final : public PipelineSource {
     public:
      SingleTileSource(TileView tile, std::shared_ptr<TileArena> owner)
          : tile_(std::move(tile)), owner_(std::move(owner)) {}
      Status Open(PipelineContext*) override {
        emitted_ = false;
        return Status::kSuccess;
      }
      StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView* out,
                              size_t) override {
        if (emitted_) return false;
        emitted_ = true;
        *out = tile_;
        return true;
      }
      std::string Describe() const override { return "SingleTileSource"; }

     private:
      TileView tile_;
      std::shared_ptr<TileArena> owner_;
      bool emitted_{false};
    };

    auto src_arena = std::make_shared<TileArena>();
    const uint32_t n = 4;
    // Col 0: kConst INT64 = 0 (like `0 AS return_amt` in UNION ALL)
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnView, c_const_i64,
        TileColumnView::MakeConstValue(Value(int64_t{0}), n, *src_arena));
    // Col 1: kFlat signed INT64 with a NULL at physical row 1
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnWriter, w_i64,
        TileColumnWriter::BeginFlat(*src_arena, ValueType::kInt64,
                                    PhysType::FromLogical(ValueType::kInt64), n,
                                    true));
    w_i64.DataAs<int64_t>()[0] = -42;
    w_i64.DataAs<int64_t>()[1] = 0;
    w_i64.DataAs<int64_t>()[2] = std::numeric_limits<int64_t>::min();
    w_i64.DataAs<int64_t>()[3] = 7;
    w_i64.NullBitmap()[0] = uint64_t{1} << 1U;
    TileColumnView c_flat_i64 = w_i64.Commit(n, 1);

    // Col 2: kFlat unsigned INT64 with UINT64_MAX
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnWriter, w_u64,
        TileColumnWriter::BeginFlat(
            *src_arena, ValueType::kInt64,
            PhysType::FromLogical(ValueType::kInt64, /*is_unsigned=*/true), n,
            false));
    w_u64.DataAs<int64_t>()[0] = static_cast<int64_t>(UINT64_MAX);
    w_u64.DataAs<int64_t>()[1] = 10;
    w_u64.DataAs<int64_t>()[2] = 0;
    w_u64.DataAs<int64_t>()[3] = 99;
    TileColumnView c_flat_u64 = w_u64.Commit(n, 0);

    // Col 3: kFlat NUMERIC (Dec64, scale 2) with NULL at row 2
    ASSIGN_OR_ASSERT_FAIL(TileColumnWriter, w_num,
                          TileColumnWriter::BeginFlat(
                              *src_arena, ValueType::kNumeric,
                              PhysType::FromLogical(ValueType::kNumeric, false,
                                                    DecimalLayout::kDec64, 2),
                              n, true));
    w_num.DataAs<int64_t>()[0] = 12345;
    w_num.DataAs<int64_t>()[1] = -50;
    w_num.DataAs<int64_t>()[2] = 0;
    w_num.DataAs<int64_t>()[3] = 100;
    w_num.NullBitmap()[0] = uint64_t{1} << 2U;
    TileColumnView c_flat_num = w_num.Commit(n, 1);

    // Col 4: kDict VARCHAR (ordered=true, no collation; adopting und:ci must
    // clear meta.dict.ordered so TileColumnView invariants hold)
    ASSIGN_OR_ASSERT_FAIL(StringSlice*, dict_vals,
                          src_arena->AllocTypedPadded<StringSlice>(3));
    dict_vals[0] = StringSlice::MakeInline("Alpha");
    dict_vals[1] = StringSlice::MakeInline("GAMMA");
    dict_vals[2] = StringSlice::MakeInline("beta");
    ASSIGN_OR_ASSERT_FAIL(uint8_t*, dict_codes,
                          src_arena->AllocTypedPadded<uint8_t>(n));
    dict_codes[0] = 0;
    dict_codes[1] = 2;
    dict_codes[2] = 1;
    dict_codes[3] = 0;
    TileColumnView c_dict_str;
    c_dict_str.data = dict_codes;
    c_dict_str.phys_rows = n;
    c_dict_str.logical_type = ValueType::kVarChar;
    c_dict_str.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
    c_dict_str.encoding = TileEncoding::kDict;
    c_dict_str.repr = {
        .alias_set = ReprFacts::kUnknownAliasSet,
        .alignment = static_cast<uint32_t>(kTileAlignBytes),
        .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
        .slice_zero_padded = true};
    c_dict_str.meta.dict = TileDictMeta{.values = dict_vals,
                                        .dict_size = 3,
                                        .code_bytes = 1,
                                        .ordered = true,
                                        .ascii_only = true};

    TileView tile;
    tile.SetColumns(
        n, {c_const_i64, c_flat_i64, c_flat_u64, c_flat_num, c_dict_str});
    ASSERT_TRUE(tile.Valid());

    Schema in_schema(
        "in", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
               Column("u", ValueType::kInt64), Column("n", ValueType::kNumeric),
               Column("s", ValueType::kVarChar)});
    Column ci_col("s", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Schema out_schema("out", {Column("a", ValueType::kDouble),
                              Column("b", ValueType::kNumeric),
                              Column("u", ValueType::kNumeric),
                              Column("n", ValueType::kDouble), ci_col});

    OocConcatSource concat(
        {{.source = std::make_shared<SingleTileSource>(tile, src_arena),
          .operators = {},
          .schema = in_schema,
          .provably_null_cols = {}},
         {.source = std::make_shared<RowVectorSource>(std::vector<Row>{}),
          .operators = {},
          .schema = out_schema,
          .provably_null_cols = {}}},
        out_schema);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 64 * 1024, {});
    ASSERT_EQ(concat.Open(&ctx), Status::kSuccess);
    TileArena out_arena;
    TileView out_tile;
    auto got = concat.NextTile(&ctx, out_arena, &out_tile, 16);
    ASSERT_TRUE(got.HasValue()) << got.GetStatus();
    ASSERT_TRUE(got.Value());
    ASSERT_TRUE(out_tile.Valid());
    // Zero-boxing proof: kConst stays kConst, kDict stays kDict with ordered=0!
    EXPECT_EQ(out_tile.Size(), 4U);
    EXPECT_EQ(out_tile.Col(0).encoding, TileEncoding::kConst);
    EXPECT_EQ(out_tile.Col(0).logical_type, ValueType::kDouble);
    EXPECT_EQ(out_tile.Col(1).logical_type, ValueType::kNumeric);
    EXPECT_EQ(out_tile.Col(1).phys_type.kind, PhysTypeKind::kDec128);
    EXPECT_EQ(out_tile.Col(2).logical_type, ValueType::kNumeric);
    EXPECT_EQ(out_tile.Col(2).phys_type.kind, PhysTypeKind::kDec128);
    EXPECT_EQ(out_tile.Col(3).logical_type, ValueType::kDouble);
    EXPECT_EQ(out_tile.Col(4).encoding, TileEncoding::kDict);
    EXPECT_EQ(out_tile.Col(4).collation, Collation::kCaseInsensitive);
    EXPECT_FALSE(out_tile.Col(4).meta.dict.ordered);

    EXPECT_DOUBLE_EQ(out_tile.ValueAt(0, 0).value.double_value, 0.0);
    EXPECT_EQ(out_tile.ValueAt(1, 0).AsNumeric(), Numeric128::FromInt64(-42));
    EXPECT_TRUE(out_tile.ValueAt(1, 1).IsNull());
    EXPECT_EQ(out_tile.ValueAt(1, 2).AsNumeric(),
              Numeric128::FromInt64(std::numeric_limits<int64_t>::min()));
    EXPECT_EQ(out_tile.ValueAt(1, 3).AsNumeric(), Numeric128::FromInt64(7));
    EXPECT_EQ(out_tile.ValueAt(2, 0).AsNumeric(),
              Numeric128::FromUint64(UINT64_MAX));
    EXPECT_DOUBLE_EQ(out_tile.ValueAt(3, 0).value.double_value, 123.45);
    EXPECT_DOUBLE_EQ(out_tile.ValueAt(3, 1).value.double_value, -0.50);
    EXPECT_TRUE(out_tile.ValueAt(3, 2).IsNull());
    EXPECT_DOUBLE_EQ(out_tile.ValueAt(3, 3).value.double_value, 1.0);
    EXPECT_EQ(out_tile.ValueAt(4, 0).Collation(),
              static_cast<uint8_t>(Collation::kCaseInsensitive));
    EXPECT_EQ(out_tile.ValueAt(4, 0).AsStringView(), "Alpha");
  }

  // SQL E2E parity across resident and forced-spill modes for UNION ALL
  // widening (INT64->DOUBLE, NUMERIC->DOUBLE, INT64->NUMERIC, und:ci).
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_coerce_sql_" + RandomString()));
  SqlEngine eng(*db);
  {
    TransactionContext ctx = db->BeginContext();
    for (const char* ddl :
         {"CREATE TABLE ci (id INT64, v INT64, d DOUBLE, n NUMERIC(12, 2), "
          "s STRING COLLATE 'und:ci', p STRING)",
          "INSERT INTO ci VALUES "
          "(1, 10, 1.5, NUMERIC '2.25', 'Foo', 'foo'), "
          "(2, NULL, NULL, NULL, 'BAR', 'bar'), "
          "(3, -9223372036854775808, 3.0, NUMERIC '-0.50', 'Baz', 'BAZ')"}) {
      auto res = eng.Execute(ctx, ddl);
      ASSERT_TRUE(res.HasValue()) << ddl << ": " << eng.LastError();
      (void)res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << ddl;
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  const std::vector<std::string> sqls = {
      "SELECT id, d, 0 AS z FROM ci UNION ALL SELECT id, v, d FROM ci "
      "ORDER BY id, d, z",
      "SELECT id, d FROM ci UNION ALL SELECT id, n FROM ci ORDER BY id, d",
      "SELECT id, n FROM ci UNION ALL SELECT id, v FROM ci ORDER BY id, n",
      "SELECT s, COUNT(*) FROM (SELECT s FROM ci UNION ALL SELECT p FROM ci) "
      "GROUP BY s ORDER BY s",
  };
  auto run_all = [&](bool always_spill) {
    TestKnobsGuard guard(always_spill ? (64ULL << 10) : 0ULL, always_spill);
    TransactionContext ctx = db->BeginContext();
    std::vector<std::vector<Row>> out;
    for (const std::string& sql : sqls) {
      auto res = eng.Execute(ctx, sql);
      EXPECT_TRUE(res.HasValue()) << sql << ": " << eng.LastError();
      if (!res.HasValue()) {
        out.emplace_back();
        continue;
      }
      out.push_back(res.Value().Collect());
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ctx.txn_.Abort(), Status::kSuccess);
    return out;
  };
  const auto resident = run_all(false);
  const auto spilled = run_all(true);
  ASSERT_EQ(resident.size(), sqls.size());
  EXPECT_EQ(spilled, resident);
  ASSERT_EQ(resident[3].size(), 3U);
  for (const Row& r : resident[3]) {
    EXPECT_EQ(r[1], Value(int64_t{2}));
  }
}

TEST(PipelineP3bTest, MultiGroupTupleWindowParityAndSortReuse) {
  const std::string prefix = "p3b_mg_win_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  TransactionContext txn = db->BeginContext();

  auto make_part_call =
      [](std::string fn, std::vector<Expression> args,
         std::vector<Expression> part_by,
         std::vector<WindowOrderTerm> order_by = {},
         WindowFrameUnit unit = WindowFrameUnit::kDefault,
         WindowFrameBound start =
             {.type = WindowFrameBoundType::kUnboundedPreceding,
              .offset = nullptr},
         WindowFrameBound end = {.type = WindowFrameBoundType::kCurrentRow,
                                 .offset = nullptr},
         bool has_frame = false) {
        auto call = std::make_shared<WindowFunctionCallExpression>();
        call->function = std::move(fn);
        call->args = std::move(args);
        call->partition_by = std::move(part_by);
        call->order_by = std::move(order_by);
        call->frame_unit = unit;
        call->frame_start = std::move(start);
        call->frame_end = std::move(end);
        call->has_frame = has_frame;
        return Expression(std::move(call));
      };
  auto vals_equal = [](const Value& a, const Value& b) -> bool {
    if (a.IsNull() || b.IsNull()) return a.IsNull() && b.IsNull();
    if (a.type == ValueType::kDouble && b.type == ValueType::kDouble) {
      const double da = a.AsDouble();
      const double db_v = b.AsDouble();
      if (std::isnan(da) || std::isnan(db_v)) {
        return std::isnan(da) && std::isnan(db_v);
      }
      return std::abs(da - db_v) <= 1e-9;
    }
    return a == b;
  };
  auto check_case = [&](const char* label, const Schema& input,
                        const Schema& out_cols,
                        const std::vector<NamedExpression>& outputs,
                        const std::vector<Row>& rows, bool expect_tuple,
                        bool preserve_order = true, size_t dop = 4,
                        size_t budget = 64U << 20, bool always_spill = false) {
    SCOPED_TRACE(testing::Message() << label << " n=" << rows.size() << " dop="
                                    << dop << " spill=" << always_spill);
    const Schema output = input + out_cols;
    std::vector<const WindowFunctionCallExpression*> ptrs;
    ptrs.reserve(outputs.size());
    for (const auto& ne : outputs) {
      ptrs.push_back(&ne.expression->AsWindowFunctionCallExpression());
    }
    std::vector<Row> ref_rows = rows;
    std::vector<std::vector<Value>> expected_cols;
    const relational_detail::CteMap empty_ctes;
    ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
        txn, ptrs, ref_rows, input, nullptr, empty_ctes, &expected_cols));

    const TestKnobsGuard knobs(budget, always_spill);
    PipelineContext ctx(&txn, QueryMemoryGrant{}, dop);
    OocWindowSink sink(input, output, outputs, preserve_order, true, budget);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(input);
    for (size_t i = 0; i < rows.size(); ++i) {
      chunk.Append(rows[i]);
      if (chunk.Size() == kDefaultVectorSize || i + 1 == rows.size()) {
        ASSERT_SUCCESS(
            pipeline_tile_test::TestConsumeChunk(sink, &ctx, 0, chunk));
        chunk.Reset(input, kDefaultVectorSize);
      }
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    if (expect_tuple && !always_spill) {
      EXPECT_NE(std::dynamic_pointer_cast<TupleCollectionSource>(src), nullptr);
    } else if (!expect_tuple) {
      EXPECT_EQ(std::dynamic_pointer_cast<TupleCollectionSource>(src), nullptr);
    }
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<Row> actual;
    actual.reserve(rows.size());
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(
          bool, more,
          pipeline_tile_test::TestNextChunk(*src, &ctx, &chunk, 173));
      if (!more) break;
      for (size_t j = 0; j < chunk.Size(); ++j) {
        actual.push_back(chunk.RowAt(j));
      }
    }
    src.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    ASSERT_EQ(actual.size(), rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      ASSERT_EQ(actual[i].Count(), output.ColumnCount());
      for (size_t c = 0; c < input.ColumnCount(); ++c) {
        ASSERT_TRUE(vals_equal(actual[i][c], rows[i][c]))
            << "row=" << i << " in_col=" << c;
      }
      for (size_t oi = 0; oi < outputs.size(); ++oi) {
        ASSERT_TRUE(vals_equal(actual[i][input.ColumnCount() + oi],
                               expected_cols[oi][i]))
            << "row=" << i << " win_col=" << oi
            << " actual=" << actual[i][input.ColumnCount() + oi]
            << " expected=" << expected_cols[oi][i];
      }
    }
  };

  const Schema input(
      "t", {Column("id", ValueType::kInt64), Column("p1", ValueType::kInt64),
            Column("p2", ValueType::kInt64), Column("s1", ValueType::kVarChar),
            Column("s2", ValueType::kVarChar), Column("y", ValueType::kInt64),
            Column("m", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("d", ValueType::kDouble)});
  auto make_rows = [](size_t n) {
    std::vector<Row> rows;
    rows.reserve(n);
    const std::string pfx = "long_prefix_";  // exact 12-byte prefix collision
    const double nan_v = std::numeric_limits<double>::quiet_NaN();
    for (size_t i = 0; i < n; ++i) {
      const int64_t ii = static_cast<int64_t>(i);
      const Value p1 = (i % 19 == 0) ? Value() : Value(ii % 17);
      const Value p2 = (i % 23 == 0) ? Value() : Value((ii * 7) % 13);
      const Value s1 = (i % 29 == 0)
                           ? Value()
                           : Value(pfx + std::to_string((ii * 5) % 9) +
                                   ((i % 3 == 0) ? "_tail" : ""));
      const Value s2 =
          (i % 31 == 0)
              ? Value()
              : ((i % 2 == 0) ? Value("cat" + std::to_string(ii % 4))
                              : Value(pfx + std::to_string(ii % 5) + "Z"));
      const Value y = Value(int64_t{1998} + (ii % 3));
      const Value m = (i % 17 == 0) ? Value() : Value((ii * 3) % 12 + 1);
      const Value v = (i % 11 == 0) ? Value() : Value(((ii * 13) % 200) - 100);
      Value d;
      if (i % 13 == 0) {
        d = Value();
      } else if (i % 37 == 0) {
        d = Value(nan_v);
      } else if (i % 29 == 1) {
        d = Value(-0.0);
      } else if (i % 29 == 2) {
        d = Value(0.0);
      } else {
        d = Value(static_cast<double>((ii * 17) % 100 - 50) * 0.25);
      }
      rows.push_back(Row({Value(ii), p1, p2, s1, s2, y, m, v, d}));
    }
    return rows;
  };

  // Case 1: q47/q57 shape (single-sort cover: AVG on (s1,s2,y) + RANK on
  // (s1,s2) ORDER BY (y, m)).
  const std::vector<NamedExpression> q47_outputs{
      {"avg_sales", make_part_call("AVG", {ColumnValueExp("d")},
                                   {ColumnValueExp("s1"), ColumnValueExp("s2"),
                                    ColumnValueExp("y")})},
      {"rn",
       make_part_call("RANK", {}, {ColumnValueExp("s1"), ColumnValueExp("s2")},
                      {{.expression = ColumnValueExp("y"), .ascending = true},
                       {.expression = ColumnValueExp("m"),
                        .ascending = true,
                        .nulls_first = false}})},
  };
  const Schema q47_out_schema("w", {Column("avg_sales", ValueType::kDouble),
                                    Column("rn", ValueType::kInt64)});

  // Case 2: 3 groups sharing the same partition with different ORDER BY (tests
  // multi-step in-partition sub-sort + >12B VARCHAR key followed by INT64 key).
  const std::vector<NamedExpression> subsort_outputs{
      {"rn1", make_part_call(
                  "ROW_NUMBER", {}, {ColumnValueExp("p1")},
                  {{.expression = ColumnValueExp("s1"), .ascending = true},
                   {.expression = ColumnValueExp("id"), .ascending = false}})},
      {"lag_v", make_part_call(
                    "LAG",
                    {ColumnValueExp("v"), ConstantValueExp(Value(int64_t{2})),
                     ConstantValueExp(Value(int64_t{-999}))},
                    {ColumnValueExp("p1")},
                    {{.expression = ColumnValueExp("d"),
                      .ascending = false,
                      .nulls_first = true},
                     {.expression = ColumnValueExp("id"), .ascending = true}})},
      {"lead_v",
       make_part_call(
           "LEAD", {ColumnValueExp("v"), ConstantValueExp(Value(int64_t{1}))},
           {ColumnValueExp("p1")},
           {{.expression = ColumnValueExp("y"), .ascending = false},
            {.expression = ColumnValueExp("m"),
             .ascending = true,
             .nulls_first = false},
            {.expression = ColumnValueExp("id"), .ascending = true}})},
  };
  const Schema subsort_out_schema("w", {Column("rn1", ValueType::kInt64),
                                        Column("lag_v", ValueType::kInt64),
                                        Column("lead_v", ValueType::kInt64)});

  // Case 3: 3 disjoint partition specs + whole-table identity & unordered +
  // R8a shorter-prefix + nested partition subset chain + ROWS/RANGE/GROUPS.
  const std::vector<NamedExpression> mixed_outputs{
      {"whole_rn", make_part_call("ROW_NUMBER", {}, {})},
      {"whole_sum", make_part_call("SUM", {ColumnValueExp("v")}, {})},
      {"p1_rows_sum",
       make_part_call("SUM", {ColumnValueExp("v")}, {ColumnValueExp("p1")},
                      {{.expression = ColumnValueExp("y"), .ascending = true},
                       {.expression = ColumnValueExp("id"), .ascending = true}},
                      WindowFrameUnit::kRows,
                      {.type = WindowFrameBoundType::kOffsetPreceding,
                       .offset = ConstantValueExp(Value(int64_t{2}))},
                      {.type = WindowFrameBoundType::kOffsetFollowing,
                       .offset = ConstantValueExp(Value(int64_t{1}))},
                      true)},
      {"p2_range_sum",
       make_part_call(
           "SUM", {ColumnValueExp("v")}, {ColumnValueExp("p2")},
           {{.expression = ColumnValueExp("y"),
             .ascending = false,
             .nulls_first = true}},
           WindowFrameUnit::kRange,
           {.type = WindowFrameBoundType::kUnboundedPreceding,
            .offset = nullptr},
           {.type = WindowFrameBoundType::kCurrentRow, .offset = nullptr},
           true)},
      {"p1_part_avg",
       make_part_call("AVG", {ColumnValueExp("v")}, {ColumnValueExp("p1")})},
      {"p1_y_rank", make_part_call("RANK", {}, {ColumnValueExp("p1")},
                                   {{.expression = ColumnValueExp("y"),
                                     .ascending = true}})},
      {"nested_cnt_3",
       make_part_call(
           "COUNT", {},
           {ColumnValueExp("p1"), ColumnValueExp("p2"), ColumnValueExp("y")})},
      {"nested_cnt_2",
       make_part_call("COUNT", {},
                      {ColumnValueExp("y"), ColumnValueExp("p1")})},
      {"nested_cnt_1", make_part_call("COUNT", {}, {ColumnValueExp("y")})},
      {"groups_cnt",
       make_part_call(
           "COUNT", {}, {ColumnValueExp("p2")},
           {{.expression = ColumnValueExp("m"),
             .ascending = true,
             .nulls_first = true}},
           WindowFrameUnit::kGroups,
           {.type = WindowFrameBoundType::kOffsetPreceding,
            .offset = ConstantValueExp(Value(int64_t{1}))},
           {.type = WindowFrameBoundType::kCurrentRow, .offset = nullptr},
           true)},
  };
  const Schema mixed_out_schema("w", {Column("whole_rn", ValueType::kInt64),
                                      Column("whole_sum", ValueType::kInt64),
                                      Column("p1_rows_sum", ValueType::kInt64),
                                      Column("p2_range_sum", ValueType::kInt64),
                                      Column("p1_part_avg", ValueType::kDouble),
                                      Column("p1_y_rank", ValueType::kInt64),
                                      Column("nested_cnt_3", ValueType::kInt64),
                                      Column("nested_cnt_2", ValueType::kInt64),
                                      Column("nested_cnt_1", ValueType::kInt64),
                                      Column("groups_cnt", ValueType::kInt64)});

  // Case 4: Non-peer-invariant ROW_NUMBER() OVER (PARTITION BY p1) must keep
  // original input order even when paired with an ordered window (both orders).
  const std::vector<NamedExpression> stability_a{
      {"rn_unord", make_part_call("ROW_NUMBER", {}, {ColumnValueExp("p1")})},
      {"rnk_ord", make_part_call("RANK", {}, {ColumnValueExp("p1")},
                                 {{.expression = ColumnValueExp("y"),
                                   .ascending = false}})},
  };
  const std::vector<NamedExpression> stability_b{stability_a[1],
                                                 stability_a[0]};
  const Schema stab_schema(
      "w", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});

  for (size_t n : {size_t{0}, size_t{1}, size_t{5000}}) {
    const std::vector<Row> rows = make_rows(n);
    for (size_t dop : {size_t{1}, size_t{8}}) {
      if (n == 5000 || dop == 1) {
        check_case("q47", input, q47_out_schema, q47_outputs, rows, true, true,
                   dop);
        check_case("subsort", input, subsort_out_schema, subsort_outputs, rows,
                   true, true, dop);
        check_case("mixed", input, mixed_out_schema, mixed_outputs, rows, true,
                   true, dop);
        check_case("stab_a", input, stab_schema, stability_a, rows, true, true,
                   dop);
        check_case("stab_b", input, stab_schema, stability_b, rows, true, true,
                   dop);
      }
    }
  }
  const std::vector<Row> rows_500 = make_rows(500);
  check_case("q47_spill", input, q47_out_schema, q47_outputs, rows_500, false,
             true, 4, 64U << 10, /*always_spill=*/true);
  check_case("mixed_spill", input, mixed_out_schema, mixed_outputs, rows_500,
             false, true, 4, 64U << 10, /*always_spill=*/true);
  // Tight budget forces graceful fallback out of TryFinalizeTupleWindow.
  check_case("subsort_tight", input, subsort_out_schema, subsort_outputs,
             rows_500, false, true, 4, /*budget=*/16U << 10, false);

  // Mid-flight AlwaysSpill toggled between ConsumeTile and Finalize falls back.
  {
    const std::vector<Row> rows_64 = make_rows(64);
    const Schema output = input + stab_schema;
    PipelineContext ctx(&txn, QueryMemoryGrant{}, 2);
    OocWindowSink sink(input, output, stability_a, true, true, 64U << 20);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(input);
    for (const Row& r : rows_64) chunk.Append(r);
    ASSERT_SUCCESS(pipeline_tile_test::TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    const TestKnobsGuard spill_now(64U << 20, /*always_spill=*/true);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    EXPECT_EQ(std::dynamic_pointer_cast<TupleCollectionSource>(src), nullptr);
    src.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // Tight QueryMemoryGrant denial falls back without leaking bytes.
  {
    const std::vector<Row> rows_2000 = make_rows(2000);
    const Schema output = input + q47_out_schema;
    ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
    mb.ResetForTest(64ULL << 20, 64ULL << 20, 2ULL << 20, false);
    const ScopeExit reset_mb([&]() {
      mb.ResetTestKnobs();
      mb.ResetForTest(0);
    });
    QueryMemoryCoordinator coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(1ULL << 20, 512ULL << 10));
    PipelineContext ctx(&txn, std::move(grant), 2);
    QueryMemoryGrant::LocalBatchCache blocker(&ctx.grant, 0);
    {
      OocWindowSink sink(input, output, q47_outputs, true, true, 1U << 20);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      DataChunk chunk(input);
      for (size_t i = 0; i < rows_2000.size(); ++i) {
        chunk.Append(rows_2000[i]);
        if (chunk.Size() == kDefaultVectorSize || i + 1 == rows_2000.size()) {
          ASSERT_SUCCESS(
              pipeline_tile_test::TestConsumeChunk(sink, &ctx, 0, chunk));
          chunk.Reset(input, kDefaultVectorSize);
        }
      }
      ASSERT_SUCCESS(sink.Combine(&ctx));
      // Pin all remaining grant so even after FlushUnusedCache (64 KiB)
      // TryFinalizeTupleWindow's reservation is denied.
      const size_t avail = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes();
      ASSERT_TRUE(blocker.Reserve(avail));
      auto fin = sink.Finalize(&ctx);
      if (fin.HasValue()) {
        EXPECT_EQ(std::dynamic_pointer_cast<TupleCollectionSource>(fin.Value()),
                  nullptr);
        fin.Value().reset();
      } else {
        EXPECT_EQ(fin.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
      }
    }
    blocker.ReleaseAll();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // SUM overflow in group 2 propagates cleanly instead of partial success.
  {
    const Schema s(
        "t", {Column("p1", ValueType::kInt64), Column("p2", ValueType::kInt64),
              Column("v", ValueType::kInt64)});
    const Schema o = s + Schema("w", {Column("rn", ValueType::kInt64),
                                      Column("sm", ValueType::kInt64)});
    const std::vector<NamedExpression> outs{
        {"rn", make_part_call(
                   "ROW_NUMBER", {}, {ColumnValueExp("p1")},
                   {{.expression = ColumnValueExp("v"), .ascending = true}})},
        {"sm",
         make_part_call("SUM", {ColumnValueExp("v")}, {ColumnValueExp("p2")})},
    };
    PipelineContext ctx(&txn, QueryMemoryGrant{}, 2);
    {
      OocWindowSink sink(s, o, outs, true, true, 16U << 20);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      DataChunk chunk(s);
      chunk.Append(Row({Value(int64_t{1}), Value(int64_t{7}),
                        Value(std::numeric_limits<int64_t>::max())}));
      chunk.Append(
          Row({Value(int64_t{2}), Value(int64_t{7}), Value(int64_t{1})}));
      ASSERT_SUCCESS(
          pipeline_tile_test::TestConsumeChunk(sink, &ctx, 0, chunk));
      ASSERT_SUCCESS(sink.Combine(&ctx));
      auto fin = sink.Finalize(&ctx);
      EXPECT_FALSE(fin.HasValue());
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // SQL E2E parity covering und:ci vs binary, NaN/-0.0, NULLS FIRST/LAST,
  // NUMERIC, UINT64, BOOL, DATE, IGNORE NULLS, EXCLUDE, and N=0/1/5000.
  EXPECT_EQ(txn.txn_.Abort(), Status::kSuccess);
  SqlEngine eng(*db);
  {
    TransactionContext w = db->BeginContext();
    for (const char* ddl :
         {"CREATE TABLE w_edge (id INT64, "
          "ci STRING COLLATE 'und:ci', "
          "bin STRING, u UINT64, num NUMERIC(12, 2), "
          "b BOOL, dt DATE, d DOUBLE, v INT64);",
          "INSERT INTO w_edge VALUES "
          "(1, 'Alpha', 'Alpha', CAST(1 AS UINT64), NUMERIC '1.50', "
          "TRUE, DATE '2024-01-01', -0.0, 10), "
          "(2, 'alpha', 'alpha', CAST(2 AS UINT64), NUMERIC '2.50', "
          "FALSE, DATE '2024-01-02', 0.0, 20), "
          "(3, 'ALPHA', 'Alpha', CAST(3 AS UINT64), NULL, "
          "NULL, DATE '2024-01-01', CAST('NaN' AS DOUBLE), NULL), "
          "(4, 'Beta', 'Beta', CAST(18446744073709551615 AS UINT64), "
          "NUMERIC '-3.25', TRUE, NULL, 5.0, 40), "
          "(5, NULL, NULL, CAST(0 AS UINT64), NUMERIC '0.00', "
          "FALSE, DATE '2024-01-03', NULL, 50);",
          "CREATE TABLE w_empty (p INT64, a INT64, b INT64);"}) {
      auto res = eng.Execute(w, ddl);
      ASSERT_TRUE(res.HasValue()) << ddl << ": " << eng.LastError();
      (void)res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << ddl;
    }
    ASSERT_EQ(w.PreCommit(), Status::kSuccess);
  }
  const std::vector<std::string> sqls{
      "SELECT id, "
      "ROW_NUMBER() OVER (PARTITION BY ci ORDER BY id) AS r_ci, "
      "ROW_NUMBER() OVER (PARTITION BY ci ORDER BY d DESC NULLS FIRST, id) "
      "AS r_d, "
      "SUM(v) OVER (PARTITION BY ci) AS s_ci "
      "FROM w_edge ORDER BY id;",
      "SELECT id, "
      "RANK() OVER (PARTITION BY bin ORDER BY u DESC NULLS LAST) AS r_u, "
      "SUM(num) OVER (PARTITION BY bin) AS s_num, "
      "FIRST_VALUE(v IGNORE NULLS) OVER (PARTITION BY bin ORDER BY id) AS fv, "
      "NTILE(2) OVER (PARTITION BY bin ORDER BY id) AS nt "
      "FROM w_edge ORDER BY id;",
      "SELECT id, "
      "RANK() OVER (ORDER BY d ASC NULLS FIRST) AS r_asc, "
      "RANK() OVER (ORDER BY d DESC NULLS LAST) AS r_desc, "
      "MIN(d) OVER (ORDER BY id) AS min_d, "
      "SUM(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING "
      "EXCLUDE CURRENT ROW) AS excl_s, "
      "COUNT(*) OVER (PARTITION BY b ORDER BY dt NULLS FIRST) AS cnt_b "
      "FROM w_edge ORDER BY id;",
      "SELECT p, ROW_NUMBER() OVER (PARTITION BY p ORDER BY a), "
      "RANK() OVER (PARTITION BY p ORDER BY b) FROM w_empty;",
  };
  auto run_sqls = [&](bool always_spill, bool disable_jit) {
    const TestKnobsGuard knobs(always_spill ? (64U << 10) : 0U, always_spill);
    const ScopedEnvVar jit_env("TINYLAMB_DISABLE_STAGE_JIT",
                               disable_jit ? "1" : nullptr);
    TransactionContext ro = db->BeginContext();
    std::vector<std::vector<Row>> all;
    for (const std::string& sql : sqls) {
      auto res = eng.Execute(ro, sql);
      EXPECT_TRUE(res.HasValue()) << sql << ": " << eng.LastError();
      if (res.HasValue()) {
        all.push_back(res.Value().Collect());
        EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
      }
    }
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
    return all;
  };
  const auto res_jit = run_sqls(false, false);
  const auto res_c0 = run_sqls(false, true);
  const auto res_spill = run_sqls(true, false);
  ASSERT_EQ(res_jit.size(), sqls.size());
  ASSERT_EQ(res_c0.size(), sqls.size());
  ASSERT_EQ(res_spill.size(), sqls.size());
  for (size_t q = 0; q < sqls.size(); ++q) {
    ASSERT_EQ(res_jit[q].size(), res_spill[q].size()) << sqls[q];
    ASSERT_EQ(res_c0[q].size(), res_spill[q].size()) << sqls[q];
    for (size_t r = 0; r < res_spill[q].size(); ++r) {
      ASSERT_EQ(res_jit[q][r].Count(), res_spill[q][r].Count());
      for (size_t c = 0; c < res_spill[q][r].Count(); ++c) {
        EXPECT_TRUE(vals_equal(res_jit[q][r][c], res_spill[q][r][c]))
            << sqls[q] << " r=" << r << " c=" << c;
        EXPECT_TRUE(vals_equal(res_c0[q][r][c], res_spill[q][r][c]))
            << sqls[q] << " r=" << r << " c=" << c;
      }
    }
  }
}

TEST(PipelineP3bTest, PipelineLoweringFusesAdjacentIndependentWindows) {
  const std::string prefix = "p3b_win_fuse_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] { db->DeleteAll(); });
  SqlEngine eng(*db);
  {
    TransactionContext w = db->BeginContext();
    auto r1 =
        eng.Execute(w,
                    "CREATE TABLE wf (id INT64, cat STRING, brand STRING, "
                    "yr INT64, mo INT64, amt DOUBLE, cnt INT64);");
    ASSERT_TRUE(r1.HasValue()) << eng.LastError();
    (void)r1.Value().Collect();
    std::string ins = "INSERT INTO wf VALUES ";
    for (int i = 0; i < 600; ++i) {
      if (i > 0) ins += ", ";
      const std::string cat =
          (i % 23 == 0) ? "NULL" : ("'cat_" + std::to_string(i % 5) + "'");
      const std::string brand =
          (i % 19 == 0) ? "NULL"
                        : ("'brand_prefix_" + std::to_string(i % 7) + "'");
      const int yr = 1998 + (i % 3);
      const int mo = (i % 12) + 1;
      const double amt = static_cast<double>((i * 13) % 100) * 0.5;
      ins += "(" + std::to_string(i) + ", " + cat + ", " + brand + ", " +
             std::to_string(yr) + ", " + std::to_string(mo) + ", " +
             std::to_string(amt) + ", " + std::to_string(i % 11) + ")";
    }
    ins += ";";
    auto r2 = eng.Execute(w, ins);
    ASSERT_TRUE(r2.HasValue()) << eng.LastError();
    (void)r2.Value().Collect();
    ASSERT_EQ(w.PreCommit(), Status::kSuccess);
  }

  auto count_substr = [](const std::string& hay, const std::string& needle) {
    size_t count = 0;
    size_t pos = 0;
    while ((pos = hay.find(needle, pos)) != std::string::npos) {
      ++count;
      pos += needle.size();
    }
    return count;
  };
  auto explain_pipeline = [&](const std::string& sql) {
    TransactionContext ro = db->BeginContext();
    std::string out;
    auto res = eng.Execute(ro, "EXPLAIN (PIPELINE) " + sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << eng.LastError();
    if (res.HasValue()) {
      for (const Row& row : res.Value().Collect()) {
        out += std::string(row[0].value.varchar_value) + "\n";
      }
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess);
    }
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
    return out;
  };

  // q47-like 2-group distinct partition prefix fuses into one WindowExecutor.
  const std::string q2 =
      "SELECT id, "
      "AVG(amt) OVER (PARTITION BY cat, brand, yr) AS a, "
      "RANK() OVER (PARTITION BY cat, brand ORDER BY yr, mo) AS r "
      "FROM wf ORDER BY id;";
  const std::string plan2 = explain_pipeline(q2);
  EXPECT_NE(plan2.find("WindowExecutor(outputs=2)"), std::string::npos)
      << plan2;
  EXPECT_EQ(count_substr(plan2, "(Window):"), 1U) << plan2;

  // 3 distinct partitions fuse into a single WindowExecutor(outputs=3).
  const std::string q3 =
      "SELECT id, "
      "SUM(cnt) OVER (PARTITION BY cat) AS s1, "
      "SUM(cnt) OVER (PARTITION BY brand) AS s2, "
      "ROW_NUMBER() OVER (PARTITION BY yr ORDER BY mo, id) AS rn3 "
      "FROM wf ORDER BY id;";
  const std::string plan3 = explain_pipeline(q3);
  EXPECT_NE(plan3.find("WindowExecutor(outputs=3)"), std::string::npos)
      << plan3;
  EXPECT_EQ(count_substr(plan3, "(Window):"), 1U) << plan3;

  // Dependent stacked window (reads outer window column from inner subquery)
  // must stay unfused and match spilled execution.
  const std::string q_dep =
      "SELECT id, r1, "
      "ROW_NUMBER() OVER (PARTITION BY cat ORDER BY r1 DESC, id ASC) AS r2 "
      "FROM (SELECT id, cat, "
      "      SUM(cnt) OVER (PARTITION BY brand) AS r1 FROM wf) sub "
      "ORDER BY id;";
  const std::string plan_dep = explain_pipeline(q_dep);
  EXPECT_EQ(plan_dep.find("WindowExecutor(outputs=2)"), std::string::npos)
      << plan_dep;

  // Exact parity across resident JIT, C0, and forced-spill modes.
  auto run_mode = [&](const std::string& sql, bool spill, bool no_jit) {
    const TestKnobsGuard knobs(spill ? (64U << 10) : 0U, spill);
    const ScopedEnvVar jit_env("TINYLAMB_DISABLE_STAGE_JIT",
                               no_jit ? "1" : nullptr);
    TransactionContext ro = db->BeginContext();
    std::vector<Row> rows;
    auto res = eng.Execute(ro, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << eng.LastError();
    if (res.HasValue()) {
      rows = res.Value().Collect();
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
    }
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
    return rows;
  };
  for (const std::string& sql : {q2, q3, q_dep}) {
    const auto r_jit = run_mode(sql, false, false);
    const auto r_c0 = run_mode(sql, false, true);
    const auto r_spill = run_mode(sql, true, false);
    ASSERT_EQ(r_jit.size(), 600U) << sql;
    ASSERT_EQ(r_c0.size(), 600U) << sql;
    ASSERT_EQ(r_spill.size(), 600U) << sql;
    for (size_t i = 0; i < 600U; ++i) {
      EXPECT_TRUE(pipeline_p3b_test::RowsApproxEqual(r_jit[i], r_spill[i]))
          << sql << " row=" << i;
      EXPECT_TRUE(pipeline_p3b_test::RowsApproxEqual(r_c0[i], r_spill[i]))
          << sql << " row=" << i;
    }
  }
}

TEST(PipelineP3bTest, RadixSortRowIndicesHybridMsdParityAndTightBudget) {
  const Schema schema(
      "rsort",
      {Column("cat", ValueType::kVarChar), Column("k", ValueType::kInt64),
       Column("s", ValueType::kVarChar), Column("d", ValueType::kDouble)});
  ooc::TupleRowLayout layout;
  ASSERT_TRUE(layout.Initialize(schema));
  const std::vector<ooc::RadixSortKeySpec> key_specs{
      {.col_idx = 0, .ascending = true, .nulls_first = true},
      {.col_idx = 1, .ascending = false, .nulls_first = false},
      {.col_idx = 2, .ascending = true, .nulls_first = true},
      {.col_idx = 3, .ascending = true, .nulls_first = false},
  };
  std::vector<JitSortKeySpec> jit_specs;
  ASSERT_TRUE(ooc::BuildJitSortKeySpecs(layout, key_specs, &jit_specs));
  const SortKeyLayout sort_layout = SortKeyLayout::Build(jit_specs);
  ASSERT_TRUE(sort_layout.Valid());

  auto run_case = [&](size_t n, bool all_equal, bool skewed_prefix) {
    ooc::TupleDataCollection tuples(layout);
    DataChunk chunk(schema, 512);
    const std::string p_base = "PREFIX12BYTE";
    for (size_t i = 0; i < n; ++i) {
      if (all_equal) {
        chunk.Append(Row({Value("cat_same"), Value(int64_t{7}),
                          Value("same_short"), Value(1.5)}));
      } else {
        const Value cat =
            (i % 19 == 0)
                ? Value()
                : Value(skewed_prefix ? "cat_0"
                                      : ("cat_" + std::to_string(i % 10)));
        const Value k = (i % 13 == 0)
                            ? Value()
                            : Value(static_cast<int64_t>((i * 37) % 101) - 50);
        const std::string s_val =
            (i % 3 == 0)
                ? (p_base + "_long_suffix_" + std::to_string(i % 17))
                : ((i % 3 == 1) ? (p_base + std::string("\0z", 2)) : "short");
        const Value s = (i % 11 == 0) ? Value() : Value(std::string(s_val));
        const Value d =
            (i % 23 == 0)
                ? Value()
                : Value((i % 29 == 0) ? -0.0
                                      : static_cast<double>(i % 7) * 0.25);
        chunk.Append(Row({cat, k, s, d}));
      }
      if (chunk.Size() == 512 || i + 1 == n) {
        ASSERT_TRUE(tuples.AppendChunk(chunk));
        chunk.Reset();
      }
    }
    std::vector<const uint8_t*> ptrs;
    tuples.BuildRowIndex(&ptrs);
    std::vector<uint8_t> norm(n * sort_layout.key_width);
    std::vector<uint8_t> diff_mask(sort_layout.key_width, 0);
    ASSERT_TRUE(EncodeSortKeysRowsTierC0(jit_specs,
                                         {.row_ptrs = ptrs.data(),
                                          .count = n,
                                          .out_keys = norm.data(),
                                          .out_diff_mask = diff_mask.data()}));

    std::vector<uint32_t> expected(n);
    std::iota(expected.begin(), expected.end(), uint32_t{0});
    std::stable_sort(
        expected.begin(), expected.end(), [&](uint32_t a, uint32_t b) {
          return std::memcmp(norm.data() +
                                 static_cast<size_t>(a) * sort_layout.key_width,
                             norm.data() +
                                 static_cast<size_t>(b) * sort_layout.key_width,
                             sort_layout.key_width) < 0;
        });

    std::vector<uint32_t> order_1t;
    std::vector<uint32_t> order_8t;
    std::vector<uint32_t> order_nomask;
    std::vector<uint32_t> order_tight;
    {
      const ScopedEnvVar env("TINYLAMB_MAX_THREADS", "1");
      ooc::RadixSortRowIndices(norm.data(), n, sort_layout.key_width, &order_1t,
                               diff_mask.data());
    }
    {
      const ScopedEnvVar env("TINYLAMB_MAX_THREADS", "8");
      ooc::RadixSortRowIndices(norm.data(), n, sort_layout.key_width, &order_8t,
                               diff_mask.data());
      ooc::RadixSortRowIndices(norm.data(), n, sort_layout.key_width,
                               &order_nomask, nullptr);
    }
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tight_grant,
                          coord.AcquireGrant(4096, 4096, 50));
    {
      const ScopedEnvVar env("TINYLAMB_MAX_THREADS", "8");
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics, &tight_grant);
      ooc::RadixSortRowIndices(norm.data(), n, sort_layout.key_width,
                               &order_tight, diff_mask.data());
    }

    EXPECT_EQ(order_1t, expected) << "n=" << n << " eq=" << all_equal;
    EXPECT_EQ(order_8t, expected) << "n=" << n << " eq=" << all_equal;
    EXPECT_EQ(order_nomask, expected) << "n=" << n << " eq=" << all_equal;
    EXPECT_EQ(order_tight, expected) << "n=" << n << " eq=" << all_equal;
    EXPECT_EQ(tight_grant.UsedBytes(), 0U);
  };

  for (const size_t n :
       {size_t{0}, size_t{1}, size_t{16}, size_t{17}, size_t{8192},
        size_t{16384}, size_t{30833}, size_t{65536}}) {
    run_case(n, /*all_equal=*/false, /*skewed_prefix=*/false);
  }
  run_case(16384, /*all_equal=*/false, /*skewed_prefix=*/true);
  run_case(8192, /*all_equal=*/true, /*skewed_prefix=*/false);
}

TEST(PipelineP3bTest, OocSortSinkParallelEncodeAndTiebreakParity) {
  constexpr size_t kRows = 4096;
  const Schema schema(
      "q16sort",
      {Column("id", ValueType::kInt64), Column("scnt", ValueType::kInt64),
       Column("brand", ValueType::kVarChar),
       Column("ptype", ValueType::kVarChar), Column("psize", ValueType::kInt64),
       Column("d", ValueType::kDouble)});
  const std::vector<std::string> prefixes{"STANDARD ANO", "SMALL BRUSHE",
                                          "MEDIUM POLIS", "PROMO PLATED"};
  const std::vector<std::string> suffixes{"_TIN_ALPHA_01", "_NICKEL_BETA_02",
                                          std::string("\0x", 2),
                                          std::string("\0y", 2), ""};
  const double nan = std::numeric_limits<double>::quiet_NaN();
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const Value scnt =
        (i % 23 == 0) ? Value() : Value(static_cast<int64_t>((i * 17) % 8));
    const Value brand =
        (i % 19 == 0)
            ? Value()
            : Value(std::string("Brand#" + std::to_string(10 + (i % 6))));
    const Value ptype =
        (i % 29 == 0)
            ? Value()
            : Value(std::string(prefixes[(i * 7) % prefixes.size()] +
                                suffixes[(i * 13) % suffixes.size()]));
    const Value psize =
        (i % 31 == 0) ? Value() : Value(static_cast<int64_t>((i * 5) % 4));
    const Value d =
        (i % 37 == 0)
            ? Value()
            : ((i % 37 == 1) ? Value(nan)
                             : ((i % 37 == 2) ? Value(-0.0) : Value(+0.0)));
    rows.emplace_back(
        Row({Value(static_cast<int64_t>(i)), scnt, brand, ptype, psize, d}));
  }

  auto run_sort = [&](size_t dop, bool nulls_first, bool desc_text,
                      size_t budget_bytes, bool force_spill,
                      std::vector<Row>* out_rows, bool* spilled_out) {
    std::vector<OocSortSink::KeySpec> keys{
        {.expression = ColumnValueExp("scnt"),
         .ascending = false,
         .nulls_first = nulls_first,
         .column_slot = 1},
        {.expression = ColumnValueExp("brand"),
         .ascending = !desc_text,
         .nulls_first = !nulls_first,
         .column_slot = 2},
        {.expression = ColumnValueExp("ptype"),
         .ascending = !desc_text,
         .nulls_first = nulls_first,
         .column_slot = 3},
        {.expression = ColumnValueExp("psize"),
         .ascending = true,
         .nulls_first = nulls_first,
         .column_slot = 4},
        {.expression = ColumnValueExp("d"),
         .ascending = true,
         .nulls_first = !nulls_first,
         .column_slot = 5},
    };
    const ScopedEnvVar spill_guard("TINYLAMB_ALWAYS_SPILL",
                                   force_spill ? "1" : nullptr);
    const ScopedEnvVar thr_guard("TINYLAMB_MAX_THREADS", dop == 1 ? "1" : "8");
    TestKnobsGuard knobs(std::max<size_t>(budget_bytes, 16ULL << 20));
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(budget_bytes, budget_bytes, 50));
    PipelineContext ctx(nullptr, std::move(grant));
    ctx.permitted_dop = dop;
    OocSortSink sink(keys, schema, /*limit=*/std::nullopt, /*offset=*/0, "Sort",
                     /*with_ties=*/false);
    ASSERT_EQ(sink.Init(&ctx, dop), Status::kSuccess);
    for (size_t base = 0; base < rows.size(); base += 512) {
      const size_t end = std::min(rows.size(), base + 512);
      DataChunk chunk(schema, 512);
      for (size_t i = base; i < end; ++i) {
        chunk.Append(rows[i]);
      }
      ASSERT_EQ(TestConsumeChunk(sink, &ctx, (base / 512) % dop, chunk),
                Status::kSuccess);
    }
    ASSERT_EQ(sink.Combine(&ctx), Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    ASSERT_EQ(src->Open(&ctx), Status::kSuccess);
    *spilled_out = sink.Spilled();
    out_rows->clear();
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &ctx, &out));
      if (!got) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        out_rows->push_back(out.RowAt(r));
      }
    }
  };

  for (const bool nulls_first : {true, false}) {
    for (const bool desc_text : {false, true}) {
      std::vector<Row> ref_rows;
      std::vector<Row> rows_1t;
      std::vector<Row> rows_8t;
      std::vector<Row> rows_tight;
      bool sp_ref = false;
      bool sp_1t = false;
      bool sp_8t = false;
      bool sp_tight = false;
      run_sort(1, nulls_first, desc_text, size_t{64} << 20, true, &ref_rows,
               &sp_ref);
      run_sort(1, nulls_first, desc_text, size_t{64} << 20, false, &rows_1t,
               &sp_1t);
      run_sort(8, nulls_first, desc_text, size_t{64} << 20, false, &rows_8t,
               &sp_8t);
      run_sort(8, nulls_first, desc_text, size_t{64} << 10, false, &rows_tight,
               &sp_tight);

      ASSERT_EQ(ref_rows.size(), kRows);
      EXPECT_FALSE(sp_1t);
      EXPECT_FALSE(sp_8t);
      EXPECT_EQ(rows_1t, ref_rows);
      EXPECT_EQ(rows_8t, ref_rows);
      EXPECT_EQ(rows_tight, ref_rows);
    }
  }

  // SQL E2E collation parity (`und:ci` vs binary) with `ALWAYS_SPILL=1`.
  const std::string prefix = "p3b_q16_ci_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(prefix));
  const ScopeExit db_cleanup([&] {
    if (db != nullptr) db->DeleteAll();
  });
  SqlEngine eng(*db);
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, r1,
        eng.Execute(tx, "CREATE TABLE tci (id INT64, s STRING);"));
    (void)r1.Collect();
    ASSERT_EQ(r1.GetStatus(), Status::kSuccess) << eng.LastError();
    std::string ins = "INSERT INTO tci VALUES ";
    for (int i = 0; i < 64; ++i) {
      if (i > 0) ins += ",";
      const char* tag =
          (i % 2 == 0) ? "PREFIX12BYTE_alpha" : "prefix12byte_ALPHA";
      ins += "(" + std::to_string(i) + ",'" + tag + "')";
    }
    ins += ";";
    ASSIGN_OR_ASSERT_FAIL(QueryResult, r2, eng.Execute(tx, ins));
    (void)r2.AffectedRows();
    ASSERT_EQ(r2.GetStatus(), Status::kSuccess) << eng.LastError();
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  }
  auto run_sql = [&](const std::string& sql, bool spill) {
    const ScopedEnvVar spill_guard("TINYLAMB_ALWAYS_SPILL",
                                   spill ? "1" : nullptr);
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, r, eng.Execute(ro, sql));
    std::vector<Row> out = r.Collect();
    EXPECT_EQ(r.GetStatus(), Status::kSuccess) << eng.LastError();
    EXPECT_EQ(ro.PreCommit(), Status::kSuccess);
    return out;
  };
  const std::string q_ci =
      "SELECT id, s FROM tci ORDER BY s COLLATE 'und:ci', id;";
  const std::string q_bin = "SELECT id, s FROM tci ORDER BY s, id;";
  const auto ci_mem = run_sql(q_ci, false);
  const auto ci_sp = run_sql(q_ci, true);
  const auto bin_mem = run_sql(q_bin, false);
  const auto bin_sp = run_sql(q_bin, true);
  EXPECT_EQ(ci_mem, ci_sp);
  EXPECT_EQ(bin_mem, bin_sp);
  EXPECT_NE(ci_mem, bin_mem);
}

constexpr uint64_t K18aU64(int64_t v) noexcept {
  return static_cast<uint64_t>(v);
}
constexpr bool K18aBit(const uint64_t* bm, size_t i) noexcept {
  return ((bm[i / 64] >> (i % 64)) & 1U) != 0;
}

// K18a: a colocated tuple table built with the production link helper over
// caller-chosen compare words (raw INT64 keys or remapped dict codes).
struct K18aTable {
  using Jit = JitHtProbeStage;
  K18aTable(size_t buckets, uint32_t kw, size_t rows)
      : mask(buckets - 1),
        key_words(kw),
        stride(Jit::TupleRecordStride(kw)),
        dir(buckets, Jit::kTupleDirEmpty),
        slab((rows * stride + 63) / 64 + 1),
        words(rows),
        linked(rows, false) {}
  [[nodiscard]] uint8_t* Rec(uint32_t rid) const {
    return const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(slab.data())) +
           size_t{rid} * stride;
  }
  // `inline_words` are stored in the record; `cmp` are the words the probe
  // compares (they differ only for dictionary keys).
  void Insert(uint32_t rid, uint64_t h, std::vector<uint64_t> inline_words,
              std::vector<uint64_t> cmp) {
    uint8_t* rec = Rec(rid);
    std::memset(rec, 0, stride);
    const uint16_t salt = HashSpec::Salt16(h);
    std::memcpy(rec + Jit::kTupleRecSaltOff, &salt, sizeof(salt));
    for (uint32_t k = 0; k < key_words; ++k) {
      std::memcpy(rec + Jit::kTupleRecKeyOff + 8U * k, &inline_words[k], 8);
    }
    Jit::TupleDirLink(&dir[HashSpec::Bucket(h, mask)], rec, salt, rid);
    words[rid] = std::move(cmp);
    linked[rid] = true;
  }
  [[nodiscard]] Jit::TupleTable View() const {
    return {dir.data(), reinterpret_cast<const uint8_t*>(slab.data()), mask,
            stride, key_words};
  }
  uint64_t mask;
  uint32_t key_words;
  uint32_t stride;
  std::vector<uint64_t> dir;
  std::vector<OocHashJoinContext::TupleHashTable::Line> slab;
  std::vector<std::vector<uint64_t>> words;
  std::vector<bool> linked;
};

struct K18aProbeOut {
  size_t n{0};
  std::vector<uint32_t> probe, build, cont_probe, cont_next;
  size_t cont_n{0};
  bool operator==(const K18aProbeOut&) const = default;
};

// Expands first hits + continuations into the full (probe, build) match set
// and checks it against a brute-force scan; checks unmatched rows per mode.
void ExpectK18aSemantics(
    const K18aTable& t, JitHtProbeStage::CompositeMode m,
    const K18aProbeOut& out, size_t begin, size_t count,
    const std::vector<std::optional<std::vector<uint64_t>>>& probe_words,
    const std::vector<uint64_t>& probe_hash, const uint32_t* sel) {
  using M = JitHtProbeStage::CompositeMode;
  using Jit = JitHtProbeStage;
  const bool is_pair = m == M::kInner || m == M::kProbeOuter;
  std::set<std::pair<uint32_t, uint32_t>> got;
  std::set<uint32_t> kept;
  for (size_t i = 0; i < out.n; ++i) {
    kept.insert(out.probe[i]);
    if (is_pair && out.build[i] != Jit::kTupleNil) {
      got.emplace(out.probe[i], out.build[i]);
    }
  }
  for (size_t i = 0; i < out.cont_n; ++i) {
    const uint32_t r = out.cont_probe[i];
    const uint32_t pr = sel != nullptr ? sel[r] : r;
    for (uint32_t e = out.cont_next[i]; e != Jit::kTupleNil;
         e = Jit::TupleRecNext(t.Rec(e))) {
      if (Jit::TupleRecSalt(t.Rec(e)) == HashSpec::Salt16(probe_hash[pr]) &&
          t.words[e] == *probe_words[pr]) {
        got.emplace(r, e);
      }
    }
  }
  std::set<std::pair<uint32_t, uint32_t>> want;
  std::set<uint32_t> want_kept;
  for (size_t r = begin; r < begin + count; ++r) {
    const uint32_t pr = sel != nullptr ? sel[r] : static_cast<uint32_t>(r);
    const bool is_null = pr == kNullRowIndex || !probe_words[pr].has_value();
    bool found = false;
    if (!is_null) {
      for (uint32_t e = 0; e < t.words.size(); ++e) {
        if (t.linked[e] && t.words[e] == *probe_words[pr]) {
          found = true;
          if (is_pair) want.emplace(static_cast<uint32_t>(r), e);
        }
      }
    }
    const bool keep = is_null
                          ? (m == M::kProbeOuter || m == M::kAnti)
                          : (found ? (is_pair || m == M::kSemi)
                                   : (m == M::kProbeOuter || m == M::kAnti ||
                                      m == M::kNullAwareAnti));
    if (keep) want_kept.insert(static_cast<uint32_t>(r));
  }
  EXPECT_EQ(got, want);
  EXPECT_EQ(kept, want_kept);
  EXPECT_EQ(kept.size(), out.n);
}

TEST(PipelineP3bTest, K18aColocatedTupleTableKernelsMatchTierC0AndBruteForce) {
  using Jit = JitHtProbeStage;
  using K = Jit::Kernel;
  using M = Jit::CompositeMode;
  if (!JitInt64Kernels::Available()) GTEST_SKIP() << "LLVM unavailable";
  for (const K k : {K::kTupleU128, K::kTupleMultiInt64, K::kTupleComposite}) {
    (void)Jit::Acquire(k);
  }
  DrainBackgroundTasksForTest();
  const auto ku = Jit::Lookup(K::kTupleU128);
  const auto km = Jit::Lookup(K::kTupleMultiInt64);
  const auto kc = Jit::Lookup(K::kTupleComposite);
  ASSERT_TRUE(ku && km && kc);
  constexpr size_t kBuild = 300;
  constexpr size_t kProbe = 600;
  const std::array<M, 5> modes{M::kInner, M::kSemi, M::kAnti, M::kNullAwareAnti,
                               M::kProbeOuter};
  auto h2 = [](int64_t a, int64_t b) {
    return HashCombine64(HashInt64(a), HashInt64(b));
  };
  // Two distinct u128 keys with an identical salt and bucket (mask 3): the
  // salt matches but the inline key compare must reject.
  std::pair<int64_t, int64_t> salt_twin{-1, -1};
  {
    std::unordered_map<uint32_t, int64_t> seen;
    for (int64_t k = 1000; salt_twin.first < 0; ++k) {
      const uint64_t h = h2(k, 5);
      const uint32_t key =
          (uint32_t{HashSpec::Salt16(h)} << 2) | static_cast<uint32_t>(h & 3U);
      if (auto [it, ok] = seen.emplace(key, k); !ok) {
        salt_twin = {it->second, k};
      }
    }
  }
  std::vector<int64_t> b0(kBuild), b1(kBuild), b2(kBuild);
  std::vector<bool> b_null(kBuild, false);
  for (size_t i = 0; i < kBuild; ++i) {
    b0[i] = static_cast<int64_t>(i % 37) - 18;
    b1[i] = static_cast<int64_t>((i * 7) % 11);
    b2[i] = static_cast<int64_t>(i % 3);
    b_null[i] = i % 41 == 40;
  }
  b0[0] = salt_twin.first;
  b1[0] = 5;
  std::vector<int64_t> p0(kProbe), p1(kProbe), p2(kProbe);
  std::vector<uint64_t> p_null(kProbe / 64 + 1, 0);
  for (size_t i = 0; i < kProbe; ++i) {
    p0[i] = static_cast<int64_t>(i % 53) - 25;
    p1[i] = static_cast<int64_t>((i * 3) % 13);
    p2[i] = static_cast<int64_t>(i % 4);
    if (i % 29 == 7) p_null[i / 64] |= uint64_t{1} << (i % 64);
  }
  p0[1] = salt_twin.second;
  p1[1] = 5;
  p0[2] = salt_twin.first;
  p1[2] = 5;
  std::vector<uint32_t> sel(kProbe);
  for (size_t i = 0; i < kProbe; ++i) {
    sel[i] =
        i % 31 == 3 ? kNullRowIndex : static_cast<uint32_t>((i * 7) % kProbe);
  }
  auto run = [&](const auto& fn, size_t count) {
    K18aProbeOut o;
    o.probe.assign(count, 0);
    o.build.assign(count, 0);
    o.cont_probe.assign(count, 0);
    o.cont_next.assign(count, 0);
    o.n = fn(o.probe.data(), o.build.data(), o.cont_probe.data(),
             o.cont_next.data(), &o.cont_n);
    return o;
  };

  // 1. kTupleU128 (`s0..s7`: has_sel x has_nulls x do_pf).
  for (const size_t buckets : {size_t{4}, size_t{8192}}) {
    K18aTable t(buckets, 2, kBuild);
    for (uint32_t i = 0; i < kBuild; ++i) {
      if (b_null[i]) continue;
      t.Insert(i, h2(b0[i], b1[i]), {K18aU64(b0[i]), K18aU64(b1[i])},
               {K18aU64(b0[i]), K18aU64(b1[i])});
    }
    std::vector<std::optional<std::vector<uint64_t>>> pw(kProbe);
    std::vector<uint64_t> ph(kProbe);
    for (size_t i = 0; i < kProbe; ++i) {
      ph[i] = h2(p0[i], p1[i]);
      pw[i] = std::vector<uint64_t>{K18aU64(p0[i]), K18aU64(p1[i])};
    }
    for (const bool use_sel : {false, true}) {
      for (const bool use_nulls : {false, true}) {
        auto pw_n = pw;
        if (use_nulls) {
          for (size_t i = 0; i < kProbe; ++i) {
            if (K18aBit(p_null.data(), i)) pw_n[i].reset();
          }
        }
        const uint32_t* s = use_sel ? sel.data() : nullptr;
        const uint64_t* n0 = use_nulls ? p_null.data() : nullptr;
        for (const M m : modes) {
          for (int rep = 0; rep < 3; ++rep) {
            auto call = [&](const Jit& h) {
              return [&](uint32_t* op, uint32_t* ob, uint32_t* cp, uint32_t* cn,
                         size_t* cc) {
                return h.ProbeTupleU128(m, t.View(), p0.data(), n0, p1.data(),
                                        nullptr, s, 0, kProbe, op, ob, cp, cn,
                                        cc);
              };
            };
            // Rep 0 warms the `u128_s*` variant; later reps run it.
            const K18aProbeOut jit = run(call(*ku), kProbe);
            DrainBackgroundTasksForTest();
            const K18aProbeOut ref = run(call(*km), kProbe);
            ASSERT_NE(jit.n, SIZE_MAX);
            EXPECT_EQ(jit, ref) << "buckets=" << buckets << " sel=" << use_sel
                                << " nulls=" << use_nulls;
            ExpectK18aSemantics(t, m, ref, 0, kProbe, pw_n, ph, s);
          }
        }
      }
    }
    // A table whose records do not carry exactly 2 key words is rejected.
    Jit::TupleTable bad = t.View();
    bad.key_words = 3;
    std::vector<uint32_t> o(4);
    size_t cc = 7;
    EXPECT_EQ(ku->ProbeTupleU128(M::kInner, bad, p0.data(), nullptr, p1.data(),
                                 nullptr, nullptr, 0, 4, o.data(), o.data(),
                                 o.data(), o.data(), &cc),
              SIZE_MAX);
    EXPECT_EQ(cc, 0U);
  }

  // 2. kTupleMultiInt64 (3 keys).
  {
    K18aTable t(64, 3, kBuild);
    auto h3 = [](int64_t a, int64_t b, int64_t c) {
      return HashCombine64(HashCombine64(HashInt64(a), HashInt64(b)),
                           HashInt64(c));
    };
    for (uint32_t i = 0; i < kBuild; ++i) {
      if (b_null[i]) continue;
      const std::vector<uint64_t> w{K18aU64(b0[i]), K18aU64(b1[i]),
                                    K18aU64(b2[i])};
      t.Insert(i, h3(b0[i], b1[i], b2[i]), w, w);
    }
    std::vector<std::optional<std::vector<uint64_t>>> pw(kProbe);
    std::vector<uint64_t> ph(kProbe);
    for (size_t i = 0; i < kProbe; ++i) {
      ph[i] = h3(p0[i], p1[i], p2[i]);
      if (!K18aBit(p_null.data(), i)) {
        pw[i] = std::vector<uint64_t>{K18aU64(p0[i]), K18aU64(p1[i]),
                                      K18aU64(p2[i])};
      }
    }
    const std::array<const int64_t*, 3> cols{p0.data(), p1.data(), p2.data()};
    const std::array<const uint64_t*, 3> nulls{nullptr, p_null.data(), nullptr};
    for (const M m : modes) {
      auto call = [&](const Jit& h) {
        return [&](uint32_t* op, uint32_t* ob, uint32_t* cp, uint32_t* cn,
                   size_t* cc) {
          return h.ProbeTupleMultiInt64(m, t.View(), 3, cols.data(),
                                        nulls.data(), sel.data(), 0, kProbe, op,
                                        ob, cp, cn, cc);
        };
      };
      const K18aProbeOut jit = run(call(*km), kProbe);
      const K18aProbeOut ref = run(call(*ku), kProbe);
      EXPECT_EQ(jit, ref);
      ExpectK18aSemantics(t, m, ref, 0, kProbe, pw, ph, sel.data());
    }
  }

  // 3. kTupleComposite (u32 dict code + INT64; generic + `composite_s*`).
  {
    constexpr uint32_t kDict = 9;
    std::vector<uint64_t> dict_hashes(kDict);
    for (uint32_t c = 0; c < kDict; ++c) {
      dict_hashes[c] = HashInt64(static_cast<int64_t>(c) * 977 + 13);
    }
    // Probe raw codes 0..11 remap to build codes; 10/11 are dict misses.
    std::vector<uint32_t> remap(12);
    for (uint32_t c = 0; c < 12; ++c) {
      remap[c] = c < 10 ? (c * 4) % kDict : Jit::kTupleNil;
    }
    std::vector<uint32_t> build_codes(kBuild);
    K18aTable t(16, 1, kBuild);
    for (uint32_t i = 0; i < kBuild; ++i) {
      build_codes[i] = i % kDict;
      if (b_null[i]) continue;
      const uint64_t h =
          HashCombine64(dict_hashes[build_codes[i]], HashInt64(b1[i]));
      // Only raw 8 B INT64 keys occupy inline slab words; dict keys compare
      // `build_codes`.
      t.Insert(i, h, {K18aU64(b1[i])}, {build_codes[i], K18aU64(b1[i])});
    }
    std::vector<uint32_t> pcodes(kProbe);
    std::vector<std::optional<std::vector<uint64_t>>> pw(kProbe);
    std::vector<uint64_t> ph(kProbe);
    for (size_t i = 0; i < kProbe; ++i) {
      pcodes[i] = static_cast<uint32_t>(i % 12);
      const uint32_t bc = remap[pcodes[i]];
      if (K18aBit(p_null.data(), i)) continue;
      if (bc == Jit::kTupleNil) {
        pw[i] = std::vector<uint64_t>{UINT64_MAX, UINT64_MAX};  // never equal
        continue;
      }
      ph[i] = HashCombine64(dict_hashes[bc], HashInt64(p1[i]));
      pw[i] = std::vector<uint64_t>{bc, K18aU64(p1[i])};
    }
    const std::array<Jit::CompositeKeyCol, 2> kcols{{
        {4, pcodes.data(), nullptr, remap.data(), 12, dict_hashes.data(),
         build_codes.data()},
        {8, p1.data(), p_null.data(), nullptr, 0, nullptr, nullptr},
    }};
    for (const M m : modes) {
      for (int rep = 0; rep < 3; ++rep) {
        auto call = [&](const Jit& h) {
          return [&](uint32_t* op, uint32_t* ob, uint32_t* cp, uint32_t* cn,
                     size_t* cc) {
            return h.ProbeTupleComposite(m, t.View(), kcols.data(), 2, nullptr,
                                         0, kProbe, op, ob, cp, cn, cc);
          };
        };
        const K18aProbeOut jit = run(call(*kc), kProbe);
        DrainBackgroundTasksForTest();
        const K18aProbeOut ref = run(call(*ku), kProbe);
        EXPECT_EQ(jit, ref);
        ExpectK18aSemantics(t, m, ref, 0, kProbe, pw, ph, nullptr);
      }
    }
    // An out-of-range dict code is reported as corrupt on both tiers.
    std::vector<uint32_t> bad_codes{0, 12};
    auto bad_cols = kcols;
    bad_cols[0].data = bad_codes.data();
    std::vector<uint32_t> o(2);
    size_t cc = 0;
    EXPECT_EQ(kc->ProbeTupleComposite(M::kInner, t.View(), bad_cols.data(), 2,
                                      nullptr, 0, 2, o.data(), o.data(),
                                      o.data(), o.data(), &cc),
              SIZE_MAX);
    EXPECT_EQ(ku->ProbeTupleComposite(M::kInner, t.View(), bad_cols.data(), 2,
                                      nullptr, 0, 2, o.data(), o.data(),
                                      o.data(), o.data(), &cc),
              SIZE_MAX);
  }
}

struct K18aJoinRun {
  std::multiset<std::pair<int64_t, int64_t>> rows;
  bool tuple_ready{false};
  bool spilled{false};
  size_t charged{0};
  size_t buckets{0};
  uint32_t key_words{0};
  uint32_t stride{0};
  size_t jit_batches{0};
};

// Runs `probe (left) <kind> build (right)` over `nk` leading key columns
// (payload in the last column). `free_bytes` leaves only that much grant
// headroom for Finalize, forcing reservation denials.
K18aJoinRun RunK18aTupleJoin(JoinKind kind, const Schema& sc, size_t nk,
                             const std::vector<Row>& build,
                             const std::vector<Row>& probe,
                             std::optional<size_t> free_bytes) {
  K18aJoinRun res;
  constexpr size_t kGrantBytes = 256ULL << 20;
  QueryMemoryCoordinator coord(nullptr);
  auto grant = coord.AcquireGrant(kGrantBytes);
  EXPECT_TRUE(grant.HasValue());
  if (!grant.HasValue()) return res;
  PipelineContext ctx(nullptr, std::move(grant.Value()), 1);
  OocHashJoinSpec spec;
  spec.kind = kind;
  spec.left_schema = spec.right_schema = sc;
  for (size_t k = 0; k < nk; ++k) {
    spec.left_cols.push_back(k);
    spec.right_cols.push_back(k);
  }
  auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
  OocHashBuildSink sink(jc, "K18aBuild");
  EXPECT_SUCCESS(sink.Init(&ctx, 1));
  for (size_t base = 0; base < build.size(); base += kDefaultVectorSize) {
    DataChunk ch(sc, kDefaultVectorSize);
    for (size_t i = base; i < std::min(build.size(), base + kDefaultVectorSize);
         ++i) {
      ch.Append(build[i]);
    }
    EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, ch));
  }
  EXPECT_SUCCESS(sink.Combine(&ctx));
  size_t held = 0;
  if (free_bytes.has_value()) {
    const size_t used = ctx.grant.UsedBytes();
    held =
        kGrantBytes - used > *free_bytes ? kGrantBytes - used - *free_bytes : 0;
    EXPECT_TRUE(ctx.grant.TryConsume(held));
  }
  const auto fin = sink.Finalize(&ctx);
  EXPECT_SUCCESS(fin.GetStatus());
  ctx.grant.ReleaseConsumed(held);
  res.tuple_ready = jc->tuple_index_ready;
  res.spilled = jc->spilled;
  res.charged = jc->tuple_table.charged_bytes;
  res.buckets = jc->tuple_table.buckets;
  res.key_words = jc->tuple_table.key_words;
  res.stride = jc->tuple_table.stride;
  std::vector<DataChunk> chunks;
  for (size_t base = 0; base < probe.size(); base += 333) {
    DataChunk ch(sc, 333);
    for (size_t i = base; i < std::min(probe.size(), base + 333); ++i) {
      ch.Append(probe[i]);
    }
    chunks.push_back(std::move(ch));
  }
  OocAdaptiveHashProbeSource src(jc, MakeTestTileSource(std::move(chunks), "P"),
                                 {}, "K18aProbe");
  EXPECT_SUCCESS(src.Open(&ctx));
  DataChunk out;
  for (;;) {
    auto more = TestNextChunk(src, &ctx, &out, 16);
    EXPECT_TRUE(more.HasValue());
    if (!more.HasValue() || !more.Value()) break;
    for (size_t i = 0; i < out.Size(); ++i) {
      const Row r = out.RowAt(i);
      const Value& pv = r[nk];
      const bool pair = r.Count() > nk + 1;
      const int64_t bv = !pair ? -2
                         : r[r.Count() - 1].IsNull()
                             ? -1
                             : r[r.Count() - 1].AsInt64();
      res.rows.emplace(pv.AsInt64(), bv);
    }
  }
  res.jit_batches = jc->probe_stats.jit_probe_batches;
  return res;
}

TEST(PipelineP3bTest, K18aColocatedTupleJoinOneToManyNullsDoublesAndGrant) {
  // Key domains overlap partially and repeat heavily (1:N chains longer than
  // the 16-row output batches, so continuations resume across calls).
  auto key_value = [](ValueType t, int64_t v) -> Value {
    if (t != ValueType::kDouble) return Value(v);
    switch (v % 4) {
      case 0:
        return Value(0.0);
      case 1:
        return Value(-0.0);
      case 2:
        return Value(std::numeric_limits<double>::quiet_NaN());
      default:
        return Value(static_cast<double>(v) + 0.5);
    }
  };
  // SQL `=`: `-0.0` equals `+0.0`, `NaN` equals nothing, NULL never matches.
  auto key_eq = [](const Value& a, const Value& b) {
    if (a.IsNull() || b.IsNull()) return false;
    if (a.type == ValueType::kDouble) {
      return a.value.double_value == b.value.double_value;
    }
    return a.AsInt64() == b.AsInt64();
  };
  struct Shape {
    std::vector<ValueType> keys;
  };
  const std::vector<Shape> shapes{
      {{ValueType::kInt64, ValueType::kInt64}},                     // u128
      {{ValueType::kInt64, ValueType::kInt64, ValueType::kInt64}},  // multi
      {{ValueType::kDouble, ValueType::kInt64}},       // tuple-row compare
      {std::vector<ValueType>(9, ValueType::kInt64)},  // wide records
  };
  for (const Shape& shape : shapes) {
    const size_t nk = shape.keys.size();
    std::vector<Column> cols;
    for (size_t k = 0; k < nk; ++k) {
      cols.emplace_back("k" + std::to_string(k), shape.keys[k]);
    }
    cols.emplace_back("v", ValueType::kInt64);
    const Schema sc("t", cols);
    std::vector<Row> build, probe;
    for (int64_t i = 0; i < 2500; ++i) {
      std::vector<Value> vals;
      for (size_t k = 0; k < nk; ++k) {
        const int64_t d = k == 0 ? i % 40 : (k == 1 ? (i / 3) % 6 : i % 2);
        vals.push_back(k == 1 && i % 53 == 0 ? Value()
                                             : key_value(shape.keys[k], d));
      }
      vals.emplace_back(i);
      build.emplace_back(vals);
    }
    for (int64_t j = 0; j < 1500; ++j) {
      std::vector<Value> vals;
      for (size_t k = 0; k < nk; ++k) {
        const int64_t d = k == 0 ? j % 45 : (k == 1 ? (j / 2) % 7 : j % 3);
        vals.push_back(k == 0 && j % 37 == 0 ? Value()
                                             : key_value(shape.keys[k], d));
      }
      vals.emplace_back(10000 + j);
      probe.emplace_back(vals);
    }
    std::vector<std::vector<int64_t>> matches(probe.size());
    for (size_t pi = 0; pi < probe.size(); ++pi) {
      for (const Row& b : build) {
        bool eq = true;
        for (size_t k = 0; k < nk && eq; ++k) eq = key_eq(probe[pi][k], b[k]);
        if (eq) matches[pi].push_back(b[nk].AsInt64());
      }
    }
    uint32_t inline_kw = 0;
    for (const ValueType t : shape.keys) {
      if (t == ValueType::kInt64 || t == ValueType::kDate ||
          t == ValueType::kTime) {
        ++inline_kw;
      }
    }
    const size_t expected_buckets = std::max<size_t>(
        size_t{2},
        std::bit_ceil(static_cast<size_t>(
            (static_cast<unsigned __int128>(build.size()) * 4U + 2U) / 3U)));
    for (const JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                                JoinKind::kSemi, JoinKind::kAnti}) {
      std::multiset<std::pair<int64_t, int64_t>> want;
      for (size_t pi = 0; pi < probe.size(); ++pi) {
        const Row& p = probe[pi];
        const bool found = !matches[pi].empty();
        if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter) {
          for (const int64_t bv : matches[pi]) {
            want.emplace(p[nk].AsInt64(), bv);
          }
        }
        if (kind == JoinKind::kLeftOuter && !found) {
          want.emplace(p[nk].AsInt64(), -1);
        }
        if ((kind == JoinKind::kSemi && found) ||
            (kind == JoinKind::kAnti && !found)) {
          want.emplace(p[nk].AsInt64(), -2);
        }
      }
      SCOPED_TRACE("nk=" + std::to_string(nk) +
                   " kind=" + std::to_string(static_cast<int>(kind)));
      const K18aJoinRun full =
          RunK18aTupleJoin(kind, sc, nk, build, probe, std::nullopt);
      EXPECT_TRUE(full.tuple_ready);
      EXPECT_FALSE(full.spilled);
      EXPECT_EQ(full.key_words, inline_kw);
      EXPECT_EQ(full.stride, JitHtProbeStage::TupleRecordStride(inline_kw));
      EXPECT_EQ(full.buckets, expected_buckets);
      EXPECT_LE(
          static_cast<double>(build.size()) / static_cast<double>(full.buckets),
          0.75);
      EXPECT_EQ(full.rows, want);
      if (nk != 9) continue;
      // 9 inline key words (80 B records) outgrow the prepaid row-index
      // estimate, so the excess is charged; leaving too little headroom
      // denies it and the build falls back to the row index or Grace.
      EXPECT_GT(full.charged, 0U);
      bool saw_fallback = false;
      for (const size_t free_kib :
           {0, 64, 160, 192, 256, 512, 768, 1024, 4096}) {
        const K18aJoinRun r = RunK18aTupleJoin(kind, sc, nk, build, probe,
                                               size_t{free_kib} << 10);
        EXPECT_EQ(r.rows, want) << "free_kib=" << free_kib;
        saw_fallback = saw_fallback || (!r.tuple_ready && !r.spilled);
      }
      EXPECT_TRUE(saw_fallback);
    }
  }
}

TEST(PipelineP3bTest, K18aTupleTableStridePackedInlineKeysAndLoadFactor) {
  EXPECT_EQ(JitHtProbeStage::TupleRecordStride(0U), 8U);
  EXPECT_EQ(JitHtProbeStage::TupleRecordStride(1U), 16U);
  EXPECT_EQ(JitHtProbeStage::TupleRecordStride(2U), 24U);
  EXPECT_EQ(JitHtProbeStage::TupleRecordStride(3U), 32U);
  EXPECT_EQ(JitHtProbeStage::TupleRecordStride(9U), 80U);

  auto expected_buckets = [](size_t bn) {
    return std::max<size_t>(
        size_t{2}, std::bit_ceil(static_cast<size_t>(
                       (static_cast<unsigned __int128>(bn) * 4U + 2U) / 3U)));
  };

  {
    const Schema sc("mixed", {Column("s", ValueType::kVarChar),
                              Column("k", ValueType::kInt64),
                              Column("v", ValueType::kInt64)});
    std::vector<Row> build;
    std::vector<Row> probe;
    for (int64_t i = 0; i < 6; ++i) {
      build.emplace_back(std::vector<Value>{Value("k" + std::to_string(i % 4)),
                                            Value(i % 3), Value(i)});
    }
    for (int64_t j = 0; j < 8; ++j) {
      probe.emplace_back(std::vector<Value>{Value("k" + std::to_string(j % 5)),
                                            Value(j % 3), Value(100 + j)});
    }

    const K18aJoinRun r =
        RunK18aTupleJoin(JoinKind::kInner, sc, 2, build, probe, std::nullopt);

    ASSERT_TRUE(r.tuple_ready);
    EXPECT_FALSE(r.spilled);
    // 1 INT64 word + 1 binary VARCHAR P3-1a inline slice (2 words).
    EXPECT_EQ(r.key_words, 3U);
    EXPECT_EQ(r.stride, 32U);
    EXPECT_EQ(r.buckets, expected_buckets(build.size()));
    EXPECT_EQ(r.buckets, 8U);
    EXPECT_LE(
        static_cast<double>(build.size()) / static_cast<double>(r.buckets),
        0.75);
    std::multiset<std::pair<int64_t, int64_t>> want;
    for (const Row& p : probe) {
      for (const Row& b : build) {
        if (p[0].AsString() == b[0].AsString() &&
            p[1].AsInt64() == b[1].AsInt64()) {
          want.emplace(p[2].AsInt64(), b[2].AsInt64());
        }
      }
    }
    EXPECT_EQ(r.rows, want);
  }

  {
    const Schema sc("strs", {Column("s0", ValueType::kVarChar),
                             Column("s1", ValueType::kVarChar),
                             Column("v", ValueType::kInt64)});
    std::vector<Row> build;
    std::vector<Row> probe;
    for (int64_t i = 0; i < 7; ++i) {
      build.emplace_back(std::vector<Value>{Value("a" + std::to_string(i % 3)),
                                            Value("b" + std::to_string(i % 2)),
                                            Value(i)});
    }
    for (int64_t j = 0; j < 6; ++j) {
      probe.emplace_back(std::vector<Value>{Value("a" + std::to_string(j % 4)),
                                            Value("b" + std::to_string(j % 2)),
                                            Value(200 + j)});
    }

    const K18aJoinRun r =
        RunK18aTupleJoin(JoinKind::kInner, sc, 2, build, probe, std::nullopt);

    ASSERT_TRUE(r.tuple_ready);
    EXPECT_FALSE(r.spilled);
    // 2 binary VARCHAR P3-1a inline slices (2 words each).
    EXPECT_EQ(r.key_words, 4U);
    EXPECT_EQ(r.stride, 40U);
    EXPECT_EQ(r.buckets, expected_buckets(build.size()));
    EXPECT_EQ(r.buckets, 16U);
    EXPECT_LE(
        static_cast<double>(build.size()) / static_cast<double>(r.buckets),
        0.75);
    std::multiset<std::pair<int64_t, int64_t>> want;
    for (const Row& p : probe) {
      for (const Row& b : build) {
        if (p[0].AsString() == b[0].AsString() &&
            p[1].AsString() == b[1].AsString()) {
          want.emplace(p[2].AsInt64(), b[2].AsInt64());
        }
      }
    }
    EXPECT_EQ(r.rows, want);
  }
}

TEST(PipelineP3bTest, L27CompositeTupleJoinWindowBoundariesAndMarkMatched) {
  auto run_tuple_join = [&](JoinKind kind, const Schema& lsc, const Schema& rsc,
                            const std::vector<slot_t>& lkeys,
                            const std::vector<slot_t>& rkeys, bool build_left,
                            const std::vector<Row>& left_rows,
                            const std::vector<Row>& right_rows,
                            size_t out_batch_rows,
                            const Expression& residual = nullptr,
                            const std::vector<size_t>& bind_slots = {},
                            bool encode_probe_rle = false,
                            bool force_residual_replay = false) {
    struct Out {
      std::multiset<std::vector<std::optional<int64_t>>> rows;
      bool tuple_ready{false};
      bool spilled{false};
    };
    Out out;
    constexpr size_t kGrantBytes = 64ULL << 20;
    QueryMemoryCoordinator coord(nullptr);
    auto grant = coord.AcquireGrant(kGrantBytes);
    EXPECT_TRUE(grant.HasValue());
    if (!grant.HasValue()) return out;
    PipelineContext ctx(nullptr, std::move(grant.Value()), 1);
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.left_schema = lsc;
    spec.right_schema = rsc;
    spec.left_cols = lkeys;
    spec.right_cols = rkeys;
    spec.build_left = build_left;
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    if (residual != nullptr) {
      EXPECT_TRUE(jc->TryBindTupleResidual(residual, lsc + rsc));
    }
    OocHashBuildSink sink(jc, "L27Build");
    EXPECT_SUCCESS(sink.Init(&ctx, 1));
    const Schema& bsc = build_left ? lsc : rsc;
    const std::vector<Row>& brows = build_left ? left_rows : right_rows;
    for (size_t base = 0; base < brows.size(); base += kDefaultVectorSize) {
      DataChunk ch(bsc, kDefaultVectorSize);
      for (size_t i = base;
           i < std::min(brows.size(), base + kDefaultVectorSize); ++i) {
        ch.Append(brows[i]);
      }
      EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, ch));
    }
    EXPECT_SUCCESS(sink.Combine(&ctx));
    EXPECT_SUCCESS(sink.Finalize(&ctx).GetStatus());
    out.tuple_ready = jc->tuple_index_ready;
    out.spilled = jc->spilled;

    const Schema& psc = build_left ? rsc : lsc;
    const std::vector<Row>& prows = build_left ? right_rows : left_rows;
    std::shared_ptr<PipelineSource> probe_src;
    TileArena enc_arena(nullptr, TileArenaBilling::kExternallyAccounted, 65536);
    if (encode_probe_rle && !prows.empty()) {
      // Build a single RLE-encoded key column so ProbeTupleBatch takes the
      // `!zero_copy` grant-tracked `dec_vals` path across window boundaries.
      const uint32_t pn = static_cast<uint32_t>(prows.size());
      std::vector<TileColumnView> cols;
      cols.reserve(psc.ColumnCount());
      for (size_t c = 0; c < psc.ColumnCount(); ++c) {
        if (c == 0) {
          std::vector<int64_t> vals;
          std::vector<uint32_t> ends;
          std::vector<uint8_t> is_null_run;
          for (uint32_t i = 0; i < pn; ++i) {
            const bool n = prows[i][c].IsNull();
            const int64_t v = n ? 0 : prows[i][c].AsInt64();
            if (vals.empty() || is_null_run.back() != static_cast<uint8_t>(n) ||
                (!n && vals.back() != v)) {
              vals.push_back(v);
              is_null_run.push_back(static_cast<uint8_t>(n));
              ends.push_back(i + 1);
            } else {
              ends.back() = i + 1;
            }
          }
          const uint32_t nruns = static_cast<uint32_t>(vals.size());
          auto rv = enc_arena.AllocTypedPadded<int64_t>(nruns, false);
          auto re = enc_arena.AllocTypedPadded<uint32_t>(nruns, false);
          EXPECT_TRUE(rv.HasValue() && re.HasValue());
          std::memcpy(rv.Value(), vals.data(), nruns * sizeof(int64_t));
          std::memcpy(re.Value(), ends.data(), nruns * sizeof(uint32_t));
          uint64_t* nbm = nullptr;
          uint32_t ncnt = 0;
          auto nb_or = enc_arena.AllocNullBitmap(nruns, true);
          EXPECT_TRUE(nb_or.HasValue());
          for (uint32_t ri = 0; ri < nruns; ++ri) {
            if (is_null_run[ri]) {
              tile_detail::SetNullBit(nb_or.Value(), ri);
              ++ncnt;
            }
          }
          if (ncnt > 0) nbm = nb_or.Value();
          TileColumnView col;
          col.logical_type = ValueType::kInt64;
          col.phys_type = PhysType{.kind = PhysTypeKind::kI64};
          col.encoding = TileEncoding::kRle;
          col.phys_rows = pn;
          col.data = rv.Value();
          col.meta.rle.run_count = nruns;
          col.meta.rle.run_ends = re.Value();
          col.null_bm = nbm;
          col.null_count = ncnt;
          cols.push_back(col);
        } else {
          TileColumnWriter::Options wopts;
          wopts.zero_null_bitmap = true;
          auto w_or = TileColumnWriter::BeginFlat(
              enc_arena, ValueType::kInt64,
              PhysType{.kind = PhysTypeKind::kI64}, pn, true, wopts);
          EXPECT_TRUE(w_or.HasValue());
          auto w = std::move(w_or.Value());
          auto* dst = w.DataAs<int64_t>();
          uint32_t ncnt = 0;
          for (uint32_t i = 0; i < pn; ++i) {
            if (prows[i][c].IsNull()) {
              tile_detail::SetNullBit(w.NullBitmap(), i);
              ++ncnt;
            } else {
              dst[i] = prows[i][c].AsInt64();
            }
          }
          cols.push_back(w.Commit(pn, ncnt));
        }
      }
      TileView tile;
      tile.SetColumns(pn, std::move(cols));
      probe_src = std::make_shared<TileVectorSource>(
          std::vector<TileView>{std::move(tile)}, "L27RleProbe");
    } else {
      std::vector<DataChunk> chunks;
      for (size_t base = 0; base < prows.size(); base += kDefaultVectorSize) {
        DataChunk ch(psc, kDefaultVectorSize);
        for (size_t i = base;
             i < std::min(prows.size(), base + kDefaultVectorSize); ++i) {
          ch.Append(prows[i]);
        }
        chunks.push_back(std::move(ch));
      }
      probe_src = MakeTestTileSource(std::move(chunks), "L27Probe");
    }
    OocAdaptiveHashProbeSource src(jc, std::move(probe_src), {}, "L27ProbeOp");
    if (!bind_slots.empty()) {
      EXPECT_TRUE(src.BindOutputColumns(bind_slots,
                                        lsc.ColumnCount() + rsc.ColumnCount()));
    }
    EXPECT_SUCCESS(src.Open(&ctx));
    size_t held = 0;
    if (force_residual_replay) {
      const size_t used = ctx.grant.UsedBytes();
      held = kGrantBytes > used ? kGrantBytes - used : 0;
      EXPECT_TRUE(ctx.grant.TryConsume(held));
    }
    DataChunk chunk;
    for (;;) {
      auto more = TestNextChunk(src, &ctx, &chunk, out_batch_rows);
      EXPECT_TRUE(more.HasValue());
      if (!more.HasValue() || !more.Value()) break;
      for (size_t i = 0; i < chunk.Size(); ++i) {
        const Row r = chunk.RowAt(i);
        std::vector<std::optional<int64_t>> vals;
        vals.reserve(r.Count());
        for (size_t c = 0; c < r.Count(); ++c) {
          vals.push_back(r[c].IsNull()
                             ? std::nullopt
                             : std::optional<int64_t>(r[c].AsInt64()));
        }
        out.rows.insert(std::move(vals));
      }
    }
    if (held > 0) ctx.grant.ReleaseConsumed(held);
    return out;
  };

  auto expected_join = [&](JoinKind kind, const Schema& lsc, const Schema& rsc,
                           const std::vector<slot_t>& lkeys,
                           const std::vector<slot_t>& rkeys,
                           const std::vector<Row>& left_rows,
                           const std::vector<Row>& right_rows,
                           const Expression& residual = nullptr,
                           const std::vector<size_t>& bind_slots = {}) {
    std::multiset<std::vector<std::optional<int64_t>>> want;
    const size_t lw = lsc.ColumnCount();
    const size_t rw = rsc.ColumnCount();
    Schema combined = lsc + rsc;
    auto key_eq = [&](const Row& l, const Row& r) {
      for (size_t k = 0; k < lkeys.size(); ++k) {
        const Value& lv = l[lkeys[k]];
        const Value& rv = r[rkeys[k]];
        if (lv.IsNull() || rv.IsNull() || lv.AsInt64() != rv.AsInt64()) {
          return false;
        }
      }
      return true;
    };
    auto emit_row = [&](const Row* l, const Row* r) {
      auto read_col = [&](size_t slot) -> std::optional<int64_t> {
        const bool is_left = slot < lw;
        const Row* src = is_left ? l : r;
        if (src == nullptr) return std::nullopt;
        const Value& v = (*src)[is_left ? slot : slot - lw];
        return v.IsNull() ? std::nullopt : std::optional<int64_t>(v.AsInt64());
      };
      std::vector<std::optional<int64_t>> out;
      if (!bind_slots.empty()) {
        for (size_t s : bind_slots) out.push_back(read_col(s));
      } else if (kind == JoinKind::kSemi || kind == JoinKind::kAnti) {
        for (size_t s = 0; s < lw; ++s) out.push_back(read_col(s));
      } else {
        for (size_t s = 0; s < lw + rw; ++s) out.push_back(read_col(s));
      }
      want.insert(std::move(out));
    };
    std::vector<bool> r_matched(right_rows.size(), false);
    for (const Row& l : left_rows) {
      bool l_matched = false;
      for (size_t ri = 0; ri < right_rows.size(); ++ri) {
        const Row& r = right_rows[ri];
        if (!key_eq(l, r)) continue;
        if (residual != nullptr) {
          std::vector<Value> vals;
          vals.reserve(lw + rw);
          for (size_t c = 0; c < lw; ++c) vals.push_back(l[c]);
          for (size_t c = 0; c < rw; ++c) vals.push_back(r[c]);
          auto ev = residual->TryEvaluate(Row(std::move(vals)), combined);
          EXPECT_TRUE(ev.HasValue());
          if (!ev.HasValue() || ev.Value().IsNull() ||
              ev.Value().AsInt64() == 0) {
            continue;
          }
        }
        l_matched = true;
        r_matched[ri] = true;
        if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter ||
            kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter) {
          emit_row(&l, &r);
        }
      }
      if (kind == JoinKind::kSemi && l_matched) emit_row(&l, nullptr);
      if (kind == JoinKind::kAnti && !l_matched) emit_row(&l, nullptr);
      if ((kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter) &&
          !l_matched) {
        emit_row(&l, nullptr);
      }
    }
    if (kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter) {
      for (size_t ri = 0; ri < right_rows.size(); ++ri) {
        if (!r_matched[ri]) emit_row(nullptr, &right_rows[ri]);
      }
    }
    return want;
  };

  const Schema lsc(
      "l", {Column("lk0", ValueType::kInt64), Column("lk1", ValueType::kInt64),
            Column("lv", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("rk0", ValueType::kInt64), Column("rk1", ValueType::kInt64),
            Column("rv", ValueType::kInt64)});
  std::vector<Row> build_rows;
  for (int64_t i = 0; i < 180; ++i) {
    // Includes NULL keys, unmatched build rows (key0 >= 40), and 1:N dups.
    const Value k0 = (i % 19 == 0) ? Value() : Value(i % 45);
    const Value k1 = (i % 23 == 0) ? Value() : Value(i % 3);
    build_rows.emplace_back(std::vector<Value>{k0, k1, Value(i)});
  }
  const Expression residual = BinaryExpressionExp(
      ColumnValueExp("lv"), BinaryOperation::kLessThan, ColumnValueExp("rv"));

  // Probe row counts crossing old/new kCompWin boundaries (128 and 256).
  for (const size_t pcount : {size_t{127}, size_t{128}, size_t{255},
                              size_t{256}, size_t{257}, size_t{1024}}) {
    std::vector<Row> probe_rows;
    probe_rows.reserve(pcount);
    for (size_t i = 0; i < pcount; ++i) {
      const int64_t v = static_cast<int64_t>(i);
      const Value k0 = (v % 17 == 5) ? Value() : Value(v % 40);
      const Value k1 = (v % 29 == 3) ? Value() : Value(v % 3);
      probe_rows.emplace_back(std::vector<Value>{k0, k1, Value(10000 + v)});
    }
    const size_t batch = (pcount == 257) ? 13 : 1024;
    for (const JoinKind kind :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSemi,
          JoinKind::kAnti, JoinKind::kRightOuter, JoinKind::kFullOuter}) {
      SCOPED_TRACE("pcount=" + std::to_string(pcount) +
                   " kind=" + std::to_string(static_cast<int>(kind)));
      const auto want =
          expected_join(kind, lsc, rsc, {0, 1}, {0, 1}, probe_rows, build_rows);
      const auto got = run_tuple_join(kind, lsc, rsc, {0, 1}, {0, 1}, false,
                                      probe_rows, build_rows, batch);
      ASSERT_TRUE(got.tuple_ready);
      ASSERT_FALSE(got.spilled);
      EXPECT_EQ(got.rows, want);
    }
    // Non-zero-copy RLE probe column exercising grant-tracked `dec_vals`.
    {
      SCOPED_TRACE("rle pcount=" + std::to_string(pcount));
      const auto want = expected_join(JoinKind::kInner, lsc, rsc, {0, 1},
                                      {0, 1}, probe_rows, build_rows);
      const auto got =
          run_tuple_join(JoinKind::kInner, lsc, rsc, {0, 1}, {0, 1}, false,
                         probe_rows, build_rows, batch, nullptr, {},
                         /*encode_probe_rle=*/true);
      ASSERT_TRUE(got.tuple_ready);
      EXPECT_EQ(got.rows, want);
    }
  }

  // Residual predicate (both normal stage and forced low-credit replay), plus
  // single-side output layouts (probe-only and build-only) in GatherTuplePairs.
  std::vector<Row> probe_260;
  for (int64_t i = 0; i < 260; ++i) {
    probe_260.emplace_back(std::vector<Value>{
        (i % 13 == 0) ? Value() : Value(i % 40),
        (i % 11 == 0) ? Value() : Value(i % 3), Value(i % 200)});
  }
  {
    const auto want = expected_join(JoinKind::kInner, lsc, rsc, {0, 1}, {0, 1},
                                    probe_260, build_rows, residual);
    const auto got = run_tuple_join(JoinKind::kInner, lsc, rsc, {0, 1}, {0, 1},
                                    false, probe_260, build_rows, 19, residual);
    const auto replay =
        run_tuple_join(JoinKind::kInner, lsc, rsc, {0, 1}, {0, 1}, false,
                       probe_260, build_rows, 19, residual, {}, false, true);
    ASSERT_TRUE(got.tuple_ready && replay.tuple_ready);
    EXPECT_EQ(got.rows, want);
    EXPECT_EQ(replay.rows, want);
  }
  for (const bool build_left : {false, true}) {
    for (const std::vector<size_t>& slots :
         {std::vector<size_t>{2}, std::vector<size_t>{5}}) {
      SCOPED_TRACE("build_left=" + std::to_string(build_left) +
                   " slot=" + std::to_string(slots[0]));
      const auto want =
          expected_join(JoinKind::kInner, lsc, rsc, {0, 1}, {0, 1}, probe_260,
                        build_rows, nullptr, slots);
      const auto got =
          run_tuple_join(JoinKind::kInner, lsc, rsc, {0, 1}, {0, 1}, build_left,
                         probe_260, build_rows, 1024, nullptr, slots);
      ASSERT_TRUE(got.tuple_ready);
      EXPECT_EQ(got.rows, want);
    }
  }

  // 3-key composite (kTupleMultiInt64) crossing 256 with cont_n == 0 and > 0.
  const Schema lsc3(
      "l3",
      {Column("lk0", ValueType::kInt64), Column("lk1", ValueType::kInt64),
       Column("lk2", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rsc3(
      "r3",
      {Column("rk0", ValueType::kInt64), Column("rk1", ValueType::kInt64),
       Column("rk2", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  std::vector<Row> build3, probe3;
  for (int64_t i = 0; i < 300; ++i) {
    build3.emplace_back(std::vector<Value>{Value(i % 100), Value(i % 3),
                                           Value(i % 2), Value(i)});
  }
  for (int64_t i = 0; i < 257; ++i) {
    probe3.emplace_back(
        std::vector<Value>{(i % 31 == 0) ? Value() : Value(i % 110),
                           Value(i % 3), Value(i % 2), Value(5000 + i)});
  }
  const auto want3 = expected_join(JoinKind::kLeftOuter, lsc3, rsc3, {0, 1, 2},
                                   {0, 1, 2}, probe3, build3);
  const auto got3 = run_tuple_join(JoinKind::kLeftOuter, lsc3, rsc3, {0, 1, 2},
                                   {0, 1, 2}, false, probe3, build3, 1024);
  ASSERT_TRUE(got3.tuple_ready);
  EXPECT_EQ(got3.rows, want3);
}

// R19-3 Grace payload separation helpers: the probe side is keyed on `lk`,
// the build side on `rk`; the reference is an independent nested loop.
std::string GraceCanonValue(const Value& v) {
  if (v.IsNull()) return "N";
  switch (v.type) {
    case ValueType::kInt64:
      return "i" + std::to_string(v.AsInt64());
    case ValueType::kDouble:
      return "d" + std::to_string(std::bit_cast<uint64_t>(v.AsDouble()));
    case ValueType::kVarChar:
      return "s" + v.AsString();
    default: {
      std::ostringstream o;
      o << "t" << static_cast<int>(v.type) << ":" << v;
      return o.str();
    }
  }
}

std::string GraceCanonRow(const Row& r) {
  std::string s;
  for (size_t i = 0; i < r.Count(); ++i) {
    s += GraceCanonValue(r[i]);
    s += '|';
  }
  return s;
}

struct GracePayloadRun {
  Status status{Status::kSuccess};
  std::vector<std::string> rows;
  uint64_t spill_bytes{0};
  uint64_t side_segments{0};
  uint64_t side_rows{0};
  uint64_t side_chunks{0};
  uint64_t gathered_rows{0};
  uint64_t chunk_reads{0};
  uint32_t max_depth{0};
  size_t grant_used_after{0};
  uint64_t live_segments_after{0};
};

struct GracePayloadJoinArgs {
  const Schema* left_schema{nullptr};
  const Schema* right_schema{nullptr};
  const std::vector<Row>* left_rows{nullptr};
  const std::vector<Row>* right_rows{nullptr};
  JoinKind kind{JoinKind::kInner};
  bool build_left{false};
  bool null_safe{false};
  size_t grant_bytes{size_t{4} << 20};
  size_t op_budget{size_t{64} << 10};
  Expression residual{};
  uint64_t io_fail_countdown{0};
  size_t stop_after_tiles{std::numeric_limits<size_t>::max()};
  std::vector<size_t> output_slots{};
  size_t parallel_workers{1};
};

GracePayloadRun RunGracePayloadJoin(const GracePayloadJoinArgs& a) {
  GracePayloadRun run;
  const TestKnobsGuard knobs(a.op_budget);
  OocHashJoinSpec spec;
  spec.left_schema = *a.left_schema;
  spec.right_schema = *a.right_schema;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.kind = a.kind;
  spec.key_null_safe = {a.null_safe};
  spec.build_left = a.build_left;
  if (a.residual) {
    spec.residual_predicate = a.residual;
    spec.residual_schema = *a.left_schema + *a.right_schema;
  }
  auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
  QueryMemoryCoordinator coord;
  auto grant = coord.AcquireGrant(a.grant_bytes);
  if (!grant.HasValue()) {
    run.status = grant.GetStatus();
    return run;
  }
  PipelineContext ctx(nullptr, grant.MoveValue(),
                      std::max<size_t>(1, a.parallel_workers));
  auto chunks_of = [](const Schema& sc, const std::vector<Row>& rows) {
    std::vector<DataChunk> out;
    for (size_t i = 0; i < rows.size(); i += 512) {
      DataChunk chunk(sc, 512);
      for (size_t j = i; j < std::min(rows.size(), i + 512); ++j) {
        chunk.Append(rows[j]);
      }
      out.push_back(std::move(chunk));
    }
    return out;
  };
  const Schema& bsc = a.build_left ? *a.left_schema : *a.right_schema;
  const Schema& psc = a.build_left ? *a.right_schema : *a.left_schema;
  const auto& brows = a.build_left ? *a.left_rows : *a.right_rows;
  const auto& prows = a.build_left ? *a.right_rows : *a.left_rows;
  {
    OocHashBuildSink build(jc, "GraceSideBuild");
    run.status = build.Init(&ctx, 1);
    for (const DataChunk& c : chunks_of(bsc, brows)) {
      if (!run.status.ok()) break;
      run.status = TestConsumeChunk(build, &ctx, 0, c);
    }
    if (run.status.ok()) run.status = build.OnSpillRequested(&ctx);
    if (run.status.ok()) run.status = build.Finalize(&ctx).GetStatus();
    if (run.status.ok() && !jc->spilled) run.status = Status::kNotExists;
    if (run.status.ok()) {
      auto& budget = ProcessMemoryBudget::Global();
      budget.SetTestSpillIoFailCountdown(a.io_fail_countdown);
      const ScopeExit reset_io(
          [&]() noexcept { budget.SetTestSpillIoFailCountdown(0); });
      auto probe_src = MakeTestTileSource(chunks_of(psc, prows), "GraceProbe");
      OocAdaptiveHashProbeSource probe(jc, probe_src, {}, "GraceSideJoin");
      if (!a.output_slots.empty() &&
          !probe.BindOutputColumns(
              a.output_slots,
              a.left_schema->ColumnCount() + a.right_schema->ColumnCount())) {
        run.status = Status::kInvalidArgument;
      }
      if (run.status.ok() && a.parallel_workers > 1) {
        run.status = probe.OpenParallel(&ctx, a.parallel_workers);
        if (run.status.ok() && !probe.HasParallelWorkers()) {
          run.status = Status::kNotExists;
        }
        std::vector<std::vector<std::string>> per(a.parallel_workers);
        std::vector<Status> worker_status(a.parallel_workers, Status::kSuccess);
        if (run.status.ok()) {
          run.status = RunParallelTasks(a.parallel_workers, [&](size_t w) {
            DataChunk wout;
            for (;;) {
              auto more = TestNextChunkParallel(probe, &ctx, w, &wout, 256);
              if (!more.HasValue()) {
                worker_status[w] = more.GetStatus();
                break;
              }
              if (!more.Value()) break;
              for (size_t r = 0; r < wout.Size(); ++r) {
                per[w].push_back(GraceCanonRow(wout.RowAt(r)));
              }
            }
          });
        }
        for (size_t w = 0; w < a.parallel_workers; ++w) {
          if (run.status.ok() && !worker_status[w].ok()) {
            run.status = worker_status[w];
          }
          run.rows.insert(run.rows.end(), per[w].begin(), per[w].end());
        }
      } else if (run.status.ok()) {
        run.status = probe.Open(&ctx);
      }
      DataChunk out;
      for (size_t tiles = 0; run.status.ok() && a.parallel_workers <= 1 &&
                             tiles < a.stop_after_tiles;
           ++tiles) {
        auto more = TestNextChunk(probe, &ctx, &out, 256);
        if (!more.HasValue()) {
          run.status = more.GetStatus();
          break;
        }
        if (!more.Value()) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          run.rows.push_back(GraceCanonRow(out.RowAt(r)));
        }
      }
    }
  }
  std::ranges::sort(run.rows);
  const auto& gp = jc->grace_payload;
  run.spill_bytes = ctx.spill_store.Stats().bytes_written;
  run.side_segments = gp.side_segments.load();
  run.side_rows = gp.side_rows.load();
  run.side_chunks = gp.side_chunks.load();
  run.gathered_rows = gp.gathered_rows.load();
  run.chunk_reads = gp.chunk_reads.load();
  run.max_depth = gp.max_depth.load();
  jc.reset();
  run.grant_used_after = ctx.grant.UsedBytes();
  run.live_segments_after = ctx.spill_store.Stats().live_segments;
  return run;
}

// Independent nested-loop reference over (left ++ right) output rows.
std::vector<std::string> GraceReferenceJoin(
    JoinKind kind, const std::vector<Row>& left, const std::vector<Row>& right,
    const std::function<bool(const Row&, const Row&)>& residual,
    size_t left_width, size_t right_width, bool null_safe = false,
    const std::vector<size_t>* slots = nullptr) {
  std::vector<std::string> out;
  auto canon = [&](const Row& joined) {
    if (slots == nullptr) return GraceCanonRow(joined);
    std::vector<Value> vals;
    for (const size_t c : *slots) vals.push_back(joined[c]);
    return GraceCanonRow(Row(std::move(vals)));
  };
  std::vector<uint8_t> right_hit(right.size(), 0);
  const Row null_left = Row(std::vector<Value>(left_width));
  const Row null_right = Row(std::vector<Value>(right_width));
  std::unordered_map<int64_t, std::vector<size_t>> by_key;
  std::vector<size_t> null_keys;
  for (size_t j = 0; j < right.size(); ++j) {
    if (!right[j][0].IsNull()) {
      by_key[right[j][0].AsInt64()].push_back(j);
    } else if (null_safe) {
      null_keys.push_back(j);
    }
  }
  const std::vector<size_t> none;
  for (const Row& l : left) {
    bool hit = false;
    const auto it = l[0].IsNull() ? by_key.end() : by_key.find(l[0].AsInt64());
    const std::vector<size_t>& cands =
        l[0].IsNull() ? null_keys : (it == by_key.end() ? none : it->second);
    for (const size_t j : cands) {
      const Row& r = right[j];
      if (residual && !residual(l, r)) {
        continue;
      }
      hit = true;
      right_hit[j] = 1;
      out.push_back(canon(l + r));
    }
    if (!hit &&
        (kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter)) {
      out.push_back(canon(l + null_right));
    }
  }
  if (kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter) {
    for (size_t j = 0; j < right.size(); ++j) {
      if (right_hit[j] == 0) out.push_back(canon(null_left + right[j]));
    }
  }
  std::ranges::sort(out);
  return out;
}

struct GracePayloadData {
  Schema left_schema{
      "l",
      {Column("lk", ValueType::kInt64), Column("l_id", ValueType::kInt64),
       Column("l_txt", ValueType::kVarChar)}};
  Schema right_schema{
      "r",
      {Column("rk", ValueType::kInt64), Column("p_wide", ValueType::kVarChar),
       Column("p_int", ValueType::kInt64), Column("p_dbl", ValueType::kDouble),
       Column("p_res", ValueType::kInt64)}};
  std::vector<Row> left;
  std::vector<Row> right;
};

// Build keys 0..keys-1 with 1:N duplicates (every 7th key x3), NULL keys,
// NULL payloads and unmatched rows on both sides.
GracePayloadData MakeGracePayloadData(int64_t keys, bool null_wide) {
  GracePayloadData d;
  for (int64_t k = 0; k < keys; ++k) {
    const int64_t copies = (k % 7 == 0) ? 3 : 1;
    for (int64_t c = 0; c < copies; ++c) {
      const int64_t id = (k * 4) + c;
      const bool nul = null_wide && id % 11 == 0;
      d.right.push_back(
          Row({Value(k),
               nul ? Value()
                   : Value(std::string(96 + static_cast<size_t>(id % 64),
                                       static_cast<char>('a' + (id % 26))) +
                           std::to_string(id)),
               id % 13 == 0 ? Value() : Value(id * 3),
               id % 17 == 0 ? Value() : Value(static_cast<double>(id) / 8.0),
               Value(id % 40)}));
    }
  }
  for (int64_t i = 0; i < 64; ++i) {
    d.right.push_back(
        Row({i % 2 == 0 ? Value() : Value(keys + 1000 + i),
             Value(std::string(120, 'u')), Value(i), Value(0.5), Value(i)}));
  }
  const int64_t probe_rows = keys + (keys / 2);
  for (int64_t i = 0; i < probe_rows; ++i) {
    const int64_t k = (i * 7919) % (keys + (keys / 3));
    d.left.push_back(Row({i % 29 == 0 ? Value() : Value(k), Value(i),
                          Value("p" + std::to_string(i))}));
  }
  return d;
}

TEST(PipelineP3bTest, GracePayloadSeparationOuterJoinsParityAndSpillReduction) {
  const GracePayloadData d = MakeGracePayloadData(6000, /*null_wide=*/true);
  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                              JoinKind::kRightOuter, JoinKind::kFullOuter}) {
    for (const bool build_left : {false, true}) {
      SCOPED_TRACE(std::string("kind=") +
                   std::to_string(static_cast<int>(kind)) +
                   (build_left ? " build_left" : " build_right"));
      // Wide payload on the build side: swap roles when building left so the
      // separated side always carries the VARCHAR/INT64/DOUBLE payload.
      const bool swap = build_left;
      const Schema& ls = swap ? d.right_schema : d.left_schema;
      const Schema& rs = swap ? d.left_schema : d.right_schema;
      const auto& lr = swap ? d.right : d.left;
      const auto& rr = swap ? d.left : d.right;
      const JoinKind run_kind = kind;

      const GracePayloadRun got =
          RunGracePayloadJoin({.left_schema = &ls,
                               .right_schema = &rs,
                               .left_rows = &lr,
                               .right_rows = &rr,
                               .kind = run_kind,
                               .build_left = build_left});
      const auto want = GraceReferenceJoin(run_kind, lr, rr, {},
                                           ls.ColumnCount(), rs.ColumnCount());

      ASSERT_EQ(got.status, Status::kSuccess);
      EXPECT_EQ(got.rows, want);
      EXPECT_GT(got.side_segments, 0U);
      EXPECT_GT(got.side_rows, 0U);
      EXPECT_GT(got.gathered_rows, 0U);
      // Every side chunk is read once: the root payload fits the cache.
      EXPECT_GT(got.chunk_reads, 0U);
      EXPECT_LE(got.chunk_reads, got.side_chunks);
      // Depth-1 narrow partitions still exceed the 64 KiB budget and are
      // re-partitioned again without re-spilling the payload.
      EXPECT_GE(got.max_depth, 2U);
      EXPECT_EQ(got.grant_used_after, 0U);
      EXPECT_EQ(got.live_segments_after, 0U);
    }
  }

  // Same rows, but a residual that is TRUE for every key match touches every
  // build column, so nothing is deferred and depth >= 1 partitions re-spill
  // the full payload.
  const GracePayloadData nn = MakeGracePayloadData(6000, /*null_wide=*/false);
  using enum BinaryOperation;
  auto self_eq = [](const char* c) {
    return BinaryExpressionExp(ColumnValueExp(c), kEquals, ColumnValueExp(c));
  };
  Expression all_cols = self_eq("rk");
  for (const char* c : {"p_wide", "p_int", "p_dbl", "p_res"}) {
    all_cols = BinaryExpressionExp(all_cols, kOr, self_eq(c));
  }
  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kFullOuter}) {
    SCOPED_TRACE(std::to_string(static_cast<int>(kind)));
    const GracePayloadRun separated =
        RunGracePayloadJoin({.left_schema = &nn.left_schema,
                             .right_schema = &nn.right_schema,
                             .left_rows = &nn.left,
                             .right_rows = &nn.right,
                             .kind = kind});
    const GracePayloadRun full_width =
        RunGracePayloadJoin({.left_schema = &nn.left_schema,
                             .right_schema = &nn.right_schema,
                             .left_rows = &nn.left,
                             .right_rows = &nn.right,
                             .kind = kind,
                             .residual = all_cols});

    ASSERT_EQ(separated.status, Status::kSuccess);
    ASSERT_EQ(full_width.status, Status::kSuccess);
    EXPECT_EQ(separated.rows, full_width.rows);
    EXPECT_EQ(separated.rows,
              GraceReferenceJoin(kind, nn.left, nn.right, {},
                                 nn.left_schema.ColumnCount(),
                                 nn.right_schema.ColumnCount()));
    EXPECT_GT(separated.side_segments, 0U);
    EXPECT_EQ(full_width.side_segments, 0U);
    EXPECT_LT(separated.spill_bytes, full_width.spill_bytes);
  }
}

TEST(PipelineP3bTest, GracePayloadSeparationGatesOffWhenSideExceedsCache) {
  // Root buckets far larger than half the grant would make the row-id gather
  // thrash the side chunk cache, so those keep the full-width recursion.
  const GracePayloadData d = MakeGracePayloadData(24000, /*null_wide=*/true);
  const GracePayloadRun got =
      RunGracePayloadJoin({.left_schema = &d.left_schema,
                           .right_schema = &d.right_schema,
                           .left_rows = &d.left,
                           .right_rows = &d.right,
                           .kind = JoinKind::kFullOuter,
                           .grant_bytes = size_t{1} << 20});

  ASSERT_EQ(got.status, Status::kSuccess);
  EXPECT_EQ(got.rows, GraceReferenceJoin(JoinKind::kFullOuter, d.left, d.right,
                                         {}, d.left_schema.ColumnCount(),
                                         d.right_schema.ColumnCount()));
  EXPECT_EQ(got.side_segments, 0U);
  EXPECT_EQ(got.chunk_reads, 0U);
  EXPECT_EQ(got.grant_used_after, 0U);
  EXPECT_EQ(got.live_segments_after, 0U);

  // When the join output never reads a deferred column (it projects `l_id`,
  // `l_txt`, `rk`), nothing is gathered and the cache bound does not apply.
  const std::vector<size_t> slots = {1, 2, 3};
  const GracePayloadRun dropped =
      RunGracePayloadJoin({.left_schema = &d.left_schema,
                           .right_schema = &d.right_schema,
                           .left_rows = &d.left,
                           .right_rows = &d.right,
                           .kind = JoinKind::kFullOuter,
                           .grant_bytes = size_t{1} << 20,
                           .output_slots = slots});

  ASSERT_EQ(dropped.status, Status::kSuccess);
  EXPECT_EQ(dropped.rows,
            GraceReferenceJoin(JoinKind::kFullOuter, d.left, d.right, {},
                               d.left_schema.ColumnCount(),
                               d.right_schema.ColumnCount(),
                               /*null_safe=*/false, &slots));
  EXPECT_GT(dropped.side_segments, 0U);
  EXPECT_EQ(dropped.gathered_rows, 0U);
  EXPECT_EQ(dropped.chunk_reads, 0U);
  EXPECT_LT(dropped.spill_bytes, got.spill_bytes);
  EXPECT_EQ(dropped.grant_used_after, 0U);
  EXPECT_EQ(dropped.live_segments_after, 0U);
}

TEST(PipelineP3bTest, GracePayloadResidualColumnStaysInNarrowPartition) {
  const GracePayloadData d = MakeGracePayloadData(6000, /*null_wide=*/true);
  using enum BinaryOperation;
  // `p_res` is evaluated before the payload exists; `p_wide` stays deferred
  // and is gathered only for rows that pass the residual.
  const Expression residual = BinaryExpressionExp(
      ColumnValueExp("p_res"), kGreaterThan, ConstantValueExp(Value(25)));
  auto ref_residual = [](const Row& l, const Row& r) {
    (void)l;
    return !r[4].IsNull() && r[4].AsInt64() > 25;
  };
  for (const JoinKind kind :
       {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kFullOuter}) {
    SCOPED_TRACE(std::to_string(static_cast<int>(kind)));
    const GracePayloadRun got =
        RunGracePayloadJoin({.left_schema = &d.left_schema,
                             .right_schema = &d.right_schema,
                             .left_rows = &d.left,
                             .right_rows = &d.right,
                             .kind = kind,
                             .residual = residual});
    const auto want = GraceReferenceJoin(kind, d.left, d.right, ref_residual,
                                         d.left_schema.ColumnCount(),
                                         d.right_schema.ColumnCount());
    const auto inner = GraceReferenceJoin(
        JoinKind::kInner, d.left, d.right, ref_residual,
        d.left_schema.ColumnCount(), d.right_schema.ColumnCount());
    const auto left_outer = GraceReferenceJoin(
        JoinKind::kLeftOuter, d.left, d.right, ref_residual,
        d.left_schema.ColumnCount(), d.right_schema.ColumnCount());
    // Gathered rows = matched pairs + (FULL only) unmatched build rows.
    const size_t unmatched_build =
        kind == JoinKind::kFullOuter ? want.size() - left_outer.size() : 0U;

    ASSERT_EQ(got.status, Status::kSuccess);
    EXPECT_EQ(got.rows, want);
    EXPECT_GT(got.side_segments, 0U);
    EXPECT_GT(unmatched_build + inner.size(), 0U);
    EXPECT_EQ(got.gathered_rows, inner.size() + unmatched_build);
    EXPECT_EQ(got.grant_used_after, 0U);
    EXPECT_EQ(got.live_segments_after, 0U);
  }
  // `IS NOT DISTINCT FROM`: NULL build keys match NULL probe keys and still
  // gather their deferred payload.
  for (const bool build_left : {false, true}) {
    SCOPED_TRACE(build_left ? "null_safe build_left" : "null_safe");
    const GracePayloadRun got =
        RunGracePayloadJoin({.left_schema = &d.left_schema,
                             .right_schema = &d.right_schema,
                             .left_rows = &d.left,
                             .right_rows = &d.right,
                             .kind = JoinKind::kFullOuter,
                             .build_left = build_left,
                             .null_safe = true,
                             .residual = residual});

    ASSERT_EQ(got.status, Status::kSuccess);
    EXPECT_EQ(got.rows,
              GraceReferenceJoin(JoinKind::kFullOuter, d.left, d.right,
                                 ref_residual, d.left_schema.ColumnCount(),
                                 d.right_schema.ColumnCount(),
                                 /*null_safe=*/true));
    if (!build_left) EXPECT_GT(got.side_segments, 0U);
    EXPECT_EQ(got.grant_used_after, 0U);
    EXPECT_EQ(got.live_segments_after, 0U);
  }
}

TEST(PipelineP3bTest, GracePayloadSeparationSkipsKeyOnlyAndExistenceJoins) {
  const GracePayloadData d = MakeGracePayloadData(6000, /*null_wide=*/true);
  for (const JoinKind kind : {JoinKind::kSemi, JoinKind::kAnti}) {
    SCOPED_TRACE(std::to_string(static_cast<int>(kind)));
    const GracePayloadRun got =
        RunGracePayloadJoin({.left_schema = &d.left_schema,
                             .right_schema = &d.right_schema,
                             .left_rows = &d.left,
                             .right_rows = &d.right,
                             .kind = kind});
    std::vector<std::string> want;
    for (const Row& l : d.left) {
      const bool hit =
          !l[0].IsNull() && std::ranges::any_of(d.right, [&](const Row& r) {
            return !r[0].IsNull() && r[0].AsInt64() == l[0].AsInt64();
          });
      if (hit == (kind == JoinKind::kSemi)) want.push_back(GraceCanonRow(l));
    }
    std::ranges::sort(want);

    ASSERT_EQ(got.status, Status::kSuccess);
    EXPECT_EQ(got.rows, want);
    EXPECT_EQ(got.side_segments, 0U);
    EXPECT_EQ(got.gathered_rows, 0U);
    EXPECT_EQ(got.live_segments_after, 0U);
  }
  // Key plus one narrow column: nothing worth separating.
  const Schema narrow_sc("r", {Column("rk", ValueType::kInt64),
                               Column("p_int", ValueType::kInt64)});
  std::vector<Row> narrow;
  for (const Row& r : d.right) narrow.push_back(Row({r[0], r[2]}));
  const GracePayloadRun key_only =
      RunGracePayloadJoin({.left_schema = &d.left_schema,
                           .right_schema = &narrow_sc,
                           .left_rows = &d.left,
                           .right_rows = &narrow,
                           .kind = JoinKind::kInner,
                           .grant_bytes = size_t{128} << 10});

  ASSERT_EQ(key_only.status, Status::kSuccess);
  EXPECT_EQ(key_only.rows,
            GraceReferenceJoin(JoinKind::kInner, d.left, narrow, {},
                               d.left_schema.ColumnCount(), 2));
  EXPECT_EQ(key_only.side_segments, 0U);
}

TEST(PipelineP3bTest, GracePayloadSingleProjectionAndParallelWorkers) {
  const GracePayloadData d = MakeGracePayloadData(6000, /*null_wide=*/true);
  const size_t lw = d.left_schema.ColumnCount();
  const size_t rw = d.right_schema.ColumnCount();
  // SINGLE (right-built): unique build keys gather like LEFT; a duplicate
  // build key still raises the single-row error and cleans up.
  std::vector<Row> unique_right;
  std::unordered_set<int64_t> seen;
  for (const Row& r : d.right) {
    if (r[0].IsNull() || seen.insert(r[0].AsInt64()).second) {
      unique_right.push_back(r);
    }
  }
  const GracePayloadRun single =
      RunGracePayloadJoin({.left_schema = &d.left_schema,
                           .right_schema = &d.right_schema,
                           .left_rows = &d.left,
                           .right_rows = &unique_right,
                           .kind = JoinKind::kSingle});
  const GracePayloadRun single_dup =
      RunGracePayloadJoin({.left_schema = &d.left_schema,
                           .right_schema = &d.right_schema,
                           .left_rows = &d.left,
                           .right_rows = &d.right,
                           .kind = JoinKind::kSingle});

  ASSERT_EQ(single.status, Status::kSuccess);
  EXPECT_EQ(single.rows, GraceReferenceJoin(JoinKind::kLeftOuter, d.left,
                                            unique_right, {}, lw, rw));
  EXPECT_GT(single.side_segments, 0U);
  EXPECT_GT(single.gathered_rows, 0U);
  EXPECT_EQ(single_dup.status, Status::kInvalidArgument);
  for (const GracePayloadRun* r : {&single, &single_dup}) {
    EXPECT_EQ(r->grant_used_after, 0U);
    EXPECT_EQ(r->live_segments_after, 0U);
  }

  // Reordered and duplicated output slots over both sides.
  const std::vector<size_t> slots = {4, 0, 4, 6, 1, 3};
  for (const bool build_left : {false, true}) {
    SCOPED_TRACE(build_left ? "slots build_left" : "slots");
    const GracePayloadRun got =
        RunGracePayloadJoin({.left_schema = &d.left_schema,
                             .right_schema = &d.right_schema,
                             .left_rows = &d.left,
                             .right_rows = &d.right,
                             .kind = JoinKind::kFullOuter,
                             .build_left = build_left,
                             .output_slots = slots});

    ASSERT_EQ(got.status, Status::kSuccess);
    EXPECT_EQ(got.rows,
              GraceReferenceJoin(JoinKind::kFullOuter, d.left, d.right, {}, lw,
                                 rw, /*null_safe=*/false, &slots));
    if (!build_left) EXPECT_GT(got.gathered_rows, 0U);
    EXPECT_EQ(got.grant_used_after, 0U);
    EXPECT_EQ(got.live_segments_after, 0U);
  }

  // Parallel Grace: each worker owns its root pairs and their side segments.
  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kRightOuter}) {
    for (const size_t workers : {size_t{2}, size_t{4}}) {
      SCOPED_TRACE(std::to_string(static_cast<int>(kind)) +
                   " workers=" + std::to_string(workers));
      const GracePayloadRun got =
          RunGracePayloadJoin({.left_schema = &d.left_schema,
                               .right_schema = &d.right_schema,
                               .left_rows = &d.left,
                               .right_rows = &d.right,
                               .kind = kind,
                               .grant_bytes = size_t{8} << 20,
                               .parallel_workers = workers});

      ASSERT_EQ(got.status, Status::kSuccess);
      EXPECT_EQ(got.rows,
                GraceReferenceJoin(kind, d.left, d.right, {}, lw, rw));
      EXPECT_GT(got.side_segments, 0U);
      EXPECT_EQ(got.grant_used_after, 0U);
      EXPECT_EQ(got.live_segments_after, 0U);
    }
  }
}

TEST(PipelineP3bTest, GracePayloadSeparationFaultsAndEarlyStopCleanUp) {
  const GracePayloadData d = MakeGracePayloadData(6000, /*null_wide=*/true);
  const auto want = GraceReferenceJoin(JoinKind::kFullOuter, d.left, d.right,
                                       {}, d.left_schema.ColumnCount(),
                                       d.right_schema.ColumnCount());
  size_t failures = 0;
  size_t successes = 0;
  for (uint64_t countdown = 1; countdown <= 400; countdown += 3) {
    SCOPED_TRACE(countdown);
    const GracePayloadRun got =
        RunGracePayloadJoin({.left_schema = &d.left_schema,
                             .right_schema = &d.right_schema,
                             .left_rows = &d.left,
                             .right_rows = &d.right,
                             .kind = JoinKind::kFullOuter,
                             .io_fail_countdown = countdown});

    if (got.status.ok()) {
      ++successes;
      EXPECT_EQ(got.rows, want);
    } else {
      ++failures;
      EXPECT_EQ(got.status, Status::kIOError);
    }
    EXPECT_EQ(got.grant_used_after, 0U);
    EXPECT_EQ(got.live_segments_after, 0U);
  }
  EXPECT_GT(failures, 0U);

  const GracePayloadRun stopped =
      RunGracePayloadJoin({.left_schema = &d.left_schema,
                           .right_schema = &d.right_schema,
                           .left_rows = &d.left,
                           .right_rows = &d.right,
                           .kind = JoinKind::kInner,
                           .stop_after_tiles = 3});
  ASSERT_EQ(stopped.status, Status::kSuccess);
  EXPECT_GT(stopped.rows.size(), 0U);
  EXPECT_LT(stopped.rows.size(), want.size());
  EXPECT_GT(stopped.side_segments, 0U);
  EXPECT_EQ(stopped.grant_used_after, 0U);
  EXPECT_EQ(stopped.live_segments_after, 0U);

  const GracePayloadRun starved =
      RunGracePayloadJoin({.left_schema = &d.left_schema,
                           .right_schema = &d.right_schema,
                           .left_rows = &d.left,
                           .right_rows = &d.right,
                           .kind = JoinKind::kRightOuter,
                           .grant_bytes = size_t{48} << 10});
  if (starved.status.ok()) {
    EXPECT_EQ(starved.rows,
              GraceReferenceJoin(JoinKind::kRightOuter, d.left, d.right, {},
                                 d.left_schema.ColumnCount(),
                                 d.right_schema.ColumnCount()));
  } else {
    EXPECT_TRUE(starved.status == Status::kMemoryLimitExceeded ||
                starved.status == Status::kTooBigData ||
                starved.status == Status::kNotExists)
        << starved.status;
  }
  EXPECT_EQ(starved.grant_used_after, 0U);
  EXPECT_EQ(starved.live_segments_after, 0U);
}

TEST(PipelineP3bTest, OocSinksGrowFromReclaimedColumnarInsteadOfSpilling) {
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&] {
    budget.ResetTestKnobs();
    budget.ResetForTest(ProcessMemoryBudget::kDefaultLimitBytes);
  });

  // Helper that fills kColumnar near the soft limit with a reclaimable cache
  // while keeping a kHigh reserve untouched, then runs `run_fn`.
  auto with_reclaimable_columnar = [&](bool always_spill, auto&& run_fn) {
    budget.ResetTestKnobs();
    budget.ResetForTest(size_t{32} << 20, size_t{8} << 20, size_t{32} << 20,
                        /*check_rss_pressure=*/false);
    budget.SetPoolFloorsForTest(0, 0, 0, 0);
    budget.SetTestAlwaysSpill(always_spill);
    const size_t high_bytes = size_t{1} << 20;
    ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kColumnar, high_bytes, true,
                                  MemoryReservePriority::kHigh));
    const ScopeExit rel_high([&] {
      budget.Release(MemoryPoolKind::kColumnar, high_bytes,
                     MemoryReservePriority::kHigh);
    });
    const size_t init_grant = size_t{128} << 10;
    const size_t col_room = budget.ReserveHeadroom(
        MemoryPoolKind::kColumnar, MemoryReservePriority::kNormal);
    const size_t col_fill = col_room > (init_grant + (size_t{64} << 10))
                                ? (col_room - init_grant - (size_t{64} << 10))
                                : 0;
    ASSERT_GT(col_fill, size_t{4} << 20);
    auto col_held = std::make_shared<std::atomic<size_t>>(col_fill);
    ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kColumnar, col_fill, true,
                                  MemoryReservePriority::kNormal));
    const ScopeExit rel_col([&] {
      const size_t rem = col_held->exchange(0, std::memory_order_acq_rel);
      if (rem > 0) {
        budget.Release(MemoryPoolKind::kColumnar, rem,
                       MemoryReservePriority::kNormal);
      }
    });
    std::atomic<size_t> reclaim_hits{0};
    const ScopedReclaimHook col_hook(
        ReclaimStage::kColumnar,
        [&](size_t target) -> size_t {
          reclaim_hits.fetch_add(1, std::memory_order_relaxed);
          const size_t cur = col_held->load(std::memory_order_acquire);
          const size_t drop = std::min(cur, target);
          if (drop > 0) {
            col_held->fetch_sub(drop, std::memory_order_acq_rel);
            budget.Release(MemoryPoolKind::kColumnar, drop,
                           MemoryReservePriority::kNormal);
          }
          return drop;
        },
        {}, col_held);
    QueryMemoryCoordinator qmc(&budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          qmc.AcquireGrant(init_grant, init_grant));
    grant.EnableAutoGrow(true);
    PipelineContext ctx(nullptr, std::move(grant), 1, {});
    run_fn(&ctx, init_grant, &reclaim_hits, high_bytes);
    EXPECT_EQ(budget.ColumnarHighPriorityUsed(), high_bytes);
  };

  const Schema s(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  const std::string pad(512, 'X');
  DataChunk chunk(s, 512);
  for (int64_t i = 0; i < 512; ++i) {
    chunk.Append(Row({Value(512 - i), Value(std::string(pad))}));
  }

  // 1. OocSortSink grows from reclaimed kColumnar instead of spilling.
  with_reclaimable_columnar(
      /*always_spill=*/false, [&](PipelineContext* ctx, size_t init_grant,
                                  std::atomic<size_t>* reclaim_hits, size_t) {
        auto sink = std::make_shared<OocSortSink>(
            std::vector<OocSortSink::KeySpec>{
                {.expression = ColumnValueExp("k"), .column_slot = 0}},
            s);
        ASSERT_SUCCESS(sink->Init(ctx, 1));
        ASSERT_SUCCESS(TestConsumeChunk(*sink, ctx, 0, chunk));
        ASSERT_SUCCESS(sink->Combine(ctx));
        ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                              sink->Finalize(ctx));
        ASSERT_SUCCESS(src->Open(ctx));
        size_t total = 0;
        DataChunk out;
        while (true) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(*src, ctx, &out, 128));
          if (!more) break;
          total += out.Size();
        }
        EXPECT_EQ(total, 512U);
        EXPECT_GT(ctx->grant.GrantedBytes(), init_grant);
        EXPECT_GT(reclaim_hits->load(std::memory_order_relaxed), 0U);
        EXPECT_EQ(ctx->spill_store.Stats().bytes_written, 0U);
      });

  // 2. OocSortSink still spills when AlwaysSpill is enabled.
  with_reclaimable_columnar(
      /*always_spill=*/true, [&](PipelineContext* ctx, size_t init_grant,
                                 std::atomic<size_t>*, size_t) {
        auto sink = std::make_shared<OocSortSink>(
            std::vector<OocSortSink::KeySpec>{
                {.expression = ColumnValueExp("k"), .column_slot = 0}},
            s);
        ASSERT_SUCCESS(sink->Init(ctx, 1));
        ASSERT_SUCCESS(TestConsumeChunk(*sink, ctx, 0, chunk));
        ASSERT_SUCCESS(sink->Combine(ctx));
        ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                              sink->Finalize(ctx));
        ASSERT_SUCCESS(src->Open(ctx));
        size_t total = 0;
        DataChunk out;
        while (true) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(*src, ctx, &out, 128));
          if (!more) break;
          total += out.Size();
        }
        EXPECT_EQ(total, 512U);
        EXPECT_EQ(ctx->grant.GrantedBytes(), init_grant);
        EXPECT_GT(ctx->spill_store.Stats().bytes_written, 0U);
      });

  // 3. OocDistinctSink (native path via preserve_input_order=true).
  with_reclaimable_columnar(
      /*always_spill=*/false, [&](PipelineContext* ctx, size_t init_grant,
                                  std::atomic<size_t>* reclaim_hits, size_t) {
        auto sink = std::make_shared<OocDistinctSink>(
            s, std::vector<slot_t>{0}, "Distinct", std::vector<Expression>{},
            /*preserve_input_order=*/true);
        ASSERT_SUCCESS(sink->Init(ctx, 1));
        ASSERT_SUCCESS(TestConsumeChunk(*sink, ctx, 0, chunk));
        ASSERT_SUCCESS(sink->Combine(ctx));
        ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                              sink->Finalize(ctx));
        ASSERT_SUCCESS(src->Open(ctx));
        size_t total = 0;
        DataChunk out;
        while (true) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(*src, ctx, &out, 128));
          if (!more) break;
          total += out.Size();
        }
        EXPECT_EQ(total, 512U);
        EXPECT_GT(ctx->grant.GrantedBytes(), init_grant);
        EXPECT_GT(reclaim_hits->load(std::memory_order_relaxed), 0U);
        EXPECT_EQ(ctx->spill_store.Stats().bytes_written, 0U);
      });

  // 4. OocWindowSink grows from reclaimed kColumnar instead of spilling.
  with_reclaimable_columnar(
      /*always_spill=*/false, [&](PipelineContext* ctx, size_t init_grant,
                                  std::atomic<size_t>* reclaim_hits, size_t) {
        auto wf = std::make_shared<WindowFunctionCallExpression>();
        wf->function = "ROW_NUMBER";
        wf->order_by = {WindowOrderTerm{.expression = ColumnValueExp("k"),
                                        .ascending = true,
                                        .nulls_first = std::nullopt}};
        std::vector<NamedExpression> outs;
        outs.emplace_back("rn", wf);
        Schema ws = s + Schema("wo", {Column("rn", ValueType::kInt64)});
        auto sink = std::make_shared<OocWindowSink>(s, ws, std::move(outs),
                                                    false, true);
        ASSERT_SUCCESS(sink->Init(ctx, 1));
        ASSERT_SUCCESS(TestConsumeChunk(*sink, ctx, 0, chunk));
        ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                              sink->Finalize(ctx));
        ASSERT_SUCCESS(src->Open(ctx));
        size_t total = 0;
        DataChunk out;
        while (true) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(*src, ctx, &out, 128));
          if (!more) break;
          total += out.Size();
        }
        EXPECT_EQ(total, 512U);
        EXPECT_FALSE(sink->Spilled());
        EXPECT_GT(ctx->grant.GrantedBytes(), init_grant);
        EXPECT_GT(reclaim_hits->load(std::memory_order_relaxed), 0U);
        EXPECT_EQ(ctx->spill_store.Stats().bytes_written, 0U);
      });

  // 5. OocSetOpCoordinator grows from reclaimed kColumnar instead of spilling.
  with_reclaimable_columnar(
      /*always_spill=*/false, [&](PipelineContext* ctx, size_t init_grant,
                                  std::atomic<size_t>* reclaim_hits, size_t) {
        auto consume_setop = [&](OocSetOpCoordinator& c, size_t src_idx,
                                 const DataChunk& ch) -> Status {
          TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
          TileView tile;
          RETURN_IF_FAIL(TileViewFromDataChunk(ch, arena, &tile));
          return c.ConsumeFromSource(ctx, src_idx, tile);
        };
        auto coord = std::make_shared<OocSetOpCoordinator>(
            SetOperationKind::kUnion, s, std::vector<Schema>{s, s});
        ASSERT_SUCCESS(consume_setop(*coord, 0, chunk));
        ASSERT_SUCCESS(consume_setop(*coord, 1, chunk));
        ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                              coord->Finalize(ctx));
        ASSERT_SUCCESS(src->Open(ctx));
        size_t total = 0;
        DataChunk out;
        while (true) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(*src, ctx, &out, 128));
          if (!more) break;
          total += out.Size();
        }
        EXPECT_EQ(total, 512U);
        EXPECT_GT(ctx->grant.GrantedBytes(), init_grant);
        EXPECT_GT(reclaim_hits->load(std::memory_order_relaxed), 0U);
        EXPECT_EQ(ctx->spill_store.Stats().bytes_written, 0U);
      });

  // 6. ExternalSorter grows when follow_grant_budget=true, spills when false.
  with_reclaimable_columnar(
      /*always_spill=*/false, [&](PipelineContext* ctx, size_t init_grant,
                                  std::atomic<size_t>* reclaim_hits, size_t) {
        ExternalSorter::Options opts;
        opts.spill_store = &ctx->spill_store;
        opts.memory_budget_bytes = size_t{64} << 10;
        opts.grant = &ctx->grant;
        opts.keys = {{.column_index = 0}};
        opts.follow_grant_budget = true;
        ExternalSorter sorter(std::move(opts));
        for (int64_t i = 0; i < 512; ++i) {
          ASSERT_SUCCESS(
              sorter.AddRow(Row({Value(512 - i), Value(std::string(pad))})));
        }
        ASSERT_SUCCESS(sorter.Finish());
        EXPECT_FALSE(sorter.Spilled());
        EXPECT_GT(ctx->grant.GrantedBytes(), init_grant);
        EXPECT_GT(reclaim_hits->load(std::memory_order_relaxed), 0U);
      });
  with_reclaimable_columnar(
      /*always_spill=*/false, [&](PipelineContext* ctx, size_t init_grant,
                                  std::atomic<size_t>* reclaim_hits, size_t) {
        ExternalSorter::Options opts;
        opts.spill_store = &ctx->spill_store;
        opts.memory_budget_bytes = size_t{64} << 10;
        opts.grant = &ctx->grant;
        opts.keys = {{.column_index = 0}};
        opts.follow_grant_budget = false;
        ExternalSorter sorter(std::move(opts));
        for (int64_t i = 0; i < 512; ++i) {
          ASSERT_SUCCESS(
              sorter.AddRow(Row({Value(512 - i), Value(std::string(pad))})));
        }
        ASSERT_SUCCESS(sorter.Finish());
        EXPECT_TRUE(sorter.Spilled());
        EXPECT_EQ(ctx->grant.GrantedBytes(), init_grant);
        EXPECT_EQ(reclaim_hits->load(std::memory_order_relaxed), 0U);
      });

  // 7. L1a memory_budget_bytes override caps OocSortSink / ExternalSorter
  // (follow_grant_budget must stay false even when the grant is larger).
  with_reclaimable_columnar(
      /*always_spill=*/false,
      [&](PipelineContext* ctx, size_t, std::atomic<size_t>*, size_t) {
        ASSERT_TRUE(ctx->grant.TryGrow(size_t{2} << 20));
        const size_t grown_grant = ctx->grant.GrantedBytes();
        auto sink = std::make_shared<OocSortSink>(
            std::vector<OocSortSink::KeySpec>{
                {.expression = ColumnValueExp("k"), .column_slot = 0}},
            s);
        auto pv = std::make_shared<ExecutionPlanVersion>();
        L1aStageOverride ov;
        ov.stage_ordinal = 0;
        ov.memory_budget_bytes = size_t{256} << 10;
        pv->overrides.push_back(ov);
        ctx->plan_version = pv;
        std::array<PipelineStageState, 1> one_stage{};
        one_stage[0].ordinal = 0;
        one_stage[0].sink = sink;
        ctx->BeginWave(one_stage);
        ASSERT_TRUE(ctx->HasWaveMemoryOverride());
        ASSERT_EQ(ctx->OperatorBudgetBytes(), size_t{256} << 10);
        ASSERT_SUCCESS(sink->Init(ctx, 1));
        ASSERT_SUCCESS(TestConsumeChunk(*sink, ctx, 0, chunk));
        ASSERT_SUCCESS(sink->Combine(ctx));
        ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                              sink->Finalize(ctx));
        ASSERT_SUCCESS(src->Open(ctx));
        size_t total = 0;
        DataChunk out;
        while (true) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(*src, ctx, &out, 128));
          if (!more) break;
          total += out.Size();
        }
        EXPECT_EQ(total, 512U);
        EXPECT_EQ(ctx->grant.GrantedBytes(), grown_grant);
        EXPECT_GT(ctx->spill_store.Stats().bytes_written, 0U);
      });
}

TEST(PipelineP3bTest,
     PartitionChainSkipsPreWiringWhenReclaimableColumnarCoversWorkingSet) {
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&] {
    budget.ResetTestKnobs();
    budget.ResetForTest(ProcessMemoryBudget::kDefaultLimitBytes);
  });
  budget.ResetForTest(size_t{32} << 20, size_t{8} << 20, size_t{16} << 20,
                      /*check_rss_pressure=*/false);
  QueryMemoryCoordinator qmc(&budget);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        qmc.AcquireGrant(size_t{256} << 10, size_t{256} << 10));
  grant.EnableAutoGrow(true);
  PipelineContext ctx(nullptr, std::move(grant), 1, {});
  PipelinePartitionChain chain;
  chain.only_when_constrained = true;
  chain.estimated_working_set_bytes = size_t{2} << 20;

  // No reclaimable kColumnar hint (e.g. pinned): still wires partition chain.
  EXPECT_TRUE(ShouldRunPartitionChain(chain, ctx));

  // Reclaimable kColumnar hint covers est_ws: skips pre-wiring.
  const size_t hint_bytes = size_t{4} << 20;
  ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kColumnar, hint_bytes, true,
                                MemoryReservePriority::kNormal));
  const ScopeExit rel_col([&] {
    budget.Release(MemoryPoolKind::kColumnar, hint_bytes,
                   MemoryReservePriority::kNormal);
  });
  auto col_hint = std::make_shared<std::atomic<size_t>>(hint_bytes);
  const ScopedReclaimHook col_hook(
      ReclaimStage::kColumnar, [](size_t) { return size_t{0}; }, {}, col_hint);
  EXPECT_FALSE(ShouldRunPartitionChain(chain, ctx));

  // AlwaysSpill forces partition chain even when kColumnar is reclaimable.
  budget.SetTestAlwaysSpill(true);
  EXPECT_TRUE(ShouldRunPartitionChain(chain, ctx));
  budget.SetTestAlwaysSpill(false);

  // When an unlendable pool floor (kColumnar) consumes SoftLimit(),
  // GrowCeilingBytes() is 0 (zero capacity, not uncapped) so partition chain
  // stays pre-wired even with reclaimable kColumnar and auto-grow enabled.
  const size_t soft = budget.SoftLimit();
  budget.SetColumnarPoolLimitForTest(soft);
  budget.SetPoolFloorsForTest(0, soft, 0, 0);
  ASSERT_EQ(budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery), 0U);
  ASSERT_EQ(ctx.grant.GrowCeilingBytes(), 0U);
  EXPECT_TRUE(ShouldRunPartitionChain(chain, ctx));
  budget.SetPoolFloorsForTest(0, 0, 0, 0);
  budget.SetColumnarPoolLimitForTest(size_t{16} << 20);
  ASSERT_GT(budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery), 0U);
  EXPECT_FALSE(ShouldRunPartitionChain(chain, ctx));

  // A solo query granted the full MaxGrantFromEnv() uses elastic solo headroom
  // to skip pre-wiring when reclaimable kColumnar covers est_ws, and re-enables
  // pre-wiring once a second concurrent grant arrives.
  {
    const auto saved_env =
        platform::GetEnvString("TINYLAMB_QUERY_MEMORY_BYTES");
    const ScopeExit restore_env([&] {
      if (saved_env.has_value()) {
        (void)platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES",
                               saved_env->c_str(), 1);
      } else {
        (void)platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES");
      }
    });
    ASSERT_EQ(platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES"), 0);
    QueryMemoryCoordinator solo_qmc(&budget);
    const size_t max_env = solo_qmc.MaxGrantFromEnv();
    ASSERT_GT(max_env, 0U);
    ASSERT_LT(max_env, budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery));
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, solo_grant,
                          solo_qmc.AcquireGrant(max_env, max_env));
    ASSERT_EQ(solo_grant.GrantedBytes(), max_env);
    solo_grant.EnableAutoGrow(true);
    PipelineContext solo_ctx(nullptr, std::move(solo_grant), 1, {});
    PipelinePartitionChain solo_chain;
    solo_chain.only_when_constrained = true;
    solo_chain.estimated_working_set_bytes = max_env + (size_t{2} << 20);
    ASSERT_GT(solo_ctx.grant.GrowCeilingBytes(), max_env);
    EXPECT_FALSE(ShouldRunPartitionChain(solo_chain, solo_ctx));

    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, peer_grant,
        solo_qmc.AcquireGrant(size_t{256} << 10, size_t{256} << 10));
    ASSERT_EQ(solo_qmc.ActiveGrantCount(), 2U);
    ASSERT_EQ(solo_ctx.grant.GrowCeilingBytes(), max_env);
    EXPECT_TRUE(ShouldRunPartitionChain(solo_chain, solo_ctx));
    peer_grant.ReleaseGrant();
  }

  // Disabled auto-grow still wires partition chain.
  ctx.grant.EnableAutoGrow(false);
  EXPECT_TRUE(ShouldRunPartitionChain(chain, ctx));
}

TEST(PipelineP3bTest, WaveAwareAutoGrowAndExternalSorterShare) {
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&] {
    budget.ResetTestKnobs();
    budget.ResetForTest(ProcessMemoryBudget::kDefaultLimitBytes);
  });
  budget.ResetForTest(size_t{64} << 20, 0, 0, /*check_rss_pressure=*/false);
  QueryMemoryCoordinator qmc(&budget);
  const Schema s(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  const std::string pad(1024, 'W');

  // ExternalSorter respects wave_start_used_ > FixedResidentBytes() and grows
  // the grant instead of assuming the full grant is available.
  {
    constexpr size_t kInitGrant = size_t{1} << 20;
    constexpr size_t kPreUsed = size_t{768} << 10;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          qmc.AcquireGrant(kInitGrant, kInitGrant));
    grant.EnableAutoGrow(true);
    PipelineContext ctx(nullptr, std::move(grant), 1, {});
    ASSERT_TRUE(ctx.grant.TryConsume(kPreUsed));
    const ScopeExit rel_pre([&] { ctx.grant.ReleaseConsumed(kPreUsed); });
    auto sink = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{
            {.expression = ColumnValueExp("k"), .column_slot = 0}},
        s);
    std::array<PipelineStageState, 1> one_stage{};
    one_stage[0].ordinal = 0;
    one_stage[0].sink = sink;
    ctx.BeginWave(one_stage);
    ASSERT_EQ(ctx.WaveStageCount(), 1U);
    ASSERT_EQ(ctx.WaveStartUsedBytes(), kPreUsed);
    ASSERT_EQ(ctx.OperatorBudgetBytes(), kInitGrant - kPreUsed);

    ExternalSorter::Options opts;
    opts.spill_store = &ctx.spill_store;
    opts.memory_budget_bytes = kInitGrant - kPreUsed;
    opts.grant = &ctx.grant;
    opts.keys = {{.column_index = 0}};
    opts.follow_grant_budget = true;
    opts.wave_stage_count = ctx.WaveStageCount();
    opts.wave_start_used = ctx.WaveStartUsedBytes();
    ExternalSorter sorter(std::move(opts));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(
          sorter.AddRow(Row({Value(400 - i), Value(std::string(pad))})));
    }
    ASSERT_SUCCESS(sorter.Finish());
    EXPECT_FALSE(sorter.Spilled());
    EXPECT_GT(ctx.grant.GrantedBytes(), kInitGrant);
  }

  // ExternalSorter inside a 2-stage wave uses LiveWaveShare() and grows the
  // grant to cover mult = 2 instead of jumping past its share.
  {
    constexpr size_t kInitGrant = size_t{1} << 20;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          qmc.AcquireGrant(kInitGrant, kInitGrant));
    grant.EnableAutoGrow(true);
    PipelineContext ctx(nullptr, std::move(grant), 1, {});
    auto s0 = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{
            {.expression = ColumnValueExp("k"), .column_slot = 0}},
        s);
    auto s1 = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{
            {.expression = ColumnValueExp("k"), .column_slot = 0}},
        s);
    std::array<PipelineStageState, 2> two_stages{};
    two_stages[0].ordinal = 0;
    two_stages[0].sink = s0;
    two_stages[1].ordinal = 1;
    two_stages[1].sink = s1;
    ctx.BeginWave(two_stages);
    ASSERT_EQ(ctx.WaveStageCount(), 2U);
    ASSERT_EQ(ctx.OperatorBudgetBytes(), kInitGrant / 2);

    ExternalSorter::Options opts;
    opts.spill_store = &ctx.spill_store;
    opts.memory_budget_bytes = kInitGrant / 2;
    opts.grant = &ctx.grant;
    opts.keys = {{.column_index = 0}};
    opts.follow_grant_budget = true;
    opts.wave_stage_count = ctx.WaveStageCount();
    opts.wave_start_used = ctx.WaveStartUsedBytes();
    ExternalSorter sorter(std::move(opts));
    // ~700 KiB exceeds the 512 KiB wave share while fitting inside 1 MiB.
    for (int64_t i = 0; i < 640; ++i) {
      ASSERT_SUCCESS(
          sorter.AddRow(Row({Value(640 - i), Value(std::string(pad))})));
    }
    ASSERT_SUCCESS(sorter.Finish());
    EXPECT_FALSE(sorter.Spilled());
    EXPECT_GT(ctx.grant.GrantedBytes(), kInitGrant);
  }

  // OocHashBuildSink inside a 2-stage wave grows the grant for mult = 2
  // instead of jumping budget_bytes_ past LiveWaveShare().
  {
    constexpr size_t kInitGrant = size_t{512} << 10;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          qmc.AcquireGrant(kInitGrant, kInitGrant));
    grant.EnableAutoGrow(true);
    PipelineContext ctx(nullptr, std::move(grant), 1, {});
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = spec.right_schema = s;
    spec.left_cols = {0};
    spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto build = std::make_shared<OocHashBuildSink>(jc, "WaveHashBuild");
    auto peer = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{
            {.expression = ColumnValueExp("k"), .column_slot = 0}},
        s);
    std::array<PipelineStageState, 2> two_stages{};
    two_stages[0].ordinal = 0;
    two_stages[0].sink = build;
    two_stages[1].ordinal = 1;
    two_stages[1].sink = peer;
    ctx.BeginWave(two_stages);
    ASSERT_EQ(ctx.WaveStageCount(), 2U);
    ASSERT_EQ(ctx.OperatorBudgetBytes(), kInitGrant / 2);
    ASSERT_SUCCESS(build->Init(&ctx, 1));
    DataChunk chunk(s, 360);
    for (int64_t i = 0; i < 360; ++i) {
      chunk.Append(Row({Value(i), Value(std::string(pad))}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(*build, &ctx, 0, chunk));
    ASSERT_SUCCESS(build->Combine(&ctx));
    ASSERT_SUCCESS(build->Finalize(&ctx).GetStatus());
    EXPECT_GT(ctx.grant.GrantedBytes(), kInitGrant);
    EXPECT_EQ(ctx.spill_store.Stats().bytes_written, 0U);
  }

  // OocGroupAggSink inside a 2-stage wave grows the grant for mult = 2
  // instead of jumping its operator budget past LiveWaveShare().
  {
    constexpr size_t kInitGrant = size_t{512} << 10;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          qmc.AcquireGrant(kInitGrant, kInitGrant));
    grant.EnableAutoGrow(true);
    PipelineContext ctx(nullptr, std::move(grant), 1, {});
    const Schema agg_out("agg", {Column("v", ValueType::kVarChar),
                                 Column("c", ValueType::kInt64)});
    auto agg = std::make_shared<OocGroupAggSink>(
        s, std::vector<Expression>{ColumnValueExp("v")},
        std::vector<Expression>{AggregateExpressionExp(AggregationType::kCount,
                                                       ColumnValueExp("k"))},
        agg_out, "WaveGroupAgg");
    auto peer = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{
            {.expression = ColumnValueExp("k"), .column_slot = 0}},
        s);
    std::array<PipelineStageState, 2> two_stages{};
    two_stages[0].ordinal = 0;
    two_stages[0].sink = agg;
    two_stages[1].ordinal = 1;
    two_stages[1].sink = peer;
    ctx.BeginWave(two_stages);
    ASSERT_EQ(ctx.WaveStageCount(), 2U);
    ASSERT_EQ(ctx.OperatorBudgetBytes(), kInitGrant / 2);
    ASSERT_SUCCESS(agg->Init(&ctx, 1));
    DataChunk chunk(s, 360);
    for (int64_t i = 0; i < 360; ++i) {
      chunk.Append(Row({Value(i), Value(std::to_string(i) + "_" + pad)}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(*agg, &ctx, 0, chunk));
    ASSERT_SUCCESS(agg->Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          agg->Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t total = 0;
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 128));
      if (!more) break;
      total += out.Size();
    }
    EXPECT_EQ(total, 360U);
    EXPECT_GT(ctx.grant.GrantedBytes(), kInitGrant);
    EXPECT_EQ(ctx.spill_store.Stats().bytes_written, 0U);
  }
}

TEST(PipelineP3bTest, DistinctAndSetOpRehashGrowthUsesExactOverflowAdd) {
  auto& budget = ProcessMemoryBudget::Global();
  const auto saved_env = platform::GetEnvString("TINYLAMB_QUERY_MEMORY_BYTES");
  const ScopeExit restore([&] {
    if (saved_env.has_value()) {
      (void)platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES", saved_env->c_str(),
                             1);
    } else {
      (void)platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES");
    }
    budget.ResetTestKnobs();
    budget.ResetForTest(ProcessMemoryBudget::kDefaultLimitBytes);
  });
  ASSERT_EQ(platform::UnsetEnv("TINYLAMB_QUERY_MEMORY_BYTES"), 0);
  const Schema s("t", {Column("k", ValueType::kInt64)});
  constexpr int64_t kRows = 12000;
  constexpr size_t kInitGrant = size_t{256} << 10;

  auto run_distinct = [&](size_t pool_limit, size_t* used_out,
                          size_t* granted_out, size_t* spilled_out) {
    budget.ResetForTest(pool_limit, 0, 0, /*check_rss_pressure=*/false);
    QueryMemoryCoordinator qmc(&budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          qmc.AcquireGrant(kInitGrant, kInitGrant));
    grant.EnableAutoGrow(true);
    PipelineContext ctx(nullptr, std::move(grant), 1, {});
    auto sink = std::make_shared<OocDistinctSink>(
        s, std::vector<slot_t>{0}, "DistinctRehash", std::vector<Expression>{},
        /*preserve_input_order=*/true);
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    for (int64_t base = 0; base < kRows; base += 1024) {
      const int64_t end = std::min(kRows, base + 1024);
      DataChunk chunk(s, static_cast<size_t>(end - base));
      for (int64_t i = base; i < end; ++i) {
        chunk.Append(Row({Value(i)}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
    }
    if (used_out != nullptr) *used_out = ctx.grant.UsedBytes();
    ASSERT_SUCCESS(sink->Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink->Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t total = 0;
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 1024));
      if (!more) break;
      total += out.Size();
    }
    EXPECT_EQ(total, static_cast<size_t>(kRows));
    if (granted_out != nullptr) *granted_out = ctx.grant.GrantedBytes();
    if (spilled_out != nullptr) {
      *spilled_out = ctx.spill_store.Stats().bytes_written;
    }
  };

  auto run_setop = [&](size_t pool_limit, size_t* used_out, size_t* granted_out,
                       size_t* spilled_out) {
    budget.ResetForTest(pool_limit, 0, 0, /*check_rss_pressure=*/false);
    QueryMemoryCoordinator qmc(&budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          qmc.AcquireGrant(kInitGrant, kInitGrant));
    grant.EnableAutoGrow(true);
    PipelineContext ctx(nullptr, std::move(grant), 1, {});
    auto consume_setop = [&](OocSetOpCoordinator& c, size_t src_idx,
                             const DataChunk& ch) -> Status {
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView tile;
      RETURN_IF_FAIL(TileViewFromDataChunk(ch, arena, &tile));
      return c.ConsumeFromSource(&ctx, src_idx, tile);
    };
    auto coord = std::make_shared<OocSetOpCoordinator>(
        SetOperationKind::kUnion, s, std::vector<Schema>{s, s});
    for (int64_t base = 0; base < kRows; base += 1024) {
      const int64_t end = std::min(kRows, base + 1024);
      DataChunk chunk(s, static_cast<size_t>(end - base));
      for (int64_t i = base; i < end; ++i) {
        chunk.Append(Row({Value(i)}));
      }
      ASSERT_SUCCESS(consume_setop(*coord, 0, chunk));
      ASSERT_SUCCESS(consume_setop(*coord, 1, chunk));
    }
    if (used_out != nullptr) *used_out = ctx.grant.UsedBytes();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          coord->Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t total = 0;
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 1024));
      if (!more) break;
      total += out.Size();
    }
    EXPECT_EQ(total, static_cast<size_t>(kRows));
    if (granted_out != nullptr) *granted_out = ctx.grant.GrantedBytes();
    if (spilled_out != nullptr) {
      *spilled_out = ctx.spill_store.Stats().bytes_written;
    }
  };

  // Measure resident grant usage under a generous pool, then re-run with a
  // tight pool just above that usage so geometric doubling fails and
  // TryGrowOperatorBudget must fall back to the exact rehash overflow_add.
  size_t distinct_used = 0;
  size_t distinct_granted = 0;
  size_t distinct_spilled = 0;
  run_distinct(size_t{64} << 20, &distinct_used, nullptr, nullptr);
  ASSERT_GT(distinct_used, kInitGrant);
  const size_t distinct_soft = distinct_used + (size_t{64} << 10);
  const size_t distinct_limit = ((distinct_soft + 3) / 4) * 5;
  run_distinct(distinct_limit, nullptr, &distinct_granted, &distinct_spilled);
  EXPECT_GT(distinct_granted, kInitGrant);
  EXPECT_LE(distinct_granted, budget.SoftLimit());
  EXPECT_NE(distinct_granted & (distinct_granted - 1), 0U);
  EXPECT_EQ(distinct_spilled, 0U);

  size_t setop_used = 0;
  size_t setop_granted = 0;
  size_t setop_spilled = 0;
  run_setop(size_t{64} << 20, &setop_used, nullptr, nullptr);
  ASSERT_GT(setop_used, kInitGrant);
  const size_t setop_soft = setop_used + (size_t{64} << 10);
  const size_t setop_limit = ((setop_soft + 3) / 4) * 5;
  run_setop(setop_limit, nullptr, &setop_granted, &setop_spilled);
  EXPECT_GT(setop_granted, kInitGrant);
  EXPECT_LE(setop_granted, budget.SoftLimit());
  EXPECT_NE(setop_granted & (setop_granted - 1), 0U);
  EXPECT_EQ(setop_spilled, 0U);
}

TEST(PipelineP3bTest, GroupAggDenseSpanBudgetRatioSparseAndTiny) {
  auto drain_rows = [](OocGroupAggSink& sink, PipelineContext& ctx) {
    EXPECT_SUCCESS(sink.Combine(&ctx));
    auto src_or = sink.Finalize(&ctx);
    EXPECT_TRUE(src_or.HasValue());
    std::vector<Row> rows;
    if (!src_or.HasValue()) return rows;
    EXPECT_SUCCESS(src_or.Value()->Open(&ctx));
    DataChunk out;
    while (true) {
      auto more_or = TestNextChunk(*src_or.Value(), &ctx, &out, 1024);
      EXPECT_TRUE(more_or.HasValue());
      if (!more_or.HasValue() || !more_or.Value()) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        rows.push_back(out.RowAt(r));
      }
    }
    return rows;
  };

  const Schema in1(
      "t1", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out1(
      "o1", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
             Column("s", ValueType::kInt64)});
  const AggregateExpression cnt_agg(AggregationType::kCount,
                                    ConstantValueExp(Value(int64_t{1})));
  const AggregateExpression sum_agg(AggregationType::kSum, ColumnValueExp("v"));

  auto run_1key = [&](size_t op_budget, const std::vector<int64_t>& keys,
                      std::vector<Row>* out_rows,
                      OocTelemetrySnapshot* stats_out) {
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(op_budget));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);
    auto sink = std::make_shared<OocGroupAggSink>(
        in1, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<const AggregateExpression*>{&cnt_agg, &sum_agg}, out1);
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    for (size_t base = 0; base < keys.size(); base += 1024) {
      const size_t end = std::min(keys.size(), base + 1024);
      DataChunk chunk(in1, end - base);
      for (size_t i = base; i < end; ++i) {
        chunk.Append(Row({Value(keys[i]), Value(int64_t{3})}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
    }

    *out_rows = drain_rows(*sink, ctx);
    sink.reset();
    *stats_out = metrics.Snapshot();

    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  };

  std::vector<int64_t> dense_1k;
  dense_1k.reserve(24000);
  for (int64_t i = 0; i < 24000; ++i) {
    dense_1k.push_back(i);
  }
  std::vector<Row> r1_big, r1_tiny, r1_sparse;
  OocTelemetrySnapshot s1_big{}, s1_tiny{}, s1_sparse{};
  run_1key(size_t{32} << 20, dense_1k, &r1_big, &s1_big);
  run_1key(size_t{32} << 10, dense_1k, &r1_tiny, &s1_tiny);
  run_1key(size_t{32} << 20, {0, 1'000'000}, &r1_sparse, &s1_sparse);

  EXPECT_EQ(r1_big.size(), 24000U);
  EXPECT_EQ(s1_big.spill_bytes, 0U);
  EXPECT_EQ(r1_tiny.size(), 24000U);
  EXPECT_GT(s1_tiny.spill_bytes, 0U);
  EXPECT_EQ(r1_sparse.size(), 2U);
  EXPECT_LT(s1_sparse.op_peak_bytes, size_t{512} << 10);

  const Schema in2(
      "t2", {Column("k0", ValueType::kInt64), Column("k1", ValueType::kInt64),
             Column("v", ValueType::kInt64)});
  const Schema out2(
      "o2", {Column("k0", ValueType::kInt64), Column("k1", ValueType::kInt64),
             Column("s", ValueType::kInt64)});
  auto run_2key = [&](size_t op_budget,
                      const std::vector<std::pair<int64_t, int64_t>>& keys,
                      std::vector<Row>* out_rows,
                      OocTelemetrySnapshot* stats_out) {
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(op_budget));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);
    auto sink = std::make_shared<OocGroupAggSink>(
        in2,
        std::vector<Expression>{ColumnValueExp("k0"), ColumnValueExp("k1")},
        std::vector<const AggregateExpression*>{&sum_agg}, out2);
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    for (size_t base = 0; base < keys.size(); base += 1024) {
      const size_t end = std::min(keys.size(), base + 1024);
      DataChunk chunk(in2, end - base);
      for (size_t i = base; i < end; ++i) {
        chunk.Append(Row(
            {Value(keys[i].first), Value(keys[i].second), Value(int64_t{2})}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
    }

    *out_rows = drain_rows(*sink, ctx);
    sink.reset();
    *stats_out = metrics.Snapshot();

    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  };

  std::vector<std::pair<int64_t, int64_t>> dense_2k;
  dense_2k.reserve(2000);
  for (int64_t i = 0; i < 2000; ++i) {
    dense_2k.emplace_back(i % 200, (i * 7) % 500);
  }
  std::vector<Row> r2_big, r2_tiny, r2_sparse;
  OocTelemetrySnapshot s2_big{}, s2_tiny{}, s2_sparse{};
  run_2key(size_t{32} << 20, dense_2k, &r2_big, &s2_big);
  run_2key(size_t{32} << 10, dense_2k, &r2_tiny, &s2_tiny);
  run_2key(size_t{32} << 20, {{0, 0}, {500000, 1}}, &r2_sparse, &s2_sparse);

  EXPECT_EQ(r2_big.size(), 1000U);
  EXPECT_EQ(s2_big.spill_bytes, 0U);
  EXPECT_EQ(r2_tiny.size(), 1000U);
  EXPECT_GT(s2_tiny.spill_bytes, 0U);
  EXPECT_EQ(r2_sparse.size(), 2U);
  EXPECT_LT(s2_sparse.op_peak_bytes, size_t{512} << 10);
}

TEST(PipelineP3bTest, DistinctIntSeenBudgetCapAndZeroLeak) {
  const Schema sc("d", {Column("k", ValueType::kInt64)});
  auto run_distinct = [&](size_t op_budget, size_t workers, bool preserve_order,
                          size_t n_distinct, size_t reps, bool expect_spill) {
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(op_budget));
    PipelineContext ctx(nullptr, std::move(grant), workers);
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);
    auto sink = std::make_shared<OocDistinctSink>(
        sc, std::vector<slot_t>{0}, "NativeDistinct", std::vector<Expression>{},
        preserve_order);
    if (!preserve_order) {
      sink->SetEarlyStopLimit(n_distinct + 10);
    }
    ASSERT_SUCCESS(sink->Init(&ctx, workers));
    DataChunk chunk(sc, 1024);
    size_t tile_idx = 0;
    for (size_t rep = 0; rep < reps; ++rep) {
      for (size_t i = 0; i < n_distinct; ++i) {
        chunk.Append(Row({Value(static_cast<int64_t>(i))}));
        if (chunk.Size() == 1024) {
          ASSERT_SUCCESS(
              TestConsumeChunk(*sink, &ctx, tile_idx++ % workers, chunk));
          chunk = DataChunk(sc, 1024);
        }
      }
    }
    if (chunk.Size() > 0) {
      ASSERT_SUCCESS(
          TestConsumeChunk(*sink, &ctx, tile_idx++ % workers, chunk));
    }

    const size_t used_before_combine = ctx.grant.UsedBytes();
    ASSERT_SUCCESS(sink->Combine(&ctx));
    const size_t used_after_combine = ctx.grant.UsedBytes();
    if (!expect_spill) {
      EXPECT_LT(used_after_combine, used_before_combine);
    }
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink->Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t got = 0;
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 1024));
      if (!more) break;
      got += out.Size();
    }
    src.reset();
    sink.reset();

    EXPECT_EQ(got, n_distinct);
    EXPECT_EQ(metrics.Snapshot().spill_bytes > 0U, expect_spill);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  };

  run_distinct(size_t{32} << 20, 1, /*preserve_order=*/true, 4096, 3, false);
  run_distinct(size_t{32} << 10, 1, /*preserve_order=*/true, 4096, 3, true);
  run_distinct(size_t{32} << 20, 2, /*preserve_order=*/false, 4096, 3, false);
  run_distinct(size_t{64} << 10, 2, /*preserve_order=*/false, 4096, 3, true);
}

TEST(PipelineP3bTest, WindowRankingTopKDensePartBudgetAndZeroLeak) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_win_dense_" + RandomString()));
  auto reader = db->BeginReadOnlyContext();
  const Schema in_sc(
      "w", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_sc(
      "wo", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
             Column("rn", ValueType::kInt64)});
  auto wf = std::make_shared<WindowFunctionCallExpression>();
  wf->function = "ROW_NUMBER";
  wf->partition_by = {ColumnValueExp("p")};
  wf->order_by = {{.expression = ColumnValueExp("v"), .ascending = true}};
  const std::vector<NamedExpression> outputs{{"rn", wf}};

  auto run_win = [&](size_t op_budget, const std::vector<int64_t>& parts,
                     size_t per_part, bool expect_spill) {
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(op_budget));
    PipelineContext ctx(&reader, std::move(grant), 1);
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);
    auto sink = std::make_shared<OocWindowSink>(
        in_sc, out_sc, outputs, /*preserve_input_order=*/false,
        /*spill_capable_plan=*/true, op_budget);
    ASSERT_TRUE(sink->TryEnableRankingLimit(0, 2));
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    DataChunk chunk(in_sc, 1024);
    for (const int64_t p : parts) {
      for (size_t j = 0; j < per_part; ++j) {
        chunk.Append(Row({Value(p), Value(static_cast<int64_t>(j))}));
        if (chunk.Size() == 1024) {
          ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
          chunk = DataChunk(in_sc, 1024);
        }
      }
    }
    if (chunk.Size() > 0) {
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
    }

    ASSERT_SUCCESS(sink->Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink->Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t got_top2 = 0;
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 1024));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        if (out.RowAt(r)[2].AsInt64() <= 2) {
          ++got_top2;
        }
      }
    }
    src.reset();
    sink.reset();

    EXPECT_EQ(got_top2, parts.size() * 2);
    EXPECT_EQ(metrics.Snapshot().spill_bytes > 0U, expect_spill);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  };

  std::vector<int64_t> many_parts(5000);
  std::iota(many_parts.begin(), many_parts.end(), 0);
  run_win(size_t{32} << 20, many_parts, 3, false);
  run_win(size_t{32} << 10, many_parts, 3, true);
  run_win(size_t{32} << 20, {0, 100000, -100000, 1}, 3, false);
}

TEST(PipelineP3bTest, GroupAggDenseBaseCoversFirstChunkRange) {
  const Schema in1(
      "t1", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out1(
      "o1", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  const AggregateExpression sum_agg(AggregationType::kSum, ColumnValueExp("v"));

  struct Case {
    const char* name;
    int64_t lo;
    int64_t hi;
    size_t chunk_rows;
  };
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  const std::vector<Case> cases{
      {"cross_16k_span", 1000, 16999, 1024},
      {"cross_32k_span", 20000, 50000, 2048},
      {"above_16k_high_occ", 100000, 114000, 1024},
      {"above_32k_high_occ", 100000, 130000, 2048},
      {"straddle_zero", -50, 100, 1024},
      {"near_int64_min", kMin, kMin + 200, 1024},
      {"near_int64_max", kMax - 200, kMax, 1024},
  };

  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{64} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    auto sink = std::make_shared<OocGroupAggSink>(
        in1, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<const AggregateExpression*>{&sum_agg}, out1);
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    DataChunk chunk(in1, c.chunk_rows);
    const uint64_t range =
        static_cast<uint64_t>(c.hi) - static_cast<uint64_t>(c.lo);
    std::unordered_map<int64_t, int64_t> expected;
    for (size_t i = 0; i < c.chunk_rows; ++i) {
      const uint64_t off =
          i == 0 ? 0 : (i == 1 ? range : (i * 17ULL) % (range + 1ULL));
      const int64_t k = static_cast<int64_t>(static_cast<uint64_t>(c.lo) + off);
      chunk.Append(Row({Value(k), Value(int64_t{5})}));
      expected[k] += 5;
    }

    ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
    const bool dense_after_first = sink->CompactDenseActiveForTest(0);
    ASSERT_SUCCESS(sink->Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink->Finalize(&ctx));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::unordered_map<int64_t, int64_t> actual;
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 1024));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        const Row row = out.RowAt(r);
        actual[row[0].AsInt64()] = row[1].AsInt64();
      }
    }
    src.reset();
    sink.reset();

    EXPECT_TRUE(dense_after_first);
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest,
     WindowRankingTopKPartitionMapAccountingAndFinalizeSettle) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_win_meta_" + RandomString()));
  auto reader = db->BeginReadOnlyContext();

  auto drain_and_count = [](PipelineSource& src, PipelineContext& ctx,
                            size_t rn_col, int64_t max_rn) {
    EXPECT_SUCCESS(src.Open(&ctx));
    size_t got = 0;
    DataChunk out;
    while (true) {
      auto more_or = TestNextChunk(src, &ctx, &out, 1024);
      EXPECT_TRUE(more_or.HasValue());
      if (!more_or.HasValue() || !more_or.Value()) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        if (out.RowAt(r)[rn_col].AsInt64() <= max_rn) {
          ++got;
        }
      }
    }
    return got;
  };

  // Non-dense INT64 partition keys charge flat_int_part_map + part_heaps and
  // settle ghost bytes on FinalizeRankingTopK.
  {
    const Schema in_sc(
        "w", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema out_sc(
        "wo", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
               Column("rn", ValueType::kInt64)});
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    wf->partition_by = {ColumnValueExp("p")};
    wf->order_by = {{.expression = ColumnValueExp("v"), .ascending = true}};
    const std::vector<NamedExpression> outputs{{"rn", wf}};

    constexpr size_t kParts = 4000;
    auto run_sparse_int = [&](size_t op_budget, size_t workers,
                              size_t* used_pre_fin, size_t* used_post_fin,
                              bool* spilled_out) {
      QueryMemoryCoordinator coord;
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coord.AcquireGrant(op_budget));
      PipelineContext ctx(&reader, std::move(grant), workers);
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics);
      auto sink = std::make_shared<OocWindowSink>(
          in_sc, out_sc, outputs, /*preserve_input_order=*/false,
          /*spill_capable_plan=*/true, op_budget);
      ASSERT_TRUE(sink->TryEnableRankingLimit(0, 1));
      ASSERT_SUCCESS(sink->Init(&ctx, workers));
      DataChunk chunk(in_sc, 1024);
      size_t tile_idx = 0;
      for (size_t i = 0; i < kParts; ++i) {
        chunk.Append(Row({Value(static_cast<int64_t>(i) * 100'000),
                          Value(static_cast<int64_t>(i))}));
        if (chunk.Size() == 1024) {
          ASSERT_SUCCESS(
              TestConsumeChunk(*sink, &ctx, tile_idx++ % workers, chunk));
          chunk = DataChunk(in_sc, 1024);
        }
      }
      if (chunk.Size() > 0) {
        ASSERT_SUCCESS(
            TestConsumeChunk(*sink, &ctx, tile_idx++ % workers, chunk));
      }

      ASSERT_SUCCESS(sink->Combine(&ctx));
      *used_pre_fin = ctx.grant.UsedBytes();
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                            sink->Finalize(&ctx));
      *used_post_fin = ctx.grant.UsedBytes();
      const size_t got = drain_and_count(*src, ctx, 2, 1);
      src.reset();
      sink.reset();
      *spilled_out = metrics.Snapshot().spill_bytes > 0U;

      EXPECT_EQ(got, kParts);
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    };

    size_t pre = 0;
    size_t post = 0;
    bool spilled = false;
    run_sparse_int(size_t{32} << 20, 1, &pre, &post, &spilled);
    EXPECT_FALSE(spilled);
    EXPECT_GT(pre, kParts * 100U);
    EXPECT_LT(post, pre);

    run_sparse_int(size_t{256} << 10, 1, &pre, &post, &spilled);
    EXPECT_TRUE(spilled);

    run_sparse_int(size_t{64} << 20, 4, &pre, &post, &spilled);
    EXPECT_FALSE(spilled);
    EXPECT_LT(post, pre);

    run_sparse_int(size_t{256} << 10, 4, &pre, &post, &spilled);
    EXPECT_TRUE(spilled);
  }

  // VARCHAR partition keys charge varchar_part_arena + flat_varchar_part_map.
  {
    const Schema in_sc("wv", {Column("p", ValueType::kVarChar),
                              Column("v", ValueType::kInt64)});
    const Schema out_sc("wvo", {Column("p", ValueType::kVarChar),
                                Column("v", ValueType::kInt64),
                                Column("rn", ValueType::kInt64)});
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    wf->partition_by = {ColumnValueExp("p")};
    wf->order_by = {{.expression = ColumnValueExp("v"), .ascending = true}};
    const std::vector<NamedExpression> outputs{{"rn", wf}};

    constexpr size_t kParts = 2000;
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{128} << 10));
    PipelineContext ctx(&reader, std::move(grant), 1);
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);
    auto sink = std::make_shared<OocWindowSink>(
        in_sc, out_sc, outputs, /*preserve_input_order=*/false,
        /*spill_capable_plan=*/true, size_t{128} << 10);
    ASSERT_TRUE(sink->TryEnableRankingLimit(0, 1));
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    DataChunk chunk(in_sc, 1024);
    for (size_t i = 0; i < kParts; ++i) {
      std::string key = "k_" + std::to_string(i) + "_" + std::string(180, 'x');
      chunk.Append(
          Row({Value(std::move(key)), Value(static_cast<int64_t>(i))}));
      if (chunk.Size() == 1024) {
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
        chunk = DataChunk(in_sc, 1024);
      }
    }
    if (chunk.Size() > 0) {
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
    }

    ASSERT_SUCCESS(sink->Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink->Finalize(&ctx));
    const size_t got = drain_and_count(*src, ctx, 2, 1);
    src.reset();
    sink.reset();

    EXPECT_EQ(got, kParts);
    EXPECT_GT(metrics.Snapshot().spill_bytes, 0U);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // Composite partition keys charge generic_part_map + part_heaps and spill.
  {
    const Schema in_sc("wg", {Column("p1", ValueType::kInt64),
                              Column("p2", ValueType::kVarChar),
                              Column("v", ValueType::kInt64)});
    const Schema out_sc(
        "wgo",
        {Column("p1", ValueType::kInt64), Column("p2", ValueType::kVarChar),
         Column("v", ValueType::kInt64), Column("rn", ValueType::kInt64)});
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    wf->partition_by = {ColumnValueExp("p1"), ColumnValueExp("p2")};
    wf->order_by = {{.expression = ColumnValueExp("v"), .ascending = true}};
    const std::vector<NamedExpression> outputs{{"rn", wf}};

    constexpr size_t kParts = 2000;
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{128} << 10));
    PipelineContext ctx(&reader, std::move(grant), 1);
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);
    auto sink = std::make_shared<OocWindowSink>(
        in_sc, out_sc, outputs, /*preserve_input_order=*/false,
        /*spill_capable_plan=*/true, size_t{128} << 10);
    ASSERT_TRUE(sink->TryEnableRankingLimit(0, 1));
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    DataChunk chunk(in_sc, 1024);
    for (size_t i = 0; i < kParts; ++i) {
      chunk.Append(
          Row({Value(static_cast<int64_t>(i)), Value("g_" + std::to_string(i)),
               Value(static_cast<int64_t>(i))}));
      if (chunk.Size() == 1024) {
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
        chunk = DataChunk(in_sc, 1024);
      }
    }
    if (chunk.Size() > 0) {
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
    }

    ASSERT_SUCCESS(sink->Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink->Finalize(&ctx));
    const size_t got = drain_and_count(*src, ctx, 3, 1);
    src.reset();
    sink.reset();

    EXPECT_EQ(got, kParts);
    EXPECT_GT(metrics.Snapshot().spill_bytes, 0U);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3bTest, DistinctFinalizeReleasesIndexAndBudgetsParallelMerge) {
  const Schema sc(
      "d", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});

  auto run_case = [&](size_t op_budget, size_t workers, bool preserve_order,
                      size_t n_distinct, size_t reps, size_t* used_combine_out,
                      size_t* used_finalize_out, bool* spilled_consume_out,
                      bool* spilled_total_out) {
    QueryMemoryCoordinator coord;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(op_budget));
    PipelineContext ctx(nullptr, std::move(grant), workers);
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);
    auto sink = std::make_shared<OocDistinctSink>(
        sc, std::vector<slot_t>{0, 1}, "NativeDistinct",
        std::vector<Expression>{}, preserve_order);
    if (!preserve_order) {
      sink->SetEarlyStopLimit(n_distinct + 100);
    }
    ASSERT_SUCCESS(sink->Init(&ctx, workers));
    DataChunk chunk(sc, 1024);
    size_t tile_idx = 0;
    for (size_t rep = 0; rep < reps; ++rep) {
      for (size_t i = 0; i < n_distinct; ++i) {
        chunk.Append(Row({Value(static_cast<int64_t>(i)),
                          Value("payload_" + std::string(40, 'a'))}));
        if (chunk.Size() == 1024) {
          ASSERT_SUCCESS(
              TestConsumeChunk(*sink, &ctx, tile_idx++ % workers, chunk));
          chunk = DataChunk(sc, 1024);
        }
      }
    }
    if (chunk.Size() > 0) {
      ASSERT_SUCCESS(
          TestConsumeChunk(*sink, &ctx, tile_idx++ % workers, chunk));
    }

    ASSERT_SUCCESS(sink->Combine(&ctx));
    *spilled_consume_out = metrics.Snapshot().spill_bytes > 0U;
    *used_combine_out = ctx.grant.UsedBytes();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink->Finalize(&ctx));
    *used_finalize_out = ctx.grant.UsedBytes();
    ASSERT_SUCCESS(src->Open(&ctx));
    size_t got = 0;
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 1024));
      if (!more) break;
      got += out.Size();
    }
    src.reset();
    sink.reset();
    *spilled_total_out = metrics.Snapshot().spill_bytes > 0U;

    EXPECT_EQ(got, n_distinct);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  };

  size_t u_comb = 0;
  size_t u_fin = 0;
  bool sp_cons = false;
  bool sp_tot = false;

  // Single-worker path releases only.index before transferring grant_cache.
  run_case(size_t{32} << 20, 1, /*preserve_order=*/true, 8192, 1, &u_comb,
           &u_fin, &sp_cons, &sp_tot);
  EXPECT_FALSE(sp_tot);
  EXPECT_GT(u_fin, 0U);
  EXPECT_LT(u_fin, u_comb);

  // Parallel merge succeeds under generous budget with index bytes released.
  run_case(size_t{64} << 20, 4, /*preserve_order=*/false, 12000, 1, &u_comb,
           &u_fin, &sp_cons, &sp_tot);
  EXPECT_FALSE(sp_tot);
  EXPECT_GT(u_fin, 0U);
  EXPECT_LT(u_fin, u_comb);

  // Parallel merge under a budget above resident input size (including scatter
  // buckets) but below the 2x merge peak spills via budgeted overflow without
  // losing rows or leaking grant bytes.
  const size_t tight_merge_budget = u_comb + (u_fin / 2);
  size_t u_comb_t = 0;
  size_t u_fin_t = 0;
  bool sp_cons_t = false;
  bool sp_tot_t = false;
  run_case(tight_merge_budget, 4, /*preserve_order=*/false, 12000, 1, &u_comb_t,
           &u_fin_t, &sp_cons_t, &sp_tot_t);
  EXPECT_FALSE(sp_cons_t);
  EXPECT_TRUE(sp_tot_t);

  // Serial merge releases merged_idx and keeps w.unique_rows charged until
  // free.
  run_case(size_t{32} << 20, 2, /*preserve_order=*/true, 4096, 2, &u_comb,
           &u_fin, &sp_cons, &sp_tot);
  EXPECT_FALSE(sp_tot);
  EXPECT_GT(u_fin, 0U);
  EXPECT_LT(u_fin, u_comb);
}

TEST(PipelineP3bTest, VarianceAndStddevAccumulatorMergeAndPartialSerdes) {
  using relational_detail::AggregateAccumulator;
  using relational_detail::WelfordState;
  const double inf = std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const std::array<AggregationType, 4> kKinds = {
      AggregationType::kStddevSamp, AggregationType::kStddevPop,
      AggregationType::kVarSamp, AggregationType::kVarPop};
  const std::vector<std::vector<Value>> kCases = {
      {},
      {Value(), Value()},
      {Value(int64_t{42})},
      {Value(42.0)},
      {Value(int64_t{50}), Value(), Value(int64_t{60}), Value(int64_t{70})},
      {Value(7.5), Value(7.5), Value(7.5), Value(7.5)},
      {Value(int64_t{INT64_MAX}), Value(int64_t{INT64_MAX - 1}),
       Value(int64_t{INT64_MAX - 2})},
      {Value(1e16 + 1.0), Value(1e16 + 2.0), Value(1e16 + 3.0)},
      {Value(1.0), Value(2.2e304), Value(-2.2e304)},
      {Value(inf)},
      {Value(-inf)},
      {Value(nan)},
      {Value(inf), Value(-inf)},
      {Value(inf), Value(inf)},
      {Value(1.0), Value(inf)},
      {Value(1.0), Value(nan)},
      {Value(-0.0), Value(-0.0), Value(0.0)},
      {Value(int64_t{1}).WithUnsigned(), Value(int64_t{2}).WithUnsigned(),
       Value(int64_t{-1}).WithUnsigned()},
      {Value::Numeric(Numeric128::FromInt64(1025, 2)),
       Value::Numeric(Numeric128::FromInt64(1575, 2)),
       Value::Numeric(Numeric128::FromInt64(2125, 2))},
  };
  auto expect_value_close = [](const Value& actual, const Value& expected) {
    ASSERT_EQ(actual.IsNull(), expected.IsNull());
    if (expected.IsNull()) return;
    ASSERT_EQ(actual.type, ValueType::kDouble);
    ASSERT_EQ(expected.type, ValueType::kDouble);
    const double a = actual.value.double_value;
    const double e = expected.value.double_value;
    if (std::isnan(e)) {
      EXPECT_TRUE(std::isnan(a)) << "actual=" << a;
    } else if (std::isinf(e)) {
      EXPECT_EQ(a, e);
    } else {
      EXPECT_NEAR(a, e, 1e-11 * std::max(1.0, std::abs(e)));
    }
  };

  for (const AggregationType kind : kKinds) {
    const AggregateExpression expr(kind, ColumnValueExp("x"));
    AggregateAccumulator probe(&expr);
    EXPECT_TRUE(probe.CanMerge());
    EXPECT_TRUE(probe.CanSerializePartial());

    for (const auto& vals : kCases) {
      AggregateAccumulator serial(&expr);
      for (const Value& v : vals) ASSERT_SUCCESS(serial.Add(v));
      ASSIGN_OR_ASSERT_FAIL(Value, expected, serial.TryFinish());

      for (size_t split = 0; split <= vals.size(); ++split) {
        AggregateAccumulator left(&expr);
        AggregateAccumulator right(&expr);
        for (size_t i = 0; i < split; ++i) ASSERT_SUCCESS(left.Add(vals[i]));
        for (size_t i = split; i < vals.size(); ++i)
          ASSERT_SUCCESS(right.Add(vals[i]));

        std::string left_wire;
        std::string right_wire;
        ASSERT_SUCCESS(left.SerializePartialState(&left_wire));
        ASSERT_SUCCESS(right.SerializePartialState(&right_wire));

        ASSERT_SUCCESS(left.Merge(right));
        ASSIGN_OR_ASSERT_FAIL(Value, merged, left.TryFinish());
        expect_value_close(merged, expected);

        AggregateAccumulator restored(&expr);
        std::string_view lsv(left_wire);
        std::string_view rsv(right_wire);
        ASSERT_SUCCESS(restored.MergeSerializedPartialState(&lsv));
        ASSERT_SUCCESS(restored.MergeSerializedPartialState(&rsv));
        EXPECT_TRUE(lsv.empty());
        EXPECT_TRUE(rsv.empty());
        ASSIGN_OR_ASSERT_FAIL(Value, ser_val, restored.TryFinish());
        expect_value_close(ser_val, expected);
      }
    }

    auto p_expr =
        std::make_shared<AggregateExpression>(kind, ColumnValueExp("x"));
    auto c_expr =
        std::make_shared<AggregateExpression>(kind, ColumnValueExp("x"));
    auto f_expr =
        std::make_shared<AggregateExpression>(kind, ColumnValueExp("x"));
    p_expr->SetPartialMode(PartialAggMode::kPartial);
    c_expr->SetPartialMode(PartialAggMode::kCombine);
    f_expr->SetPartialMode(PartialAggMode::kFinal);
    AggregateAccumulator p0(p_expr.get());
    AggregateAccumulator p1(p_expr.get());
    AggregateAccumulator p_empty(p_expr.get());
    ASSERT_SUCCESS(p0.Add(Value(10.0)));
    ASSERT_SUCCESS(p0.Add(Value(20.0)));
    ASSERT_SUCCESS(p1.Add(Value(30.0)));
    ASSIGN_OR_ASSERT_FAIL(Value, b0, p0.TryFinish());
    ASSIGN_OR_ASSERT_FAIL(Value, b1, p1.TryFinish());
    ASSIGN_OR_ASSERT_FAIL(Value, b_empty, p_empty.TryFinish());
    EXPECT_TRUE(b_empty.IsNull());
    AggregateAccumulator comb(c_expr.get());
    ASSERT_SUCCESS(comb.Add(b0));
    ASSERT_SUCCESS(comb.Add(b_empty));
    ASSIGN_OR_ASSERT_FAIL(Value, bc, comb.TryFinish());
    AggregateAccumulator fin(f_expr.get());
    ASSERT_SUCCESS(fin.Add(bc));
    ASSERT_SUCCESS(fin.Add(b1));
    ASSIGN_OR_ASSERT_FAIL(Value, final_val, fin.TryFinish());
    AggregateAccumulator ref(&expr);
    for (double v : {10.0, 20.0, 30.0}) ASSERT_SUCCESS(ref.Add(Value(v)));
    ASSIGN_OR_ASSERT_FAIL(Value, ref_val, ref.TryFinish());
    expect_value_close(final_val, ref_val);

    const AggregateExpression distinct_expr(kind, ColumnValueExp("x"),
                                            /*distinct=*/true);
    const AggregateAccumulator distinct_acc(&distinct_expr);
    EXPECT_FALSE(distinct_acc.CanMerge());
    EXPECT_FALSE(distinct_acc.CanSerializePartial());

    AggregateAccumulator bad(&expr);
    std::string_view truncated("abc", 3);
    EXPECT_EQ(bad.MergeSerializedPartialState(&truncated).GetCode(),
              StatusCode::kCorrupt);
    std::string neg_cnt(WelfordState::kPartialEncodedBytes, '\0');
    const int64_t minus_one = -1;
    std::memcpy(neg_cnt.data(), &minus_one, sizeof(minus_one));
    std::string_view neg_sv(neg_cnt);
    EXPECT_EQ(bad.MergeSerializedPartialState(&neg_sv).GetCode(),
              StatusCode::kCorrupt);
    std::string bad_flags = neg_cnt;
    const int64_t one = 1;
    std::memcpy(bad_flags.data(), &one, sizeof(one));
    bad_flags[sizeof(int64_t)] = static_cast<char>(0x0F);
    std::string_view bad_flags_sv(bad_flags);
    EXPECT_EQ(bad.MergeSerializedPartialState(&bad_flags_sv).GetCode(),
              StatusCode::kCorrupt);

    AggregateAccumulator ovf(&expr);
    WelfordState ws{};
    int64_t cnt = 0;
    ws.Add(&cnt, platform::ExtendedFloat{1.0});
    ASSERT_SUCCESS(ovf.SetWelford(INT64_MAX, ws));
    AggregateAccumulator rhs(&expr);
    ASSERT_SUCCESS(rhs.Add(Value(2.0)));
    EXPECT_EQ(ovf.Merge(rhs).GetCode(), StatusCode::kIsInfinity);
  }

  // Tightly clustered INT64_MAX / UINT64_MAX inputs whose intermediate means
  // are non-half-integers (1 ULP of unshifted 64-bit ExtendedFloat is 0.5 / 1).
  auto check_shifted_cluster = [](const std::array<Value, 5>& vals) {
    const AggregateExpression vs_expr(AggregationType::kVarSamp,
                                      ColumnValueExp("x"));
    const AggregateExpression vp_expr(AggregationType::kVarPop,
                                      ColumnValueExp("x"));
    for (const auto& [expr, want] :
         std::array<std::pair<const AggregateExpression*, double>, 2>{
             {{&vs_expr, 2.5}, {&vp_expr, 2.0}}}) {
      AggregateAccumulator serial_perm(expr);
      for (const size_t idx : {1U, 3U, 0U, 2U, 4U}) {
        ASSERT_SUCCESS(serial_perm.Add(vals[idx]));
      }
      ASSIGN_OR_ASSERT_FAIL(Value, perm_v, serial_perm.TryFinish());
      EXPECT_NEAR(perm_v.value.double_value, want, 1e-12);

      AggregateAccumulator w0(expr);
      AggregateAccumulator w2(expr);
      AggregateAccumulator w4(expr);
      AggregateAccumulator w6(expr);
      ASSERT_SUCCESS(w0.Add(vals[1]));
      ASSERT_SUCCESS(w2.Add(vals[0]));
      ASSERT_SUCCESS(w2.Add(vals[4]));
      ASSERT_SUCCESS(w4.Add(vals[3]));
      ASSERT_SUCCESS(w6.Add(vals[2]));
      AggregateAccumulator merged(expr);
      for (const auto* part : {&w0, &w2, &w4, &w6}) {
        std::string wire;
        ASSERT_SUCCESS(part->SerializePartialState(&wire));
        std::string_view sv(wire);
        ASSERT_SUCCESS(merged.MergeSerializedPartialState(&sv));
        EXPECT_TRUE(sv.empty());
      }
      ASSIGN_OR_ASSERT_FAIL(Value, merged_v, merged.TryFinish());
      EXPECT_NEAR(merged_v.value.double_value, want, 1e-12);
    }
  };
  check_shifted_cluster(
      {Value(int64_t{INT64_MAX}), Value(int64_t{INT64_MAX - 1}),
       Value(int64_t{INT64_MAX - 2}), Value(int64_t{INT64_MAX - 3}),
       Value(int64_t{INT64_MAX - 4})});
  check_shifted_cluster(
      {Value(int64_t{-1}).WithUnsigned(), Value(int64_t{-2}).WithUnsigned(),
       Value(int64_t{-3}).WithUnsigned(), Value(int64_t{-4}).WithUnsigned(),
       Value(int64_t{-5}).WithUnsigned()});
}

TEST(PipelineP3bTest, VarianceAndStddevCompactParallelRadixAndSpill) {
  using relational_detail::AggregateAccumulator;
  const Schema schema(
      "t",
      {Column("k", ValueType::kInt64), Column("vi", ValueType::kInt64),
       Column("vd", ValueType::kDouble), Column("vn", ValueType::kNumeric)});
  const Schema out_schema(
      "o",
      {Column("k", ValueType::kInt64), Column("ssi", ValueType::kDouble),
       Column("spi", ValueType::kDouble), Column("vsi", ValueType::kDouble),
       Column("vpi", ValueType::kDouble), Column("ssd", ValueType::kDouble),
       Column("vsn", ValueType::kDouble)});
  auto make_aggs = []() -> std::vector<Expression> {
    return {
        AggregateExpressionExp(AggregationType::kStddevSamp,
                               ColumnValueExp("vi")),
        AggregateExpressionExp(AggregationType::kStddevPop,
                               ColumnValueExp("vi")),
        AggregateExpressionExp(AggregationType::kVarSamp, ColumnValueExp("vi")),
        AggregateExpressionExp(AggregationType::kVarPop, ColumnValueExp("vi")),
        AggregateExpressionExp(AggregationType::kStddevSamp,
                               ColumnValueExp("vd")),
        AggregateExpressionExp(AggregationType::kVarSamp,
                               ColumnValueExp("vn"))};
  };
  constexpr size_t kWorkers = 8;
  constexpr size_t kGroups = 4999;
  constexpr size_t kRows = 20000;
  const double inf = std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const auto aggs_ref = make_aggs();
  std::unordered_map<int64_t, std::vector<AggregateAccumulator>> expected;
  std::vector<Row> all_rows;
  all_rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const int64_t k = static_cast<int64_t>(i % kGroups);
    Value vi;
    Value vd;
    Value vn;
    if (k == 0) {
      vi = Value();
      vd = Value();
      vn = Value();
    } else if (k == 1 && i >= kGroups) {
      continue;
    } else if (k == 2) {
      vi = Value(int64_t{INT64_MAX - static_cast<int64_t>(i / kGroups)});
      vd = Value(i == 2 ? inf : 3.0);
      vn = Value::Numeric(
          Numeric128::FromInt64(100 + static_cast<int64_t>(i), 2));
    } else if (k == 3) {
      vi = Value(int64_t{5});
      vd = Value(i == 3 ? nan : -0.0);
      vn = Value();
    } else if (i % 5 != 0) {
      vi = Value(static_cast<int64_t>((i * 37) % 1000) - 500);
      vd = Value(static_cast<double>(vi.value.int_value) * 0.25);
      vn = Value::Numeric(
          Numeric128::FromInt64(vi.value.int_value * 100 + 25, 2));
    }
    all_rows.push_back(Row({Value(k), vi, vd, vn}));
    auto it = expected.find(k);
    if (it == expected.end()) {
      std::vector<AggregateAccumulator> accs;
      accs.reserve(aggs_ref.size());
      for (const auto& e : aggs_ref) {
        accs.emplace_back(&e->AsAggregateExpression());
      }
      it = expected.emplace(k, std::move(accs)).first;
    }
    ASSERT_SUCCESS(it->second[0].Add(vi));
    ASSERT_SUCCESS(it->second[1].Add(vi));
    ASSERT_SUCCESS(it->second[2].Add(vi));
    ASSERT_SUCCESS(it->second[3].Add(vi));
    ASSERT_SUCCESS(it->second[4].Add(vd));
    ASSERT_SUCCESS(it->second[5].Add(vn));
  }
  auto expect_row_close = [](const Value& actual, const Value& ref) {
    ASSERT_EQ(actual.IsNull(), ref.IsNull());
    if (ref.IsNull()) return;
    ASSERT_EQ(actual.type, ValueType::kDouble);
    const double a = actual.value.double_value;
    const double e = ref.value.double_value;
    if (std::isnan(e)) {
      EXPECT_TRUE(std::isnan(a));
    } else if (std::isinf(e)) {
      EXPECT_EQ(a, e);
    } else {
      EXPECT_NEAR(a, e, 1e-10 * std::max(1.0, std::abs(e)));
    }
  };
  struct Mode {
    size_t workers;
    size_t budget;
    bool always_spill;
    bool expect_spill;
  };
  const std::array<Mode, 4> kModes = {{
      {1, size_t{64} << 20, false, false},
      {kWorkers, size_t{64} << 20, false, false},
      {4, size_t{512} << 10, false, true},
      {2, size_t{64} << 20, true, true},
  }};

  for (const Mode& mode : kModes) {
    SCOPED_TRACE("workers=" + std::to_string(mode.workers) +
                 " budget=" + std::to_string(mode.budget) +
                 " always_spill=" + std::to_string(mode.always_spill));
    TestKnobsGuard knobs(mode.budget, mode.always_spill);
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(mode.budget));
    PipelineContext ctx(nullptr, std::move(grant), mode.workers);
    OocGroupAggSink sink(schema, {ColumnValueExp("k")}, make_aggs(),
                         out_schema);
    ASSERT_TRUE(sink.SupportsParallelConsume());
    ASSERT_SUCCESS(sink.Init(&ctx, mode.workers));
    ASSERT_TRUE(sink.CompactCapableForTest());

    OocQueryMetrics metrics;
    uint64_t row_conversions = 0;
    std::unordered_map<int64_t, Row> actual;
    {
      OocQueryScope scope(&metrics);
      ASSERT_SUCCESS(RunParallelTasks(mode.workers, [&](size_t wi) -> Status {
        DataChunk chunk(schema, kDefaultVectorSize);
        for (size_t i = wi; i < all_rows.size(); i += mode.workers) {
          chunk.Append(all_rows[i]);
          if (chunk.Size() == kDefaultVectorSize) {
            RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, wi, chunk));
            chunk.Reset();
          }
        }
        if (chunk.Size() > 0) {
          RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, wi, chunk));
        }
        return Status::kSuccess;
      }));
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                            sink.Finalize(&ctx));
      if (!mode.expect_spill && mode.workers > 1) {
        EXPECT_TRUE(source->SupportsParallelPull());
      }
      ASSERT_SUCCESS(source->Open(&ctx));
      DataChunk output;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, got,
                              TestNextChunk(*source, &ctx, &output, 256));
        if (!got) break;
        for (size_t i = 0; i < output.Size(); ++i) {
          // Read columns directly so DataChunk::RowAt does not increment
          // OocQueryScope::row_conversions while verifying the operator itself.
          const size_t phys = output.MapRowIndex(i);
          std::vector<Value> vals;
          vals.reserve(output.ColumnCount());
          for (size_t c = 0; c < output.ColumnCount(); ++c) {
            vals.push_back(output.ColumnAt(c).ValueAt(phys));
          }
          ASSERT_FALSE(vals[0].IsNull());
          actual.emplace(vals[0].value.int_value, Row(std::move(vals)));
        }
      }
      row_conversions = metrics.Snapshot().row_conversions;
      source.reset();
    }

    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    if (mode.expect_spill) {
      EXPECT_GT(ctx.spill_store.Stats().bytes_written, 0U);
    } else {
      EXPECT_EQ(row_conversions, 0U);
    }
    ASSERT_EQ(actual.size(), expected.size());
    for (auto& [k, accs] : expected) {
      const auto it = actual.find(k);
      ASSERT_NE(it, actual.end());
      for (size_t a = 0; a < accs.size(); ++a) {
        SCOPED_TRACE("k=" + std::to_string(k) + " a=" + std::to_string(a));
        ASSIGN_OR_ASSERT_FAIL(Value, ref, accs[a].TryFinish());
        expect_row_close(it->second[1 + a], ref);
      }
    }
  }
}

TEST(PipelineP3bTest, VarianceAndStddevQ39ShapeUngroupedAndModifiers) {
  const Schema q39_in(
      "inv",
      {Column("w_name", ValueType::kVarChar), Column("w_sk", ValueType::kInt64),
       Column("i_sk", ValueType::kInt64), Column("d_moy", ValueType::kInt64),
       Column("qty", ValueType::kInt64)});
  const Schema q39_out(
      "o",
      {Column("w_name", ValueType::kVarChar), Column("w_sk", ValueType::kInt64),
       Column("i_sk", ValueType::kInt64), Column("d_moy", ValueType::kInt64),
       Column("stdev", ValueType::kDouble),
       Column("mean", ValueType::kDouble)});
  const std::vector<Expression> q39_keys = {
      ColumnValueExp("w_name"), ColumnValueExp("w_sk"), ColumnValueExp("i_sk"),
      ColumnValueExp("d_moy")};
  const std::vector<Expression> q39_aggs = {
      AggregateExpressionExp(AggregationType::kStddevSamp,
                             ColumnValueExp("qty")),
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("qty"))};
  constexpr size_t kBudget = size_t{64} << 20;
  TestKnobsGuard knobs(kBudget);
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(kBudget));
  PipelineContext ctx(nullptr, std::move(grant), 4);
  OocGroupAggSink q39_sink(q39_in, q39_keys, q39_aggs, q39_out);
  ASSERT_TRUE(q39_sink.SupportsParallelConsume());
  ASSERT_SUCCESS(q39_sink.Init(&ctx, 4));
  ASSERT_TRUE(q39_sink.CompactCapableForTest());

  OocQueryMetrics metrics;
  size_t out_rows = 0;
  uint64_t row_conversions = 0;
  {
    OocQueryScope scope(&metrics);
    ASSERT_SUCCESS(RunParallelTasks(4, [&](size_t wi) -> Status {
      DataChunk chunk(q39_in, kDefaultVectorSize);
      for (int i = 0; i < 1200; ++i) {
        const int g = i % 200;
        chunk.Append(
            Row({Value("wh_" + std::to_string(g % 5)), Value(int64_t{g % 5}),
                 Value(int64_t{g}), Value(int64_t{(g % 2) + 1}),
                 Value(int64_t{(i * 13 + static_cast<int>(wi)) % 97})}));
        if (chunk.Size() == kDefaultVectorSize) {
          RETURN_IF_FAIL(TestConsumeChunk(q39_sink, &ctx, wi, chunk));
          chunk.Reset();
        }
      }
      if (chunk.Size() > 0) {
        RETURN_IF_FAIL(TestConsumeChunk(q39_sink, &ctx, wi, chunk));
      }
      return Status::kSuccess;
    }));
    ASSERT_SUCCESS(q39_sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          q39_sink.Finalize(&ctx));
    ASSERT_SUCCESS(source->Open(&ctx));
    DataChunk output;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            TestNextChunk(*source, &ctx, &output, 128));
      if (!got) break;
      out_rows += output.Size();
    }
    row_conversions = metrics.Snapshot().row_conversions;
    source.reset();
  }

  EXPECT_EQ(out_rows, 200U);
  EXPECT_EQ(row_conversions, 0U);
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);

  const Schema scalar_in("s", {Column("x", ValueType::kDouble)});
  const Schema scalar_out("o", {Column("ss", ValueType::kDouble),
                                Column("sp", ValueType::kDouble)});
  OocGroupAggSink scalar_sink(
      scalar_in, {},
      {AggregateExpressionExp(AggregationType::kStddevSamp,
                              ColumnValueExp("x")),
       AggregateExpressionExp(AggregationType::kStddevPop,
                              ColumnValueExp("x"))},
      scalar_out);
  ASSERT_TRUE(scalar_sink.SupportsParallelConsume());
  ASSERT_SUCCESS(scalar_sink.Init(&ctx, 2));
  ASSERT_TRUE(scalar_sink.CompactCapableForTest());
  DataChunk c0(scalar_in);
  c0.Append(Row({Value(10.0)}));
  c0.Append(Row({Value(20.0)}));
  DataChunk c1(scalar_in);
  c1.Append(Row({Value(30.0)}));
  ASSERT_SUCCESS(TestConsumeChunk(scalar_sink, &ctx, 0, c0));
  ASSERT_SUCCESS(TestConsumeChunk(scalar_sink, &ctx, 1, c1));
  ASSERT_SUCCESS(scalar_sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, scalar_src,
                        scalar_sink.Finalize(&ctx));
  ASSERT_SUCCESS(scalar_src->Open(&ctx));
  DataChunk scalar_res;
  ASSIGN_OR_ASSERT_FAIL(bool, got_scalar,
                        TestNextChunk(*scalar_src, &ctx, &scalar_res, 16));
  ASSERT_TRUE(got_scalar);
  ASSERT_EQ(scalar_res.Size(), 1U);
  EXPECT_NEAR(scalar_res.RowAt(0)[0].value.double_value, 10.0, 1e-12);
  EXPECT_NEAR(scalar_res.RowAt(0)[1].value.double_value,
              10.0 * std::sqrt(2.0 / 3.0), 1e-12);
  scalar_src.reset();
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);

  {
    auto distinct_agg = std::make_shared<AggregateExpression>(
        AggregationType::kStddevSamp, ColumnValueExp("x"), /*distinct=*/true);
    OocGroupAggSink distinct_sink(
        scalar_in, {}, {distinct_agg},
        Schema("o", {Column("ss", ValueType::kDouble)}));
    EXPECT_FALSE(distinct_sink.SupportsParallelConsume());
    ASSERT_SUCCESS(distinct_sink.Init(&ctx, 2));
    EXPECT_FALSE(distinct_sink.CompactCapableForTest());
  }

  auto filter_agg = std::make_shared<AggregateExpression>(
      AggregationType::kVarSamp, ColumnValueExp("x"));
  filter_agg->SetWhereFilter(BinaryExpressionExp(ColumnValueExp("x"),
                                                 BinaryOperation::kGreaterThan,
                                                 ConstantValueExp(Value(0.0))));
  OocGroupAggSink filter_sink(scalar_in, {}, {filter_agg},
                              Schema("o", {Column("vs", ValueType::kDouble)}));
  EXPECT_TRUE(filter_sink.SupportsParallelConsume());
  ASSERT_SUCCESS(filter_sink.Init(&ctx, 2));
  EXPECT_FALSE(filter_sink.CompactCapableForTest());
  DataChunk f0(scalar_in);
  f0.Append(Row({Value(-50.0)}));
  f0.Append(Row({Value(10.0)}));
  f0.Append(Row({Value(20.0)}));
  DataChunk f1(scalar_in);
  f1.Append(Row({Value(-1.0)}));
  f1.Append(Row({Value(30.0)}));
  ASSERT_SUCCESS(TestConsumeChunk(filter_sink, &ctx, 0, f0));
  ASSERT_SUCCESS(TestConsumeChunk(filter_sink, &ctx, 1, f1));
  ASSERT_SUCCESS(filter_sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, filter_src,
                        filter_sink.Finalize(&ctx));
  ASSERT_SUCCESS(filter_src->Open(&ctx));
  DataChunk filter_res;
  ASSIGN_OR_ASSERT_FAIL(bool, got_filter,
                        TestNextChunk(*filter_src, &ctx, &filter_res, 16));
  ASSERT_TRUE(got_filter);
  ASSERT_EQ(filter_res.Size(), 1U);
  EXPECT_NEAR(filter_res.RowAt(0)[0].value.double_value, 100.0, 1e-12);
  filter_src.reset();

  const Schema u64_in(
      "u", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema u64_out(
      "o", {Column("k", ValueType::kInt64), Column("vs", ValueType::kDouble)});
  OocGroupAggSink u64_sink(
      u64_in, {ColumnValueExp("k")},
      {AggregateExpressionExp(AggregationType::kVarSamp, ColumnValueExp("v"))},
      u64_out);
  ASSERT_SUCCESS(u64_sink.Init(&ctx, 1));
  ASSERT_TRUE(u64_sink.CompactCapableForTest());
  DataChunk uc(u64_in);
  uc.Append(Row({Value(int64_t{1}), Value(int64_t{1}).WithUnsigned()}));
  uc.Append(Row({Value(int64_t{1}), Value(int64_t{2}).WithUnsigned()}));
  uc.Append(Row({Value(int64_t{1}), Value(int64_t{-1}).WithUnsigned()}));
  ASSERT_SUCCESS(TestConsumeChunk(u64_sink, &ctx, 0, uc));
  ASSERT_SUCCESS(u64_sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, u64_src,
                        u64_sink.Finalize(&ctx));
  ASSERT_SUCCESS(u64_src->Open(&ctx));
  DataChunk u64_res;
  ASSIGN_OR_ASSERT_FAIL(bool, got_u64,
                        TestNextChunk(*u64_src, &ctx, &u64_res, 16));
  ASSERT_TRUE(got_u64);
  ASSERT_EQ(u64_res.Size(), 1U);
  EXPECT_GT(u64_res.RowAt(0)[1].value.double_value, 1.0e20);
  u64_src.reset();
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3bTest, SerialWindowTupleAppendOomReturnsStatusAndReleasesGrant) {
  auto db =
      Database::Create("p3b_win_append_oom_" + RandomString()).MoveValue();
  {
    auto txn = db->BeginContext();
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{64} << 20));
    PipelineContext ctx(&txn, std::move(grant), 1);
    const Schema schema(
        "in", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const auto rn = MakeWindowCall(
        "ROW_NUMBER", {},
        {{.expression = ColumnValueExp("k"), .ascending = true}});
    OocWindowSink sink(
        schema, schema + Schema("out", {Column("rn", ValueType::kInt64)}),
        {NamedExpression("rn", rn)}, /*preserve_input_order=*/false,
        /*spill_capable_plan=*/true, size_t{64} << 20);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk chunk(schema);
    for (int64_t i = 0; i < 64; ++i) {
      chunk.Append(Row({Value(i), Value(i * 3)}));
    }
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    ASSERT_SUCCESS(TileViewFromDataChunk(chunk, arena, &tile));
    const ScopeExit clear_hook(
        [] { ooc::TupleDataCollection::SetBeforeAppendTileHookForTest({}); });
    ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));

    ooc::TupleDataCollection::SetBeforeAppendTileHookForTest(
        [] { throw std::bad_alloc(); });
    const Status oom = sink.ConsumeTile(&ctx, 0, tile);
    ooc::TupleDataCollection::SetBeforeAppendTileHookForTest({});
    const size_t used_after = ctx.grant.UsedBytes();

    EXPECT_EQ(oom.GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(used_after, 0U);
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest, RankingTopKHeapsGrowPastInitialCapacityWithParity) {
  // limit > 16 grows every per-partition heap past its initial reservation;
  // the many ties make RANK keep peer suffixes beyond the limit as well.
  auto db =
      Database::Create("p3b_topk_heap_grow_" + RandomString()).MoveValue();
  {
    auto txn = db->BeginContext();
    const Schema in_schema(
        "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
              Column("id", ValueType::kInt64)});
    const Schema out_schema =
        in_schema + Schema("w", {Column("rn", ValueType::kInt64)});
    constexpr size_t kLimit = 40;
    std::vector<Row> rows;
    rows.reserve(900);
    for (int64_t i = 0; i < 900; ++i) {
      const Value p = (i % 37 == 0) ? Value() : Value(i % 3);
      rows.push_back(Row({p, Value((i * 7) % 50), Value(i)}));
    }

    for (const std::string fn : {"ROW_NUMBER", "RANK", "DENSE_RANK"}) {
      SCOPED_TRACE(fn);
      auto call = std::make_shared<WindowFunctionCallExpression>();
      call->function = fn;
      call->partition_by = {ColumnValueExp("p")};
      call->order_by = {WindowOrderTerm{.expression = ColumnValueExp("v"),
                                        .ascending = true}};
      if (fn == "ROW_NUMBER") {
        call->order_by.push_back(WindowOrderTerm{
            .expression = ColumnValueExp("id"), .ascending = true});
      }
      const std::vector<NamedExpression> outputs{NamedExpression("rn", call)};
      auto run_case = [&](std::optional<size_t> limit, size_t workers,
                          bool always_spill) -> std::vector<std::string> {
        TestKnobsGuard knobs(size_t{4} << 20, always_spill);
        QueryMemoryCoordinator coord(nullptr);
        auto grant_or = coord.AcquireGrant(size_t{4} << 20);
        EXPECT_TRUE(grant_or.HasValue());
        PipelineContext ctx(&txn, grant_or.MoveValue(), workers);
        OocWindowSink sink(in_schema, out_schema, outputs,
                           /*preserve_input_order=*/false,
                           /*spill_capable_plan=*/true);
        if (limit.has_value()) {
          EXPECT_TRUE(sink.TryEnableRankingLimit(0, *limit));
        }
        EXPECT_EQ(sink.Init(&ctx, workers), Status::kSuccess);
        for (size_t base = 0; base < rows.size(); base += 64) {
          DataChunk chunk(in_schema, 64);
          for (size_t i = base; i < std::min(rows.size(), base + 64); ++i) {
            chunk.Append(rows[i]);
          }
          EXPECT_EQ(TestConsumeChunk(sink, &ctx, (base / 64) % workers, chunk),
                    Status::kSuccess);
        }
        EXPECT_EQ(sink.Combine(&ctx), Status::kSuccess);
        auto src_or = sink.Finalize(&ctx);
        EXPECT_TRUE(src_or.HasValue());
        if (!src_or.HasValue()) {
          return {};
        }
        auto src = src_or.MoveValue();
        EXPECT_EQ(src->Open(&ctx), Status::kSuccess);
        std::vector<std::string> result;
        DataChunk out;
        for (;;) {
          auto got = TestNextChunk(*src, &ctx, &out, 128);
          EXPECT_TRUE(got.HasValue());
          if (!got.HasValue() || !got.Value()) break;
          for (size_t r = 0; r < out.Size(); ++r) {
            const Row row = out.RowAt(r);
            if (row[3].AsInt64() <= static_cast<int64_t>(kLimit)) {
              std::ostringstream os;
              os << row[0] << '|' << row[1] << '|' << row[2] << '|' << row[3];
              result.push_back(os.str());
            }
          }
        }
        src.reset();
        EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
        std::sort(result.begin(), result.end());
        return result;
      };

      const auto expected = run_case(std::nullopt, 1, false);
      const auto serial = run_case(kLimit, 1, false);
      const auto parallel = run_case(kLimit, 2, false);
      const auto spilled = run_case(kLimit, 1, true);

      EXPECT_GT(expected.size(), 3 * kLimit);
      EXPECT_EQ(serial, expected);
      EXPECT_EQ(parallel, expected);
      EXPECT_EQ(spilled, expected);
    }
  }
  db->DeleteAll();
}

namespace {

class Exec01ParallelTestSource final : public PipelineSource {
 public:
  Exec01ParallelTestSource(std::vector<Row> rows, size_t max_workers,
                           std::optional<uint64_t> est_override = std::nullopt)
      : rows_(std::move(rows)),
        max_workers_(std::max<size_t>(1, max_workers)),
        est_override_(est_override) {}

  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return true;
  }
  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return true;
  }
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return est_override_.has_value() ? est_override_
                                     : std::optional<uint64_t>(rows_.size());
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* /*ctx*/) override {
    return max_workers_;
  }
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override {
    if (opened_.load(std::memory_order_acquire) || !group || group->empty()) {
      return false;
    }
    std::lock_guard<std::mutex> lock(rf_mu_);
    rfs_.push_back(BoundRf{group, column, type});
    attached_rf_count.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  Status Open(PipelineContext* /*ctx*/) override {
    opened_.store(true, std::memory_order_release);
    next_row_.store(0, std::memory_order_release);
    return Status::kSuccess;
  }
  Status OpenParallel(PipelineContext* /*ctx*/, size_t worker_count) override {
    opened_.store(true, std::memory_order_release);
    opened_parallel_workers.store(worker_count, std::memory_order_relaxed);
    next_row_.store(0, std::memory_order_release);
    return Status::kSuccess;
  }
  void ReleaseParallelWorker(size_t /*worker_id*/) noexcept override {
    released_workers.fetch_add(1, std::memory_order_relaxed);
  }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    return Pull(ctx, arena, out, max_rows);
  }
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t /*worker_id*/,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    return Pull(ctx, arena, out, max_rows);
  }
  [[nodiscard]] std::string Describe() const override {
    return "Exec01ParallelTestSource";
  }

  std::atomic<size_t> opened_parallel_workers{0};
  std::atomic<size_t> released_workers{0};
  std::atomic<size_t> attached_rf_count{0};
  std::atomic<uint64_t> rf_rejected_rows{0};

 private:
  struct BoundRf {
    std::shared_ptr<const RuntimeFilterGroup> group;
    slot_t col{0};
    ValueType type{ValueType::kNull};
  };

  bool PassesFilters(const Row& row) {
    for (const BoundRf& rf : rfs_) {
      if (rf.col >= row.Count()) continue;
      const Value& v = row[rf.col];
      if (rf.group->RejectsAll() || v.IsNull()) {
        rf_rejected_rows.fetch_add(1, std::memory_order_relaxed);
        return false;
      }
      if (rf.type == ValueType::kVarChar && v.type == ValueType::kVarChar) {
        if (rf.group->RejectString(v.AsStringView())) {
          rf_rejected_rows.fetch_add(1, std::memory_order_relaxed);
          return false;
        }
      } else if ((rf.type == ValueType::kInt64 || rf.type == ValueType::kDate ||
                  rf.type == ValueType::kTime) &&
                 v.type == rf.type) {
        if (rf.group->Reject(v.value.int_value)) {
          rf_rejected_rows.fetch_add(1, std::memory_order_relaxed);
          return false;
        }
      }
    }
    return true;
  }

  StatusOr<bool> Pull(PipelineContext* ctx, TileArena& arena, TileView* out,
                      size_t max_rows) {
    out->Reset();
    const size_t step = std::min<size_t>(std::max<size_t>(1, max_rows), 1024);
    for (;;) {
      if (ctx != nullptr) RETURN_IF_FAIL(ctx->CheckCancelled());
      const size_t begin = next_row_.fetch_add(step, std::memory_order_acq_rel);
      if (begin >= rows_.size()) return false;
      const size_t end = std::min(rows_.size(), begin + step);
      DataChunk chunk;
      for (size_t i = begin; i < end; ++i) {
        if (PassesFilters(rows_[i])) chunk.Append(rows_[i]);
      }
      if (chunk.Size() == 0) continue;
      RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, out));
      return true;
    }
  }

  std::vector<Row> rows_;
  size_t max_workers_{1};
  std::optional<uint64_t> est_override_;
  std::atomic<bool> opened_{false};
  std::atomic<size_t> next_row_{0};
  std::mutex rf_mu_;
  std::vector<BoundRf> rfs_;
};

std::vector<std::string> Exec01SortedStrings(const std::vector<Row>& rows) {
  std::vector<std::string> out;
  out.reserve(rows.size());
  for (const Row& r : rows) out.push_back(r.ToString());
  std::sort(out.begin(), out.end());
  return out;
}

size_t Exec01ParseJoinChainParts(const std::string& explain) {
  const size_t pos = explain.find("JoinPartitionChain(");
  if (pos == std::string::npos) return 0;
  const size_t ppos = explain.find("parts=", pos);
  if (ppos == std::string::npos) return 0;
  return static_cast<size_t>(std::stoull(explain.substr(ppos + 6)));
}

}  // namespace

TEST(PipelineP3bTest, Exec01JoinPartitionChainParallelDopAndDynamicParts) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const Schema fact_s(
      "f", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema dim_s(
      "d", {Column("dk", ValueType::kInt64), Column("w", ValueType::kInt64)});
  const Schema join_s = fact_s + dim_s;
  const Schema out_s(
      "o", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64)});

  constexpr size_t kFactRows = 16384;
  constexpr size_t kDimRows = 4096;
  std::vector<Row> fact_rows;
  fact_rows.reserve(kFactRows);
  for (size_t i = 0; i < kFactRows; ++i) {
    const Value k =
        (i % 101 == 0) ? Value() : Value(static_cast<int64_t>(i % 2048));
    fact_rows.push_back(Row({k, Value(static_cast<int64_t>(i))}));
  }
  std::vector<Row> dim_rows;
  dim_rows.reserve(kDimRows);
  for (size_t i = 0; i < kDimRows; ++i) {
    const Value k =
        (i % 89 == 0) ? Value() : Value(static_cast<int64_t>(i % 2048));
    dim_rows.push_back(Row({k, Value(static_cast<int64_t>(i * 3))}));
  }

  auto run = [&](size_t dop, size_t budget_bytes, size_t est_build_bytes,
                 bool always_spill, bool dynamic_filter,
                 std::string* explain_out,
                 PipelineExecutionMetrics* metrics_out,
                 size_t* probe_par_workers_out) {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = fact_s;
    spec.right_schema = dim_s;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.dynamic_filter = dynamic_filter;
    spec.estimated_build_bytes = est_build_bytes;
    spec.estimated_probe_rows = kFactRows;
    auto jc = std::make_shared<OocHashJoinContext>(spec);
    auto fsrc = std::make_shared<Exec01ParallelTestSource>(fact_rows, dop);
    auto dsrc = std::make_shared<Exec01ParallelTestSource>(dim_rows, dop);
    auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
        jc, fsrc, std::vector<std::shared_ptr<PipelineOperator>>{}, "J");
    auto agg = std::make_shared<OocGroupAggSink>(
        join_s, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kCount, nullptr)},
        out_s, "Agg");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = out_s;
    g.requested_dop = dop;
    g.estimated_grant_bytes = budget_bytes;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "B",
        .source = dsrc,
        .sink = std::make_shared<OocHashBuildSink>(jc, "B"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "P",
        .source = probe,
        .sink = agg,
        .ready_after = 1,
    });
    std::optional<TestKnobsGuard> guard;
    if (budget_bytes > 0 || always_spill) {
      guard.emplace(budget_bytes, always_spill);
    }
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (explain_out != nullptr) *explain_out = exec.ExplainPipeline();
    if (metrics_out != nullptr) *metrics_out = exec.Metrics();
    if (probe_par_workers_out != nullptr) {
      *probe_par_workers_out =
          fsrc->opened_parallel_workers.load(std::memory_order_relaxed);
    }
    return Exec01SortedStrings(out);
  };

  const size_t par_dop = ParallelWorkerCount(4);
  const auto ref = run(1, 0, 0, false, false, nullptr, nullptr, nullptr);
  std::string exp_par;
  PipelineExecutionMetrics m_par;
  size_t probe_par_w = 0;
  const auto got_par = run(par_dop, size_t{2} << 20, size_t{8} << 20, false,
                           true, &exp_par, &m_par, &probe_par_w);
  std::string exp_dyn;
  PipelineExecutionMetrics m_dyn;
  const auto got_dyn = run(par_dop, size_t{16} << 20, size_t{1} << 30, false,
                           false, &exp_dyn, &m_dyn, nullptr);
  std::string exp_tight;
  const auto got_tight = run(par_dop, size_t{64} << 10, size_t{1} << 20, true,
                             true, &exp_tight, nullptr, nullptr);

  EXPECT_EQ(got_par, ref);
  EXPECT_EQ(got_dyn, ref);
  EXPECT_EQ(got_tight, ref);
  EXPECT_NE(exp_par.find("JoinPartitionChain("), std::string::npos) << exp_par;
  EXPECT_NE(exp_dyn.find("JoinPartitionChain("), std::string::npos) << exp_dyn;
  EXPECT_NE(exp_tight.find("JoinPartitionChain("), std::string::npos)
      << exp_tight;
  if (par_dop >= 2) {
    EXPECT_GT(m_par.effective_dop, 1U) << exp_par;
    EXPECT_GT(probe_par_w, 1U);
  }
  const size_t dyn_parts = Exec01ParseJoinChainParts(exp_dyn);
  EXPECT_GT(dyn_parts, 16U) << exp_dyn;
  EXPECT_LE(dyn_parts, 256U) << exp_dyn;
  EXPECT_TRUE(std::has_single_bit(dyn_parts)) << dyn_parts;
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest, Exec01JoinPartitionChainRuntimeFilterPreservation) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const Schema fact_s(
      "f", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema dim_s(
      "d", {Column("dk", ValueType::kInt64), Column("w", ValueType::kInt64)});
  const Schema join_s = fact_s + dim_s;
  const Schema out_s(
      "o", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64)});
  Column sf_col("k", ValueType::kVarChar);
  sf_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column sd_col("dk", ValueType::kVarChar);
  sd_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sf_s("sf", {sf_col, Column("v", ValueType::kInt64)});
  const Schema sd_s("sd", {sd_col, Column("w", ValueType::kInt64)});
  const Schema so_s("so", {sf_col, Column("cnt", ValueType::kInt64)});

  const std::string db_name = "exec01_rf_pres_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup_db([&] { db->DeleteAll(); });

  constexpr size_t kFactRows = 16384;
  {
    auto tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(tx, fact_s).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, f_tbl, db->GetTable(tx, "f"));
    for (size_t i = 0; i < kFactRows; ++i) {
      const Value k = (i % 50 == 0) ? Value() : Value(static_cast<int64_t>(i));
      const int64_t v = static_cast<int64_t>((i * 2654435761ULL) ^ (i >> 7));
      ASSERT_SUCCESS(f_tbl.Insert(tx.txn_, Row({k, Value(v)})).GetStatus());
    }
    ASSERT_SUCCESS(db->CreateTable(tx, sf_s).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, sf_tbl, db->GetTable(tx, "sf"));
    for (int i = 0; i < 4096; ++i) {
      Value kv =
          (i % 100 == 0)
              ? Value()
              : Value((i % 2 == 0 ? "Key_" : "KEY_") + std::to_string(i));
      ASSERT_SUCCESS(
          sf_tbl.Insert(tx.txn_, Row({kv, Value(int64_t{i})})).GetStatus());
    }
    ASSERT_SUCCESS(tx.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, f_tbl, db->GetTable(ro, "f"));
  ASSIGN_OR_ASSERT_FAIL(Table, sf_tbl, db->GetTable(ro, "sf"));

  std::vector<Row> dim_rows;
  for (int64_t i = 0; i < 64; ++i) {
    dim_rows.push_back(Row({Value(i), Value(i * 10)}));
  }
  dim_rows.push_back(Row({Value(), Value(int64_t{999})}));

  auto run_kind = [&](JoinKind kind, bool build_left,
                      const std::vector<Row>& d_rows, bool attach_scan_rf,
                      bool enable_rf, bool constrained, size_t* attached_out,
                      uint64_t* rejected_out, uint64_t* spill_bytes_out,
                      std::string* explain_out) {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.build_left = build_left;
    spec.left_schema = build_left ? dim_s : fact_s;
    spec.right_schema = build_left ? fact_s : dim_s;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.dynamic_filter = enable_rf;
    spec.estimated_build_bytes = constrained ? (size_t{8} << 20) : 0;
    spec.estimated_probe_rows = kFactRows;
    const size_t dop = constrained ? ParallelWorkerCount(4) : 1;
    auto fsrc = std::make_shared<ParallelTableScanSource>(
        &f_tbl, fact_s, std::nullopt, std::vector<IntegerPeekCompare>{}, 8,
        /*explain_as_parallel=*/constrained, std::nullopt, "FactScan");
    auto f_counter = std::make_shared<RuntimeFactCounter>();
    fsrc->SetRuntimeFactCounter(f_counter);
    auto dsrc = std::make_shared<RowVectorSource>(d_rows);
    if (attach_scan_rf) {
      spec.runtime_filter_probe_target = fsrc;
      spec.runtime_filter_probe_col = 0;
      spec.runtime_filter_probe_type = ValueType::kInt64;
    }
    auto jc = std::make_shared<OocHashJoinContext>(spec);
    auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
        jc, fsrc, std::vector<std::shared_ptr<PipelineOperator>>{}, "J");
    const bool pair_out =
        kind == JoinKind::kInner || kind == JoinKind::kLeftOuter;
    const Schema agg_in =
        pair_out ? (build_left ? (dim_s + fact_s) : join_s) : spec.left_schema;
    const std::string key_name = build_left ? "dk" : "k";
    auto agg = std::make_shared<OocGroupAggSink>(
        agg_in, std::vector<Expression>{ColumnValueExp(key_name)},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kCount, nullptr)},
        out_s, "Agg");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = out_s;
    g.requested_dop = dop;
    const size_t budget = constrained ? (size_t{2} << 20) : 0;
    g.estimated_grant_bytes = budget;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "B",
        .source = dsrc,
        .sink = std::make_shared<OocHashBuildSink>(jc, "B"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "P",
        .source = probe,
        .sink = agg,
        .ready_after = 1,
    });
    std::optional<TestKnobsGuard> guard;
    if (constrained) guard.emplace(budget, /*always_spill=*/false);
    PipelineExecutor exec(&ro, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (attached_out != nullptr) {
      *attached_out = fsrc->RuntimeFilterColumnsForTest().size();
    }
    if (rejected_out != nullptr) {
      const uint64_t emitted =
          f_counter->output_rows.load(std::memory_order_relaxed);
      *rejected_out = kFactRows > emitted ? (kFactRows - emitted) : 0;
    }
    if (spill_bytes_out != nullptr) {
      *spill_bytes_out = exec.Metrics().ooc.spill_bytes;
    }
    if (explain_out != nullptr) *explain_out = exec.ExplainPipeline();
    return Exec01SortedStrings(out);
  };

  size_t attached = 0;
  uint64_t rejected = 0;
  uint64_t spill_no_rf = 0;
  uint64_t spill_bloom_rf = 0;
  std::string exp_rf;
  const auto ref_inner =
      run_kind(JoinKind::kInner, false, dim_rows, false, false, false, nullptr,
               nullptr, nullptr, nullptr);
  const auto got_scan_rf =
      run_kind(JoinKind::kInner, false, dim_rows, true, true, true, &attached,
               &rejected, nullptr, &exp_rf);
  const auto got_no_rf =
      run_kind(JoinKind::kInner, false, dim_rows, false, false, true, nullptr,
               nullptr, &spill_no_rf, nullptr);
  const auto got_bloom_rf =
      run_kind(JoinKind::kInner, false, dim_rows, false, true, true, nullptr,
               nullptr, &spill_bloom_rf, nullptr);

  EXPECT_EQ(got_scan_rf, ref_inner);
  EXPECT_EQ(got_no_rf, ref_inner);
  EXPECT_EQ(got_bloom_rf, ref_inner);
  EXPECT_NE(exp_rf.find("JoinPartitionChain("), std::string::npos) << exp_rf;
  EXPECT_GE(attached, 1U);
  EXPECT_GT(rejected, 10000U);
  EXPECT_LT(spill_bloom_rf, spill_no_rf / 4);

  for (const auto& [kind, build_left] :
       std::vector<std::pair<JoinKind, bool>>{{JoinKind::kSemi, false},
                                              {JoinKind::kLeftOuter, false},
                                              {JoinKind::kAnti, false},
                                              {JoinKind::kLeftOuter, true},
                                              {JoinKind::kAnti, true}}) {
    size_t k_attached = 0;
    const auto k_ref = run_kind(kind, build_left, dim_rows, false, false, false,
                                nullptr, nullptr, nullptr, nullptr);
    const auto k_got = run_kind(kind, build_left, dim_rows, true, true, true,
                                &k_attached, nullptr, nullptr, nullptr);
    EXPECT_EQ(k_got, k_ref)
        << "kind=" << static_cast<int>(kind) << " build_left=" << build_left;
    if (!build_left &&
        (kind == JoinKind::kLeftOuter || kind == JoinKind::kAnti)) {
      EXPECT_EQ(k_attached, 0U) << "kind=" << static_cast<int>(kind);
    }
  }

  std::vector<Row> all_null_dim{Row({Value(), Value(int64_t{1})}),
                                Row({Value(), Value(int64_t{2})})};
  const auto ref_null_inner =
      run_kind(JoinKind::kInner, false, all_null_dim, false, false, false,
               nullptr, nullptr, nullptr, nullptr);
  const auto got_null_inner =
      run_kind(JoinKind::kInner, false, all_null_dim, true, true, true, nullptr,
               nullptr, nullptr, nullptr);
  const auto ref_null_lo_bl =
      run_kind(JoinKind::kLeftOuter, true, all_null_dim, false, false, false,
               nullptr, nullptr, nullptr, nullptr);
  const auto got_null_lo_bl =
      run_kind(JoinKind::kLeftOuter, true, all_null_dim, true, true, true,
               nullptr, nullptr, nullptr, nullptr);

  EXPECT_EQ(got_null_inner, ref_null_inner);
  EXPECT_EQ(got_null_lo_bl, ref_null_lo_bl);

  std::vector<Row> sd_rows;
  for (int i = 0; i < 32; ++i) {
    sd_rows.push_back(
        Row({Value("key_" + std::to_string(i)), Value(int64_t{i})}));
  }
  auto run_str = [&](bool constrained) {
    OocHashJoinSpec sp;
    sp.kind = JoinKind::kInner;
    sp.left_schema = sf_s;
    sp.right_schema = sd_s;
    sp.left_cols = {0};
    sp.right_cols = {0};
    sp.dynamic_filter = constrained;
    sp.estimated_build_bytes = constrained ? (size_t{8} << 20) : 0;
    sp.estimated_probe_rows = 4096;
    auto fs = std::make_shared<ParallelTableScanSource>(
        &sf_tbl, sf_s, std::nullopt, std::vector<IntegerPeekCompare>{}, 8,
        /*explain_as_parallel=*/constrained, std::nullopt, "StrFactScan");
    auto ds = std::make_shared<RowVectorSource>(sd_rows);
    if (constrained) {
      sp.runtime_filter_probe_target = fs;
      sp.runtime_filter_probe_col = 0;
      sp.runtime_filter_probe_type = ValueType::kVarChar;
    }
    auto jc = std::make_shared<OocHashJoinContext>(sp);
    auto pr = std::make_shared<OocAdaptiveHashProbeSource>(
        jc, fs, std::vector<std::shared_ptr<PipelineOperator>>{}, "J");
    auto ag = std::make_shared<OocGroupAggSink>(
        sf_s + sd_s, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kCount, nullptr)},
        so_s, "Agg");
    PipelineGraph g;
    g.output_schema = so_s;
    g.requested_dop = constrained ? ParallelWorkerCount(4) : 1;
    g.estimated_grant_bytes = constrained ? (size_t{2} << 20) : 0;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "B",
        .source = ds,
        .sink = std::make_shared<OocHashBuildSink>(jc, "B"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "P",
        .source = pr,
        .sink = ag,
        .ready_after = 1,
    });
    std::optional<TestKnobsGuard> guard;
    if (constrained) guard.emplace(size_t{2} << 20, /*always_spill=*/false);
    PipelineExecutor exec(&ro, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    return Exec01SortedStrings(out);
  };

  EXPECT_EQ(run_str(true), run_str(false));
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest, Exec01FilteredBuildEstimateAndPartitionWiseParallel) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const Schema s(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema ds(
      "d", {Column("dk", ValueType::kInt64), Column("w", ValueType::kInt64)});
  const Schema agg_s(
      "a", {Column("k", ValueType::kInt64), Column("sv", ValueType::kInt64)});

  std::vector<Row> fact_rows;
  std::vector<Row> dim_rows;
  for (int64_t i = 0; i < 4096; ++i) {
    fact_rows.push_back(Row({Value(i % 200), Value(i)}));
  }
  for (int64_t i = 0; i < 200; ++i) {
    dim_rows.push_back(Row({Value(i), Value(i)}));
  }
  OocHashJoinSpec spec;
  spec.kind = JoinKind::kInner;
  spec.left_schema = s;
  spec.right_schema = ds;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.estimated_build_bytes = size_t{8} << 10;
  spec.estimated_probe_rows = 4096;
  auto jc = std::make_shared<OocHashJoinContext>(spec);
  auto dsrc = std::make_shared<Exec01ParallelTestSource>(
      dim_rows, 2, /*est_override=*/uint64_t{1000000});
  auto fsrc = std::make_shared<Exec01ParallelTestSource>(fact_rows, 2);
  auto filter = std::make_shared<FilterOp>(
      BinaryExpressionExp(ColumnValueExp("dk"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{20}))),
      ds);
  auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
      jc, fsrc, std::vector<std::shared_ptr<PipelineOperator>>{}, "J");
  auto agg = std::make_shared<OocGroupAggSink>(
      s + ds, std::vector<Expression>{ColumnValueExp("k")},
      std::vector<Expression>{
          AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
      agg_s, "Agg");
  PipelineGraph fg;
  fg.capture_explain = true;
  fg.output_schema = agg_s;
  fg.requested_dop = 2;
  fg.estimated_grant_bytes = size_t{4} << 20;
  fg.stages.push_back(PipelineStage{
      .id = 0,
      .name = "B",
      .source = dsrc,
      .operators = {filter},
      .sink = std::make_shared<OocHashBuildSink>(jc, "B"),
      .ready_after = 0,
  });
  fg.stages.push_back(PipelineStage{
      .id = 1,
      .name = "P",
      .source = probe,
      .sink = agg,
      .ready_after = 1,
  });

  std::string filt_explain;
  {
    TestKnobsGuard guard(size_t{4} << 20, /*always_spill=*/false);
    PipelineExecutor exec(nullptr, std::move(fg));
    const auto out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.size(), 20U);
    filt_explain = exec.ExplainPipeline();
  }

  EXPECT_EQ(filt_explain.find("JoinPartitionChain("), std::string::npos)
      << filt_explain;

  constexpr size_t kPwRows = 16384;
  std::vector<Row> pw_rows;
  pw_rows.reserve(kPwRows);
  for (size_t i = 0; i < kPwRows; ++i) {
    Value k;
    if (i < 6000) {
      k = Value(int64_t{42});
    } else if (i % 73 == 0) {
      k = Value();
    } else {
      k = Value(static_cast<int64_t>(i % 512));
    }
    pw_rows.push_back(Row({k, Value(static_cast<int64_t>(i))}));
  }
  auto run_pw = [&](size_t dop,
                    std::shared_ptr<PipelinePartitionChain::Telemetry>* tel_out,
                    PipelineExecutionMetrics* m_out, std::string* exp_out) {
    auto tel = std::make_shared<PipelinePartitionChain::Telemetry>();
    auto chain = std::make_shared<PipelinePartitionChain>();
    chain->stage_begin = 0;
    chain->stage_end = 2;
    chain->input_schema = s;
    chain->key_spec = {
        PartitionKeyColumn{0, ValueType::kInt64, false, Collation::kNone}};
    chain->only_when_constrained = false;
    chain->force_spill = true;
    chain->estimated_working_set_bytes = size_t{8} << 20;
    chain->telemetry = tel;
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocGroupAggSink>(
                  s, std::vector<Expression>{ColumnValueExp("k")},
                  std::vector<Expression>{AggregateExpressionExp(
                      AggregationType::kSum, ColumnValueExp("v"))},
                  agg_s, "Agg"));
        });
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocDistinctSink>(
                  agg_s, std::vector<slot_t>{0, 1}, "Dist"));
        });
    auto s0_out = std::make_shared<DeferredPipelineSource>("s0");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = agg_s;
    g.requested_dop = dop;
    g.estimated_grant_bytes = size_t{4} << 20;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "S0",
        .source = std::make_shared<Exec01ParallelTestSource>(pw_rows, dop),
        .output_binding = s0_out,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "S1",
        .source = s0_out,
    });
    g.partition_chains.push_back(chain);
    EXPECT_EQ(g.Verify(), Status::kSuccess);
    TestKnobsGuard guard(size_t{4} << 20, /*always_spill=*/false);
    PipelineExecutor exec(nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (tel_out != nullptr) *tel_out = tel;
    if (m_out != nullptr) *m_out = exec.Metrics();
    if (exp_out != nullptr) *exp_out = exec.ExplainPipeline();
    return Exec01SortedStrings(out);
  };

  const size_t par_dop = ParallelWorkerCount(4);
  const auto pw_ref = run_pw(1, nullptr, nullptr, nullptr);
  std::shared_ptr<PipelinePartitionChain::Telemetry> pw_tel;
  PipelineExecutionMetrics pw_m;
  std::string pw_exp;
  const auto pw_got = run_pw(par_dop, &pw_tel, &pw_m, &pw_exp);

  EXPECT_EQ(pw_got, pw_ref);
  EXPECT_NE(pw_exp.find("PartitionWiseChain("), std::string::npos) << pw_exp;
  ASSERT_NE(pw_tel, nullptr);
  EXPECT_GE(pw_tel->partitions_executed.load(), 2U);
  EXPECT_EQ(pw_tel->partitions_released.load(),
            pw_tel->partitions_executed.load());
  if (par_dop >= 2) {
    EXPECT_GT(pw_m.effective_dop, 1U) << pw_exp;
  }
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest,
     Exec01JoinPartitionChainPreservesThrowingResidualsAndBuildOrderRf) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const Schema a_s(
      "a", {Column("k", ValueType::kInt64), Column("va", ValueType::kInt64)});
  const Schema b_s(
      "b", {Column("kb", ValueType::kInt64), Column("vb", ValueType::kInt64)});
  const Schema c_s(
      "c", {Column("kc", ValueType::kInt64), Column("vc", ValueType::kInt64)});
  const Schema ab_s = a_s + b_s;
  const Schema abc_s = ab_s + c_s;
  const Expression throwing_res = BinaryExpressionExp(
      BinaryExpressionExp(
          ConstantValueExp(Value(int64_t{1})), BinaryOperation::kDivide,
          BinaryExpressionExp(ColumnValueExp("va"), BinaryOperation::kSubtract,
                              ConstantValueExp(Value(1)))),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
  const Expression throwing_probe_pred = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide, ColumnValueExp("vb")),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));

  const std::string db_name = "exec01_throw_res_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup_db([&] { db->DeleteAll(); });
  {
    auto tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(tx, a_s).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, a_tbl, db->GetTable(tx, "a"));
    ASSERT_SUCCESS(
        a_tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateTable(tx, b_s).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, b_tbl, db->GetTable(tx, "b"));
    ASSERT_SUCCESS(
        b_tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{0})}))
            .GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, a_tbl, db->GetTable(ro, "a"));
  ASSIGN_OR_ASSERT_FAIL(Table, b_tbl, db->GetTable(ro, "b"));

  auto run_chain = [&](const std::vector<Row>& b1_rows, bool reverse_builds,
                       bool use_throwing_res, bool use_throwing_probe1,
                       bool rf_to_b0, size_t* target_rf_attached_out,
                       std::string* explain_out) {
    auto probe_src = std::make_shared<ParallelTableScanSource>(
        &a_tbl, a_s, std::nullopt, std::vector<IntegerPeekCompare>{}, 8,
        /*explain_as_parallel=*/false, std::nullopt, "ProbeScan");
    auto b0_src = std::make_shared<ParallelTableScanSource>(
        &b_tbl, b_s, std::nullopt, std::vector<IntegerPeekCompare>{}, 8,
        /*explain_as_parallel=*/false, std::nullopt, "B0Scan");
    auto b1_src = std::make_shared<RowVectorSource>(b1_rows);
    OocHashJoinSpec sp0;
    sp0.kind = JoinKind::kInner;
    sp0.left_schema = a_s;
    sp0.right_schema = b_s;
    sp0.left_cols = {0};
    sp0.right_cols = {0};
    sp0.estimated_build_bytes = size_t{16} << 20;
    if (use_throwing_res) {
      sp0.residual_predicate = throwing_res;
      sp0.residual_schema = ab_s;
    }
    OocHashJoinSpec sp1;
    sp1.kind = JoinKind::kInner;
    sp1.left_schema = ab_s;
    sp1.right_schema = c_s;
    sp1.left_cols = {0};
    sp1.right_cols = {0};
    sp1.dynamic_filter = true;
    sp1.estimated_build_bytes = size_t{16} << 20;
    sp1.runtime_filter_probe_target = rf_to_b0 ? b0_src : probe_src;
    sp1.runtime_filter_probe_col = 0;
    sp1.runtime_filter_probe_type = ValueType::kInt64;
    auto jc0 = std::make_shared<OocHashJoinContext>(sp0);
    auto jc1 = std::make_shared<OocHashJoinContext>(sp1);
    auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc0, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{}, "J0");
    std::vector<std::shared_ptr<PipelineOperator>> p1_ops;
    if (use_throwing_probe1) {
      p1_ops.push_back(std::make_shared<FilterOp>(throwing_probe_pred, ab_s));
    }
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, p0, std::move(p1_ops), "J1");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = abc_s;
    g.requested_dop = 1;
    g.estimated_grant_bytes = size_t{2} << 20;
    if (reverse_builds) {
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "B1",
          .source = b1_src,
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "B0",
          .source = b0_src,
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = 1,
      });
    } else {
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "B0",
          .source = b0_src,
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "B1",
          .source = b1_src,
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = 0,
      });
    }
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "P",
        .source = p1,
        .ready_after = 2,
    });
    TestKnobsGuard guard(size_t{2} << 20, /*always_spill=*/false);
    PipelineExecutor exec(&ro, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_TRUE(out.empty());
    if (target_rf_attached_out != nullptr) {
      *target_rf_attached_out =
          (rf_to_b0 ? b0_src : probe_src)->RuntimeFilterColumnsForTest().size();
    }
    if (explain_out != nullptr) *explain_out = exec.ExplainPipeline();
    return exec.GetStatus();
  };

  for (const auto& [label, b1_rows] :
       std::vector<std::pair<const char*, std::vector<Row>>>{
           {"empty", {}},
           {"all_null", {Row({Value(), Value(int64_t{20})})}},
           {"disjoint_2", {Row({Value(int64_t{2}), Value(int64_t{20})})}},
           {"disjoint_99", {Row({Value(int64_t{99}), Value(int64_t{20})})}},
       }) {
    size_t rf_cnt = 0;
    std::string exp;
    const Status st = run_chain(b1_rows, /*reverse_builds=*/false,
                                /*use_throwing_res=*/true,
                                /*use_throwing_probe1=*/false,
                                /*rf_to_b0=*/false, &rf_cnt, &exp);
    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity) << label << "\n" << exp;
    EXPECT_EQ(rf_cnt, 0U) << label;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  for (const bool throw_res : {true, false}) {
    size_t rf_cnt = 0;
    std::string exp;
    const Status st = run_chain({Row({Value(int64_t{2}), Value(int64_t{20})})},
                                /*reverse_builds=*/true,
                                /*use_throwing_res=*/throw_res,
                                /*use_throwing_probe1=*/!throw_res,
                                /*rf_to_b0=*/true, &rf_cnt, &exp);
    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity)
        << "throw_res=" << throw_res << "\n"
        << exp;
    EXPECT_EQ(rf_cnt, 0U) << "throw_res=" << throw_res;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest, Exec01JoinPartitionChainRfRejectsUnsignedSignMismatch) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const Schema fact_s(
      "f", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema dim_s(
      "d", {Column("dk", ValueType::kInt64), Column("w", ValueType::kInt64)});
  const Schema out_s(
      "o", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64)});
  const Value umax = Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned();
  const std::vector<Row> fact_rows{
      Row({Value(int64_t{-1}), Value(int64_t{1})}),
      Row({Value(int64_t{10}), Value(int64_t{2})}),
      Row({Value(int64_t{20}), Value(int64_t{3})}),
      Row({umax, Value(int64_t{4})}),
  };

  const std::string db_name = "exec01_rf_unsign_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup_db([&] { db->DeleteAll(); });
  {
    auto tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(tx, fact_s).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, f_tbl, db->GetTable(tx, "f"));
    ASSERT_SUCCESS(
        f_tbl.Insert(tx.txn_, Row({Value(int64_t{-1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(
        f_tbl.Insert(tx.txn_, Row({Value(int64_t{10}), Value(int64_t{2})}))
            .GetStatus());
    ASSERT_SUCCESS(
        f_tbl.Insert(tx.txn_, Row({Value(int64_t{20}), Value(int64_t{3})}))
            .GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, f_tbl, db->GetTable(ro, "f"));

  auto run = [&](const std::vector<Row>& dim_rows, bool use_table_scan,
                 bool constrained, size_t* attached_out,
                 std::string* explain_out) {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = fact_s;
    spec.right_schema = dim_s;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.dynamic_filter = constrained;
    spec.estimated_build_bytes = constrained ? (size_t{8} << 20) : 0;
    std::shared_ptr<ParallelTableScanSource> scan_src;
    std::shared_ptr<PipelineSource> fsrc;
    if (use_table_scan) {
      scan_src = std::make_shared<ParallelTableScanSource>(
          &f_tbl, fact_s, std::nullopt, std::vector<IntegerPeekCompare>{}, 8,
          /*explain_as_parallel=*/false, std::nullopt, "SignedFactScan");
      fsrc = scan_src;
    } else {
      fsrc = std::make_shared<RowVectorSource>(fact_rows);
    }
    auto dsrc = std::make_shared<RowVectorSource>(dim_rows);
    if (constrained && scan_src != nullptr) {
      spec.runtime_filter_probe_target = scan_src;
      spec.runtime_filter_probe_col = 0;
      spec.runtime_filter_probe_type = ValueType::kInt64;
    }
    auto jc = std::make_shared<OocHashJoinContext>(spec);
    auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
        jc, fsrc, std::vector<std::shared_ptr<PipelineOperator>>{}, "J");
    auto agg = std::make_shared<OocGroupAggSink>(
        fact_s + dim_s, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kCount, nullptr)},
        out_s, "Agg");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = out_s;
    g.requested_dop = 1;
    g.estimated_grant_bytes = constrained ? (size_t{2} << 20) : 0;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "B",
        .source = dsrc,
        .sink = std::make_shared<OocHashBuildSink>(jc, "B"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "P",
        .source = probe,
        .sink = agg,
        .ready_after = 1,
    });
    std::optional<TestKnobsGuard> guard;
    if (constrained) guard.emplace(size_t{2} << 20, /*always_spill=*/false);
    PipelineExecutor exec(use_table_scan ? &ro : nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (attached_out != nullptr && scan_src != nullptr) {
      *attached_out = scan_src->RuntimeFilterColumnsForTest().size();
    }
    if (explain_out != nullptr) *explain_out = exec.ExplainPipeline();
    return Exec01SortedStrings(out);
  };

  for (const auto& [label, dim_rows] :
       std::vector<std::pair<const char*, std::vector<Row>>>{
           {"unboxed_unsigned", {Row({umax, Value(int64_t{1})})}},
           {"boxed_mixed",
            {Row({Value(int64_t{10}), Value(int64_t{1})}),
             Row({umax, Value(int64_t{2})})}},
       }) {
    size_t attached = 0;
    std::string exp;
    const auto scan_ref = run(dim_rows, /*use_table_scan=*/true,
                              /*constrained=*/false, nullptr, nullptr);
    const auto scan_got = run(dim_rows, /*use_table_scan=*/true,
                              /*constrained=*/true, &attached, &exp);
    EXPECT_EQ(scan_got, scan_ref) << label;
    EXPECT_EQ(attached, 0U) << label;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;

    const auto mixed_ref = run(dim_rows, /*use_table_scan=*/false,
                               /*constrained=*/false, nullptr, nullptr);
    const auto mixed_got = run(dim_rows, /*use_table_scan=*/false,
                               /*constrained=*/true, nullptr, nullptr);
    EXPECT_EQ(mixed_got, mixed_ref) << label;
  }

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

class CountingParallelGraceProbeSource final : public PipelineSource {
 public:
  explicit CountingParallelGraceProbeSource(
      std::shared_ptr<PipelineSource> inner)
      : inner_(std::move(inner)) {}

  Status Open(PipelineContext* ctx) override {
    open_serial_calls_.fetch_add(1, std::memory_order_relaxed);
    return inner_->Open(ctx);
  }
  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return inner_->SupportsParallelPull();
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override {
    open_parallel_workers_.store(worker_count, std::memory_order_relaxed);
    return inner_->OpenParallel(ctx, worker_count);
  }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    return inner_->NextTile(ctx, arena, out, max_rows);
  }
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    next_parallel_calls_.fetch_add(1, std::memory_order_relaxed);
    return inner_->NextTileParallel(ctx, worker_id, arena, out, max_rows);
  }
  void ReleaseParallelWorker(size_t worker_id) noexcept override {
    release_worker_calls_.fetch_add(1, std::memory_order_relaxed);
    inner_->ReleaseParallelWorker(worker_id);
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override {
    return inner_->MaxParallelWorkers(ctx);
  }
  [[nodiscard]] bool CanReset() const noexcept override {
    return inner_->CanReset();
  }
  Status Reset(PipelineContext* ctx) override { return inner_->Reset(ctx); }
  [[nodiscard]] std::string Describe() const override {
    return "CountingParallelGraceProbeSource";
  }

  size_t OpenSerialCalls() const noexcept {
    return open_serial_calls_.load(std::memory_order_relaxed);
  }
  size_t OpenParallelWorkers() const noexcept {
    return open_parallel_workers_.load(std::memory_order_relaxed);
  }
  size_t NextParallelCalls() const noexcept {
    return next_parallel_calls_.load(std::memory_order_relaxed);
  }

 private:
  std::shared_ptr<PipelineSource> inner_;
  std::atomic<size_t> open_serial_calls_{0};
  std::atomic<size_t> open_parallel_workers_{0};
  std::atomic<size_t> next_parallel_calls_{0};
  std::atomic<size_t> release_worker_calls_{0};
};

struct GraceExec04Result {
  Status status{Status::kSuccess};
  std::vector<std::string> rows;
  bool spilled{false};
  bool saw_hybrid_p0_open{false};
  bool used_hybrid_p0{false};
  bool hybrid_p0_after{false};
  size_t open_serial_calls{0};
  size_t open_parallel_workers{0};
  size_t next_parallel_calls{0};
  size_t grant_used_after{0};
  uint64_t live_segments_after{0};
};

std::vector<DataChunk> MakeExec04Chunks(const Schema& sc,
                                        const std::vector<Row>& rows,
                                        size_t chunk_rows = 128) {
  std::vector<DataChunk> out;
  for (size_t i = 0; i < rows.size(); i += chunk_rows) {
    const size_t take = std::min(chunk_rows, rows.size() - i);
    DataChunk chunk(sc, take);
    for (size_t j = 0; j < take; ++j) {
      chunk.Append(rows[i + j]);
    }
    out.push_back(std::move(chunk));
  }
  return out;
}

GraceExec04Result RunExec04Join(const OocHashJoinSpec& spec,
                                const std::vector<Row>& left_rows,
                                const std::vector<Row>& right_rows,
                                size_t op_budget, bool always_spill,
                                size_t grant_bytes, size_t workers,
                                bool sequential_lane_drain = false,
                                size_t pull_batch_rows = 64) {
  GraceExec04Result res;
  const TestKnobsGuard knobs(op_budget, always_spill);
  auto jc = std::make_shared<OocHashJoinContext>(spec);
  if (spec.residual_predicate) {
    (void)jc->TryBindTupleResidual(spec.residual_predicate,
                                   spec.residual_schema);
  }
  QueryMemoryCoordinator coord;
  auto grant = coord.AcquireGrant(grant_bytes);
  if (!grant.HasValue()) {
    res.status = grant.GetStatus();
    return res;
  }
  PipelineContext ctx(nullptr, grant.MoveValue(), std::max<size_t>(1, workers));
  const Schema& bsc = spec.build_left ? spec.left_schema : spec.right_schema;
  const auto& brows = spec.build_left ? left_rows : right_rows;
  const auto& prows = spec.build_left ? right_rows : left_rows;
  {
    OocHashBuildSink build(jc, "Exec04Build");
    res.status = build.Init(&ctx, 1);
    for (const DataChunk& c : MakeExec04Chunks(bsc, brows)) {
      if (!res.status.ok()) break;
      res.status = TestConsumeChunk(build, &ctx, 0, c);
    }
    if (res.status.ok()) {
      res.status = build.Finalize(&ctx).GetStatus();
    }
    res.spilled = jc->spilled;
    res.saw_hybrid_p0_open = jc->hybrid_p0_resident;
    if (res.status.ok()) {
      auto raw_probe = std::make_shared<RowVectorSource>(prows, "Exec04Probe");
      auto probe_src =
          std::make_shared<CountingParallelGraceProbeSource>(raw_probe);
      OocAdaptiveHashProbeSource probe(jc, probe_src, {}, "Exec04Join");
      if (workers > 1 && probe.SupportsParallelPull()) {
        res.status = probe.OpenParallel(&ctx, workers);
        if (res.status.ok()) {
          std::vector<std::vector<std::string>> per(workers);
          std::vector<Status> wst(workers, Status::kSuccess);
          auto drain_one = [&](size_t w) {
            DataChunk out;
            for (;;) {
              auto more =
                  TestNextChunkParallel(probe, &ctx, w, &out, pull_batch_rows);
              if (!more.HasValue()) {
                wst[w] = more.GetStatus();
                break;
              }
              if (!more.Value()) {
                break;
              }
              for (size_t r = 0; r < out.Size(); ++r) {
                per[w].push_back(GraceCanonRow(out.RowAt(r)));
              }
            }
          };
          if (sequential_lane_drain) {
            for (size_t w = 0; w < workers; ++w) {
              drain_one(w);
            }
          } else {
            res.status = RunParallelTasks(workers, drain_one);
          }
          for (size_t w = 0; w < workers; ++w) {
            if (res.status.ok() && !wst[w].ok()) {
              res.status = wst[w];
            }
            res.rows.insert(res.rows.end(), per[w].begin(), per[w].end());
          }
        }
      } else {
        res.status = probe.Open(&ctx);
        DataChunk out;
        while (res.status.ok()) {
          auto more = TestNextChunk(probe, &ctx, &out, pull_batch_rows);
          if (!more.HasValue()) {
            res.status = more.GetStatus();
            break;
          }
          if (!more.Value()) {
            break;
          }
          for (size_t r = 0; r < out.Size(); ++r) {
            res.rows.push_back(GraceCanonRow(out.RowAt(r)));
          }
        }
      }
      res.open_serial_calls = probe_src->OpenSerialCalls();
      res.open_parallel_workers = probe_src->OpenParallelWorkers();
      res.next_parallel_calls = probe_src->NextParallelCalls();
    }
  }
  std::ranges::sort(res.rows);
  res.used_hybrid_p0 = jc->used_hybrid_p0;
  res.hybrid_p0_after = jc->hybrid_p0_resident;
  jc.reset();
  res.grant_used_after = ctx.grant.UsedBytes();
  res.live_segments_after = ctx.spill_store.Stats().live_segments;
  return res;
}

TEST(PipelineP3bTest, GraceParallelProbePartitioningAndWorkStealing) {
  const Schema ls("l", {Column("lk", ValueType::kInt64),
                        Column("lv", ValueType::kVarChar)});
  const Schema rs(
      "r", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 600; ++i) {
    left_rows.push_back(Row({Value(i % 250), Value("L" + std::to_string(i))}));
  }
  left_rows.push_back(Row({Value(), Value("LN")}));
  for (int64_t i = 50; i < 500; ++i) {
    right_rows.push_back(Row({Value(i % 300), Value(i * 3)}));
  }
  right_rows.push_back(Row({Value(), Value(int64_t{-1})}));
  const size_t expected_par = ParallelWorkerCount(4);

  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                              JoinKind::kRightOuter, JoinKind::kFullOuter}) {
    OocHashJoinSpec spec;
    spec.left_schema = ls;
    spec.right_schema = rs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = kind;
    spec.build_left = false;
    spec.partition_count_hint = 16;

    const auto want = GraceReferenceJoin(kind, left_rows, right_rows, {}, 2, 2);
    const GraceExec04Result par =
        RunExec04Join(spec, left_rows, right_rows, size_t{4} << 20, true,
                      size_t{16} << 20, 4, /*sequential_lane_drain=*/false);
    const GraceExec04Result seq =
        RunExec04Join(spec, left_rows, right_rows, size_t{4} << 20, true,
                      size_t{16} << 20, 4, /*sequential_lane_drain=*/true);

    ASSERT_EQ(par.status, Status::kSuccess) << static_cast<int>(kind);
    EXPECT_TRUE(par.spilled);
    EXPECT_EQ(par.rows, want);
    if (expected_par >= 2U) {
      EXPECT_GE(par.open_parallel_workers, 2U);
      EXPECT_EQ(par.open_serial_calls, 0U);
      EXPECT_GT(par.next_parallel_calls, 0U);
    }
    EXPECT_EQ(par.grant_used_after, 0U);
    EXPECT_EQ(par.live_segments_after, 0U);
    ASSERT_EQ(seq.status, Status::kSuccess);
    EXPECT_EQ(seq.rows, want);
    EXPECT_EQ(seq.grant_used_after, 0U);
    EXPECT_EQ(seq.live_segments_after, 0U);
  }
}

TEST(PipelineP3bTest, GraceParallelHybridP0StreamsConcurrentlyWithoutDeadlock) {
  const Schema ls("l", {Column("lk", ValueType::kInt64),
                        Column("pad", ValueType::kVarChar)});
  const Schema rs(
      "r", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  const Value pad(std::string(3000, 'h'));
  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 512; ++i) {
    left_rows.push_back(Row({Value(i), pad}));
    left_rows.push_back(Row({Value(i), pad}));
  }
  for (int64_t i = 100; i < 650; ++i) {
    right_rows.push_back(Row({Value(i), Value(i)}));
  }
  const size_t expected_par = ParallelWorkerCount(4);

  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kFullOuter}) {
    OocHashJoinSpec spec;
    spec.left_schema = ls;
    spec.right_schema = rs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = kind;
    spec.build_left = true;
    spec.estimated_build_bytes = 1;

    const auto want = GraceReferenceJoin(kind, left_rows, right_rows, {}, 2, 2);
    const GraceExec04Result par = RunExec04Join(
        spec, left_rows, right_rows, size_t{2} << 20, /*always_spill=*/false,
        size_t{16} << 20, 4, /*sequential_lane_drain=*/false, 13);
    const GraceExec04Result seq = RunExec04Join(
        spec, left_rows, right_rows, size_t{2} << 20, /*always_spill=*/false,
        size_t{16} << 20, 4, /*sequential_lane_drain=*/true, 13);

    ASSERT_EQ(par.status, Status::kSuccess) << static_cast<int>(kind);
    EXPECT_TRUE(par.spilled);
    EXPECT_TRUE(par.saw_hybrid_p0_open);
    EXPECT_TRUE(par.used_hybrid_p0);
    EXPECT_FALSE(par.hybrid_p0_after);
    EXPECT_EQ(par.rows, want);
    if (expected_par >= 2U) {
      EXPECT_GE(par.open_parallel_workers, 2U);
      EXPECT_EQ(par.open_serial_calls, 0U);
    }
    EXPECT_EQ(par.grant_used_after, 0U);
    EXPECT_EQ(par.live_segments_after, 0U);
    ASSERT_EQ(seq.status, Status::kSuccess);
    EXPECT_EQ(seq.rows, want);
    EXPECT_EQ(seq.grant_used_after, 0U);
    EXPECT_EQ(seq.live_segments_after, 0U);
  }
}

TEST(PipelineP3bTest, GraceVectorizedSpilledBuildAndProbeCoversAllJoinKinds) {
  const Schema ls(
      "l", {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  std::vector<Row> left_rows;
  std::vector<Row> right_no_null;
  for (int64_t i = 0; i < 160; ++i) {
    left_rows.push_back(Row({Value(i % 90), Value(i)}));
  }
  left_rows.push_back(Row({Value(), Value(int64_t{999})}));
  for (int64_t i = 20; i < 140; ++i) {
    right_no_null.push_back(Row({Value(i % 100), Value(i * 2)}));
  }
  std::vector<Row> right_with_null = right_no_null;
  right_with_null.push_back(Row({Value(), Value(int64_t{888})}));

  auto check_case = [&](const OocHashJoinSpec& spec, const std::vector<Row>& l,
                        const std::vector<Row>& r, const char* tag) {
    const auto mem =
        RunExec04Join(spec, l, r, size_t{16} << 20, false, size_t{32} << 20, 1);
    const auto sp1 =
        RunExec04Join(spec, l, r, size_t{2} << 20, true, size_t{16} << 20, 1);
    const auto sp4 =
        RunExec04Join(spec, l, r, size_t{2} << 20, true, size_t{16} << 20, 4);
    ASSERT_EQ(mem.status, Status::kSuccess) << tag;
    ASSERT_EQ(sp1.status, Status::kSuccess) << tag;
    ASSERT_EQ(sp4.status, Status::kSuccess) << tag;
    EXPECT_TRUE(sp1.spilled) << tag;
    EXPECT_EQ(sp1.rows, mem.rows) << tag;
    EXPECT_EQ(sp4.rows, mem.rows) << tag;
    EXPECT_EQ(sp1.grant_used_after, 0U) << tag;
    EXPECT_EQ(sp4.grant_used_after, 0U) << tag;
    EXPECT_EQ(sp1.live_segments_after, 0U) << tag;
    EXPECT_EQ(sp4.live_segments_after, 0U) << tag;
  };

  for (const bool build_left : {false, true}) {
    for (const JoinKind kind :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kRightOuter,
          JoinKind::kFullOuter, JoinKind::kSemi, JoinKind::kAnti,
          JoinKind::kMark}) {
      OocHashJoinSpec spec;
      spec.left_schema = ls;
      spec.right_schema = rs;
      spec.left_cols = {0};
      spec.right_cols = {0};
      spec.kind = kind;
      spec.build_left = build_left;
      spec.mark_null_aware = (kind == JoinKind::kMark && !build_left);
      check_case(spec, left_rows, right_with_null, "int64_all_kinds");
    }
  }

  for (const bool build_has_null : {false, true}) {
    OocHashJoinSpec spec;
    spec.left_schema = ls;
    spec.right_schema = rs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kNullAwareAnti;
    spec.build_left = false;
    check_case(spec, left_rows,
               build_has_null ? right_with_null : right_no_null,
               "null_aware_anti");
  }

  {
    OocHashJoinSpec ns_spec;
    ns_spec.left_schema = ls;
    ns_spec.right_schema = rs;
    ns_spec.left_cols = {0};
    ns_spec.right_cols = {0};
    ns_spec.key_null_safe = {true};
    ns_spec.kind = JoinKind::kFullOuter;
    check_case(ns_spec, left_rows, right_with_null, "null_safe");

    OocHashJoinSpec res_spec;
    res_spec.left_schema = ls;
    res_spec.right_schema = rs;
    res_spec.left_cols = {0};
    res_spec.right_cols = {0};
    res_spec.kind = JoinKind::kLeftOuter;
    res_spec.residual_schema = ls + rs;
    res_spec.residual_predicate =
        BinaryExpressionExp(ColumnValueExp("rv"), BinaryOperation::kGreaterThan,
                            ColumnValueExp("lv"));
    check_case(res_spec, left_rows, right_with_null, "residual");
  }

  {
    const Schema cls("cl", {Column("k1", ValueType::kInt64),
                            Column("k2", ValueType::kVarChar),
                            Column("v", ValueType::kInt64)});
    const Schema crs("cr", {Column("k1", ValueType::kInt64),
                            Column("k2", ValueType::kVarChar),
                            Column("v", ValueType::kInt64)});
    std::vector<Row> cl, cr;
    for (int64_t i = 0; i < 120; ++i) {
      cl.push_back(
          Row({Value(i % 20), Value("long_string_key_" + std::to_string(i % 7)),
               Value(i)}));
      cr.push_back(Row({Value((i + 5) % 20),
                        Value("long_string_key_" + std::to_string(i % 7)),
                        Value(i * 10)}));
    }
    cl.push_back(Row({Value(int64_t{1}), Value(), Value(int64_t{0})}));
    cr.push_back(Row({Value(int64_t{1}), Value(), Value(int64_t{0})}));
    OocHashJoinSpec spec;
    spec.left_schema = cls;
    spec.right_schema = crs;
    spec.left_cols = {0, 1};
    spec.right_cols = {0, 1};
    spec.kind = JoinKind::kFullOuter;
    check_case(spec, cl, cr, "composite_tuple");
  }

  {
    const Schema dls("dl", {Column("dk", ValueType::kDouble),
                            Column("id", ValueType::kInt64)});
    const Schema drs("dr", {Column("dk", ValueType::kDouble),
                            Column("id", ValueType::kInt64)});
    const double nan = std::numeric_limits<double>::quiet_NaN();
    std::vector<Row> dl = {Row({Value(-0.0), Value(int64_t{1})}),
                           Row({Value(nan), Value(int64_t{2})}),
                           Row({Value(1.5), Value(int64_t{3})}),
                           Row({Value(), Value(int64_t{4})})};
    std::vector<Row> dr = {Row({Value(0.0), Value(int64_t{10})}),
                           Row({Value(nan), Value(int64_t{20})}),
                           Row({Value(2.5), Value(int64_t{30})}),
                           Row({Value(), Value(int64_t{40})})};
    OocHashJoinSpec spec;
    spec.left_schema = dls;
    spec.right_schema = drs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kFullOuter;
    check_case(spec, dl, dr, "double_negzero_nan");
  }

  {
    const Schema nls("nl", {Column("nk", ValueType::kNumeric)});
    const Schema nrs("nr", {Column("nk", ValueType::kNumeric)});
    const auto num = [](int64_t v, uint8_t s) {
      return Value::Numeric(Numeric128::FromInt64(v, s));
    };
    std::vector<Row> nl = {Row({num(100, 2)}), Row({num(250, 2)}),
                           Row({Value()})};
    std::vector<Row> nr = {Row({num(1, 0)}), Row({num(3, 0)}), Row({Value()})};
    OocHashJoinSpec spec;
    spec.left_schema = nls;
    spec.right_schema = nrs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kLeftOuter;
    check_case(spec, nl, nr, "numeric_tuple");
  }

  {
    Column lci("lk", ValueType::kVarChar);
    lci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema sls("sl", {Column("lk", ValueType::kVarChar)});
    const Schema sls_ci("sl", {lci});
    const Schema srs("sr", {Column("rk", ValueType::kVarChar)});
    std::vector<Row> sl = {Row({Value("alpha_payload_012345")}),
                           Row({ApplyCollation(Value("DELTA_PAYLOAD_012345"),
                                               Collation::kCaseInsensitive)}),
                           Row({Value("omega_payload_012345")})};
    std::vector<Row> sr = {Row({Value("alpha_payload_012345")}),
                           Row({Value("delta_payload_012345")}),
                           Row({Value("gamma_payload_012345")})};
    OocHashJoinSpec spec;
    spec.left_schema = sls_ci;
    spec.right_schema = srs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = JoinKind::kFullOuter;
    check_case(spec, sl, sr, "ci_schema");

    // Binary schema on both sides with a runtime und:ci probe row exercises
    // `GracePartitionCursor::DemoteSliceToRows` mid-partition.
    spec.left_schema = sls;
    check_case(spec, sl, sr, "ci_runtime_demote");
  }
}

TEST(PipelineP3bTest, GraceVectorizedSpillHandlesSkewRecursiveAndTightGrant) {
  const Schema ls(
      "l", {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs("r", {Column("rk", ValueType::kInt64),
                        Column("rv", ValueType::kVarChar)});
  const Value pad(std::string(400, 's'));
  std::vector<Row> skewed_left;
  std::vector<Row> skewed_right;
  for (int64_t i = 0; i < 40; ++i) {
    skewed_left.push_back(Row({Value(int64_t{7}), Value(i)}));
  }
  for (int64_t i = 0; i < 200; ++i) {
    skewed_left.push_back(Row({Value(1000 + i), Value(i)}));
  }
  for (int64_t i = 0; i < 200; ++i) {
    skewed_right.push_back(Row({Value(int64_t{7}), pad}));
  }
  skewed_right.push_back(Row({Value(int64_t{1005}), pad}));
  skewed_right.push_back(Row({Value(int64_t{9999}), pad}));

  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                              JoinKind::kFullOuter, JoinKind::kAnti}) {
    OocHashJoinSpec spec;
    spec.left_schema = ls;
    spec.right_schema = rs;
    spec.left_cols = {0};
    spec.right_cols = {0};
    spec.kind = kind;
    spec.partition_count_hint = 16;

    const auto want =
        RunExec04Join(spec, skewed_left, skewed_right, size_t{16} << 20, false,
                      size_t{32} << 20, 1);
    const auto tight =
        RunExec04Join(spec, skewed_left, skewed_right, size_t{64} << 10, true,
                      size_t{1} << 20, 1, false, 19);
    const auto empty_build = RunExec04Join(
        spec, skewed_left, {}, size_t{64} << 10, true, size_t{2} << 20, 1);
    const auto empty_probe = RunExec04Join(
        spec, {}, skewed_right, size_t{64} << 10, true, size_t{2} << 20, 1);
    const auto want_eb = RunExec04Join(spec, skewed_left, {}, size_t{16} << 20,
                                       false, size_t{32} << 20, 1);
    const auto want_ep = RunExec04Join(spec, {}, skewed_right, size_t{16} << 20,
                                       false, size_t{32} << 20, 1);

    ASSERT_EQ(want.status, Status::kSuccess);
    ASSERT_EQ(tight.status, Status::kSuccess);
    EXPECT_EQ(tight.rows, want.rows);
    EXPECT_EQ(tight.grant_used_after, 0U);
    EXPECT_EQ(tight.live_segments_after, 0U);
    ASSERT_EQ(empty_build.status, Status::kSuccess);
    EXPECT_EQ(empty_build.rows, want_eb.rows);
    EXPECT_EQ(empty_build.grant_used_after, 0U);
    EXPECT_EQ(empty_build.live_segments_after, 0U);
    ASSERT_EQ(empty_probe.status, Status::kSuccess);
    EXPECT_EQ(empty_probe.rows, want_ep.rows);
    EXPECT_EQ(empty_probe.grant_used_after, 0U);
    EXPECT_EQ(empty_probe.live_segments_after, 0U);
  }
}

TEST(PipelineP3bTest, GraceOpenParallelClampsToSerialWhenGrantExhausted) {
  const TestKnobsGuard knobs(size_t{2} << 20, /*always_spill=*/true);
  const Schema ls(
      "l", {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 200; ++i) {
    left_rows.push_back(Row({Value(i % 80), Value(i)}));
    right_rows.push_back(Row({Value((i + 10) % 80), Value(i * 5)}));
  }
  OocHashJoinSpec spec;
  spec.left_schema = ls;
  spec.right_schema = rs;
  spec.left_cols = {0};
  spec.right_cols = {0};
  spec.kind = JoinKind::kInner;
  spec.partition_count_hint = 16;
  auto jc = std::make_shared<OocHashJoinContext>(spec);
  QueryMemoryCoordinator coord;
  auto grant = coord.AcquireGrant(size_t{8} << 20);
  ASSERT_TRUE(grant.HasValue());
  PipelineContext ctx(nullptr, grant.MoveValue(), 4);

  {
    OocHashBuildSink build(jc, "ExhaustBuild");
    ASSERT_EQ(build.Init(&ctx, 1), Status::kSuccess);
    for (const DataChunk& c : MakeExec04Chunks(rs, right_rows)) {
      ASSERT_EQ(TestConsumeChunk(build, &ctx, 0, c), Status::kSuccess);
    }
    ASSERT_EQ(build.Finalize(&ctx).GetStatus(), Status::kSuccess);
    ASSERT_TRUE(jc->spilled);

    auto raw_probe = std::make_shared<RowVectorSource>(left_rows, "Probe");
    auto probe_src =
        std::make_shared<CountingParallelGraceProbeSource>(raw_probe);
    OocAdaptiveHashProbeSource probe(jc, probe_src, {}, "ExhaustJoin");
    QueryMemoryGrant::LocalBatchCache holder(&ctx.grant, /*refill_bytes=*/0);
    const size_t rem = ctx.grant.GrantedBytes() > ctx.grant.UsedBytes()
                           ? (ctx.grant.GrantedBytes() - ctx.grant.UsedBytes())
                           : 0;
    ASSERT_TRUE(holder.Reserve(rem));
    const Status open_st = probe.OpenParallel(&ctx, 4);
    holder.ReleaseAll();

    EXPECT_EQ(probe_src->OpenParallelWorkers(), 0U);
    EXPECT_EQ(probe_src->OpenSerialCalls(), 1U);
    ASSERT_TRUE(open_st.ok() ||
                open_st.GetCode() == StatusCode::kMemoryLimitExceeded);
    if (open_st.ok()) {
      std::vector<std::string> got;
      DataChunk out;
      for (size_t w = 0; w < 4; ++w) {
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(
              bool, more, TestNextChunkParallel(probe, &ctx, w, &out, 64));
          if (!more) break;
          for (size_t r = 0; r < out.Size(); ++r) {
            got.push_back(GraceCanonRow(out.RowAt(r)));
          }
        }
      }
      std::ranges::sort(got);
      EXPECT_EQ(got, GraceReferenceJoin(JoinKind::kInner, left_rows, right_rows,
                                        {}, 2, 2));
    }
  }
  jc.reset();
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
}

Column MakeNumericCol(
    std::string_view name, uint8_t precision, uint8_t scale,
    DeclaredNumericKind kind = DeclaredNumericKind::kNumeric) {
  Column col(name, ValueType::kNumeric);
  col.SetDeclaredNumericKind(kind);
  if (precision > 0 || scale != Column::kUnspecifiedNumericScale) {
    col.SetNumericParameters(precision, scale);
  }
  return col;
}

bool ExactNumericOrScalarEqual(const Value& a, const Value& b) {
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && b.IsNull();
  }
  if (a.type != b.type) {
    return false;
  }
  if (a.type == ValueType::kNumeric) {
    const Numeric128 na = a.AsNumeric();
    const Numeric128 nb = b.AsNumeric();
    return na.RawHi() == nb.RawHi() && na.RawLo() == nb.RawLo() &&
           na.Scale() == nb.Scale();
  }
  if (a.type == ValueType::kDouble) {
    const double da = a.AsDouble();
    const double db = b.AsDouble();
    return (std::isnan(da) && std::isnan(db)) || da == db;
  }
  return a == b;
}

std::string DescribeValueExact(const Value& v) {
  if (v.IsNull()) return "NULL";
  if (v.type == ValueType::kNumeric) {
    const Numeric128 n = v.AsNumeric();
    return n.ToString() + "(scale=" + std::to_string(n.Scale()) + ")";
  }
  std::ostringstream os;
  os << v;
  return os.str();
}

Expression MakeNumericWindow(
    std::string fn, std::vector<Expression> args,
    std::vector<Expression> part_by, std::vector<WindowOrderTerm> order_by,
    WindowFrameUnit unit = WindowFrameUnit::kDefault,
    WindowFrameBound start = {.type = WindowFrameBoundType::kUnboundedPreceding,
                              .offset = nullptr},
    WindowFrameBound end = {.type = WindowFrameBoundType::kCurrentRow,
                            .offset = nullptr},
    bool has_frame = false,
    WindowFrameExclusion exclusion = WindowFrameExclusion::kNone) {
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = std::move(fn);
  call->args = std::move(args);
  call->partition_by = std::move(part_by);
  call->order_by = std::move(order_by);
  call->frame_unit = unit;
  call->frame_start = std::move(start);
  call->frame_end = std::move(end);
  call->has_frame = has_frame;
  call->exclusion = exclusion;
  return Expression(std::move(call));
}

TEST(PipelineP3bTest, NumericWindowTupleAndPrefixParity) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_num_win_" + RandomString()));
  {
    auto txn = db->BeginContext();
    const Schema input(
        "t", {Column("id", ValueType::kInt64), MakeNumericCol("pk_d64", 10, 2),
              MakeNumericCol("ok_d64", 12, 2),
              Column("ok_i", ValueType::kInt64), MakeNumericCol("d64", 18, 2),
              MakeNumericCol("d64_s0", 10, 0), MakeNumericCol("d128", 38, 4),
              Column("raw_num", ValueType::kNumeric)});

    auto num_val = [](std::string_view s, uint8_t p, uint8_t sc) {
      return Value::Numeric(Numeric128::Parse(s, p, sc).MoveValue());
    };
    const std::array<std::string_view, 8> mixed_raw = {
        "1.00",    "1.0000", "-1.00", "0",
        "0.00000", "2.50",   "1.00",  "0.123456789012"};
    const std::array<uint8_t, 8> mixed_scales = {2, 4, 2, 0, 5, 2, 2, 12};

    std::vector<Row> rows;
    constexpr size_t kRows = 72;
    rows.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      const auto id = static_cast<int64_t>(i);
      const size_t part = i % 4;
      const Value pk =
          part == 0
              ? Value()
              : num_val(std::to_string(static_cast<int64_t>(part) * 10 - 15) +
                            ".25",
                        10, 2);
      const int64_t peer = static_cast<int64_t>((i / 4) % 5);
      const Value ok_d = (i % 19 == 0)
                             ? Value()
                             : num_val(std::to_string(peer - 2) + ".50", 12, 2);
      const Value ok_i = (i % 19 == 0) ? Value() : Value(peer);
      // Partition 3 is all-NULL for value columns to verify empty-value frames.
      const bool is_null_v = (part == 3) || (i % 7 == 0);
      const Value d64 =
          is_null_v
              ? Value()
              : (part == 1 ? num_val("9000000000000000.00", 18, 2)
                           : Value::Numeric(Decimal64ToNumeric(
                                 ((id * 37) % 101 - 50) * 100 + (id % 99), 2)));
      const Value d64_s0 =
          is_null_v ? Value() : Value::Numeric(Decimal64ToNumeric(id - 30, 0));
      const Value d128 = is_null_v
                             ? Value()
                             : num_val(std::to_string(((id * 13) % 17) - 8) +
                                           "00000000000000000000.1234",
                                       38, 4);
      const size_t mi = i % mixed_raw.size();
      const Value raw_n =
          is_null_v ? Value() : num_val(mixed_raw[mi], 38, mixed_scales[mi]);
      rows.emplace_back(
          Row({Value(id), pk, ok_d, ok_i, d64, d64_s0, d128, raw_n}));
    }

    const WindowFrameBound unb_prec{
        .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
    const WindowFrameBound unb_foll{
        .type = WindowFrameBoundType::kUnboundedFollowing, .offset = nullptr};
    const WindowFrameBound cur_row{.type = WindowFrameBoundType::kCurrentRow,
                                   .offset = nullptr};
    auto off_prec = [](int64_t k) {
      return WindowFrameBound{.type = WindowFrameBoundType::kOffsetPreceding,
                              .offset = ConstantValueExp(Value(k))};
    };
    auto off_foll = [](int64_t k) {
      return WindowFrameBound{.type = WindowFrameBoundType::kOffsetFollowing,
                              .offset = ConstantValueExp(Value(k))};
    };

    const std::vector<Expression> part_d64{ColumnValueExp("pk_d64")};
    const std::vector<WindowOrderTerm> ord_d64_asc{
        {.expression = ColumnValueExp("ok_d64"),
         .ascending = true,
         .nulls_first = true}};
    const std::vector<WindowOrderTerm> ord_d64_desc{
        {.expression = ColumnValueExp("ok_d64"),
         .ascending = false,
         .nulls_first = false}};
    const std::vector<WindowOrderTerm> ord_i_asc{
        {.expression = ColumnValueExp("ok_i"),
         .ascending = true,
         .nulls_first = true}};

    std::vector<NamedExpression> tuple_outs;
    std::vector<Column> tuple_out_cols;
    auto add_out = [&](std::string name, Expression expr, ValueType vt) {
      tuple_out_cols.emplace_back(ColumnName("", name), vt);
      tuple_outs.push_back(NamedExpression{std::move(name), std::move(expr)});
    };

    for (const char* col : {"d64", "d64_s0", "d128", "raw_num"}) {
      const Expression c = ColumnValueExp(col);
      const std::string p(col);
      for (const char* fn : {"SUM", "AVG", "MIN", "MAX"}) {
        const std::string f(fn);
        add_out(f + "_" + p + "_whole", MakeNumericWindow(f, {c}, part_d64, {}),
                ValueType::kNull);
        add_out(
            f + "_" + p + "_rows_pref",
            MakeNumericWindow(f, {c}, part_d64, ord_d64_asc,
                              WindowFrameUnit::kRows, unb_prec, cur_row, true),
            ValueType::kNumeric);
        add_out(
            f + "_" + p + "_range_pref",
            MakeNumericWindow(f, {c}, part_d64, ord_d64_desc,
                              WindowFrameUnit::kRange, unb_prec, cur_row, true),
            ValueType::kNull);
        add_out(f + "_" + p + "_rows_slide",
                MakeNumericWindow(f, {c}, part_d64, ord_i_asc,
                                  WindowFrameUnit::kRows, off_prec(2),
                                  off_foll(1), true),
                ValueType::kNumeric);
        add_out(f + "_" + p + "_rows_to_foll",
                MakeNumericWindow(f, {c}, part_d64, ord_i_asc,
                                  WindowFrameUnit::kRows, unb_prec, off_foll(2),
                                  true),
                ValueType::kNumeric);
        add_out(f + "_" + p + "_rows_suffix",
                MakeNumericWindow(f, {c}, part_d64, ord_i_asc,
                                  WindowFrameUnit::kRows, off_prec(2), unb_foll,
                                  true),
                ValueType::kNumeric);
        add_out(f + "_" + p + "_rows_empty",
                MakeNumericWindow(f, {c}, part_d64, ord_i_asc,
                                  WindowFrameUnit::kRows, off_foll(2),
                                  off_foll(1), true),
                ValueType::kNumeric);
        add_out(f + "_" + p + "_groups",
                MakeNumericWindow(f, {c}, part_d64, ord_i_asc,
                                  WindowFrameUnit::kGroups, off_prec(1),
                                  off_foll(1), true),
                ValueType::kNumeric);
        add_out(
            f + "_" + p + "_excl_cur",
            MakeNumericWindow(f, {c}, part_d64, ord_i_asc,
                              WindowFrameUnit::kRows, off_prec(2), off_foll(2),
                              true, WindowFrameExclusion::kCurrentRow),
            ValueType::kNumeric);
        add_out(f + "_" + p + "_excl_grp",
                MakeNumericWindow(f, {c}, part_d64, ord_i_asc,
                                  WindowFrameUnit::kRange, unb_prec, unb_foll,
                                  true, WindowFrameExclusion::kGroup),
                ValueType::kNumeric);
        add_out(
            f + "_" + p + "_excl_ties",
            MakeNumericWindow(f, {c}, part_d64, ord_i_asc,
                              WindowFrameUnit::kGroups, off_prec(1),
                              off_foll(1), true, WindowFrameExclusion::kTies),
            ValueType::kNumeric);
      }
      add_out("cnt_" + p + "_empty",
              MakeNumericWindow("COUNT", {c}, part_d64, ord_i_asc,
                                WindowFrameUnit::kRows, off_foll(2),
                                off_foll(1), true),
              ValueType::kInt64);
      add_out("cnt_" + p + "_slide",
              MakeNumericWindow("COUNT", {c}, part_d64, ord_i_asc,
                                WindowFrameUnit::kRows, off_prec(1),
                                off_foll(1), true),
              ValueType::kInt64);
    }
    add_out("lag_d64",
            MakeNumericWindow(
                "LAG",
                {ColumnValueExp("d64"), ConstantValueExp(Value(int64_t{2})),
                 ConstantValueExp(num_val("-9.75", 18, 2))},
                part_d64, ord_d64_asc),
            ValueType::kNumeric);
    add_out("lead_d64_null",
            MakeNumericWindow("LEAD", {ColumnValueExp("d64")}, part_d64,
                              ord_d64_asc),
            ValueType::kNull);
    add_out("lag_d128",
            MakeNumericWindow(
                "LAG",
                {ColumnValueExp("d128"), ConstantValueExp(Value(int64_t{1})),
                 ConstantValueExp(num_val("123.4567", 38, 4))},
                part_d64, ord_d64_asc),
            ValueType::kNumeric);
    add_out("lead_raw",
            MakeNumericWindow(
                "LEAD",
                {ColumnValueExp("raw_num"), ConstantValueExp(Value(int64_t{3})),
                 ConstantValueExp(num_val("0.000", 38, 3))},
                part_d64, ord_d64_asc),
            ValueType::kNumeric);

    std::vector<const WindowFunctionCallExpression*> ptrs;
    ptrs.reserve(tuple_outs.size());
    for (const auto& ne : tuple_outs) {
      ptrs.push_back(&ne.expression->AsWindowFunctionCallExpression());
    }
    std::vector<Row> ref_rows = rows;
    std::vector<std::vector<Value>> ref_no_coeval;
    std::vector<std::vector<Value>> ref_coeval;
    const relational_detail::CteMap empty_ctes;
    ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
        txn, ptrs, ref_rows, input, nullptr, empty_ctes, &ref_no_coeval,
        /*enable_coeval=*/false));
    ref_rows = rows;
    ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
        txn, ptrs, ref_rows, input, nullptr, empty_ctes, &ref_coeval,
        /*enable_coeval=*/true));

    // Confirm Dec64 SUM in partition 1 promoted past INT64_MAX into Dec128.
    ASSERT_TRUE(ref_no_coeval[0][1].IsNumeric());
    EXPECT_FALSE(FitsDecimal64(ref_no_coeval[0][1].AsNumeric()));
    EXPECT_EQ(ref_no_coeval[0][1].AsNumeric().Scale(), 2U);

    const size_t n_in = input.ColumnCount();
    const Schema out_schema = input + Schema("w", tuple_out_cols);
    auto run_sink = [&](size_t dop, bool always_spill, bool expect_tuple) {
      SCOPED_TRACE(testing::Message()
                   << "dop=" << dop << " spill=" << always_spill);
      const TestKnobsGuard knobs(size_t{64} << 20, always_spill);
      PipelineContext ctx(&txn, QueryMemoryGrant{}, dop);
      OocWindowSink sink(input, out_schema, tuple_outs,
                         /*preserve_input_order=*/true, true, size_t{64} << 20);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      DataChunk chunk(input);
      for (const Row& r : rows) chunk.Append(r);
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                            sink.Finalize(&ctx));
      if (expect_tuple && !always_spill) {
        EXPECT_NE(std::dynamic_pointer_cast<TupleCollectionSource>(src),
                  nullptr);
      }
      ASSERT_SUCCESS(src->Open(&ctx));
      std::vector<Row> actual;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(*src, &ctx, &chunk, 19));
        if (!more) break;
        for (size_t j = 0; j < chunk.Size(); ++j) {
          actual.push_back(chunk.RowAt(j));
        }
      }
      src.reset();
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      ASSERT_EQ(actual.size(), kRows);
      for (size_t r = 0; r < kRows; ++r) {
        for (size_t c = 0; c < tuple_outs.size(); ++c) {
          ASSERT_TRUE(ExactNumericOrScalarEqual(actual[r][n_in + c],
                                                ref_no_coeval[c][r]))
              << tuple_outs[c].name << " row=" << r
              << " got=" << DescribeValueExact(actual[r][n_in + c])
              << " want=" << DescribeValueExact(ref_no_coeval[c][r]);
          ASSERT_TRUE(
              ExactNumericOrScalarEqual(ref_coeval[c][r], ref_no_coeval[c][r]))
              << tuple_outs[c].name << " coeval row=" << r;
        }
      }
    };

    run_sink(/*dop=*/1, /*always_spill=*/false, /*expect_tuple=*/true);
    run_sink(/*dop=*/4, /*always_spill=*/false, /*expect_tuple=*/true);
    run_sink(/*dop=*/2, /*always_spill=*/true, /*expect_tuple=*/false);

    // Mismatched-scale LAG default falls back cleanly without wrong scale.
    const std::vector<NamedExpression> mismatch_outs{
        {"lag_bad_scale",
         MakeNumericWindow(
             "LAG",
             {ColumnValueExp("d64"), ConstantValueExp(Value(int64_t{1})),
              ConstantValueExp(num_val("0", 10, 0))},
             part_d64, ord_d64_asc)}};
    const Schema mismatch_schema =
        input + Schema("w", {Column("lag_bad_scale", ValueType::kNumeric)});
    const WindowFunctionCallExpression* mp =
        &mismatch_outs[0].expression->AsWindowFunctionCallExpression();
    std::vector<std::vector<Value>> mismatch_ref;
    ref_rows = rows;
    ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
        txn, {mp}, ref_rows, input, nullptr, empty_ctes, &mismatch_ref, false));
    PipelineContext ctx(&txn, QueryMemoryGrant{}, 1);
    OocWindowSink msink(input, mismatch_schema, mismatch_outs, true, true,
                        size_t{64} << 20);
    ASSERT_SUCCESS(msink.Init(&ctx, 1));
    DataChunk chunk(input);
    for (const Row& r : rows) chunk.Append(r);
    ASSERT_SUCCESS(TestConsumeChunk(msink, &ctx, 0, chunk));
    ASSERT_SUCCESS(msink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, msrc,
                          msink.Finalize(&ctx));
    ASSERT_SUCCESS(msrc->Open(&ctx));
    size_t seen = 0;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*msrc, &ctx, &chunk, 32));
      if (!more) break;
      for (size_t j = 0; j < chunk.Size(); ++j, ++seen) {
        ASSERT_TRUE(ExactNumericOrScalarEqual(chunk.RowAt(j)[n_in],
                                              mismatch_ref[0][seen]));
      }
    }
    msrc.reset();
    EXPECT_EQ(seen, kRows);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest, NumericWindowSinglePartitionMatchesAggregateOverFrame) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_num_oracle_" + RandomString()));
  {
    auto txn = db->BeginContext();
    const Schema input(
        "t", {Column("k", ValueType::kInt64), MakeNumericCol("d64", 18, 2),
              MakeNumericCol("d128", 38, 4),
              Column("raw_num", ValueType::kNumeric)});
    auto num_val = [](std::string_view s, uint8_t p, uint8_t sc) {
      return Value::Numeric(Numeric128::Parse(s, p, sc).MoveValue());
    };
    const std::vector<Row> rows{
        Row({Value(int64_t{1}), num_val("1.25", 18, 2),
             num_val("10.0001", 38, 4), num_val("2.0", 38, 1)}),
        Row({Value(int64_t{1}), Value(), Value(), Value()}),
        Row({Value(int64_t{1}), num_val("-1.25", 18, 2),
             num_val("10.0001", 38, 4), num_val("2.000", 38, 3)}),
        Row({Value(int64_t{2}), num_val("0.00", 18, 2),
             num_val("-5.5000", 38, 4), num_val("0.00", 38, 2)}),
        Row({Value(int64_t{2}), num_val("3.50", 18, 2),
             num_val("20.2500", 38, 4), num_val("0.123456789012", 38, 12)}),
        Row({Value(int64_t{4}), Value(), Value(), Value()}),
        Row({Value(int64_t{5}), num_val("-7.00", 18, 2),
             num_val("-1.0001", 38, 4), num_val("-2.0", 38, 1)}),
    };
    const size_t m = rows.size();
    const std::vector<size_t> peer_end = {2, 2, 2, 4, 4, 5, 6};
    const std::vector<WindowOrderTerm> ord{{.expression = ColumnValueExp("k"),
                                            .ascending = true,
                                            .nulls_first = true}};
    const WindowFrameBound unb_prec{
        .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
    const WindowFrameBound unb_foll{
        .type = WindowFrameBoundType::kUnboundedFollowing, .offset = nullptr};
    const WindowFrameBound cur_row{.type = WindowFrameBoundType::kCurrentRow,
                                   .offset = nullptr};
    auto off_p = [](int64_t k) {
      return WindowFrameBound{.type = WindowFrameBoundType::kOffsetPreceding,
                              .offset = ConstantValueExp(Value(k))};
    };
    auto off_f = [](int64_t k) {
      return WindowFrameBound{.type = WindowFrameBoundType::kOffsetFollowing,
                              .offset = ConstantValueExp(Value(k))};
    };

    for (const char* col : {"d64", "d128", "raw_num"}) {
      for (const char* fn : {"SUM", "AVG", "MIN", "MAX"}) {
        struct Case {
          const char* name;
          Expression expr;
          std::function<std::pair<size_t, size_t>(size_t)> bounds;
        };
        const std::vector<Case> cases{
            {"whole",
             MakeNumericWindow(fn, {ColumnValueExp(col)}, {}, ord,
                               WindowFrameUnit::kRows, unb_prec, unb_foll,
                               true),
             [&](size_t) { return std::pair{size_t{0}, m - 1}; }},
            {"rows_pref",
             MakeNumericWindow(fn, {ColumnValueExp(col)}, {}, ord,
                               WindowFrameUnit::kRows, unb_prec, cur_row, true),
             [](size_t r) { return std::pair{size_t{0}, r}; }},
            {"range_pref",
             MakeNumericWindow(fn, {ColumnValueExp(col)}, {}, ord,
                               WindowFrameUnit::kRange, unb_prec, cur_row,
                               true),
             [&](size_t r) { return std::pair{size_t{0}, peer_end[r]}; }},
            {"rows_slide",
             MakeNumericWindow(fn, {ColumnValueExp(col)}, {}, ord,
                               WindowFrameUnit::kRows, off_p(1), off_f(2),
                               true),
             [&](size_t r) {
               return std::pair{r > 0 ? r - 1 : size_t{0},
                                std::min(m - 1, r + 2)};
             }},
            {"rows_suffix_excl_ties",
             MakeNumericWindow(fn, {ColumnValueExp(col)}, {}, ord,
                               WindowFrameUnit::kRows, off_p(2), unb_foll, true,
                               WindowFrameExclusion::kTies),
             [&](size_t r) {
               return std::pair{r > 2 ? r - 2 : size_t{0}, m - 1};
             }},
            {"range_offset",
             MakeNumericWindow(fn, {ColumnValueExp(col)}, {}, ord,
                               WindowFrameUnit::kRange, off_p(1), off_f(1),
                               true),
             [&](size_t r) {
               const int64_t kv = rows[r][0].AsInt64();
               size_t lo = 0;
               while (lo < m && rows[lo][0].AsInt64() < kv - 1) ++lo;
               size_t hi = m - 1;
               while (hi > 0 && rows[hi][0].AsInt64() > kv + 1) --hi;
               return std::pair{lo, hi};
             }},
        };
        for (const Case& c : cases) {
          SCOPED_TRACE(testing::Message() << col << " " << fn << " " << c.name);
          const auto& wf = c.expr->AsWindowFunctionCallExpression();
          std::vector<Row> copy = rows;
          std::vector<Value> eval_out;
          const relational_detail::CteMap empty_ctes;
          ASSERT_SUCCESS(relational_detail::ComputeOneWindow(
              txn, wf, copy, input, nullptr, empty_ctes, &eval_out));

          const Schema out_s =
              input + Schema("w", {Column("r", ValueType::kNumeric)});
          PipelineContext ctx(&txn, QueryMemoryGrant{}, 1);
          OocWindowSink sink(input, out_s, {{"r", c.expr}}, true, true,
                             size_t{64} << 20);
          ASSERT_SUCCESS(sink.Init(&ctx, 1));
          DataChunk chunk(input);
          for (const Row& row : rows) chunk.Append(row);
          ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
          ASSERT_SUCCESS(sink.Combine(&ctx));
          ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                                sink.Finalize(&ctx));
          ASSERT_SUCCESS(src->Open(&ctx));
          ASSIGN_OR_ASSERT_FAIL(bool, got_batch,
                                TestNextChunk(*src, &ctx, &chunk, 64));
          ASSERT_TRUE(got_batch);
          ASSERT_EQ(chunk.Size(), m);
          for (size_t r = 0; r < m; ++r) {
            const auto [lo, hi] = c.bounds(r);
            ASSIGN_OR_ASSERT_FAIL(
                Value, oracle,
                relational_detail::ComputeWindowSingleRowFrame(
                    txn, wf, rows, input, lo, hi, r));
            ASSERT_TRUE(ExactNumericOrScalarEqual(eval_out[r], oracle))
                << "eval row=" << r
                << " got=" << DescribeValueExact(eval_out[r])
                << " want=" << DescribeValueExact(oracle);
            ASSERT_TRUE(ExactNumericOrScalarEqual(
                chunk.RowAt(r)[input.ColumnCount()], oracle))
                << "sink row=" << r << " got="
                << DescribeValueExact(chunk.RowAt(r)[input.ColumnCount()])
                << " want=" << DescribeValueExact(oracle);
          }
          src.reset();
          EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
        }
      }
    }
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest, NumericWindowLargeSinglePartitionAndSlidingTree) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_num_large_" + RandomString()));
  {
    auto txn = db->BeginContext();
    const Schema input(
        "t", {Column("k", ValueType::kInt64), MakeNumericCol("d64", 18, 2),
              MakeNumericCol("d128", 38, 4)});
    constexpr size_t kRows = 4200;
    std::vector<Row> rows;
    rows.reserve(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      const auto id = static_cast<int64_t>(i);
      const bool nl = (i % 17 == 0);
      const Value d64 =
          nl ? Value()
             : Value::Numeric(Decimal64ToNumeric((id % 23 - 11) * 100 + 25, 2));
      const Value d128 =
          nl ? Value()
             : Value::Numeric(Decimal64ToNumeric((id % 19 - 9) * 10000 + 5, 4));
      rows.emplace_back(Row({Value(id / 3), d64, d128}));
    }

    const std::vector<WindowOrderTerm> ord{{.expression = ColumnValueExp("k"),
                                            .ascending = true,
                                            .nulls_first = true}};
    const WindowFrameBound unb_prec{
        .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
    const WindowFrameBound unb_foll{
        .type = WindowFrameBoundType::kUnboundedFollowing, .offset = nullptr};
    const WindowFrameBound cur_row{.type = WindowFrameBoundType::kCurrentRow,
                                   .offset = nullptr};
    const WindowFrameBound p3{.type = WindowFrameBoundType::kOffsetPreceding,
                              .offset = ConstantValueExp(Value(int64_t{3}))};
    const WindowFrameBound f2{.type = WindowFrameBoundType::kOffsetFollowing,
                              .offset = ConstantValueExp(Value(int64_t{2}))};

    const std::vector<NamedExpression> outs{
        {"s64",
         MakeNumericWindow("SUM", {ColumnValueExp("d64")}, {}, ord,
                           WindowFrameUnit::kRows, unb_prec, cur_row, true)},
        {"a64",
         MakeNumericWindow("AVG", {ColumnValueExp("d64")}, {}, ord,
                           WindowFrameUnit::kRange, unb_prec, cur_row, true)},
        {"m64", MakeNumericWindow("MAX", {ColumnValueExp("d64")}, {}, {})},
        {"s128_sl", MakeNumericWindow("SUM", {ColumnValueExp("d128")}, {}, ord,
                                      WindowFrameUnit::kRows, p3, f2, true)},
        {"min128_ex",
         MakeNumericWindow("MIN", {ColumnValueExp("d128")}, {}, ord,
                           WindowFrameUnit::kRows, p3, f2, true,
                           WindowFrameExclusion::kCurrentRow)},
        {"a128_w",
         MakeNumericWindow("AVG", {ColumnValueExp("d128")}, {}, ord,
                           WindowFrameUnit::kRows, unb_prec, unb_foll, true)},
        {"lag128", MakeNumericWindow("LAG", {ColumnValueExp("d128")}, {}, ord)},
    };
    const Schema out_schema =
        input + Schema("w", {Column("s64", ValueType::kNumeric),
                             Column("a64", ValueType::kNumeric),
                             Column("m64", ValueType::kNumeric),
                             Column("s128_sl", ValueType::kNumeric),
                             Column("min128_ex", ValueType::kNumeric),
                             Column("a128_w", ValueType::kNumeric),
                             Column("lag128", ValueType::kNumeric)});

    std::vector<const WindowFunctionCallExpression*> ptrs;
    for (const auto& ne : outs) {
      ptrs.push_back(&ne.expression->AsWindowFunctionCallExpression());
    }
    ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
    mb.ResetForTest(128ULL << 20, 128ULL << 20, 16ULL << 20, false);
    const ScopeExit reset_mb([&]() {
      mb.ResetTestKnobs();
      mb.ResetForTest(0);
    });
    QueryMemoryCoordinator coord(&mb);
    std::vector<std::vector<Value>> ref_cols;
    {
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coord.AcquireGrant(64ULL << 20, 16ULL << 20));
      OocQueryScope scope(nullptr, &grant);
      std::vector<Row> ref_rows = rows;
      const relational_detail::CteMap empty_ctes;
      ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
          txn, ptrs, ref_rows, input, nullptr, empty_ctes, &ref_cols, false));
      EXPECT_EQ(grant.UsedBytes(), 0U);
    }

    for (size_t dop : {size_t{1}, size_t{4}}) {
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, g,
                            coord.AcquireGrant(64ULL << 20, 16ULL << 20));
      PipelineContext ctx(&txn, std::move(g), dop);
      OocWindowSink sink(input, out_schema, outs, true, true, size_t{64} << 20);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      DataChunk chunk(input);
      for (size_t i = 0; i < kRows; ++i) {
        chunk.Append(rows[i]);
        if (chunk.Size() == kDefaultVectorSize || i + 1 == kRows) {
          ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
          chunk.Reset(input, kDefaultVectorSize);
        }
      }
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                            sink.Finalize(&ctx));
      EXPECT_NE(std::dynamic_pointer_cast<TupleCollectionSource>(src), nullptr);
      ASSERT_SUCCESS(src->Open(&ctx));
      size_t idx = 0;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(*src, &ctx, &chunk, 257));
        if (!more) break;
        for (size_t j = 0; j < chunk.Size(); ++j, ++idx) {
          const Row r = chunk.RowAt(j);
          for (size_t c = 0; c < outs.size(); ++c) {
            ASSERT_TRUE(ExactNumericOrScalarEqual(r[input.ColumnCount() + c],
                                                  ref_cols[c][idx]))
                << "dop=" << dop << " col=" << outs[c].name << " row=" << idx;
          }
        }
      }
      src.reset();
      EXPECT_EQ(idx, kRows);
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    }
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest, NumericWindowOverflowAndFallbackParity) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3b_num_ovf_" + RandomString()));
  {
    auto txn = db->BeginContext();
    auto num_val = [](std::string_view s, uint8_t p, uint8_t sc) {
      return Value::Numeric(Numeric128::Parse(s, p, sc).MoveValue());
    };
    const std::string pos_6e37 = "6" + std::string(37, '0');
    const std::string neg_6e37 = "-" + pos_6e37;
    const std::string max_38 = std::string(38, '9');
    const std::string min_38 = "-" + max_38;

    const Schema d128_schema(
        "t", {Column("k", ValueType::kInt64), MakeNumericCol("v", 38, 0)});
    const Schema d128_s2_schema(
        "t", {Column("k", ValueType::kInt64), MakeNumericCol("v", 38, 2)});
    const Schema raw_schema("t", {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kNumeric)});
    const std::vector<WindowOrderTerm> ord{{.expression = ColumnValueExp("k"),
                                            .ascending = true,
                                            .nulls_first = true}};
    const WindowFrameBound unb_prec{
        .type = WindowFrameBoundType::kUnboundedPreceding, .offset = nullptr};
    const WindowFrameBound unb_foll{
        .type = WindowFrameBoundType::kUnboundedFollowing, .offset = nullptr};
    const WindowFrameBound cur_row{.type = WindowFrameBoundType::kCurrentRow,
                                   .offset = nullptr};
    const WindowFrameBound f2{.type = WindowFrameBoundType::kOffsetFollowing,
                              .offset = ConstantValueExp(Value(int64_t{2}))};

    auto run_eval = [&](const Schema& s, const std::vector<Row>& rows,
                        const Expression& expr, size_t dop,
                        bool expect_tuple_on_ok,
                        std::vector<Value>* out_vals) -> Status {
      const Schema os = s + Schema("w", {Column("r", ValueType::kNumeric)});
      PipelineContext ctx(&txn, QueryMemoryGrant{}, dop);
      const Status status = [&]() -> Status {
        OocWindowSink sink(s, os, {{"r", expr}}, true, true, size_t{64} << 20);
        RETURN_IF_FAIL(sink.Init(&ctx, 1));
        DataChunk chunk(s);
        for (const Row& r : rows) chunk.Append(r);
        RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, 0, chunk));
        RETURN_IF_FAIL(sink.Combine(&ctx));
        ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                         sink.Finalize(&ctx));
        if (expect_tuple_on_ok) {
          EXPECT_NE(std::dynamic_pointer_cast<TupleCollectionSource>(src),
                    nullptr);
        }
        RETURN_IF_FAIL(src->Open(&ctx));
        out_vals->clear();
        for (;;) {
          ASSIGN_OR_RETURN(bool, got_more,
                           TestNextChunk(*src, &ctx, &chunk, 64));
          if (!got_more) break;
          for (size_t j = 0; j < chunk.Size(); ++j) {
            out_vals->push_back(chunk.RowAt(j)[s.ColumnCount()]);
          }
        }
        return Status::kSuccess;
      }();
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      return status;
    };

    const std::vector<Row> inter_ovf{
        Row({Value(int64_t{1}), num_val(pos_6e37, 38, 0)}),
        Row({Value(int64_t{1}), num_val(pos_6e37, 38, 0)}),
        Row({Value(int64_t{1}), num_val(neg_6e37, 38, 0)}),
    };
    const std::vector<Row> safe_cancel{
        Row({Value(int64_t{1}), num_val(neg_6e37, 38, 0)}),
        Row({Value(int64_t{2}), num_val(pos_6e37, 38, 0)}),
        Row({Value(int64_t{3}), num_val(pos_6e37, 38, 0)}),
        Row({Value(int64_t{4}), num_val(neg_6e37, 38, 0)}),
    };
    const std::vector<Row> avg_rescale_ovf{
        Row({Value(int64_t{1}),
             num_val("9" + std::string(35, '0') + ".00", 38, 2)}),
    };
    const std::vector<Row> mixed_scale_ovf{
        Row({Value(int64_t{1}), num_val("1" + std::string(37, '0'), 38, 0)}),
        Row({Value(int64_t{2}), num_val("0.1", 38, 1)}),
    };
    const std::vector<Row> extrema_big{
        Row({Value(int64_t{1}), num_val(max_38, 38, 0)}),
        Row({Value(int64_t{2}), num_val(min_38, 38, 0)}),
        Row({Value(int64_t{3}), num_val(max_38, 38, 0)}),
    };

    std::vector<Value> got;
    for (const Expression& expr : {
             MakeNumericWindow("SUM", {ColumnValueExp("v")}, {}, {}),
             MakeNumericWindow("AVG", {ColumnValueExp("v")}, {}, {}),
             MakeNumericWindow("SUM", {ColumnValueExp("v")}, {}, ord,
                               WindowFrameUnit::kRange, unb_prec, cur_row,
                               true),
             MakeNumericWindow("SUM", {ColumnValueExp("v")}, {}, ord,
                               WindowFrameUnit::kRows, cur_row, f2, true),
         }) {
      EXPECT_EQ(
          run_eval(d128_schema, inter_ovf, expr, 1, false, &got).GetCode(),
          StatusCode::kInvalidArgument);
      EXPECT_EQ(
          run_eval(d128_schema, inter_ovf, expr, 4, false, &got).GetCode(),
          StatusCode::kInvalidArgument);
    }

    const Expression sum_rows_pref =
        MakeNumericWindow("SUM", {ColumnValueExp("v")}, {}, ord,
                          WindowFrameUnit::kRows, unb_prec, cur_row, true);
    ASSERT_SUCCESS(
        run_eval(d128_schema, safe_cancel, sum_rows_pref, 2, false, &got));
    ASSERT_EQ(got.size(), 4U);
    EXPECT_TRUE(ExactNumericOrScalarEqual(got[0], num_val(neg_6e37, 38, 0)));
    EXPECT_TRUE(ExactNumericOrScalarEqual(got[1], num_val("0", 38, 0)));
    EXPECT_TRUE(ExactNumericOrScalarEqual(got[2], num_val(pos_6e37, 38, 0)));
    EXPECT_TRUE(ExactNumericOrScalarEqual(got[3], num_val("0", 38, 0)));

    EXPECT_EQ(run_eval(d128_s2_schema, avg_rescale_ovf,
                       MakeNumericWindow("AVG", {ColumnValueExp("v")}, {}, ord,
                                         WindowFrameUnit::kRows, unb_prec,
                                         cur_row, true),
                       1, false, &got)
                  .GetCode(),
              StatusCode::kInvalidArgument);
    EXPECT_EQ(
        run_eval(raw_schema, mixed_scale_ovf, sum_rows_pref, 1, false, &got)
            .GetCode(),
        StatusCode::kInvalidArgument);

    const Expression max_whole =
        MakeNumericWindow("MAX", {ColumnValueExp("v")}, {}, ord,
                          WindowFrameUnit::kRows, unb_prec, unb_foll, true);
    ASSERT_SUCCESS(
        run_eval(d128_schema, extrema_big, max_whole, 2, true, &got));
    ASSERT_EQ(got.size(), 3U);
    EXPECT_TRUE(ExactNumericOrScalarEqual(got[0], num_val(max_38, 38, 0)));

    // Tight-grant denial on Dec128 output falls back without leaking bytes.
    {
      ProcessMemoryBudget& mb = ProcessMemoryBudget::Global();
      mb.ResetForTest(64ULL << 20, 64ULL << 20, 2ULL << 20, false);
      const ScopeExit reset_mb([&]() {
        mb.ResetTestKnobs();
        mb.ResetForTest(0);
      });
      QueryMemoryCoordinator coord(&mb);
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coord.AcquireGrant(1ULL << 20, 512ULL << 10));
      PipelineContext ctx(&txn, std::move(grant), 2);
      QueryMemoryGrant::LocalBatchCache blocker(&ctx.grant, 0);
      {
        const Schema os =
            d128_schema + Schema("w", {Column("r", ValueType::kNumeric)});
        OocWindowSink sink(d128_schema, os, {{"r", sum_rows_pref}}, true, true,
                           size_t{1} << 20);
        ASSERT_SUCCESS(sink.Init(&ctx, 1));
        DataChunk chunk(d128_schema);
        for (int64_t i = 0; i < 64; ++i) {
          chunk.Append(Row({Value(i), num_val("1", 38, 0)}));
        }
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
        ASSERT_SUCCESS(sink.Combine(&ctx));
        ASSERT_TRUE(
            blocker.Reserve(ctx.grant.GrantedBytes() - ctx.grant.UsedBytes()));
        auto fin = sink.Finalize(&ctx);
        if (fin.HasValue()) {
          EXPECT_EQ(
              std::dynamic_pointer_cast<TupleCollectionSource>(fin.Value()),
              nullptr);
          fin.Value().reset();
        } else {
          EXPECT_EQ(fin.GetStatus().GetCode(),
                    StatusCode::kMemoryLimitExceeded);
        }
      }
      blocker.ReleaseAll();
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    }

    // kNull-declared schema column with kNumeric and mixed kNumeric+kDouble.
    const Schema null_schema(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kNull)});
    std::vector<Row> mixed_rows{
        Row({Value(int64_t{1}), num_val("1.50", 10, 2)}),
        Row({Value(int64_t{2}), Value(2.25)}),
    };
    std::vector<Value> mixed_out;
    const relational_detail::CteMap empty_ctes;
    ASSERT_SUCCESS(relational_detail::ComputeOneWindow(
        txn, sum_rows_pref->AsWindowFunctionCallExpression(), mixed_rows,
        null_schema, nullptr, empty_ctes, &mixed_out));
    ASSERT_EQ(mixed_out.size(), 2U);
    EXPECT_TRUE(
        ExactNumericOrScalarEqual(mixed_out[0], num_val("1.50", 10, 2)));
    EXPECT_TRUE(ExactNumericOrScalarEqual(mixed_out[1], Value(3.75)));

    // ORDER BY Dec128 falls back out of tuple sort and runs O(m) prefix.
    const Schema ord128_schema(
        "t", {MakeNumericCol("ok", 38, 2), MakeNumericCol("v", 18, 2)});
    const std::vector<Row> ord128_rows{
        Row({num_val("20000000000000000000.00", 38, 2),
             num_val("5.00", 18, 2)}),
        Row({num_val("10000000000000000000.00", 38, 2),
             num_val("2.00", 18, 2)}),
        Row({num_val("20000000000000000000.00", 38, 2),
             num_val("3.00", 18, 2)}),
    };
    const Expression ord128_sum =
        MakeNumericWindow("SUM", {ColumnValueExp("v")}, {},
                          {{.expression = ColumnValueExp("ok"),
                            .ascending = true,
                            .nulls_first = true}},
                          WindowFrameUnit::kRange, unb_prec, cur_row, true);
    ASSERT_SUCCESS(
        run_eval(ord128_schema, ord128_rows, ord128_sum, 1, false, &got));
    ASSERT_EQ(got.size(), 3U);
    EXPECT_TRUE(ExactNumericOrScalarEqual(got[0], num_val("10.00", 38, 2)));
    EXPECT_TRUE(ExactNumericOrScalarEqual(got[1], num_val("2.00", 38, 2)));
    EXPECT_TRUE(ExactNumericOrScalarEqual(got[2], num_val("10.00", 38, 2)));
  }
  db->DeleteAll();
}

TEST(PipelineP3bTest,
     Exec01PartitionChainOomRetryPreservesRowsAndStickyParallelFatal) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const size_t par_dop = ParallelWorkerCount(4);

  // Subtest A: Parallel root JoinPartitionChain with a pass-through post-join
  // operator that injects a retryable kMemoryLimitExceeded on each worker's
  // second tile (after tile 0 is already buffered in root_outputs_, triggering
  // ForceSpill + run_once() retry). Every row must be preserved without loss,
  // including when draining with sub-vector max_rows through TileSegmentReader.
  {
    class InjectOomOnSecondTileOp final : public PipelineOperator {
     public:
      explicit InjectOomOnSecondTileOp(
          std::shared_ptr<std::atomic<size_t>> injected)
          : injected_(std::move(injected)) {}

      [[nodiscard]] bool IsPassThrough() const noexcept override {
        return true;
      }
      [[nodiscard]] bool IsParallelSafe() const noexcept override {
        return true;
      }
      [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
        return false;
      }
      [[nodiscard]] std::unique_ptr<PipelineOperator> CloneForWorker()
          const override {
        return std::make_unique<InjectOomOnSecondTileOp>(injected_);
      }
      Status ProcessTile(PipelineContext* /*ctx*/, const TileView& in,
                         TileArena& /*arena*/, TileView* out,
                         bool* exhausted) override {
        *exhausted = false;
        if (in.Empty()) {
          out->Reset();
          return Status::kSuccess;
        }
        if (seen_tiles_ == 1 && !failed_once_) {
          failed_once_ = true;
          injected_->fetch_add(1, std::memory_order_relaxed);
          out->Reset();
          return StatusError(StatusCode::kMemoryLimitExceeded,
                             "injected retryable post-join OOM");
        }
        ++seen_tiles_;
        *out = in;
        return Status::kSuccess;
      }
      Status ProcessTilePassThrough(PipelineContext* ctx, const TileView& in,
                                    TileArena& arena, TileView* out,
                                    bool* exhausted, bool* passed) override {
        *passed = false;
        if (!in.Empty() && seen_tiles_ == 1 && !failed_once_) {
          failed_once_ = true;
          injected_->fetch_add(1, std::memory_order_relaxed);
          out->Reset();
          return StatusError(StatusCode::kMemoryLimitExceeded,
                             "injected retryable post-join OOM");
        }
        if (!in.Empty()) ++seen_tiles_;
        *exhausted = false;
        *passed = true;
        (void)ctx;
        (void)arena;
        return Status::kSuccess;
      }
      [[nodiscard]] std::string Describe() const override {
        return "InjectOomOnSecondTileOp";
      }

     private:
      std::shared_ptr<std::atomic<size_t>> injected_;
      size_t seen_tiles_{0};
      bool failed_once_{false};
    };

    const Schema a_s("a", {Column("k", ValueType::kInt64),
                           Column("va", ValueType::kVarChar)});
    const Schema b_s("b", {Column("kb", ValueType::kInt64),
                           Column("vb", ValueType::kInt64)});
    const Schema c_s("c", {Column("kc", ValueType::kInt64),
                           Column("vc", ValueType::kInt64)});
    const Schema ab_s = a_s + b_s;
    const Schema abc_s = ab_s + c_s;
    std::vector<Row> probe_rows;
    probe_rows.reserve(4096);
    for (int64_t i = 0; i < 4096; ++i) {
      probe_rows.push_back(
          Row({Value(i % 128), Value("payload_string_" + std::to_string(i))}));
    }
    std::vector<Row> b0_rows;
    std::vector<Row> b1_rows;
    for (int64_t k = 0; k < 128; ++k) {
      b0_rows.push_back(Row({Value(k), Value(k * 3)}));
      b1_rows.push_back(Row({Value(k), Value(k * 7)}));
    }

    auto run_join = [&](size_t dop, bool inject_oom, size_t max_rows,
                        size_t* injected_out, std::string* exp_out) {
      OocHashJoinSpec sp0;
      sp0.kind = JoinKind::kInner;
      sp0.left_schema = a_s;
      sp0.right_schema = b_s;
      sp0.left_cols = {0};
      sp0.right_cols = {0};
      sp0.estimated_build_bytes = size_t{16} << 20;
      OocHashJoinSpec sp1;
      sp1.kind = JoinKind::kInner;
      sp1.left_schema = ab_s;
      sp1.right_schema = c_s;
      sp1.left_cols = {0};
      sp1.right_cols = {0};
      sp1.estimated_build_bytes = size_t{16} << 20;
      auto jc0 = std::make_shared<OocHashJoinContext>(sp0);
      auto jc1 = std::make_shared<OocHashJoinContext>(sp1);
      auto probe_src = std::make_shared<Exec01ParallelTestSource>(
          probe_rows, dop, uint64_t{probe_rows.size()});
      auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
          jc0, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{},
          "J0");
      auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
          jc1, p0, std::vector<std::shared_ptr<PipelineOperator>>{}, "J1");
      auto injected = std::make_shared<std::atomic<size_t>>(0);
      std::vector<std::shared_ptr<PipelineOperator>> post_ops;
      if (inject_oom) {
        post_ops.push_back(std::make_shared<InjectOomOnSecondTileOp>(injected));
      }
      PipelineGraph g;
      g.capture_explain = true;
      g.output_schema = abc_s;
      g.requested_dop = dop;
      g.estimated_grant_bytes = size_t{4} << 20;
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "B0",
          .source = std::make_shared<Exec01ParallelTestSource>(b0_rows, dop),
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "B1",
          .source = std::make_shared<Exec01ParallelTestSource>(b1_rows, dop),
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 2,
          .name = "P",
          .source = p1,
          .operators = std::move(post_ops),
          .ready_after = 2,
      });
      TestKnobsGuard guard(size_t{4} << 20, /*always_spill=*/false);
      PipelineExecutor exec(nullptr, std::move(g));
      std::vector<Row> out;
      DataChunk chunk;
      while (exec.NextBatch(&chunk, max_rows) > 0) {
        for (size_t r = 0; r < chunk.Size(); ++r) out.push_back(chunk.RowAt(r));
      }
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      if (injected_out != nullptr) {
        *injected_out = injected->load(std::memory_order_relaxed);
      }
      if (exp_out != nullptr) *exp_out = exec.ExplainPipeline();
      return Exec01SortedStrings(out);
    };

    const auto ref = run_join(1, /*inject_oom=*/false, 1024, nullptr, nullptr);
    ASSERT_EQ(ref.size(), 4096U);

    size_t injected = 0;
    std::string exp;
    const auto par =
        run_join(par_dop, /*inject_oom=*/true, 1024, &injected, &exp);
    EXPECT_EQ(par, ref);
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
    if (par_dop >= 2) {
      EXPECT_GE(injected, 1U);
    }

    size_t injected_small = 0;
    const auto par_small =
        run_join(par_dop, /*inject_oom=*/true, 64, &injected_small, nullptr);
    EXPECT_EQ(par_small, ref);
    if (par_dop >= 2) {
      EXPECT_GE(injected_small, 1U);
    }
  }

  // Subtest B: Parallel PartitionWiseChain where one partition's post-open
  // source fails with kMemoryLimitExceeded while sibling lanes complete other
  // partitions (making wave progress). Subsequent retries must see the sticky
  // parallel fatal status rather than EOF (`false`), so execution fails closed
  // with kMemoryLimitExceeded instead of silently truncating rows.
  if (par_dop >= 2) {
    class FailOnceAfterOpenSource final : public PipelineSource {
     public:
      FailOnceAfterOpenSource(std::shared_ptr<PipelineSource> inner,
                              bool fail_once)
          : inner_(std::move(inner)), fail_once_(fail_once) {}

      Status Open(PipelineContext* ctx) override { return inner_->Open(ctx); }
      StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena,
                              TileView* out, size_t max_rows) override {
        if (fail_once_ && !failed_) {
          failed_ = true;
          out->Reset();
          return StatusError(StatusCode::kMemoryLimitExceeded,
                             "injected post-open partition OOM");
        }
        return inner_->NextTile(ctx, arena, out, max_rows);
      }
      [[nodiscard]] std::string Describe() const override {
        return "FailOnceAfterOpenSource";
      }

     private:
      std::shared_ptr<PipelineSource> inner_;
      bool fail_once_{false};
      bool failed_{false};
    };

    class WrappingDistinctSink final : public PipelineSink {
     public:
      WrappingDistinctSink(Schema schema, bool fail_once)
          : inner_(std::move(schema), std::vector<slot_t>{0, 1}, "WrapDist"),
            fail_once_(fail_once) {}

      Status Init(PipelineContext* ctx, size_t dop) override {
        return inner_.Init(ctx, dop);
      }
      Status ConsumeTile(PipelineContext* ctx, size_t w,
                         const TileView& tile) override {
        return inner_.ConsumeTile(ctx, w, tile);
      }
      Status OnSpillRequested(PipelineContext* ctx) override {
        return inner_.OnSpillRequested(ctx);
      }
      Status Combine(PipelineContext* ctx) override {
        return inner_.Combine(ctx);
      }
      StatusOr<std::shared_ptr<PipelineSource>> Finalize(
          PipelineContext* ctx) override {
        ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                         inner_.Finalize(ctx));
        return std::shared_ptr<PipelineSource>(
            std::make_shared<FailOnceAfterOpenSource>(std::move(src),
                                                      fail_once_));
      }
      [[nodiscard]] std::string Describe() const override {
        return "WrappingDistinctSink";
      }

     private:
      OocDistinctSink inner_;
      bool fail_once_{false};
    };

    const Schema in_s(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema agg_s(
        "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(4096);
    for (int64_t i = 0; i < 4096; ++i) {
      rows.push_back(Row({Value(i % 256), Value(i)}));
    }

    auto chain = std::make_shared<PipelinePartitionChain>();
    chain->stage_begin = 0;
    chain->stage_end = 2;
    chain->input_schema = in_s;
    chain->key_spec = {
        PartitionKeyColumn{.slot = 0, .type = ValueType::kInt64}};
    chain->only_when_constrained = false;
    chain->force_spill = true;
    chain->estimated_working_set_bytes = size_t{8} << 20;
    chain->telemetry = std::make_shared<PipelinePartitionChain::Telemetry>();
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocGroupAggSink>(
                  in_s, std::vector<Expression>{ColumnValueExp("k")},
                  std::vector<Expression>{AggregateExpressionExp(
                      AggregationType::kSum, ColumnValueExp("v"))},
                  agg_s, "Agg"));
        });
    std::atomic<size_t> built_parts{0};
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          // Fail only the second finalized partition so other workers complete
          // partitions in Wave 1 and trigger a Wave 2 retry.
          const bool fail_this =
              built_parts.fetch_add(1, std::memory_order_relaxed) == 1;
          return std::shared_ptr<PipelineSink>(
              std::make_shared<WrappingDistinctSink>(agg_s, fail_this));
        });
    auto s0_out = std::make_shared<DeferredPipelineSource>("s0");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = agg_s;
    g.requested_dop = par_dop;
    g.estimated_grant_bytes = size_t{4} << 20;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "S0",
        .source = std::make_shared<Exec01ParallelTestSource>(rows, par_dop),
        .output_binding = s0_out,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "S1",
        .source = s0_out,
    });
    g.partition_chains.push_back(chain);
    ASSERT_EQ(g.Verify(), Status::kSuccess);
    TestKnobsGuard guard(size_t{4} << 20, /*always_spill=*/false);
    PipelineExecutor exec(nullptr, std::move(g));
    (void)DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }

  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest,
     Exec01JoinPartitionChainPreservesThrowingPushedScanRowFilter) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const std::string db_name = "exec01_scan_rf_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const Schema a_s(
      "a", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema b_s(
      "b", {Column("kb", ValueType::kInt64), Column("vb", ValueType::kInt64)});
  const Schema c_s(
      "c", {Column("kc", ValueType::kInt64), Column("vc", ValueType::kInt64)});
  const Schema ab_s = a_s + b_s;
  const Schema abc_s = ab_s + c_s;
  {
    auto tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(tx, a_s).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, a_tbl, db->GetTable(tx, "a"));
    ASSERT_SUCCESS(
        a_tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{0})}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateTable(tx, b_s).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, b_tbl, db->GetTable(tx, "b"));
    ASSERT_SUCCESS(
        b_tbl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{0})}))
            .GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, a_tbl, db->GetTable(ro, "a"));
  ASSIGN_OR_ASSERT_FAIL(Table, b_tbl, db->GetTable(ro, "b"));

  const Expression throwing_a_pred = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide, ColumnValueExp("v")),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
  const Expression safe_a_pred =
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{-1})));
  const Expression throwing_b_pred = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide, ColumnValueExp("vb")),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));

  auto make_filtered_scan = [](const Table& tbl, const Expression& pred,
                               const char* label) {
    auto scan = std::make_shared<ParallelTableScanSource>(
        &tbl, tbl.GetSchema(), std::nullopt, std::vector<IntegerPeekCompare>{},
        8, /*explain_as_parallel=*/false, std::nullopt, label);
    std::vector<Expression> clauses{pred};
    auto compiled =
        relational_detail::CompileScanFilter(clauses, tbl.GetSchema());
    auto worker_progs =
        relational_detail::CompileWorkerFilter(compiled, tbl.GetSchema());
    scan->SetRowFilter(std::move(clauses), std::move(compiled),
                       std::move(worker_progs));
    return scan;
  };

  auto run_case = [&](std::shared_ptr<PipelineSource> probe_src,
                      std::shared_ptr<PipelineSource> b0_src,
                      std::shared_ptr<PipelineSource> b1_src,
                      bool reverse_builds, std::string* exp_out) {
    OocHashJoinSpec sp0;
    sp0.kind = JoinKind::kInner;
    sp0.left_schema = a_s;
    sp0.right_schema = b_s;
    sp0.left_cols = {0};
    sp0.right_cols = {0};
    sp0.dynamic_filter = true;
    sp0.estimated_build_bytes = size_t{16} << 20;
    sp0.runtime_filter_probe_target = probe_src;
    sp0.runtime_filter_probe_col = 0;
    sp0.runtime_filter_probe_type = ValueType::kInt64;
    OocHashJoinSpec sp1;
    sp1.kind = JoinKind::kInner;
    sp1.left_schema = ab_s;
    sp1.right_schema = c_s;
    sp1.left_cols = {0};
    sp1.right_cols = {0};
    sp1.dynamic_filter = true;
    sp1.estimated_build_bytes = size_t{16} << 20;
    sp1.runtime_filter_probe_target = probe_src;
    sp1.runtime_filter_probe_col = 0;
    sp1.runtime_filter_probe_type = ValueType::kInt64;
    auto jc0 = std::make_shared<OocHashJoinContext>(sp0);
    auto jc1 = std::make_shared<OocHashJoinContext>(sp1);
    auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc0, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{}, "J0");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, p0, std::vector<std::shared_ptr<PipelineOperator>>{}, "J1");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = abc_s;
    g.requested_dop = 1;
    g.estimated_grant_bytes = size_t{2} << 20;
    if (reverse_builds) {
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "B1",
          .source = std::move(b1_src),
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "B0",
          .source = std::move(b0_src),
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = 1,
      });
    } else {
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "B0",
          .source = std::move(b0_src),
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "B1",
          .source = std::move(b1_src),
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = 0,
      });
    }
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "P",
        .source = p1,
        .ready_after = 2,
    });
    TestKnobsGuard guard(size_t{2} << 20, /*always_spill=*/false);
    PipelineExecutor exec(&ro, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_TRUE(out.empty());
    if (exp_out != nullptr) *exp_out = exec.ExplainPipeline();
    return exec.GetStatus();
  };

  // 1. Empty build must not short-circuit a throwing pushed probe RowFilter.
  {
    std::string exp;
    const Status st =
        run_case(make_filtered_scan(a_tbl, throwing_a_pred, "ProbeThrowing"),
                 std::make_shared<EmptyPipelineSource>(),
                 std::make_shared<EmptyPipelineSource>(),
                 /*reverse_builds=*/false, &exp);
    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 2. All-NULL build (`reject_all_probe`) must still evaluate a throwing
  // pushed probe RowFilter.
  {
    std::string exp;
    const Status st = run_case(
        make_filtered_scan(a_tbl, throwing_a_pred, "ProbeThrowingNull"),
        std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})})}),
        std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(), Value(int64_t{20})})}),
        /*reverse_builds=*/false, &exp);
    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 3. Disjoint build RF must not suppress a throwing pushed probe RowFilter.
  {
    std::string exp;
    const Status st = run_case(
        make_filtered_scan(a_tbl, throwing_a_pred, "ProbeThrowingRf"),
        std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{10})})}),
        std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{20})})}),
        /*reverse_builds=*/false, &exp);
    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 4. Empty earlier build must not short-circuit a throwing pushed RowFilter
  // on a remaining build scan.
  {
    std::string exp;
    const Status st = run_case(
        std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{1})})}),
        make_filtered_scan(b_tbl, throwing_b_pred, "BuildThrowing"),
        std::make_shared<EmptyPipelineSource>(),
        /*reverse_builds=*/true, &exp);
    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 5. Safe pushed probe RowFilter (`v > -1`) still permits empty-build
  // short-circuit (`partition_chains=1/0`).
  {
    std::string exp;
    const Status st =
        run_case(make_filtered_scan(a_tbl, safe_a_pred, "ProbeSafe"),
                 std::make_shared<EmptyPipelineSource>(),
                 std::make_shared<EmptyPipelineSource>(),
                 /*reverse_builds=*/false, &exp);
    EXPECT_EQ(st, Status::kSuccess) << exp;
    EXPECT_NE(exp.find("partition_chains=1/0"), std::string::npos) << exp;
  }

  // 6. Unbound DeferredPipelineSource on a remaining build must fail closed
  // rather than being silently short-circuited by an earlier empty build.
  {
    std::string exp;
    auto unbound_b0 = std::make_shared<DeferredPipelineSource>("UnboundB0");
    const Status st = run_case(
        std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{1})})}),
        unbound_b0, std::make_shared<EmptyPipelineSource>(),
        /*reverse_builds=*/true, &exp);
    EXPECT_FALSE(st.ok()) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest,
     Exec01PullTileErrorCapturesExplainAndDumpForBlockingAndRootFailures) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();

  // Subtest A: Blocking-stage failure during Initialize() when `root_source_`
  // is still null must capture both `ExplainPipeline()` and `Dump()` stage tree
  // without masking the underlying SQL error.
  {
    const Schema in_s(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema agg_s(
        "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
    const Expression throwing_pred = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                            BinaryOperation::kDivide, ColumnValueExp("v")),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    auto agg_out = std::make_shared<DeferredPipelineSource>("AggOut");
    agg_out->SetUpstreamStageId(0);
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = agg_s;
    g.requested_dop = 1;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "AggStage",
        .source = std::make_shared<Exec01ParallelTestSource>(
            std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{0})})}, 1),
        .operators = {std::make_shared<FilterOp>(throwing_pred, in_s)},
        .sink = std::make_shared<OocGroupAggSink>(
            in_s, std::vector<Expression>{ColumnValueExp("k")},
            std::vector<Expression>{AggregateExpressionExp(
                AggregationType::kSum, ColumnValueExp("v"))},
            agg_s, "BlockingGroupAgg"),
        .output_binding = agg_out,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "RootOut",
        .source = agg_out,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kIsInfinity);
    const std::string exp = exec.ExplainPipeline();
    std::ostringstream dump;
    exec.Dump(dump, 0);
    const std::string dump_str = dump.str();
    EXPECT_NE(exp.find("BlockingGroupAgg"), std::string::npos) << exp;
    EXPECT_NE(exp.find("Exec01ParallelTestSource"), std::string::npos) << exp;
    EXPECT_NE(dump_str.find("BlockingGroupAgg"), std::string::npos) << dump_str;
    EXPECT_NE(dump_str.find("Exec01ParallelTestSource"), std::string::npos)
        << dump_str;
  }

  // Subtest B: Root-stage JoinPartitionChain error must capture both
  // `ExplainPipeline()` and `Dump()` stage tree (stage_source_dumps_.back()).
  {
    const Schema a_s(
        "a", {Column("k", ValueType::kInt64), Column("va", ValueType::kInt64)});
    const Schema b_s("b", {Column("kb", ValueType::kInt64),
                           Column("vb", ValueType::kInt64)});
    const Schema c_s("c", {Column("kc", ValueType::kInt64),
                           Column("vc", ValueType::kInt64)});
    const Schema ab_s = a_s + b_s;
    const Schema abc_s = ab_s + c_s;
    const Expression throwing_res = BinaryExpressionExp(
        BinaryExpressionExp(
            ConstantValueExp(Value(int64_t{1})), BinaryOperation::kDivide,
            BinaryExpressionExp(ColumnValueExp("va"),
                                BinaryOperation::kSubtract,
                                ConstantValueExp(Value(int64_t{1})))),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    OocHashJoinSpec sp0;
    sp0.kind = JoinKind::kInner;
    sp0.left_schema = a_s;
    sp0.right_schema = b_s;
    sp0.left_cols = {0};
    sp0.right_cols = {0};
    sp0.estimated_build_bytes = size_t{16} << 20;
    sp0.residual_predicate = throwing_res;
    sp0.residual_schema = ab_s;
    OocHashJoinSpec sp1;
    sp1.kind = JoinKind::kInner;
    sp1.left_schema = ab_s;
    sp1.right_schema = c_s;
    sp1.left_cols = {0};
    sp1.right_cols = {0};
    sp1.estimated_build_bytes = size_t{16} << 20;
    auto jc0 = std::make_shared<OocHashJoinContext>(sp0);
    auto jc1 = std::make_shared<OocHashJoinContext>(sp1);
    auto probe_src = std::make_shared<Exec01ParallelTestSource>(
        std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{1})})}, 1);
    auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc0, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{}, "J0");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, p0, std::vector<std::shared_ptr<PipelineOperator>>{}, "J1");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = abc_s;
    g.requested_dop = 1;
    g.estimated_grant_bytes = size_t{2} << 20;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "B0",
        .source = std::make_shared<Exec01ParallelTestSource>(
            std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{0})})}, 1),
        .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "B1",
        .source =
            std::make_shared<Exec01ParallelTestSource>(std::vector<Row>{}, 1),
        .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "P",
        .source = p1,
        .ready_after = 2,
    });
    TestKnobsGuard guard(size_t{2} << 20, /*always_spill=*/false);
    PipelineExecutor exec(nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kIsInfinity);
    const std::string exp = exec.ExplainPipeline();
    std::ostringstream dump;
    exec.Dump(dump, 0);
    const std::string dump_str = dump.str();
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
    EXPECT_NE(dump_str.find("JoinPartitionChain("), std::string::npos)
        << dump_str;
  }

  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(
    PipelineP3bTest,
    Exec01ParallelPartitionWisePropagatesMergedSkewFallbackWithoutWastedSplits) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const size_t par_dop = ParallelWorkerCount(4);
  const Schema in_s(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema agg_s(
      "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});

  const std::string wide_pad(300, 'x');
  auto run_pw = [&](const std::vector<Row>& rows, size_t dop,
                    size_t part_budget, size_t grant_bytes,
                    std::shared_ptr<PipelinePartitionChain::Telemetry>* tel_out,
                    size_t* factory_skew_count_out,
                    size_t* input_par_workers_out) {
    auto tel = std::make_shared<PipelinePartitionChain::Telemetry>();
    auto chain = std::make_shared<PipelinePartitionChain>();
    chain->stage_begin = 0;
    chain->stage_end = 2;
    chain->input_schema = in_s;
    chain->key_spec = {
        PartitionKeyColumn{.slot = 0, .type = ValueType::kInt64}};
    chain->only_when_constrained = false;
    chain->force_spill = true;
    chain->max_depth = 4;
    chain->partition_budget_bytes = part_budget;
    chain->estimated_working_set_bytes = size_t{8} << 20;
    chain->telemetry = tel;
    std::atomic<size_t> factory_skew_seen{0};
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool skew_fallback) -> StatusOr<std::shared_ptr<PipelineSink>> {
          if (skew_fallback) {
            factory_skew_seen.fetch_add(1, std::memory_order_relaxed);
          }
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocGroupAggSink>(
                  in_s, std::vector<Expression>{ColumnValueExp("k")},
                  std::vector<Expression>{AggregateExpressionExp(
                      AggregationType::kSum, ColumnValueExp("v"))},
                  agg_s, "Agg"));
        });
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocDistinctSink>(
                  agg_s, std::vector<slot_t>{0, 1}, "Dist"));
        });
    auto in_src = std::make_shared<Exec01ParallelTestSource>(rows, dop);
    auto s0_out = std::make_shared<DeferredPipelineSource>("s0");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = agg_s;
    g.requested_dop = dop;
    g.estimated_grant_bytes = grant_bytes;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "S0",
        .source = in_src,
        .output_binding = s0_out,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "S1",
        .source = s0_out,
    });
    g.partition_chains.push_back(chain);
    EXPECT_EQ(g.Verify(), Status::kSuccess);
    std::optional<TestKnobsGuard> guard;
    if (grant_bytes > 0) {
      guard.emplace(grant_bytes, /*always_spill=*/false);
    }
    PipelineExecutor exec(nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (tel_out != nullptr) *tel_out = tel;
    if (factory_skew_count_out != nullptr) {
      *factory_skew_count_out =
          factory_skew_seen.load(std::memory_order_relaxed);
    }
    if (input_par_workers_out != nullptr) {
      *input_par_workers_out =
          in_src->opened_parallel_workers.load(std::memory_order_relaxed);
    }
    return Exec01SortedStrings(out);
  };

  // Case 1: One worker's shard exceeds `worker_budget` (~330 KiB > 256 KiB),
  // but the merged bucket fits `budget` (1 MiB): must NOT spuriously set
  // `skew_fallback`.
  {
    std::vector<Row> fitting_rows;
    fitting_rows.reserve(5120);
    for (int64_t i = 0; i < 1024; ++i) {
      fitting_rows.push_back(
          Row({Value(int64_t{42}), Value(i), Value(std::string(wide_pad))}));
    }
    for (int64_t i = 0; i < 4096; ++i) {
      fitting_rows.push_back(Row({Value((i % 63) + 1), Value(i),
                                  Value("small_" + std::to_string(i))}));
    }
    const auto ref = run_pw(fitting_rows, 1, size_t{1} << 20, size_t{4} << 20,
                            nullptr, nullptr, nullptr);
    std::shared_ptr<PipelinePartitionChain::Telemetry> par_tel;
    size_t factory_skew_count = 0;
    size_t input_par_workers = 0;
    const auto par =
        run_pw(fitting_rows, par_dop, size_t{1} << 20, size_t{4} << 20,
               &par_tel, &factory_skew_count, &input_par_workers);
    EXPECT_EQ(par, ref);
    ASSERT_NE(par_tel, nullptr);
    EXPECT_EQ(par_tel->partitions_released.load(),
              par_tel->partitions_executed.load());
    if (par_dop >= 2) {
      EXPECT_GE(input_par_workers, 2U);
      EXPECT_EQ(par_tel->skew_splits.load(), 0U);
      EXPECT_EQ(par_tel->max_depth_observed.load(), 0U);
      EXPECT_EQ(par_tel->skew_fallbacks.load(), 0U);
      EXPECT_EQ(factory_skew_count, 0U);
    }
  }

  // Case 2: Heavy-hitter bucket exceeds merged `budget` (1 MiB): must set
  // `skew_fallback = true` once for the merged group without wasted depth>0
  // per-worker splits.
  {
    std::vector<Row> skew_rows;
    skew_rows.reserve(6000);
    for (int64_t i = 0; i < 5000; ++i) {
      skew_rows.push_back(
          Row({Value(int64_t{42}), Value(i), Value(std::string(wide_pad))}));
    }
    for (int64_t i = 0; i < 1000; ++i) {
      skew_rows.push_back(Row({Value((i % 63) + 1), Value(i),
                               Value("small_" + std::to_string(i))}));
    }
    const auto ref = run_pw(skew_rows, 1, size_t{1} << 20, size_t{4} << 20,
                            nullptr, nullptr, nullptr);
    ASSERT_EQ(ref.size(), 63U);
    std::shared_ptr<PipelinePartitionChain::Telemetry> par_tel;
    size_t factory_skew_count = 0;
    size_t input_par_workers = 0;
    const auto par =
        run_pw(skew_rows, par_dop, size_t{1} << 20, size_t{4} << 20, &par_tel,
               &factory_skew_count, &input_par_workers);
    EXPECT_EQ(par, ref);
    ASSERT_NE(par_tel, nullptr);
    EXPECT_EQ(par_tel->partitions_released.load(),
              par_tel->partitions_executed.load());
    if (par_dop >= 2) {
      EXPECT_GE(input_par_workers, 2U);
      EXPECT_EQ(par_tel->skew_splits.load(), 0U);
      EXPECT_EQ(par_tel->max_depth_observed.load(), 0U);
      EXPECT_EQ(par_tel->skew_fallbacks.load(), 1U);
      EXPECT_EQ(factory_skew_count, 1U);
    }
  }

  // Case 3: Cross-worker merged skew where each worker's shard fits
  // `worker_budget` (64 KiB) while the merged bucket exceeds `budget`
  // (256 KiB): exercises the `any_leaf_skew == 0` merged-skew promotion path.
  const size_t par_dop8 = ParallelWorkerCount(8);
  if (par_dop8 >= 5) {
    std::vector<Row> merged_skew_rows;
    merged_skew_rows.reserve(8192);
    for (int64_t i = 0; i < 8192; ++i) {
      if (i % 8 == 0) {
        merged_skew_rows.push_back(
            Row({Value(int64_t{42}), Value(i), Value(std::string(wide_pad))}));
      } else {
        merged_skew_rows.push_back(
            Row({Value((i % 63) + 1), Value(i), Value(std::string("s"))}));
      }
    }
    const auto ref = run_pw(merged_skew_rows, 1, size_t{256} << 10, 0, nullptr,
                            nullptr, nullptr);
    std::shared_ptr<PipelinePartitionChain::Telemetry> par_tel;
    size_t factory_skew_count = 0;
    size_t input_par_workers = 0;
    const auto par = run_pw(merged_skew_rows, par_dop8, size_t{256} << 10, 0,
                            &par_tel, &factory_skew_count, &input_par_workers);
    EXPECT_EQ(par, ref);
    ASSERT_NE(par_tel, nullptr);
    EXPECT_GE(input_par_workers, 5U);
    EXPECT_EQ(par_tel->skew_splits.load(), 0U);
    EXPECT_EQ(par_tel->max_depth_observed.load(), 0U);
    EXPECT_EQ(par_tel->skew_fallbacks.load(), 1U);
    EXPECT_EQ(factory_skew_count, 1U);
  }
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest,
     Exec01AutoDopHeavyChainsSpillFlushAllBucketsAndParallelObservedComplete) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const size_t par_dop = ParallelWorkerCount(4);

  // Subtest A: With `auto_dop_minimum` set (`auto_dop_sizing == true`) and an
  // estimated row count of 40,000 (>= 2 * kHeavyRowsPerWorker=32,768,
  // < 2 * kLightRowsPerWorker=65,536), root PartitionWiseChain and
  // JoinPartitionChain must classify as heavy and achieve effective_dop > 1.
  if (par_dop >= 2) {
    const Schema in_s(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema agg_s(
        "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
    std::vector<Row> pw_rows;
    pw_rows.reserve(2048);
    for (int64_t i = 0; i < 2048; ++i) {
      pw_rows.push_back(Row({Value(i % 64), Value(i)}));
    }
    auto chain = std::make_shared<PipelinePartitionChain>();
    chain->stage_begin = 0;
    chain->stage_end = 2;
    chain->input_schema = in_s;
    chain->key_spec = {
        PartitionKeyColumn{.slot = 0, .type = ValueType::kInt64}};
    chain->only_when_constrained = false;
    chain->force_spill = true;
    chain->estimated_working_set_bytes = size_t{8} << 20;
    chain->telemetry = std::make_shared<PipelinePartitionChain::Telemetry>();
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocGroupAggSink>(
                  in_s, std::vector<Expression>{ColumnValueExp("k")},
                  std::vector<Expression>{AggregateExpressionExp(
                      AggregationType::kSum, ColumnValueExp("v"))},
                  agg_s, "Agg"));
        });
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocDistinctSink>(
                  agg_s, std::vector<slot_t>{0, 1}, "Dist"));
        });
    auto s0_out = std::make_shared<DeferredPipelineSource>("s0");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = agg_s;
    g.requested_dop = par_dop;
    g.auto_dop_minimum = size_t{1};
    g.estimated_grant_bytes = size_t{8} << 20;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "S0",
        .source = std::make_shared<Exec01ParallelTestSource>(pw_rows, par_dop,
                                                             uint64_t{40000}),
        .output_binding = s0_out,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "S1",
        .source = s0_out,
    });
    g.partition_chains.push_back(chain);
    ASSERT_EQ(g.Verify(), Status::kSuccess);
    TestKnobsGuard guard(size_t{8} << 20, /*always_spill=*/false);
    PipelineExecutor exec(nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.size(), 64U);
    EXPECT_GT(exec.Metrics().effective_dop, 1U) << exec.ExplainPipeline();
    EXPECT_NE(exec.ExplainPipeline().find("PartitionWiseChain("),
              std::string::npos);
  }

  // Subtest B: Under `SpillRequested()`, `PartitionStreamToSegments` must flush
  // ALL non-empty staged buckets immediately even when the current tile touches
  // only a single bucket.
  {
    class TriggerSpillSingleBucketSource final : public PipelineSource {
     public:
      TriggerSpillSingleBucketSource(ProcessMemoryBudget* budget,
                                     size_t pressure_bytes,
                                     size_t reclaim_probe_bytes)
          : budget_(budget),
            pressure_bytes_(pressure_bytes),
            reclaim_probe_bytes_(reclaim_probe_bytes) {}

      ~TriggerSpillSingleBucketSource() override { ReleasePressure(); }

      Status Open(PipelineContext* /*ctx*/) override {
        step_ = 0;
        return Status::kSuccess;
      }

      StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena,
                              TileView* out, size_t /*max_rows*/) override {
        out->Reset();
        if (step_ == 0) {
          // Warm all active buckets so their SpillSegmentWriters are opened
          // once before staging; this ensures writer reservations do not mask
          // staged-arena release when SpillRequested() fires on step 2.
          std::vector<Row> batch;
          batch.reserve(1024);
          for (int64_t i = 0; i < 1024; ++i) {
            batch.push_back(Row({Value(i % 64), Value(std::string(700, 'w'))}));
          }
          RETURN_IF_FAIL(BuildTileFromRows(batch, arena, out));
          ++step_;
          return true;
        }
        if (step_ == 1) {
          // Spread 256 small rows across the same 64 keys to stage arenas
          // across every active bucket without hitting worker_bucket_cap.
          std::vector<Row> batch;
          batch.reserve(256);
          for (int64_t i = 0; i < 256; ++i) {
            batch.push_back(Row({Value(i % 64), Value(std::string(120, 'p'))}));
          }
          RETURN_IF_FAIL(BuildTileFromRows(batch, arena, out));
          ++step_;
          return true;
        }
        if (step_ == 2) {
          used_before_pressure = ctx ? ctx->grant.UsedBytes() : 0;
          if (budget_ != nullptr) {
            if (budget_->TryReserve(MemoryPoolKind::kStorage, pressure_bytes_,
                                    /*enforce_soft_limit=*/false)) {
              reserved_pressure_ += pressure_bytes_;
            }
            // Exceed the full grant so Phase 0 trims all unused credit and
            // Phase 1 arms SpillRequested().
            if (budget_->TryReserveWithReclaim(MemoryPoolKind::kStorage,
                                               reclaim_probe_bytes_)) {
              budget_->Release(MemoryPoolKind::kStorage, reclaim_probe_bytes_);
            }
            // Keep TotalUsed() above SoftLimit() (within Limit()) after unused
            // grant credit is trimmed so UnderMemoryPressure() stays true and
            // ResetSpillRequestedIfSubsided() cannot clear SpillRequested().
            const size_t cur_used = budget_->TotalUsed();
            const size_t target_used =
                budget_->SoftLimit() + (size_t{128} << 10);
            if (cur_used < target_used && target_used < budget_->Limit()) {
              const size_t topup = target_used - cur_used;
              if (budget_->TryReserve(MemoryPoolKind::kStorage, topup,
                                      /*enforce_soft_limit=*/false)) {
                reserved_pressure_ += topup;
              }
            }
            constexpr size_t kSecondProbe = size_t{512} << 10;
            if (budget_->TryReserveWithReclaim(MemoryPoolKind::kStorage,
                                               kSecondProbe)) {
              budget_->Release(MemoryPoolKind::kStorage, kSecondProbe);
            }
          }
          spill_was_requested = ctx != nullptr && ctx->grant.SpillRequested();
          // Emit a single row (key 0), touching only one bucket.
          std::vector<Row> one{
              Row({Value(int64_t{0}), Value(std::string(80, 'q'))})};
          RETURN_IF_FAIL(BuildTileFromRows(one, arena, out));
          ++step_;
          return true;
        }
        if (step_ == 3) {
          used_after_single_bucket_tile = ctx ? ctx->grant.UsedBytes() : 0;
          ReleasePressure();
          ++step_;
        }
        return false;
      }

      [[nodiscard]] std::string Describe() const override {
        return "TriggerSpillSingleBucketSource";
      }

      size_t used_before_pressure{0};
      size_t used_after_single_bucket_tile{0};
      bool spill_was_requested{false};

     private:
      static Status BuildTileFromRows(const std::vector<Row>& rows,
                                      TileArena& arena, TileView* out) {
        DataChunk chunk;
        for (const Row& r : rows) chunk.Append(r);
        return TileViewFromDataChunk(chunk, arena, out);
      }

      void ReleasePressure() noexcept {
        if (budget_ != nullptr && reserved_pressure_ > 0) {
          budget_->Release(MemoryPoolKind::kStorage, reserved_pressure_);
          reserved_pressure_ = 0;
        }
      }

      ProcessMemoryBudget* budget_{nullptr};
      size_t pressure_bytes_{0};
      size_t reclaim_probe_bytes_{0};
      size_t reserved_pressure_{0};
      size_t step_{0};
    };

    const Schema a_s("a", {Column("k", ValueType::kInt64),
                           Column("va", ValueType::kVarChar)});
    const Schema b_s("b", {Column("kb", ValueType::kInt64),
                           Column("vb", ValueType::kInt64)});
    const Schema c_s("c", {Column("kc", ValueType::kInt64),
                           Column("vc", ValueType::kInt64)});
    const Schema ab_s = a_s + b_s;
    const Schema abc_s = ab_s + c_s;
    std::vector<Row> b0_rows;
    std::vector<Row> b1_rows;
    for (int64_t k = 0; k < 64; ++k) {
      b0_rows.push_back(Row({Value(k), Value(k * 2)}));
      b1_rows.push_back(Row({Value(k), Value(k * 3)}));
    }

    auto& mb = ProcessMemoryBudget::Global();
    const ScopeExit reset_mb([&] { mb.ResetForTest(0); });
    mb.ResetForTest(/*limit_bytes=*/size_t{4} << 20, 0, 0,
                    /*check_rss_pressure=*/false);
    QueryMemoryCoordinator local_coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        local_coord.AcquireGrant(size_t{2} << 20, size_t{64} << 10));
    OocHashJoinSpec sp0;
    sp0.kind = JoinKind::kInner;
    sp0.left_schema = a_s;
    sp0.right_schema = b_s;
    sp0.left_cols = {0};
    sp0.right_cols = {0};
    sp0.estimated_build_bytes = size_t{16} << 20;
    OocHashJoinSpec sp1;
    sp1.kind = JoinKind::kInner;
    sp1.left_schema = ab_s;
    sp1.right_schema = c_s;
    sp1.left_cols = {0};
    sp1.right_cols = {0};
    sp1.estimated_build_bytes = size_t{16} << 20;
    auto jc0 = std::make_shared<OocHashJoinContext>(sp0);
    auto jc1 = std::make_shared<OocHashJoinContext>(sp1);
    auto probe_src = std::make_shared<TriggerSpillSingleBucketSource>(
        &mb, size_t{1800} << 10, size_t{2048} << 10);
    auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc0, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{}, "J0");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, p0, std::vector<std::shared_ptr<PipelineOperator>>{}, "J1");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = abc_s;
    g.requested_dop = 1;
    g.estimated_grant_bytes = size_t{2} << 20;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "B0",
        .source = std::make_shared<Exec01ParallelTestSource>(b0_rows, 1),
        .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "B1",
        .source = std::make_shared<Exec01ParallelTestSource>(b1_rows, 1),
        .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "P",
        .source = p1,
        .ready_after = 2,
    });
    PipelineExecutor exec(nullptr, std::move(g), std::move(grant));
    const auto out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.size(), 1281U);
    EXPECT_NE(exec.ExplainPipeline().find("JoinPartitionChain("),
              std::string::npos);
    EXPECT_TRUE(probe_src->spill_was_requested);
    EXPECT_GT(probe_src->used_before_pressure, 0U);
    EXPECT_LT(probe_src->used_after_single_bucket_tile,
              probe_src->used_before_pressure);
    EXPECT_GE(probe_src->used_before_pressure -
                  probe_src->used_after_single_bucket_tile,
              size_t{64} << 10);
  }

  // Subtest C: Parallel JoinPartitionChain and PartitionWiseChain operators
  // must receive `MarkObservedComplete()` and `OnInputDrained()` matching the
  // serial path once all lanes reach EOF cleanly.
  {
    const Schema a_s(
        "a", {Column("k", ValueType::kInt64), Column("va", ValueType::kInt64)});
    const Schema b_s("b", {Column("kb", ValueType::kInt64),
                           Column("vb", ValueType::kInt64)});
    const Schema c_s("c", {Column("kc", ValueType::kInt64),
                           Column("vc", ValueType::kInt64)});
    const Schema ab_s = a_s + b_s;
    const Schema abc_s = ab_s + c_s;
    std::vector<Row> probe_rows;
    probe_rows.reserve(4096);
    for (int64_t i = 0; i < 4096; ++i) {
      probe_rows.push_back(Row({Value(i % 128), Value(i)}));
    }
    std::vector<Row> b0_rows;
    std::vector<Row> b1_rows;
    for (int64_t k = 0; k < 128; ++k) {
      b0_rows.push_back(Row({Value(k), Value(k + 1)}));
      b1_rows.push_back(Row({Value(k), Value(k + 2)}));
    }

    const Expression step1_pred =
        BinaryExpressionExp(ColumnValueExp("vb"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})));
    const Expression post_pred =
        BinaryExpressionExp(ColumnValueExp("vc"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})));
    auto step1_filter = std::make_shared<FilterOp>(
        step1_pred, ab_s, std::nullopt,
        FilterOp::Estimate{.origin = {}, .input = 4096, .output = 4096});
    auto post_filter = std::make_shared<FilterOp>(
        post_pred, abc_s, std::nullopt,
        FilterOp::Estimate{.origin = {}, .input = 4096, .output = 4096});
    auto step1_counter = std::make_shared<RuntimeFactCounter>();
    auto post_counter = std::make_shared<RuntimeFactCounter>();
    step1_filter->SetRuntimeFactCounter(step1_counter);
    post_filter->SetRuntimeFactCounter(post_counter);

    OocHashJoinSpec sp0;
    sp0.kind = JoinKind::kInner;
    sp0.left_schema = a_s;
    sp0.right_schema = b_s;
    sp0.left_cols = {0};
    sp0.right_cols = {0};
    sp0.estimated_build_bytes = size_t{16} << 20;
    OocHashJoinSpec sp1;
    sp1.kind = JoinKind::kInner;
    sp1.left_schema = ab_s;
    sp1.right_schema = c_s;
    sp1.left_cols = {0};
    sp1.right_cols = {0};
    sp1.estimated_build_bytes = size_t{16} << 20;
    auto jc0 = std::make_shared<OocHashJoinContext>(sp0);
    auto jc1 = std::make_shared<OocHashJoinContext>(sp1);
    auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc0,
        std::make_shared<Exec01ParallelTestSource>(probe_rows, par_dop,
                                                   uint64_t{40000}),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "J0");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, p0, std::vector<std::shared_ptr<PipelineOperator>>{step1_filter},
        "J1");

    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = abc_s;
    g.requested_dop = par_dop;
    g.auto_dop_minimum = size_t{1};
    g.estimated_grant_bytes = size_t{4} << 20;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "B0",
        .source = std::make_shared<Exec01ParallelTestSource>(b0_rows, par_dop),
        .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "B1",
        .source = std::make_shared<Exec01ParallelTestSource>(b1_rows, par_dop),
        .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
        .ready_after = 0,
    });
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "P",
        .source = p1,
        .operators = {post_filter},
        .ready_after = 2,
    });
    TestKnobsGuard guard(size_t{4} << 20, /*always_spill=*/false);
    PipelineExecutor exec(nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.size(), 4096U);
    EXPECT_NE(exec.ExplainPipeline().find("JoinPartitionChain("),
              std::string::npos);
    if (par_dop >= 2) {
      EXPECT_GT(exec.Metrics().effective_dop, 1U) << exec.ExplainPipeline();
    }
    EXPECT_TRUE(step1_counter->complete.load(std::memory_order_acquire));
    EXPECT_TRUE(post_counter->complete.load(std::memory_order_acquire));
    ASSERT_TRUE(step1_filter->ObservedRows().has_value());
    EXPECT_TRUE(step1_filter->ObservedRows()->complete);
    ASSERT_TRUE(post_filter->ObservedRows().has_value());
    EXPECT_TRUE(post_filter->ObservedRows()->complete);

    // Also verify PartitionWiseChain stage_ops completion in parallel mode.
    const Schema pw_in(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema pw_agg(
        "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
    auto stage1_project = std::make_shared<ProjectOp>(
        std::vector<NamedExpression>{NamedExpression("k", ColumnName("k")),
                                     NamedExpression("s", ColumnName("s"))},
        pw_agg);
    auto stage1_counter = std::make_shared<RuntimeFactCounter>();
    stage1_project->SetRuntimeFactCounter(stage1_counter);
    auto pw_chain = std::make_shared<PipelinePartitionChain>();
    pw_chain->stage_begin = 0;
    pw_chain->stage_end = 2;
    pw_chain->input_schema = pw_in;
    pw_chain->key_spec = {
        PartitionKeyColumn{.slot = 0, .type = ValueType::kInt64}};
    pw_chain->only_when_constrained = false;
    pw_chain->force_spill = true;
    pw_chain->estimated_working_set_bytes = size_t{8} << 20;
    pw_chain->telemetry = std::make_shared<PipelinePartitionChain::Telemetry>();
    pw_chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocGroupAggSink>(
                  pw_in, std::vector<Expression>{ColumnValueExp("k")},
                  std::vector<Expression>{AggregateExpressionExp(
                      AggregationType::kSum, ColumnValueExp("v"))},
                  pw_agg, "Agg"));
        });
    pw_chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocDistinctSink>(
                  pw_agg, std::vector<slot_t>{0, 1}, "Dist"));
        });
    auto s0_out = std::make_shared<DeferredPipelineSource>("s0");
    PipelineGraph pg;
    pg.capture_explain = true;
    pg.output_schema = pw_agg;
    pg.requested_dop = par_dop;
    pg.estimated_grant_bytes = size_t{4} << 20;
    pg.stages.push_back(PipelineStage{
        .id = 0,
        .name = "S0",
        .source =
            std::make_shared<Exec01ParallelTestSource>(probe_rows, par_dop),
        .output_binding = s0_out,
    });
    pg.stages.push_back(PipelineStage{
        .id = 1,
        .name = "S1",
        .source = s0_out,
        .operators = {stage1_project},
    });
    pg.partition_chains.push_back(pw_chain);
    ASSERT_EQ(pg.Verify(), Status::kSuccess);
    PipelineExecutor pw_exec(nullptr, std::move(pg));
    const auto pw_out = DrainExecutor(&pw_exec);
    EXPECT_EQ(pw_exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(pw_out.size(), 128U);
    EXPECT_TRUE(stage1_counter->complete.load(std::memory_order_acquire));
  }

  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest,
     Exec01JoinPartitionChainFailClosedThrowingSourceAllowlist) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const Schema a_s(
      "a", {Column("k", ValueType::kInt64), Column("va", ValueType::kInt64)});
  const Schema b_s(
      "b", {Column("kb", ValueType::kInt64), Column("vb", ValueType::kInt64)});
  const Schema c_s(
      "c", {Column("kc", ValueType::kInt64), Column("vc", ValueType::kInt64)});
  const Schema ab_s = a_s + b_s;
  const Schema abc_s = ab_s + c_s;

  auto run_join_chain = [&](std::optional<PipelineStage> pre_stage,
                            std::shared_ptr<PipelineSource> probe_src,
                            std::shared_ptr<PipelineSource> b0_src,
                            std::shared_ptr<PipelineSource> b1_src,
                            bool reverse_builds, std::string* exp_out) {
    OocHashJoinSpec sp0;
    sp0.kind = JoinKind::kInner;
    sp0.left_schema = a_s;
    sp0.right_schema = b_s;
    sp0.left_cols = {0};
    sp0.right_cols = {0};
    sp0.estimated_build_bytes = size_t{16} << 20;
    OocHashJoinSpec sp1;
    sp1.kind = JoinKind::kInner;
    sp1.left_schema = ab_s;
    sp1.right_schema = c_s;
    sp1.left_cols = {0};
    sp1.right_cols = {0};
    sp1.estimated_build_bytes = size_t{16} << 20;
    auto jc0 = std::make_shared<OocHashJoinContext>(sp0);
    auto jc1 = std::make_shared<OocHashJoinContext>(sp1);
    auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc0, std::move(probe_src),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "J0");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, p0, std::vector<std::shared_ptr<PipelineOperator>>{}, "J1");

    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = abc_s;
    g.requested_dop = 1;
    g.estimated_grant_bytes = size_t{2} << 20;
    size_t next_id = 0;
    if (pre_stage.has_value()) {
      pre_stage->id = next_id++;
      g.stages.push_back(std::move(*pre_stage));
    }
    const size_t base_ready = next_id;
    if (reverse_builds) {
      g.stages.push_back(PipelineStage{
          .id = next_id++,
          .name = "B1",
          .source = std::move(b1_src),
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = base_ready,
      });
      g.stages.push_back(PipelineStage{
          .id = next_id++,
          .name = "B0",
          .source = std::move(b0_src),
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = base_ready + 1,
      });
    } else {
      g.stages.push_back(PipelineStage{
          .id = next_id++,
          .name = "B0",
          .source = std::move(b0_src),
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = base_ready,
      });
      g.stages.push_back(PipelineStage{
          .id = next_id++,
          .name = "B1",
          .source = std::move(b1_src),
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = base_ready,
      });
    }
    g.stages.push_back(PipelineStage{
        .id = next_id,
        .name = "P",
        .source = p1,
        .ready_after = next_id,
    });
    TestKnobsGuard guard(size_t{2} << 20, /*always_spill=*/true);
    PipelineExecutor exec(nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_TRUE(out.empty());
    if (exp_out != nullptr) *exp_out = exec.ExplainPipeline();
    return exec.GetStatus();
  };

  auto make_throwing_k_single_cross = [&](const Schema& out_schema) {
    const Schema left_s(
        "cl", {Column(out_schema.GetColumn(0).Name(), ValueType::kInt64)});
    const Schema right_s(
        "cr", {Column(out_schema.GetColumn(1).Name(), ValueType::kInt64)});
    auto cross_ctx = std::make_shared<OocCrossJoinContext>();
    cross_ctx->kind = JoinKind::kSingle;
    cross_ctx->left_width = 1;
    cross_ctx->right_width = 1;
    cross_ctx->left_schema = left_s;
    cross_ctx->right_schema = right_s;
    cross_ctx->combined_schema = out_schema;
    cross_ctx->output_schema = out_schema;
    PipelineStage build_stage{
        .id = 0,
        .name = "CrossBuild",
        .source = std::make_shared<RowVectorSource>(std::vector<Row>{
            Row({Value(int64_t{100})}), Row({Value(int64_t{200})})}),
        .sink = std::make_shared<OocCrossJoinBuildSink>(cross_ctx),
        .ready_after = 0,
    };
    auto cross_probe = std::make_shared<OocCrossJoinProbeSource>(
        cross_ctx, OocSetOpInputStream{
                       .source = std::make_shared<RowVectorSource>(
                           std::vector<Row>{Row({Value(int64_t{1})})}),
                       .operators = {},
                       .schema = left_s,
                   });
    return std::pair{std::move(build_stage),
                     std::shared_ptr<PipelineSource>(std::move(cross_probe))};
  };

  // 1. OocCrossJoinProbeSource (JoinKind::kSingle matching >1 right rows) as
  // probe_source_ must NOT be short-circuited by empty inner builds.
  {
    auto [cross_stage, cross_probe] = make_throwing_k_single_cross(a_s);
    std::string exp;
    const Status st =
        run_join_chain(std::move(cross_stage), std::move(cross_probe),
                       std::make_shared<EmptyPipelineSource>(),
                       std::make_shared<EmptyPipelineSource>(),
                       /*reverse_builds=*/false, &exp);
    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 2. OocCrossJoinProbeSource (JoinKind::kSingle) on a remaining build must
  // NOT be short-circuited by an earlier empty build.
  {
    auto [cross_stage, cross_build] = make_throwing_k_single_cross(b_s);
    std::string exp;
    const Status st = run_join_chain(
        std::move(cross_stage),
        std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})})}),
        std::move(cross_build), std::make_shared<EmptyPipelineSource>(),
        /*reverse_builds=*/true, &exp);
    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 3. Unknown custom PipelineSource subclasses must fail closed (never
  // short-circuited), both when throwing and when succeeding cleanly.
  class CustomUnknownSource final : public PipelineSource {
   public:
    explicit CustomUnknownSource(bool throw_err) : throw_err_(throw_err) {}
    Status Open(PipelineContext* /*ctx*/) override {
      opened = true;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& arena,
                            TileView* out, size_t /*max_rows*/) override {
      if (done_) {
        out->Reset();
        return false;
      }
      done_ = true;
      if (throw_err_) {
        out->Reset();
        return StatusError(StatusCode::kIsInfinity, "custom source div zero");
      }
      DataChunk chunk;
      chunk.Append(Row({Value(int64_t{1}), Value(int64_t{10})}));
      RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, out));
      return true;
    }
    [[nodiscard]] std::string Describe() const override {
      return "CustomUnknownSource";
    }
    bool opened{false};

   private:
    bool throw_err_{false};
    bool done_{false};
  };

  {
    auto custom_throw = std::make_shared<CustomUnknownSource>(true);
    std::string exp;
    const Status st = run_join_chain(std::nullopt, custom_throw,
                                     std::make_shared<EmptyPipelineSource>(),
                                     std::make_shared<EmptyPipelineSource>(),
                                     /*reverse_builds=*/false, &exp);
    EXPECT_TRUE(custom_throw->opened);
    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }
  {
    auto custom_ok = std::make_shared<CustomUnknownSource>(false);
    std::string exp;
    const Status st = run_join_chain(std::nullopt, custom_ok,
                                     std::make_shared<EmptyPipelineSource>(),
                                     std::make_shared<EmptyPipelineSource>(),
                                     /*reverse_builds=*/false, &exp);
    EXPECT_TRUE(custom_ok->opened);
    EXPECT_EQ(st, Status::kSuccess) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 4. Allowlisted RowVectorSource and OocSharedCteSource still short-circuit
  // cleanly (`partition_chains=1/0`, source never started).
  {
    auto counter = std::make_shared<RuntimeFactCounter>();
    auto rsrc = std::make_shared<RowVectorSource>(
        std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})})});
    rsrc->SetRuntimeFactCounter(counter);
    std::string exp;
    const Status st = run_join_chain(std::nullopt, rsrc,
                                     std::make_shared<EmptyPipelineSource>(),
                                     std::make_shared<EmptyPipelineSource>(),
                                     /*reverse_builds=*/false, &exp);
    EXPECT_EQ(st, Status::kSuccess) << exp;
    EXPECT_NE(exp.find("partition_chains=1/0"), std::string::npos) << exp;
    EXPECT_FALSE(counter->started.load(std::memory_order_acquire));
  }
  {
    auto cte_state = std::make_shared<OocSharedCteState>(a_s);
    cte_state->EnableEagerRelease();
    PipelineStage cte_stage{
        .id = 0,
        .name = "CteMat",
        .source = std::make_shared<RowVectorSource>(
            std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})})}),
        .sink = std::make_shared<OocSharedCteSink>(cte_state),
        .ready_after = 0,
    };
    auto cte_counter = std::make_shared<RuntimeFactCounter>();
    auto cte_src = std::make_shared<OocSharedCteSource>(std::move(cte_state));
    cte_src->SetRuntimeFactCounter(cte_counter);
    std::string exp;
    const Status st = run_join_chain(std::move(cte_stage), std::move(cte_src),
                                     std::make_shared<EmptyPipelineSource>(),
                                     std::make_shared<EmptyPipelineSource>(),
                                     /*reverse_builds=*/false, &exp);
    EXPECT_EQ(st, Status::kSuccess) << exp;
    EXPECT_NE(exp.find("partition_chains=1/0"), std::string::npos) << exp;
    EXPECT_FALSE(cte_counter->started.load(std::memory_order_acquire));
  }

  // 5. TupleCollectionSource short-circuits without a fused qualify filter,
  // and fails closed (opens) when a fused qualify filter is attached.
  {
    ooc::TupleRowLayout layout;
    ASSERT_TRUE(layout.Initialize(a_s));
    auto coll = std::make_shared<ooc::TupleDataCollection>(layout);
    {
      TileArena build_arena(nullptr);
      DataChunk ch;
      ch.Append(Row({Value(int64_t{1}), Value(int64_t{10})}));
      TileView tile;
      ASSERT_SUCCESS(TileViewFromDataChunk(ch, build_arena, &tile));
      ASSERT_TRUE(coll->AppendTile(tile));
      tile.Reset();
      build_arena.ReleaseAll();
    }

    auto plain_counter = std::make_shared<RuntimeFactCounter>();
    auto plain_tc = std::make_shared<TupleCollectionSource>(coll, "PlainTc");
    plain_tc->SetRuntimeFactCounter(plain_counter);
    std::string exp_plain;
    const Status st_plain =
        run_join_chain(std::nullopt, std::move(plain_tc),
                       std::make_shared<EmptyPipelineSource>(),
                       std::make_shared<EmptyPipelineSource>(),
                       /*reverse_builds=*/false, &exp_plain);
    EXPECT_EQ(st_plain, Status::kSuccess) << exp_plain;
    EXPECT_NE(exp_plain.find("partition_chains=1/0"), std::string::npos)
        << exp_plain;
    EXPECT_FALSE(plain_counter->started.load(std::memory_order_acquire));

    auto fused_counter = std::make_shared<RuntimeFactCounter>();
    auto fused_tc = std::make_shared<TupleCollectionSource>(coll, "FusedTc");
    fused_tc->SetRuntimeFactCounter(fused_counter);
    const Expression pred =
        BinaryExpressionExp(ColumnValueExp("va"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})));
    LambLiteralFrame lits;
    auto stage = LambFilterStage::Match(pred, a_s, &lits);
    ASSERT_TRUE(stage.has_value());
    auto flt = std::make_shared<FilterOp>(pred, a_s, stage);
    ASSERT_TRUE(fused_tc->TryAttachFusedQualifyFilter(flt));
    ASSERT_TRUE(fused_tc->HasFusedQualifyFilter());
    std::string exp_fused;
    const Status st_fused =
        run_join_chain(std::nullopt, std::move(fused_tc),
                       std::make_shared<EmptyPipelineSource>(),
                       std::make_shared<EmptyPipelineSource>(),
                       /*reverse_builds=*/false, &exp_fused);
    EXPECT_EQ(st_fused, Status::kSuccess) << exp_fused;
    EXPECT_TRUE(fused_counter->started.load(std::memory_order_acquire));
  }

  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

}  // namespace

std::shared_ptr<PipelineSource> MakeTileSegmentReaderSourceForTest(
    SpillStore* store, SpillSegmentId seg_id, uint64_t row_count,
    uint64_t est_bytes, size_t io_buf);
Status WriteFramedChainTileForTest(SpillSegmentWriter* writer,
                                   const TileView& tile,
                                   uint32_t* framed_bytes_out);

namespace {

TEST(PipelineP3bTest,
     Exec01TileSegmentReaderEnsurePendingFrameRewindsOnFailure) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);

  std::vector<Row> frame0_rows;
  std::vector<Row> frame1_rows;
  for (int64_t i = 0; i < 24; ++i) {
    frame0_rows.push_back(
        Row({Value(i), Value("frame0_payload_" + std::to_string(i))}));
  }
  for (int64_t i = 100; i < 124; ++i) {
    frame1_rows.push_back(
        Row({Value(i), Value("frame1_payload_" + std::to_string(i))}));
  }
  std::vector<Row> expected_rows = frame0_rows;
  expected_rows.insert(expected_rows.end(), frame1_rows.begin(),
                       frame1_rows.end());
  const std::vector<std::string> expected = Exec01SortedStrings(expected_rows);

  uint32_t frame0_bytes = 0;
  uint32_t frame1_bytes = 0;
  SpillSegmentId seg_id = kInvalidSpillSegmentId;
  {
    SpillSegmentWriter writer(&ctx.spill_store, SpillStore::kBlockSize);
    TileArena enc_arena = MakePipelineWireArena();
    auto write_rows = [&](const std::vector<Row>& rows, uint32_t* bytes_out) {
      DataChunk chunk;
      for (const Row& r : rows) chunk.Append(r);
      TileView tv;
      ASSERT_SUCCESS(TileViewFromDataChunk(chunk, enc_arena, &tv));
      ASSERT_SUCCESS(WriteFramedChainTileForTest(&writer, tv, bytes_out));
      tv.Reset();
      enc_arena.Reset();
    };
    write_rows(frame0_rows, &frame0_bytes);
    write_rows(frame1_rows, &frame1_bytes);
    ASSIGN_OR_ASSERT_FAIL(SpillSegmentId, finished, writer.Finish());
    seg_id = finished;
    enc_arena.ReleaseAll();
  }
  ASSERT_NE(seg_id, kInvalidSpillSegmentId);
  ASSERT_GT(frame0_bytes, sizeof(uint32_t));
  ASSERT_GT(frame1_bytes, sizeof(uint32_t));

  auto drain_remaining = [&](PipelineSource* src, size_t max_rows,
                             std::vector<Row>* out_rows) {
    TileArena arena = MakePipelineWireArena();
    TileView tile;
    for (;;) {
      tile.Reset();
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            src->NextTile(&ctx, arena, &tile, max_rows));
      if (!got) break;
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        out_rows->push_back(tile.RowAt(r));
      }
    }
    tile.Reset();
    arena.ReleaseAll();
  };

  // Subtest A: Direct-read boundary (`io_buf = 4`). ReadPod succeeds via read
  // #1 (advancing cursor 0 -> 4), then ReadExact fails via read #2
  // (`kIOError`). ScopeExit must rewind cursor to 0 so retry recovers all
  // frames cleanly.
  {
    auto src = MakeTileSegmentReaderSourceForTest(
        &ctx.spill_store, seg_id, expected_rows.size(),
        frame0_bytes + frame1_bytes, /*io_buf=*/sizeof(uint32_t));
    ASSERT_SUCCESS(src->Open(&ctx));
    auto& mb = ProcessMemoryBudget::Global();
    const ScopeExit clear_io([&] { mb.SetTestSpillIoFailCountdown(0); });
    mb.SetTestSpillIoFailCountdown(2);

    TileArena arena = MakePipelineWireArena();
    TileView tile;
    const StatusOr<bool> failed =
        src->NextTile(&ctx, arena, &tile, kDefaultVectorSize);
    EXPECT_FALSE(failed.HasValue());
    EXPECT_EQ(failed.GetStatus().GetCode(), StatusCode::kIOError);
    tile.Reset();
    arena.ReleaseAll();

    std::vector<Row> got;
    drain_remaining(src.get(), kDefaultVectorSize, &got);
    EXPECT_EQ(Exec01SortedStrings(got), expected);
  }

  // Subtest B: Buffered-header boundary (`io_buf = frame0_bytes + 4`). Pulling
  // frame 0 caches frame 1's 4-byte length prefix in `SpillSegmentReader`.
  // On frame 1, ReadPod advances cursor from buffer without I/O, then ReadExact
  // fails with injected I/O error; ScopeExit must rewind to `frame0_bytes`.
  {
    auto src = MakeTileSegmentReaderSourceForTest(
        &ctx.spill_store, seg_id, expected_rows.size(),
        frame0_bytes + frame1_bytes,
        /*io_buf=*/static_cast<size_t>(frame0_bytes) + sizeof(uint32_t));
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<Row> got;
    TileArena arena = MakePipelineWireArena();
    TileView tile;
    ASSIGN_OR_ASSERT_FAIL(
        bool, first, src->NextTile(&ctx, arena, &tile, kDefaultVectorSize));
    ASSERT_TRUE(first);
    for (uint32_t r = 0; r < tile.Size(); ++r) got.push_back(tile.RowAt(r));
    tile.Reset();
    arena.Reset();

    auto& mb = ProcessMemoryBudget::Global();
    const ScopeExit clear_io([&] { mb.SetTestSpillIoFailCountdown(0); });
    mb.SetTestSpillIoFailCountdown(1);
    const StatusOr<bool> failed =
        src->NextTile(&ctx, arena, &tile, kDefaultVectorSize);
    EXPECT_FALSE(failed.HasValue());
    EXPECT_EQ(failed.GetStatus().GetCode(), StatusCode::kIOError);
    tile.Reset();
    arena.ReleaseAll();

    drain_remaining(src.get(), kDefaultVectorSize, &got);
    EXPECT_EQ(Exec01SortedStrings(got), expected);
  }

  // Subtest C: Retryable `kMemoryLimitExceeded` during `DecodeTile` and
  // `leftover_` `SliceInPlace` (plus `Reset()`) preserves pending frames and
  // leftovers losslessly across retries.
  {
    auto src = MakeTileSegmentReaderSourceForTest(
        &ctx.spill_store, seg_id, expected_rows.size(),
        frame0_bytes + frame1_bytes, /*io_buf=*/4096);
    ASSERT_TRUE(src->CanReset());
    ASSERT_SUCCESS(src->Open(&ctx));

    {
      TestKnobsGuard tiny_guard(128, /*always_spill=*/false);
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, tight_grant,
          QueryMemoryCoordinator::Global().AcquireGrant(128, 128));
      ASSERT_TRUE(tight_grant.TryConsume(tight_grant.GrantedBytes()));
      const ScopeExit release_tight(
          [&] { tight_grant.ReleaseConsumed(tight_grant.UsedBytes()); });
      TileArena tight_arena(&tight_grant, TileArenaBilling::kGrantOrGlobal, 64);
      TileView tile;
      const StatusOr<bool> oom =
          src->NextTile(&ctx, tight_arena, &tile, kDefaultVectorSize);
      EXPECT_FALSE(oom.HasValue());
      EXPECT_EQ(oom.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
      tile.Reset();
      tight_arena.ReleaseAll();
    }

    std::vector<Row> got_full;
    drain_remaining(src.get(), kDefaultVectorSize, &got_full);
    EXPECT_EQ(Exec01SortedStrings(got_full), expected);

    // Reset and verify `leftover_` `SliceInPlace` OOM replay on sub-vector
    // pull.
    ASSERT_SUCCESS(src->Reset(&ctx));
    std::vector<Row> got_small;
    {
      TileArena arena = MakePipelineWireArena();
      TileView tile;
      ASSIGN_OR_ASSERT_FAIL(bool, first, src->NextTile(&ctx, arena, &tile, 8));
      ASSERT_TRUE(first);
      ASSERT_EQ(tile.Size(), 8U);
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        got_small.push_back(tile.RowAt(r));
      }
      tile.Reset();
      arena.ReleaseAll();
    }
    {
      TestKnobsGuard tiny_guard(128, /*always_spill=*/false);
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, tight_grant,
          QueryMemoryCoordinator::Global().AcquireGrant(128, 128));
      ASSERT_TRUE(tight_grant.TryConsume(tight_grant.GrantedBytes()));
      const ScopeExit release_tight(
          [&] { tight_grant.ReleaseConsumed(tight_grant.UsedBytes()); });
      TileArena tight_arena(&tight_grant, TileArenaBilling::kGrantOrGlobal, 64);
      TileView tile;
      const StatusOr<bool> oom = src->NextTile(&ctx, tight_arena, &tile, 8);
      EXPECT_FALSE(oom.HasValue());
      EXPECT_EQ(oom.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
      tile.Reset();
      tight_arena.ReleaseAll();
    }
    drain_remaining(src.get(), 8, &got_small);
    EXPECT_EQ(Exec01SortedStrings(got_small), expected);
  }

  ctx.spill_store.DropSegment(seg_id);
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest,
     Exec01PartitionChainCatchesThrowingPullExceptionAsStickyParallelFatal) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const size_t par_dop = ParallelWorkerCount(4);

  // Subtest A: Parallel PartitionWiseChain where one partition's post-open
  // `lane.active_source->NextTile` throws a C++ exception (`std::bad_alloc` or
  // `std::runtime_error`) while sibling lanes complete other partitions.
  // `RunExceptionSafe` must catch it and latch sticky parallel fatal status.
  if (par_dop >= 2) {
    class ThrowOnPullSource final : public PipelineSource {
     public:
      ThrowOnPullSource(std::shared_ptr<PipelineSource> inner, int throw_mode)
          : inner_(std::move(inner)), throw_mode_(throw_mode) {}

      Status Open(PipelineContext* ctx) override { return inner_->Open(ctx); }
      StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena,
                              TileView* out, size_t max_rows) override {
        if (throw_mode_ == 1) {
          throw std::bad_alloc();
        }
        if (throw_mode_ == 2) {
          throw std::runtime_error("injected post-open pull exception");
        }
        return inner_->NextTile(ctx, arena, out, max_rows);
      }
      [[nodiscard]] std::string Describe() const override {
        return "ThrowOnPullSource";
      }

     private:
      std::shared_ptr<PipelineSource> inner_;
      int throw_mode_{0};
    };

    class ThrowingDistinctSink final : public PipelineSink {
     public:
      ThrowingDistinctSink(Schema schema, int throw_mode)
          : inner_(std::move(schema), std::vector<slot_t>{0, 1}, "ThrowDist"),
            throw_mode_(throw_mode) {}

      Status Init(PipelineContext* ctx, size_t dop) override {
        return inner_.Init(ctx, dop);
      }
      Status ConsumeTile(PipelineContext* ctx, size_t w,
                         const TileView& tile) override {
        return inner_.ConsumeTile(ctx, w, tile);
      }
      Status OnSpillRequested(PipelineContext* ctx) override {
        return inner_.OnSpillRequested(ctx);
      }
      Status Combine(PipelineContext* ctx) override {
        return inner_.Combine(ctx);
      }
      StatusOr<std::shared_ptr<PipelineSource>> Finalize(
          PipelineContext* ctx) override {
        ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                         inner_.Finalize(ctx));
        return std::shared_ptr<PipelineSource>(
            std::make_shared<ThrowOnPullSource>(std::move(src), throw_mode_));
      }
      [[nodiscard]] std::string Describe() const override {
        return "ThrowingDistinctSink";
      }

     private:
      OocDistinctSink inner_;
      int throw_mode_{0};
    };

    const Schema in_s(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema agg_s(
        "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(4096);
    for (int64_t i = 0; i < 4096; ++i) {
      rows.push_back(Row({Value(i % 256), Value(i)}));
    }

    for (const auto& [throw_mode, expected_code] :
         std::vector<std::pair<int, StatusCode>>{
             {1, StatusCode::kMemoryLimitExceeded},
             {2, StatusCode::kRuntimeError},
         }) {
      auto chain = std::make_shared<PipelinePartitionChain>();
      chain->stage_begin = 0;
      chain->stage_end = 2;
      chain->input_schema = in_s;
      chain->key_spec = {
          PartitionKeyColumn{.slot = 0, .type = ValueType::kInt64}};
      chain->only_when_constrained = false;
      chain->force_spill = true;
      chain->estimated_working_set_bytes = size_t{8} << 20;
      chain->telemetry = std::make_shared<PipelinePartitionChain::Telemetry>();
      chain->stage_sinks.push_back(
          [&](PipelineContext*, size_t,
              bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
            return std::shared_ptr<PipelineSink>(
                std::make_shared<OocGroupAggSink>(
                    in_s, std::vector<Expression>{ColumnValueExp("k")},
                    std::vector<Expression>{AggregateExpressionExp(
                        AggregationType::kSum, ColumnValueExp("v"))},
                    agg_s, "Agg"));
          });
      std::atomic<size_t> built_parts{0};
      chain->stage_sinks.push_back(
          [&, throw_mode](PipelineContext*, size_t,
                          bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
            const int mode =
                built_parts.fetch_add(1, std::memory_order_relaxed) == 1
                    ? throw_mode
                    : 0;
            return std::shared_ptr<PipelineSink>(
                std::make_shared<ThrowingDistinctSink>(agg_s, mode));
          });
      auto s0_out = std::make_shared<DeferredPipelineSource>("s0");
      PipelineGraph g;
      g.capture_explain = true;
      g.output_schema = agg_s;
      g.requested_dop = par_dop;
      g.estimated_grant_bytes = size_t{4} << 20;
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "S0",
          .source = std::make_shared<Exec01ParallelTestSource>(rows, par_dop),
          .output_binding = s0_out,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "S1",
          .source = s0_out,
      });
      g.partition_chains.push_back(chain);
      ASSERT_EQ(g.Verify(), Status::kSuccess);
      TestKnobsGuard guard(size_t{4} << 20, /*always_spill=*/false);
      PipelineExecutor exec(nullptr, std::move(g));
      (void)DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus().GetCode(), expected_code)
          << "throw_mode=" << throw_mode;
    }
  }

  // Subtest B: Parallel root JoinPartitionChain with post-join operators that
  // throw `std::bad_alloc` once (must convert via `RunExceptionSafe` and replay
  // `pending_post_batch` losslessly) or `std::runtime_error` (must fail closed
  // with sticky `kRuntimeError`).
  {
    class ThrowingPostJoinOp final : public PipelineOperator {
     public:
      ThrowingPostJoinOp(int throw_mode,
                         std::shared_ptr<std::atomic<size_t>> thrown)
          : throw_mode_(throw_mode), thrown_(std::move(thrown)) {}

      [[nodiscard]] bool IsPassThrough() const noexcept override {
        return true;
      }
      [[nodiscard]] bool IsParallelSafe() const noexcept override {
        return true;
      }
      [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
        return false;
      }
      [[nodiscard]] std::unique_ptr<PipelineOperator> CloneForWorker()
          const override {
        return std::make_unique<ThrowingPostJoinOp>(throw_mode_, thrown_);
      }
      Status ProcessTile(PipelineContext* /*ctx*/, const TileView& in,
                         TileArena& /*arena*/, TileView* out,
                         bool* exhausted) override {
        *exhausted = false;
        if (in.Empty()) {
          out->Reset();
          return Status::kSuccess;
        }
        MaybeThrow();
        ++seen_tiles_;
        *out = in;
        return Status::kSuccess;
      }
      Status ProcessTilePassThrough(PipelineContext* /*ctx*/,
                                    const TileView& in, TileArena& /*arena*/,
                                    TileView* /*out*/, bool* exhausted,
                                    bool* passed) override {
        *passed = false;
        if (!in.Empty()) {
          MaybeThrow();
          ++seen_tiles_;
        }
        *exhausted = false;
        *passed = true;
        return Status::kSuccess;
      }
      [[nodiscard]] std::string Describe() const override {
        return "ThrowingPostJoinOp";
      }

     private:
      void MaybeThrow() {
        if (seen_tiles_ == 1 && !did_throw_) {
          did_throw_ = true;
          thrown_->fetch_add(1, std::memory_order_relaxed);
          if (throw_mode_ == 1) {
            throw std::bad_alloc();
          }
          if (throw_mode_ == 2) {
            throw std::runtime_error("injected post-join runtime error");
          }
        }
      }

      int throw_mode_{0};
      std::shared_ptr<std::atomic<size_t>> thrown_;
      size_t seen_tiles_{0};
      bool did_throw_{false};
    };

    const Schema a_s("a", {Column("k", ValueType::kInt64),
                           Column("va", ValueType::kVarChar)});
    const Schema b_s("b", {Column("kb", ValueType::kInt64),
                           Column("vb", ValueType::kInt64)});
    const Schema c_s("c", {Column("kc", ValueType::kInt64),
                           Column("vc", ValueType::kInt64)});
    const Schema ab_s = a_s + b_s;
    const Schema abc_s = ab_s + c_s;
    std::vector<Row> probe_rows;
    probe_rows.reserve(4096);
    for (int64_t i = 0; i < 4096; ++i) {
      probe_rows.push_back(Row(
          {Value(i % 128), Value("post_exc_payload_" + std::to_string(i))}));
    }
    std::vector<Row> b0_rows;
    std::vector<Row> b1_rows;
    for (int64_t k = 0; k < 128; ++k) {
      b0_rows.push_back(Row({Value(k), Value(k * 3)}));
      b1_rows.push_back(Row({Value(k), Value(k * 7)}));
    }

    auto run_join = [&](size_t dop, int throw_mode, Status* status_out,
                        size_t* thrown_out) {
      OocHashJoinSpec sp0;
      sp0.kind = JoinKind::kInner;
      sp0.left_schema = a_s;
      sp0.right_schema = b_s;
      sp0.left_cols = {0};
      sp0.right_cols = {0};
      sp0.estimated_build_bytes = size_t{16} << 20;
      OocHashJoinSpec sp1;
      sp1.kind = JoinKind::kInner;
      sp1.left_schema = ab_s;
      sp1.right_schema = c_s;
      sp1.left_cols = {0};
      sp1.right_cols = {0};
      sp1.estimated_build_bytes = size_t{16} << 20;
      auto jc0 = std::make_shared<OocHashJoinContext>(sp0);
      auto jc1 = std::make_shared<OocHashJoinContext>(sp1);
      auto probe_src = std::make_shared<Exec01ParallelTestSource>(
          probe_rows, dop, uint64_t{probe_rows.size()});
      auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
          jc0, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{},
          "J0");
      auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
          jc1, p0, std::vector<std::shared_ptr<PipelineOperator>>{}, "J1");
      auto thrown = std::make_shared<std::atomic<size_t>>(0);
      std::vector<std::shared_ptr<PipelineOperator>> post_ops;
      if (throw_mode != 0) {
        post_ops.push_back(
            std::make_shared<ThrowingPostJoinOp>(throw_mode, thrown));
      }
      PipelineGraph g;
      g.capture_explain = true;
      g.output_schema = abc_s;
      g.requested_dop = dop;
      g.estimated_grant_bytes = size_t{4} << 20;
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "B0",
          .source = std::make_shared<Exec01ParallelTestSource>(b0_rows, dop),
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "B1",
          .source = std::make_shared<Exec01ParallelTestSource>(b1_rows, dop),
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 2,
          .name = "P",
          .source = p1,
          .operators = std::move(post_ops),
          .ready_after = 2,
      });
      TestKnobsGuard guard(size_t{4} << 20, /*always_spill=*/false);
      PipelineExecutor exec(nullptr, std::move(g));
      const std::vector<Row> out = DrainExecutor(&exec);
      if (status_out != nullptr) *status_out = exec.GetStatus();
      if (thrown_out != nullptr) {
        *thrown_out = thrown->load(std::memory_order_relaxed);
      }
      return Exec01SortedStrings(out);
    };

    Status ref_st;
    const auto ref = run_join(1, 0, &ref_st, nullptr);
    ASSERT_EQ(ref_st, Status::kSuccess);
    ASSERT_EQ(ref.size(), 4096U);

    if (par_dop >= 2) {
      Status oom_st;
      size_t oom_thrown = 0;
      const auto par_oom = run_join(par_dop, 1, &oom_st, &oom_thrown);
      EXPECT_EQ(oom_st, Status::kSuccess);
      EXPECT_EQ(par_oom, ref);
      EXPECT_GE(oom_thrown, 1U);

      Status err_st;
      size_t err_thrown = 0;
      (void)run_join(par_dop, 2, &err_st, &err_thrown);
      EXPECT_EQ(err_st.GetCode(), StatusCode::kRuntimeError);
      EXPECT_GE(err_thrown, 1U);
    }
  }

  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest,
     Exec01ParallelPartitionWiseExactGlobalSkewFallbackTelemetry) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const size_t par_dop = ParallelWorkerCount(4);

  // Subtest A: Direct RecursivePartitioner `report_skew_fallback_telemetry`
  // flag suppresses global ProcessMemoryBudget telemetry while preserving local
  // `SkewFallbackCount()` and `PartitionLeaf::skew_fallback`.
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    const std::string pad(512, 's');
    for (const bool report_global : {false, true}) {
      const uint64_t skew_before =
          ProcessMemoryBudget::Global().TelemetrySnapshot().skew_fallbacks;
      RecursivePartitioner::Options opts{
          .spill_store = &ctx.spill_store,
          .memory_budget_bytes = size_t{64} << 10,
          .grant = &ctx.grant,
          .max_depth = 0,
          .force_spill = true,
          .fixed_root_fanout_bits = 2,
          .report_skew_fallback_telemetry = report_global,
      };
      RecursivePartitioner part(
          opts, RecursivePartitioner::RowHashFn([](const Row& r) -> uint64_t {
            return static_cast<uint64_t>(r[0].value.int_value) *
                   0x9e3779b97f4a7c15ULL;
          }));
      for (int64_t i = 0; i < 300; ++i) {
        ASSERT_SUCCESS(
            part.AddRow(Row({Value(int64_t{42}), Value(std::string(pad))})));
      }
      PartitionLeafSet leaves(&ctx.spill_store);
      ASSERT_SUCCESS(part.Finalize(&leaves));
      const uint64_t skew_after =
          ProcessMemoryBudget::Global().TelemetrySnapshot().skew_fallbacks;
      EXPECT_EQ(part.SkewFallbackCount(), 1U);
      EXPECT_EQ(skew_after - skew_before, report_global ? 1U : 0U);
      leaves.DropAll();
    }
  }

  const Schema in_s(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema agg_s(
      "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});

  auto run_pw = [&](const std::vector<Row>& rows, size_t dop,
                    size_t part_budget, size_t grant_bytes,
                    std::shared_ptr<PipelinePartitionChain::Telemetry>* tel_out,
                    PipelineExecutionMetrics* metrics_out,
                    uint64_t* global_skew_delta_out,
                    size_t* input_par_workers_out) {
    auto tel = std::make_shared<PipelinePartitionChain::Telemetry>();
    auto chain = std::make_shared<PipelinePartitionChain>();
    chain->stage_begin = 0;
    chain->stage_end = 2;
    chain->input_schema = in_s;
    chain->key_spec = {
        PartitionKeyColumn{.slot = 0, .type = ValueType::kInt64}};
    chain->only_when_constrained = false;
    chain->force_spill = true;
    chain->max_depth = 4;
    chain->partition_budget_bytes = part_budget;
    chain->estimated_working_set_bytes = size_t{8} << 20;
    chain->telemetry = tel;
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocGroupAggSink>(
                  in_s, std::vector<Expression>{ColumnValueExp("k")},
                  std::vector<Expression>{AggregateExpressionExp(
                      AggregationType::kSum, ColumnValueExp("v"))},
                  agg_s, "Agg"));
        });
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(
              std::make_shared<OocDistinctSink>(
                  agg_s, std::vector<slot_t>{0, 1}, "Dist"));
        });
    auto in_src = std::make_shared<Exec01ParallelTestSource>(rows, dop);
    auto s0_out = std::make_shared<DeferredPipelineSource>("s0");
    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = agg_s;
    g.requested_dop = dop;
    g.estimated_grant_bytes = grant_bytes;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "S0",
        .source = in_src,
        .output_binding = s0_out,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "S1",
        .source = s0_out,
    });
    g.partition_chains.push_back(chain);
    EXPECT_EQ(g.Verify(), Status::kSuccess);
    std::optional<TestKnobsGuard> guard;
    if (grant_bytes > 0) {
      guard.emplace(grant_bytes, /*always_spill=*/false);
    }
    const uint64_t skew_before =
        ProcessMemoryBudget::Global().TelemetrySnapshot().skew_fallbacks;
    PipelineExecutor exec(nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    const uint64_t skew_after =
        ProcessMemoryBudget::Global().TelemetrySnapshot().skew_fallbacks;
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    if (tel_out != nullptr) *tel_out = tel;
    if (metrics_out != nullptr) *metrics_out = exec.Metrics();
    if (global_skew_delta_out != nullptr) {
      *global_skew_delta_out = skew_after - skew_before;
    }
    if (input_par_workers_out != nullptr) {
      *input_par_workers_out =
          in_src->opened_parallel_workers.load(std::memory_order_relaxed);
    }
    return Exec01SortedStrings(out);
  };

  // Subtest B: Hot worker shard exceeds `worker_budget` (~580 KiB > 512 KiB at
  // dop=2 and > 256 KiB at dop=4), while the merged bucket fits `budget`
  // (1 MiB): global and per-query skew_fallbacks must BOTH be exactly 0.
  if (par_dop >= 2) {
    const std::string hot_pad(540, 'h');
    std::vector<Row> fitting_rows;
    fitting_rows.reserve(5120);
    for (int64_t i = 0; i < 1024; ++i) {
      fitting_rows.push_back(
          Row({Value(int64_t{42}), Value(i), Value(std::string(hot_pad))}));
    }
    for (int64_t i = 0; i < 4096; ++i) {
      fitting_rows.push_back(Row({Value((i % 63) + 1), Value(i),
                                  Value("small_" + std::to_string(i))}));
    }
    const auto ref = run_pw(fitting_rows, 1, size_t{1} << 20, size_t{4} << 20,
                            nullptr, nullptr, nullptr, nullptr);
    std::shared_ptr<PipelinePartitionChain::Telemetry> par_tel;
    PipelineExecutionMetrics par_metrics;
    uint64_t global_delta = 999;
    size_t input_par_workers = 0;
    const auto par =
        run_pw(fitting_rows, par_dop, size_t{1} << 20, size_t{4} << 20,
               &par_tel, &par_metrics, &global_delta, &input_par_workers);
    EXPECT_EQ(par, ref);
    ASSERT_NE(par_tel, nullptr);
    EXPECT_GE(input_par_workers, 2U);
    EXPECT_EQ(par_tel->skew_fallbacks.load(), 0U);
    EXPECT_EQ(par_metrics.ooc.skew_fallbacks, 0U);
    EXPECT_EQ(global_delta, 0U);
  }

  // Subtest C: Oversized merged bucket (> 1 MiB) distributed across multiple
  // workers where each worker's shard also exceeds `worker_budget`: global and
  // per-query skew_fallbacks must BOTH increment by exactly +1 (not +dop).
  if (par_dop >= 2) {
    const std::string skew_pad(320, 'k');
    std::vector<Row> skew_rows;
    skew_rows.reserve(7168);
    for (int64_t i = 0; i < 6144; ++i) {
      skew_rows.push_back(
          Row({Value(int64_t{42}), Value(i), Value(std::string(skew_pad))}));
    }
    for (int64_t i = 0; i < 1024; ++i) {
      skew_rows.push_back(Row({Value((i % 63) + 1), Value(i),
                               Value("small_" + std::to_string(i))}));
    }
    const auto ref = run_pw(skew_rows, 1, size_t{1} << 20, size_t{4} << 20,
                            nullptr, nullptr, nullptr, nullptr);
    std::shared_ptr<PipelinePartitionChain::Telemetry> par_tel;
    PipelineExecutionMetrics par_metrics;
    uint64_t global_delta = 999;
    size_t input_par_workers = 0;
    const auto par =
        run_pw(skew_rows, par_dop, size_t{1} << 20, size_t{4} << 20, &par_tel,
               &par_metrics, &global_delta, &input_par_workers);
    EXPECT_EQ(par, ref);
    ASSERT_NE(par_tel, nullptr);
    EXPECT_GE(input_par_workers, 2U);
    EXPECT_EQ(par_tel->skew_fallbacks.load(), 1U);
    EXPECT_EQ(par_metrics.ooc.skew_fallbacks, 1U);
    EXPECT_EQ(global_delta, 1U);
  }

  // Subtest D: Cross-worker merged skew where each worker shard fits
  // `worker_budget` while the merged bucket exceeds `budget`: global and
  // per-query skew_fallbacks must BOTH increment by exactly +1.
  const size_t par_dop8 = ParallelWorkerCount(8);
  if (par_dop8 >= 5) {
    const std::string wide_pad(300, 'm');
    std::vector<Row> merged_skew_rows;
    merged_skew_rows.reserve(8192);
    for (int64_t i = 0; i < 8192; ++i) {
      if (i % 8 == 0) {
        merged_skew_rows.push_back(
            Row({Value(int64_t{42}), Value(i), Value(std::string(wide_pad))}));
      } else {
        merged_skew_rows.push_back(
            Row({Value((i % 63) + 1), Value(i), Value(std::string("s"))}));
      }
    }
    const auto ref = run_pw(merged_skew_rows, 1, size_t{256} << 10, 0, nullptr,
                            nullptr, nullptr, nullptr);
    std::shared_ptr<PipelinePartitionChain::Telemetry> par_tel;
    PipelineExecutionMetrics par_metrics;
    uint64_t global_delta = 999;
    size_t input_par_workers = 0;
    const auto par =
        run_pw(merged_skew_rows, par_dop8, size_t{256} << 10, 0, &par_tel,
               &par_metrics, &global_delta, &input_par_workers);
    EXPECT_EQ(par, ref);
    ASSERT_NE(par_tel, nullptr);
    EXPECT_GE(input_par_workers, 5U);
    EXPECT_EQ(par_tel->skew_fallbacks.load(), 1U);
    EXPECT_EQ(par_metrics.ooc.skew_fallbacks, 1U);
    EXPECT_EQ(global_delta, 1U);
  }

  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest,
     Exec01JoinPartitionChainMissingColumnOpsAndResidualsNotShortCircuited) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  const Schema a_s(
      "a", {Column("k", ValueType::kInt64), Column("va", ValueType::kInt64)});
  const Schema b_s(
      "b", {Column("kb", ValueType::kInt64), Column("vb", ValueType::kInt64)});
  const Schema c_s(
      "c", {Column("kc", ValueType::kInt64), Column("vc", ValueType::kInt64)});
  const Schema ab_s = a_s + b_s;
  const Schema abc_s = ab_s + c_s;

  auto run_chain = [&](std::vector<Row> b0_rows, std::vector<Row> b1_rows,
                       std::vector<std::shared_ptr<PipelineOperator>> p0_ops,
                       std::vector<std::shared_ptr<PipelineOperator>> b0_ops,
                       Expression j0_residual, bool reverse_builds,
                       bool* probe_started_out, bool* b0_started_out,
                       std::string* exp_out) {
    auto probe_counter = std::make_shared<RuntimeFactCounter>();
    auto probe_src = std::make_shared<RowVectorSource>(
        std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})})});
    probe_src->SetRuntimeFactCounter(probe_counter);
    auto b0_counter = std::make_shared<RuntimeFactCounter>();
    std::shared_ptr<PipelineSource> b0_src =
        b0_rows.empty()
            ? std::shared_ptr<PipelineSource>(
                  std::make_shared<EmptyPipelineSource>())
            : std::shared_ptr<PipelineSource>(
                  std::make_shared<RowVectorSource>(std::move(b0_rows)));
    b0_src->SetRuntimeFactCounter(b0_counter);
    std::shared_ptr<PipelineSource> b1_src =
        b1_rows.empty()
            ? std::shared_ptr<PipelineSource>(
                  std::make_shared<EmptyPipelineSource>())
            : std::shared_ptr<PipelineSource>(
                  std::make_shared<RowVectorSource>(std::move(b1_rows)));

    OocHashJoinSpec sp0;
    sp0.kind = JoinKind::kInner;
    sp0.left_schema = a_s;
    sp0.right_schema = b_s;
    sp0.left_cols = {0};
    sp0.right_cols = {0};
    sp0.estimated_build_bytes = size_t{16} << 20;
    if (j0_residual) {
      sp0.residual_predicate = std::move(j0_residual);
      sp0.residual_schema = ab_s;
    }
    OocHashJoinSpec sp1;
    sp1.kind = JoinKind::kInner;
    sp1.left_schema = ab_s;
    sp1.right_schema = c_s;
    sp1.left_cols = {0};
    sp1.right_cols = {0};
    sp1.estimated_build_bytes = size_t{16} << 20;
    auto jc0 = std::make_shared<OocHashJoinContext>(sp0);
    auto jc1 = std::make_shared<OocHashJoinContext>(sp1);
    auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc0, std::move(probe_src), std::move(p0_ops), "J0");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, p0, std::vector<std::shared_ptr<PipelineOperator>>{}, "J1");

    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = abc_s;
    g.requested_dop = 1;
    g.estimated_grant_bytes = size_t{2} << 20;
    if (reverse_builds) {
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "B1",
          .source = std::move(b1_src),
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "B0",
          .source = std::move(b0_src),
          .operators = std::move(b0_ops),
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = 1,
      });
    } else {
      g.stages.push_back(PipelineStage{
          .id = 0,
          .name = "B0",
          .source = std::move(b0_src),
          .operators = std::move(b0_ops),
          .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
          .ready_after = 0,
      });
      g.stages.push_back(PipelineStage{
          .id = 1,
          .name = "B1",
          .source = std::move(b1_src),
          .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
          .ready_after = 0,
      });
    }
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "P",
        .source = p1,
        .ready_after = 2,
    });
    TestKnobsGuard guard(size_t{2} << 20, /*always_spill=*/true);
    PipelineExecutor exec(nullptr, std::move(g));
    const auto out = DrainExecutor(&exec);
    EXPECT_TRUE(out.empty());
    if (probe_started_out != nullptr) {
      *probe_started_out =
          probe_counter->started.load(std::memory_order_acquire);
    }
    if (b0_started_out != nullptr) {
      *b0_started_out = b0_counter->started.load(std::memory_order_acquire);
    }
    if (exp_out != nullptr) *exp_out = exec.ExplainPipeline();
    return exec.GetStatus();
  };

  // 1. Missing-column FilterOp on probe_ops must NOT be short-circuited by
  // empty inner builds.
  {
    const Expression missing_filter = BinaryExpressionExp(
        ColumnValueExp("no_such_probe_col"), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    bool probe_started = false;
    std::string exp;
    const Status st = run_chain(
        {}, {}, {std::make_shared<FilterOp>(missing_filter, a_s)}, {}, nullptr,
        /*reverse_builds=*/false, &probe_started, nullptr, &exp);
    EXPECT_FALSE(st.ok()) << exp;
    EXPECT_TRUE(probe_started) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 2. Missing-column ProjectOp on probe_ops must NOT be short-circuited by
  // empty inner builds.
  {
    auto missing_proj = std::make_shared<ProjectOp>(
        std::vector<NamedExpression>{
            NamedExpression("k", ColumnName("k")),
            NamedExpression("va", ColumnName("no_such_proj_col")),
        },
        a_s);
    bool probe_started = false;
    std::string exp;
    const Status st =
        run_chain({}, {}, {missing_proj}, {}, nullptr,
                  /*reverse_builds=*/false, &probe_started, nullptr, &exp);
    EXPECT_FALSE(st.ok()) << exp;
    EXPECT_TRUE(probe_started) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 3. Missing-column FilterOp on a remaining build stage must NOT be
  // short-circuited by an earlier empty build.
  {
    const Expression missing_b0_filter = BinaryExpressionExp(
        ColumnValueExp("no_such_build_col"), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    bool b0_started = false;
    std::string exp;
    const Status st =
        run_chain({Row({Value(int64_t{1}), Value(int64_t{20})})}, {}, {},
                  {std::make_shared<FilterOp>(missing_b0_filter, b_s)}, nullptr,
                  /*reverse_builds=*/true, nullptr, &b0_started, &exp);
    EXPECT_FALSE(st.ok()) << exp;
    EXPECT_TRUE(b0_started) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  // 4. Missing-column residual_predicate on J0 must NOT be short-circuited by
  // an empty J1 inner build.
  {
    const Expression missing_res = BinaryExpressionExp(
        ColumnValueExp("no_such_res_col"), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    bool probe_started = false;
    std::string exp;
    const Status st = run_chain(
        {Row({Value(int64_t{1}), Value(int64_t{0})})}, {}, {}, {}, missing_res,
        /*reverse_builds=*/false, &probe_started, nullptr, &exp);
    EXPECT_FALSE(st.ok()) << exp;
    EXPECT_TRUE(probe_started) << exp;
    EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
  }

  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

TEST(PipelineP3bTest,
     Exec01CloneTileToPinnedAndSegmentReaderOpenUnwindCleanliness) {
  const size_t base_query_used = ProcessMemoryBudget::Global().QueryUsed();
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);

  std::vector<Row> rows;
  rows.reserve(16);
  for (int64_t i = 0; i < 16; ++i) {
    rows.push_back(Row(
        {Value(i), Value("clone_pin_payload_string_" + std::to_string(i))}));
  }
  DataChunk chunk;
  for (const Row& r : rows) chunk.Append(r);
  TileArena src_arena = MakePipelineWireArena();
  TileView src_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(chunk, src_arena, &src_tile));

  // 1. CloneTileToPinned under an exhausted tight grant fails closed with
  // kMemoryLimitExceeded, leaving `out` empty, `alloc_bytes == 0`, and zero
  // leaked grant bytes.
  {
    TestKnobsGuard tiny_guard(128, /*always_spill=*/false);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, tight_grant,
        QueryMemoryCoordinator::Global().AcquireGrant(128, 128));
    ASSERT_TRUE(tight_grant.TryConsume(tight_grant.GrantedBytes()));
    const ScopeExit release_tight(
        [&] { tight_grant.ReleaseConsumed(tight_grant.UsedBytes()); });
    TileView cloned;
    size_t alloc_bytes = 999;
    const Status st =
        CloneTileToPinned(src_tile, &cloned, &tight_grant,
                          TileArenaBilling::kGrantOrGlobal, &alloc_bytes);
    EXPECT_EQ(st.GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_TRUE(cloned.Empty());
    EXPECT_EQ(alloc_bytes, 0U);
  }

  // 2. Healthy CloneTileToPinned succeeds, pins self-contained buffers, and
  // releases all grant bytes when `cloned.Reset()` runs.
  {
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, ok_grant,
        QueryMemoryCoordinator::Global().AcquireGrant(size_t{1} << 20));
    TileView cloned;
    size_t alloc_bytes = 0;
    ASSERT_SUCCESS(CloneTileToPinned(src_tile, &cloned, &ok_grant,
                                     TileArenaBilling::kGrantOrGlobal,
                                     &alloc_bytes));
    EXPECT_EQ(cloned.Size(), 16U);
    EXPECT_GT(alloc_bytes, 0U);
    EXPECT_GT(ok_grant.UsedBytes(), 0U);
    cloned.Reset();
    EXPECT_EQ(ok_grant.UsedBytes(), 0U);
  }

  // 3. TileSegmentReaderSource::Open fails cleanly on a dropped segment
  // without latching `opened_` or leaking state, and succeeds on a valid one.
  {
    SpillSegmentWriter writer(&ctx.spill_store, SpillStore::kBlockSize);
    uint32_t framed_bytes = 0;
    ASSERT_SUCCESS(
        WriteFramedChainTileForTest(&writer, src_tile, &framed_bytes));
    ASSIGN_OR_ASSERT_FAIL(SpillSegmentId, seg_id, writer.Finish());

    auto valid_src = MakeTileSegmentReaderSourceForTest(
        &ctx.spill_store, seg_id, rows.size(), framed_bytes, /*io_buf=*/4096);
    ASSERT_SUCCESS(valid_src->Open(&ctx));
    TileArena pull_arena = MakePipelineWireArena();
    TileView out;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          valid_src->NextTile(&ctx, pull_arena, &out, 1024));
    ASSERT_TRUE(got);
    EXPECT_EQ(out.Size(), rows.size());
    out.Reset();
    pull_arena.ReleaseAll();
    valid_src.reset();

    ctx.spill_store.DropSegment(seg_id);
    auto dropped_src = MakeTileSegmentReaderSourceForTest(
        &ctx.spill_store, seg_id, rows.size(), framed_bytes, /*io_buf=*/4096);
    EXPECT_FALSE(dropped_src->Open(&ctx).ok());
    EXPECT_FALSE(dropped_src->Open(&ctx).ok());
  }

  src_tile.Reset();
  src_arena.ReleaseAll();
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), base_query_used);
}

}  // namespace
}  // namespace tinylamb
