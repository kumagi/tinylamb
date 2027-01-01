#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/batch_expression.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/pipeline_p3b_test.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/foreign_key.hpp"
#include "executor/full_scan.hpp"
#include "executor/index_only_scan.hpp"
#include "executor/index_scan.hpp"
#include "executor/insert.hpp"
#include "executor/late_materialization_join.hpp"
#include "executor/limit.hpp"
#include "executor/lookup_join.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/selection.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "executor/table_sample.hpp"
#include "executor/unnest.hpp"
#include "executor/update.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/named_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "page/row_position.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/values_plan.hpp"
#include "table/lstable_bridge.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

TEST(ConstantRowsTest, MixedSignednessSurvivesOneRowBatches) {
  const std::vector<Row> rows{Row({Value(int64_t{1}).WithUnsigned()}),
                              Row({Value(int64_t{-1})}),
                              Row({Value(int64_t{-1}).WithUnsigned()})};
  const std::array<Executor, 2> sources = {
      std::make_shared<ConstantExecutor>(rows),
      std::make_shared<ValuesExecutor>(rows)};
  for (const auto& source : sources) {
    DataChunk batch;
    for (const Row& row : rows) {
      ASSERT_EQ(source->NextBatch(&batch, 1), 1U);
      ASSERT_EQ(batch.ColumnCount(), 1U);
      EXPECT_EQ(batch.ColumnAt(0).Type(), ValueType::kInt64);
      const Value actual = batch.RowAt(0)[0];
      EXPECT_EQ(actual.IsUnsigned(), row[0].IsUnsigned());
      EXPECT_EQ(actual.AsString(), row[0].AsString());
    }
    EXPECT_EQ(source->NextBatch(&batch, 1), 0U);
    ASSERT_EQ(batch.ColumnCount(), 1U);
    EXPECT_EQ(batch.Size(), 0U);
  }
}

TEST(ConstantRowsTest, EmptyBatchRetainsHomogeneousColumnType) {
  const std::vector<Row> rows{Row({Value(int64_t{1}).WithUnsigned()})};
  const std::array<Executor, 2> sources = {
      std::make_shared<ConstantExecutor>(rows),
      std::make_shared<ValuesExecutor>(rows)};
  for (const auto& source : sources) {
    DataChunk batch;
    ASSERT_EQ(source->NextBatch(&batch, 1), 1U);
    ASSERT_EQ(source->NextBatch(&batch, 1), 0U);
    ASSERT_EQ(batch.ColumnCount(), 1U);
    EXPECT_EQ(batch.ColumnAt(0).Type(), ValueType::kInt64);
  }
}

TEST(ScanFilterExecutorTest, UnsignedComparisonsMatchGroundTruth) {
  // Fixed: the signed int fast path mis-filtered UINT64 boundary values
  // (UINT64_MAX stored as bit pattern -1 matched `id < 0`).
  Column unsigned_col("id", ValueType::kInt64);
  unsigned_col.SetUnsigned(true);
  const Schema schema("t", {unsigned_col});
  const Value max_uint = Value(int64_t{-1}).WithUnsigned();
  const Row row({max_uint});
  relational_detail::SimpleComparePredicate pred;
  pred.column = 0;
  pred.op = BinaryOperation::kLessThan;
  pred.constant = Value(int64_t{0});
  pred.int_payload = true;
  pred.int_constant = 0;
  EXPECT_FALSE(relational_detail::MatchSimpleCompare(row, pred));
  EXPECT_FALSE(
      EvaluateBinary(BinaryOperation::kLessThan, max_uint, Value(int64_t{0}))
          .Truthy());
  // MatchScanFilter tags rows from the schema before matching, so the
  // residual path agrees too.
  Row tagged = row;
  tagged[0] = tagged[0].WithUnsigned();
  EXPECT_FALSE(relational_detail::MatchSimpleCompare(tagged, pred));
}

TEST(SelectionExecutorTest, RuntimeColumnTypesControlPruning) {
  const Schema schema("t", {Column("id", ValueType::kInt64)});
  const Value max_uint = Value(int64_t{-1}).WithUnsigned();
  const Expression greater = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "id")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(10)));
  for (const std::vector<Row>& rows :
       {std::vector<Row>{Row({max_uint})},
        std::vector<Row>{Row({Value(0)}), Row({max_uint})}}) {
    auto source = std::make_shared<ValuesExecutor>(rows);
    Selection selection(greater, schema, std::move(source));
    DataChunk output;
    ASSERT_EQ(selection.NextBatch(&output), 1U);
    EXPECT_EQ(selection.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(output.RowAt(0)[0].IsUnsigned());
    EXPECT_EQ(output.RowAt(0)[0], max_uint);
  }

  auto mixed_source = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(100)}), Row({Value(200.0)}), Row({Value(0)})});
  Selection mixed(greater, schema, std::move(mixed_source));
  DataChunk output;
  ASSERT_EQ(mixed.NextBatch(&output), 2U);
  EXPECT_EQ(mixed.GetStatus(), Status::kSuccess);
  EXPECT_EQ(output.RowAt(0)[0], Value(100));
  EXPECT_EQ(output.RowAt(1)[0], Value(200.0));
}

TEST(BatchExpressionTest, IntegerFilterRootsUseNonzeroTruthAndKeepUnknown) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema("s", {Column("x", ValueType::kInt64)});
  const auto x = ColumnValueExp("x");
  DataChunk input(schema);
  for (auto v : {Value(-1), Value(0), Value(2), Value()})
    input.Append(Row({v}));
  size_t compiled = 0;

  for (const auto& expr :
       {x, BinaryExpressionExp(x, BinaryOperation::kAdd,
                               ConstantValueExp(Value(0)))}) {
    BatchExpression filter(expr, schema);
    ASSERT_TRUE(filter.UsesStage());
    ASSERT_TRUE(LambFilterStage::Match(expr, schema));
    for (size_t threshold : {100U, 1U}) {
      ASSIGN_OR_ASSERT_FAIL(
          ColumnVector, result,
          filter.Evaluate(input, schema, threshold, threshold, compiled));

      EXPECT_EQ(result.ValueAt(0), Value(1));
      EXPECT_EQ(result.ValueAt(1), Value(0));
      EXPECT_EQ(result.ValueAt(2), Value(1));
      EXPECT_TRUE(result.IsNull(3));
    }
  }
  BatchExpression constant(ConstantValueExp(Value(-1)), schema);
  ASSERT_TRUE(constant.UsesStage());
  ASSIGN_OR_ASSERT_FAIL(ColumnVector, result,
                        constant.Evaluate(input, schema, 4, 1, compiled));
  EXPECT_EQ(result.ValueAt(3), Value(1));
}

TEST(BatchExpressionTest, LogicalColumnsCheckOnlyDemandedBooleanOperands) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema(
      "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const auto a = ColumnValueExp("a"), b = ColumnValueExp("b");
  const ScopedEnvVar clear_disable("TINYLAMB_DISABLE_STAGE_JIT", nullptr);
  for (auto op : {BinaryOperation::kAnd, BinaryOperation::kOr}) {
    SCOPED_TRACE(op == BinaryOperation::kAnd ? "AND" : "OR");
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    const auto logical = BinaryExpressionExp(a, op, b);
    const auto branch = FunctionCallExp(
        "IF",
        {logical, ConstantValueExp(Value(1)), ConstantValueExp(Value(0))});
    const auto caught = FunctionCallExp("ISERROR", {branch});
    BatchExpression filter(logical, schema), recovery(caught, schema, 0);
    ASSERT_TRUE(filter.UsesStage());
    ASSERT_TRUE(recovery.UsesStage());
    DataChunk input(schema);
    std::vector<uint32_t> safe, bad;
    const std::array<Value, 5> operands{Value(), Value(0), Value(1), Value(2),
                                        Value(-1)};
    for (const auto& left : operands) {
      for (const auto& right : operands) {
        const Row row({left, right});
        const auto result = logical->TryEvaluate(row, schema);
        (result.HasValue() ? safe : bad).push_back(input.Size());
        input.Append(row);
      }
    }
    // Three legal left values admit three legal right values. Only the
    // absorbing left also permits the two invalid right values.
    ASSERT_EQ(safe.size(), 11U);
    ASSERT_EQ(bad.size(), 14U);
    std::ranges::reverse(safe);
    safe.push_back(safe.front());
    size_t compiled = 0;
    for (size_t threshold : {1000U, 1U}) {
      input.SetSelection(safe);
      ASSIGN_OR_ASSERT_FAIL(
          ColumnVector, flags,
          filter.Evaluate(input, schema, threshold, threshold, compiled));
      ASSERT_EQ(flags.Size(), safe.size());
      for (size_t i = 0; i < input.Size(); ++i) {
        ASSIGN_OR_ASSERT_FAIL(Value, expected,
                              logical->TryEvaluate(input.RowAt(i), schema));
        EXPECT_EQ(flags.ValueAt(i), expected) << safe[i];
      }
      for (auto index : bad) {
        input.SetSelection(
            std::array<uint32_t, 3>{safe.front(), index, safe.back()});
        const auto ast = logical->TryEvaluate(input.RowAt(1), schema);
        const auto result =
            filter.Evaluate(input, schema, threshold, threshold, compiled);

        ASSERT_FALSE(result.HasValue());
        EXPECT_EQ(result.GetStatus().GetCode(), StatusCode::kInvalidArgument);
        EXPECT_EQ(result.GetStatus().GetMessage(), ast.GetStatus().GetMessage())
            << index;
      }
      auto all = bad;
      all.insert(all.end(), safe.begin(), safe.end());
      input.SetSelection(all);
      ASSIGN_OR_ASSERT_FAIL(
          ColumnVector, errors,
          recovery.Evaluate(input, schema, threshold, threshold, compiled));
      ASSERT_EQ(errors.Size(), input.Size());
      for (size_t i = 0; i < input.Size(); ++i) {
        ASSIGN_OR_ASSERT_FAIL(Value, expected,
                              caught->TryEvaluate(input.RowAt(i), schema));
        EXPECT_EQ(errors.ValueAt(i), expected) << i;
      }
    }
    EXPECT_EQ(compiled, JitInt64Kernels::Available() ? 16U : 0U);
    auto worker = filter.CloneForWorker();
    ASSERT_TRUE(worker.UsesStage());
    input.SetSelection(safe);
    size_t local = 0;
    for (size_t pass = 0; pass < 2; ++pass) {
      const auto result = worker.Evaluate(input, schema, 2 * safe.size(),
                                          2 * safe.size(), local);
      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(local, JitInt64Kernels::Available() ? pass + 1 : 0U);
    }
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    auto cold_worker = filter.CloneForWorker();
    size_t cold_local = 0;
    for (size_t pass = 0; pass < 2; ++pass) {
      const auto result = cold_worker.Evaluate(input, schema, 2 * safe.size(),
                                               2 * safe.size(), cold_local);
      ASSERT_TRUE(result.HasValue());
      // CloneForWorker shares the R4b row counter, so a sibling worker
      // promotes immediately once the parent binding has crossed threshold.
      EXPECT_EQ(cold_local, JitInt64Kernels::Available() ? pass + 1 : 0U);
    }
  }
}

TEST(BatchExpressionTest, PredicateAndProjectedBooleanPromoteIndependently) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const Schema schema("s", {Column("x", ValueType::kInt64)});
  const auto expr =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0)));
  DataChunk input(schema);
  input.Append(Row({Value(1)}));
  input.Append(Row({Value()}));
  input.Append(Row({Value(-1)}));
  BatchExpression filter(expr, schema), projection(expr, schema, 0);
  size_t compiled = 0;

  for (auto* binding : {&filter, &projection, &filter}) {
    ASSERT_FALSE(binding->Empty());
    EXPECT_EQ(binding->ResultType(), ValueType::kInt64);
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, values,
                          binding->Evaluate(input, schema, 6, 6, compiled));

    EXPECT_EQ(values.ValueAt(0), Value(1));
    EXPECT_TRUE(values.IsNull(1));
    EXPECT_EQ(values.ValueAt(2), Value(0));
  }
  EXPECT_EQ(compiled, JitInt64Kernels::Available() ? 1U : 0U);
}

TEST(BatchExpressionTest, CacheHitSkipsWarmupUnlessStageJitDisabled) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar clear_disable("TINYLAMB_DISABLE_STAGE_JIT", nullptr);
  const Schema schema("s", {Column("x", ValueType::kInt64)});
  const auto expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(7))),
      BinaryOperation::kAdd, ConstantValueExp(Value(11)));
  DataChunk input(schema);
  input.Append(Row({Value(1)}));
  input.Append(Row({Value()}));
  input.Append(Row({Value(-5)}));
  const auto expect_values = [](const ColumnVector& values) {
    ASSERT_EQ(values.Size(), 3U);
    EXPECT_EQ(values.ValueAt(0), Value(18));
    EXPECT_TRUE(values.IsNull(1));
    EXPECT_EQ(values.ValueAt(2), Value(-24));
  };
  const auto dump_dir = std::filesystem::temp_directory_path() /
                        ("tinylamb_batch_expr_r4b_" + RandomString());
  const ScopeExit cleanup([&] {
    std::error_code ec;
    std::filesystem::remove_all(dump_dir, ec);
  });
  const auto count_dumps = [&]() -> size_t {
    std::error_code ec;
    if (!std::filesystem::exists(dump_dir, ec)) return 0;
    size_t n = 0;
    for (const auto& entry :
         std::filesystem::directory_iterator(dump_dir, ec)) {
      (void)entry;
      ++n;
    }
    return n;
  };
  const bool jit_available = JitInt64Kernels::Available();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  BatchExpression cold(expr, schema, 0);
  ASSERT_TRUE(cold.UsesStage());
  size_t cold_jit = 0;
  ASSIGN_OR_ASSERT_FAIL(ColumnVector, cold_out,
                        cold.Evaluate(input, schema, 100, 100, cold_jit));
  size_t promote_jit = 0;
  ASSIGN_OR_ASSERT_FAIL(ColumnVector, promote_out,
                        cold.Evaluate(input, schema, 1, 1, promote_jit));

  EXPECT_EQ(cold_jit, 0U);
  expect_values(cold_out);
  EXPECT_EQ(promote_jit, jit_available ? 1U : 0U);
  expect_values(promote_out);

  size_t warm_jit = 0;
  size_t warm_dumps = 0;
  {
    const ScopedEnvVar dump_env("TINYLAMB_JIT_DUMP_DIR",
                                dump_dir.string().c_str());
    BatchExpression warm(expr, schema, 0);
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, warm_out,
                          warm.Evaluate(input, schema, 100, 100, warm_jit));
    warm_dumps = count_dumps();
    expect_values(warm_out);
  }
  BatchExpression max_threshold(expr, schema, 0);
  size_t max_jit = 0;
  ASSIGN_OR_ASSERT_FAIL(
      ColumnVector, max_out,
      max_threshold.Evaluate(input, schema, SIZE_MAX, SIZE_MAX, max_jit));
  size_t disabled_jit = 0;
  {
    const ScopedEnvVar disable_env("TINYLAMB_DISABLE_STAGE_JIT", "1");
    BatchExpression disabled(expr, schema, 0);
    ASSIGN_OR_ASSERT_FAIL(
        ColumnVector, disabled_out,
        disabled.Evaluate(input, schema, 100, 100, disabled_jit));
    expect_values(disabled_out);
  }
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  BatchExpression evicted(expr, schema, 0);
  size_t evicted_jit = 0;
  ASSIGN_OR_ASSERT_FAIL(ColumnVector, evicted_out,
                        evicted.Evaluate(input, schema, 100, 100, evicted_jit));

  EXPECT_EQ(warm_jit, jit_available ? 1U : 0U);
  EXPECT_EQ(warm_dumps, 0U);
  EXPECT_EQ(max_jit, 0U);
  expect_values(max_out);
  EXPECT_EQ(disabled_jit, 0U);
  EXPECT_EQ(evicted_jit, 0U);
  expect_values(evicted_out);
}

TEST(BatchExpressionTest, CaseCoercesRuntimeIntegerBeforeArithmetic) {
  const Schema declared("s", {Column("v", ValueType::kDouble)});
  const Schema actual("s", {Column("v", ValueType::kInt64)});
  const auto v = ColumnValueExp("v");
  const auto positive = BinaryExpressionExp(v, BinaryOperation::kGreaterThan,
                                            ConstantValueExp(Value(0)));
  const auto zero = ConstantValueExp(Value(0.0));
  for (const auto& branch : std::vector<Expression>{
           CaseExpressionExp({{positive, v}}, zero),
           CaseExpressionExp(
               {{BinaryExpressionExp(v, BinaryOperation::kLessThan, zero),
                 zero}},
               v),
           FunctionCallExp("IF", {positive, v, zero}),
           FunctionCallExp("COALESCE", {v, zero}),
           FunctionCallExp("IFNULL", {v, zero})}) {
    SCOPED_TRACE(branch->ToString());
    const auto increment = BinaryExpressionExp(branch, BinaryOperation::kAdd,
                                               ConstantValueExp(Value(1)));
    constexpr int64_t boundary = int64_t{1} << 53;
    const auto condition =
        BinaryExpressionExp(increment, BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(boundary)));

    for (size_t threshold : {1U, 100U}) {
      DataChunk input(actual);
      input.Append(Row({Value(boundary)}));
      const auto expected = increment->Evaluate(input.RowAt(0), declared);
      ASSERT_EQ(expected.type, ValueType::kDouble);
      ASSERT_FALSE(condition->Evaluate(input.RowAt(0), declared).Truthy());
      Projection projection({NamedExpression("inc", increment)}, declared,
                            nullptr, threshold);
      Selection selection(condition, declared, nullptr, threshold);
      DataChunk output;

      ASSERT_EQ(projection.ProjectChunk(input, &output), 1U);
      ASSERT_SUCCESS(selection.SelectInPlace(&input));

      EXPECT_EQ(output.RowAt(0)[0].type, expected.type);
      EXPECT_EQ(output.RowAt(0)[0], expected);
      EXPECT_TRUE(input.Empty());

      DataChunk large(actual);
      large.Append(Row({Value(INT64_MAX)}));
      output.Reset();

      ASSERT_EQ(projection.ProjectChunk(large, &output), 1U);
      EXPECT_EQ(output.RowAt(0)[0],
                increment->Evaluate(large.RowAt(0), declared));
      EXPECT_EQ(projection.GetStatus(), Status::kSuccess);
    }
  }
}

TEST(SelectionExecutorTest, NumericStagePromotesAcrossSelectedBatches) {
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const Schema schema("s", {Column("v", ValueType::kInt64),
                            Column("limit", ValueType::kDouble)});
  const auto predicate = BinaryExpressionExp(
      ColumnValueExp("limit"), BinaryOperation::kLessThan,
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1))));
  DataChunk input(schema);
  input.Append(Row({Value(INT64_MAX), Value(0.0)}), RowPosition(7, 0));
  input.Append(Row({Value(4), Value(4.5)}), RowPosition(7, 1));
  input.Append(Row({Value(), Value(0.0)}), RowPosition(7, 2));
  input.Append(Row({Value(2), Value(3.0)}), RowPosition(7, 3));
  input.Append(Row({Value(-1), Value(-0.5)}), RowPosition(7, 4));
  const uint32_t selected[] = {4, 3, 1, 2, 4};
  input.SetSelection(selected);
  Selection selection(predicate, schema, nullptr, 2 * input.Size());

  for (size_t batch = 0; batch < 2; ++batch) {
    DataChunk output(schema);
    selection.AppendSelected(input, &output);

    ASSERT_EQ(selection.GetStatus(), Status::kSuccess);
    EXPECT_EQ(selection.JitBatches(),
              StageEvalEnabled() && JitInt64Kernels::Available() ? batch : 0U);
    size_t kept = 0;
    for (size_t i = 0; i < input.Size(); ++i) {
      const auto result = predicate->Evaluate(input.RowAt(i), schema);
      if (result.IsNull() || !result.Truthy()) continue;
      ASSERT_LT(kept, output.Size());
      EXPECT_EQ(output.PositionAt(kept), input.PositionAt(i));
      EXPECT_EQ(output.RowAt(kept++), input.RowAt(i));
    }
    EXPECT_EQ(output.Size(), kept);
  }

  const uint32_t overflow[] = {1, 0};
  input.SetSelection(overflow);
  DataChunk output(schema);
  selection.AppendSelected(input, &output);

  EXPECT_EQ(selection.GetStatus(),
            predicate->TryEvaluate(input.RowAt(1), schema).GetStatus());
  EXPECT_TRUE(output.Empty());
}

TEST(SelectionExecutorTest, NumericStageReplaysTolerantConjuncts) {
  const Schema schema("s", {Column("v", ValueType::kInt64)});
  const auto predicate = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kAdd,
                              ConstantValueExp(Value(1))),
          BinaryOperation::kGreaterThan, ConstantValueExp(Value(0))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(INT64_MAX))));
  for (size_t threshold : {1U, 100U}) {
    Selection selection(predicate, schema, nullptr, threshold);
    DataChunk input(schema);
    input.Append(Row({Value(INT64_MAX)}));
    input.Append(Row({Value(2)}));

    ASSERT_SUCCESS(selection.SelectInPlace(&input));

    ASSERT_EQ(input.Size(), 1U);
    EXPECT_EQ(input.RowAt(0)[0], Value(2));
  }
}

TEST(ScanFilterExecutorTest,
     CompileTimeResolvesDeterministicConstantConjuncts) {
  // Constant-residual boundary: a deterministic conjunct with a compile-time
  // value is decided once by CompileScanFilter, not per row.  TRUE
  // discharges the conjunct; FALSE / NULL rejects the whole conjunction
  // (same three-valued rule the row loop applies, so sibling errors that a
  // rejecting conjunct would suppress stay suppressed); volatile conjuncts
  // stay runtime predicates.
  const Schema schema("const_k", {Column("key", ValueType::kInt64)});
  const auto with_constant = [](const Expression& conjunct) {
    return std::vector<Expression>{
        conjunct, BinaryExpressionExp(ColumnValueExp("key"),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(int64_t{2})))};
  };
  const Row row_pass({Value(int64_t{3})});
  const Row row_reject({Value(int64_t{2})});

  {
    // Constant TRUE (upper('A') = 'A'): discharged into nothing.
    const Expression true_conjunct = BinaryExpressionExp(
        FunctionCallExp("upper", {ConstantValueExp(Value("A"))}),
        BinaryOperation::kEquals, ConstantValueExp(Value("A")));
    const relational_detail::CompiledScanFilter filter =
        relational_detail::CompileScanFilter(with_constant(true_conjunct),
                                             schema);
    EXPECT_FALSE(filter.compile_decided_reject);
    EXPECT_TRUE(filter.residual.empty());
    ASSERT_EQ(filter.simple.size(), 1U);
    const relational_detail::WorkerScanFilterPrograms programs =
        relational_detail::CompileWorkerFilter(filter, schema);
    relational_detail::WorkerScanFilterPrograms::Cursor cursor(programs);
    EXPECT_EQ(relational_detail::MatchScanFilterWorker(row_pass, schema, filter,
                                                       cursor),
              1);
    EXPECT_EQ(relational_detail::MatchScanFilterWorker(row_reject, schema,
                                                       filter, cursor),
              0);
  }
  {
    // Constant FALSE (upper('A') = 'B'): decided once, rejects every row.
    const Expression false_conjunct = BinaryExpressionExp(
        FunctionCallExp("upper", {ConstantValueExp(Value("A"))}),
        BinaryOperation::kEquals, ConstantValueExp(Value("B")));
    const relational_detail::CompiledScanFilter filter =
        relational_detail::CompileScanFilter(with_constant(false_conjunct),
                                             schema);
    EXPECT_TRUE(filter.compile_decided_reject);
    EXPECT_TRUE(filter.simple.empty());
    EXPECT_TRUE(filter.residual.empty());
    const relational_detail::WorkerScanFilterPrograms programs =
        relational_detail::CompileWorkerFilter(filter, schema);
    relational_detail::WorkerScanFilterPrograms::Cursor cursor(programs);
    EXPECT_EQ(relational_detail::MatchScanFilterWorker(row_pass, schema, filter,
                                                       cursor),
              0);
    EXPECT_EQ(relational_detail::MatchScanFilterWorker(row_reject, schema,
                                                       filter, cursor),
              0);
  }
  {
    // Constant NULL: the three-valued rule rejects the conjunction.
    const relational_detail::CompiledScanFilter filter =
        relational_detail::CompileScanFilter(
            with_constant(ConstantValueExp(Value())), schema);
    EXPECT_TRUE(filter.compile_decided_reject);
  }
  {
    // A volatile call keeps its per-row evaluation count: folding would
    // change how often it runs, so the conjunct stays residual.
    const Expression volatile_conjunct = BinaryExpressionExp(
        FunctionCallExp("rand", {}), BinaryOperation::kLessThan,
        ConstantValueExp(Value(0.0)));
    const relational_detail::CompiledScanFilter filter =
        relational_detail::CompileScanFilter(with_constant(volatile_conjunct),
                                             schema);
    EXPECT_FALSE(filter.compile_decided_reject);
    ASSERT_EQ(filter.residual.size(), 1U);
  }
}

TEST(ScanFilterExecutorTest,
     DisjunctiveBranchDoesNotSwallowErrorBehindNullSimplePredicate) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  const Expression branch0 = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("s"),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value("a"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kDivide,
                              ConstantValueExp(Value(int64_t{0}))),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0}))));
  const Expression branch1 =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{0})));
  const Expression or_pred =
      BinaryExpressionExp(branch0, BinaryOperation::kOr, branch1);

  const relational_detail::CompiledScanFilter compiled =
      relational_detail::CompileScanFilter({or_pred}, schema);
  const relational_detail::WorkerScanFilterPrograms programs =
      relational_detail::CompileWorkerFilter(compiled, schema);
  relational_detail::WorkerScanFilterPrograms::Cursor cursor(programs);
  const Row row({Value(int64_t{0}), Value()});

  EXPECT_TRUE(compiled.disjunctive_branches.empty());
  ASSERT_TRUE(programs.complete);
  EXPECT_EQ(
      relational_detail::MatchScanFilterWorker(row, schema, compiled, cursor),
      2);
}

// The constant-residual boundary is for column-free trees only.  The
// empty-schema TryEvaluate it relies on is not a column gate: an unbound
// column does not reliably fail there, and an error-absorbing call
// (ISERROR / NULLIFERROR) turns whatever that evaluation produced into a
// value.  A column-bearing conjunct "decided" that way silently filtered
// whole grouped results (every group of `GROUP BY A HAVING ISERROR(A+1/A)`
// survived, every group of the NULLIFERROR spelling vanished), so the
// boundary must check touched columns explicitly and leave such conjuncts
// to the per-row evaluation -- which agrees with the ground truth of the
// same expression in SELECT-list position.  The full statement semantics
// are pinned at the SQL level (QueryTest.
// GroupedHavingErrorAbsorptionStaysPerRow).
TEST(ScanFilterExecutorTest,
     ConstantResidualBoundaryNeverDecidesColumnConjuncts) {
  const Schema schema("boundary_col", {Column("key", ValueType::kInt64)});
  {
    // ISERROR(key + 1/key) touches the key column: stays per-row.
    const Expression conjunct = FunctionCallExp(
        "iserror", {BinaryExpressionExp(
                       ColumnValueExp("key"), BinaryOperation::kAdd,
                       BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                           BinaryOperation::kDivide,
                                           ColumnValueExp("key")))});
    const relational_detail::CompiledScanFilter filter =
        relational_detail::CompileScanFilter({conjunct}, schema);
    EXPECT_FALSE(filter.compile_decided_reject);
    EXPECT_FALSE(filter.simple.empty() && filter.residual.empty());
  }
  {
    // NULLIFERROR(key + 1/key) >= 0: still column-bearing after the fold.
    const Expression conjunct = BinaryExpressionExp(
        FunctionCallExp(
            "nulliferror",
            {BinaryExpressionExp(
                ColumnValueExp("key"), BinaryOperation::kAdd,
                BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                    BinaryOperation::kDivide,
                                    ColumnValueExp("key")))}),
        BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{0})));
    const relational_detail::CompiledScanFilter filter =
        relational_detail::CompileScanFilter({conjunct}, schema);
    EXPECT_FALSE(filter.compile_decided_reject);
    // The comparison stays a live runtime predicate in some component
    // (simple / residual list / residual program / prebuilt compare).
    EXPECT_FALSE(filter.simple.empty() && filter.residual.empty() &&
                 filter.prebuilt_membership.empty() &&
                 !filter.residual_program &&
                 filter.disjunctive_branches.empty());
  }
}

// ===== Statistical aggregates (CORR / COVAR_* / VAR_* / STDDEV_*) =====
//
// The goldens mirror the GoogleSQL compliance corpus (stat_aggregation.test):
// 3-valued NULL semantics, NaN/inf propagation, one-pair → NULL for
// CORR/COVAR_SAMP but a computed value for COVAR_POP, zero-over-zero → NaN.

namespace {

// Builds a two-argument statistical aggregate whose second argument rides as
// a trailing argument, exactly like the SQL frontend does for CORR(y, x).
Expression StatAggregate(AggregationType type, const std::string& first,
                         const std::string& second) {
  auto aggregate =
      std::make_shared<AggregateExpression>(type, ColumnValueExp(first));
  aggregate->SetTrailingArgs({ColumnValueExp(second)});
  return {std::move(aggregate)};
}

std::vector<NamedExpression> MakeCovarianceAggregates() {
  return {
      NamedExpression("corr", StatAggregate(AggregationType::kCorr, "y", "x")),
      NamedExpression("covar_samp",
                      StatAggregate(AggregationType::kCovarSamp, "y", "x")),
      NamedExpression("covar_pop",
                      StatAggregate(AggregationType::kCovarPop, "y", "x"))};
}

// Runs one scalar aggregation over `rows` through both the serial executor
// (ground-truth accumulator delegation) and the parallel executor; the two
// paths must agree on every statistical aggregate.
std::vector<Row> RunStatAggregation(
    const Schema& schema, const std::vector<Row>& rows,
    const std::vector<NamedExpression>& aggregates) {
  std::vector<Expression> owners;
  std::vector<Column> out_cols;
  for (const auto& ne : aggregates) {
    owners.push_back(ne.expression);
    out_cols.emplace_back(ne.name, ValueType::kDouble);
  }
  auto grant_or =
      QueryMemoryCoordinator::Global().AcquireGrant(size_t{4} << 20, size_t{0});
  EXPECT_EQ(grant_or.GetStatus(), Status::kSuccess);
  PipelineContext pctx(
      nullptr, grant_or.HasValue() ? grant_or.MoveValue() : QueryMemoryGrant{},
      1);
  OocGroupAggSink sink(schema, {}, std::move(owners),
                       Schema("", std::move(out_cols)));
  EXPECT_EQ(sink.Init(&pctx, 1), Status::kSuccess);
  if (!rows.empty()) {
    DataChunk chunk(schema, rows.size());
    for (const Row& r : rows) {
      chunk.Append(r);
    }
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    EXPECT_EQ(TileViewFromDataChunk(chunk, arena, &tile), Status::kSuccess);
    EXPECT_EQ(sink.ConsumeTile(&pctx, 0, tile), Status::kSuccess);
  }
  EXPECT_EQ(sink.Combine(&pctx), Status::kSuccess);
  auto src_or = sink.Finalize(&pctx);
  EXPECT_EQ(src_or.GetStatus(), Status::kSuccess);
  std::vector<Row> results;
  if (src_or.HasValue()) {
    EXPECT_EQ(src_or.Value()->Open(&pctx), Status::kSuccess);
    TileArena out_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView out;
    while (true) {
      out.Reset();
      out_arena.Reset();
      auto got =
          src_or.Value()->NextTile(&pctx, out_arena, &out, kDefaultVectorSize);
      EXPECT_EQ(got.GetStatus(), Status::kSuccess);
      if (!got.HasValue() || !got.Value() || out.Empty()) {
        break;
      }
      for (uint32_t i = 0; i < out.Size(); ++i) {
        results.push_back(out.RowAt(i));
      }
    }
  }
  EXPECT_EQ(results.size(), 1U);
  return results;
}

void ExpectStatValue(const Row& row, size_t index, double expected) {
  ASSERT_FALSE(row[index].IsNull());
  EXPECT_EQ(row[index].type, ValueType::kDouble);
  EXPECT_EQ(row[index].value.double_value, expected);
}

void ExpectStatNull(const Row& row, size_t index) {
  EXPECT_TRUE(row[index].IsNull()) << index;
}

void ExpectStatNaN(const Row& row, size_t index) {
  ASSERT_FALSE(row[index].IsNull());
  EXPECT_TRUE(std::isnan(row[index].value.double_value)) << index;
}

}  // namespace

TEST(StatAggregateTest, CorrAndCovarNormalValues) {
  const Schema schema(
      "t", {Column("y", ValueType::kDouble), Column("x", ValueType::kDouble)});
  const std::vector<Row> rows = {
      Row({Value(1.0), Value(5.0)}), Row({Value(3.0), Value(9.0)}),
      Row({Value(4.0), Value(7.0)}), Row({Value(5.0), Value(1.0)}),
      Row({Value(7.0), Value(13.0)})};
  // GoogleSQL goldens: CORR=0.4, COVAR_SAMP=4, COVAR_POP=3.2.
  for (const Row& result :
       RunStatAggregation(schema, rows, MakeCovarianceAggregates())) {
    ExpectStatValue(result, 0, 0.4);
    ExpectStatValue(result, 1, 4.0);
    ExpectStatValue(result, 2, 3.2);
  }
}

TEST(StatAggregateTest, CorrAndCovarOnePair) {
  const Schema schema(
      "t", {Column("y", ValueType::kDouble), Column("x", ValueType::kDouble)});
  const std::vector<Row> rows = {Row({Value(1.0), Value(1.0)})};
  // One pair: COVAR_SAMP and CORR are NULL, COVAR_POP is 0.
  for (const Row& result :
       RunStatAggregation(schema, rows, MakeCovarianceAggregates())) {
    ExpectStatNull(result, 0);
    ExpectStatNull(result, 1);
    ExpectStatValue(result, 2, 0.0);
  }
}

TEST(StatAggregateTest, CorrAndCovarEmptyInput) {
  const Schema schema(
      "t", {Column("y", ValueType::kDouble), Column("x", ValueType::kDouble)});
  for (const Row& result :
       RunStatAggregation(schema, {}, MakeCovarianceAggregates())) {
    ExpectStatNull(result, 0);
    ExpectStatNull(result, 1);
    ExpectStatNull(result, 2);
  }
}

TEST(StatAggregateTest, CorrAndCovarSkipNullPairs) {
  const Schema schema(
      "t", {Column("y", ValueType::kDouble), Column("x", ValueType::kDouble)});
  const Value null_value;
  const std::vector<Row> rows = {
      Row({Value(1.0), Value(1.0)}),    Row({Value(2.0), Value(2.0)}),
      Row({Value(3.0), Value(3.0)}),    Row({Value(4.0), Value(4.0)}),
      Row({Value(5.0), Value(5.0)}),    Row({null_value, Value(1000.0)}),
      Row({Value(2000.0), null_value}), Row({null_value, null_value})};
  // Only the five complete pairs count: COVAR_SAMP=2.5, COVAR_POP=2, CORR=1.
  for (const Row& result :
       RunStatAggregation(schema, rows, MakeCovarianceAggregates())) {
    ExpectStatValue(result, 0, 1.0);
    ExpectStatValue(result, 1, 2.5);
    ExpectStatValue(result, 2, 2.0);
  }
}

TEST(StatAggregateTest, CorrAndCovarPropagateInfAndNaN) {
  const Schema schema(
      "t", {Column("y", ValueType::kDouble), Column("x", ValueType::kDouble)});
  const double inf = std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  // A non-finite value in any complete pair makes every two-input form NaN.
  const std::vector<std::pair<double, double>> non_finite = {
      {inf, 4.0}, {3.0, inf}, {-inf, 4.0}, {3.0, -inf},
      {nan, 4.0}, {3.0, nan}, {inf, inf},  {-inf, -inf}};
  for (const auto& [y, x] : non_finite) {
    for (const Row& result : RunStatAggregation(
             schema, {Row({Value(1.0), Value(2.0)}), Row({Value(y), Value(x)})},
             MakeCovarianceAggregates())) {
      ExpectStatNaN(result, 0);
      ExpectStatNaN(result, 1);
      ExpectStatNaN(result, 2);
    }
  }
}

TEST(StatAggregateTest, CorrAndCovarTooFewArgsAreNullEvenNonFinite) {
  // The compliance corpus pins "one pair containing inf/nan" to NULL for the
  // sample forms (zero degrees of freedom), while COVAR_POP still evaluates
  // its single pair and surfaces inf - inf as NaN.
  const Schema schema(
      "t", {Column("y", ValueType::kDouble), Column("x", ValueType::kDouble)});
  const double inf = std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const std::vector<std::pair<double, double>> single_pair = {
      {1.0, inf}, {1.0, -inf}, {1.0, nan}, {inf, 1.0}, {nan, 1.0}};
  for (const auto& [y, x] : single_pair) {
    for (const Row& result : RunStatAggregation(
             schema, {Row({Value(y), Value(x)})}, MakeCovarianceAggregates())) {
      ExpectStatNull(result, 0);
      ExpectStatNull(result, 1);
      ExpectStatNaN(result, 2);
    }
  }
}

TEST(StatAggregateTest, CorrAndCovarExtremeNegativeSlope) {
  const Schema schema(
      "t", {Column("y", ValueType::kDouble), Column("x", ValueType::kDouble)});
  const double inf = std::numeric_limits<double>::infinity();
  // COVAR overflows to -inf while CORR stays exactly -1.
  const std::vector<Row> covar_rows = {Row({Value(1.0), Value(1.0)}),
                                       Row({Value(2.2e304), Value(-2.2e304)})};
  for (const Row& result : RunStatAggregation(
           schema, covar_rows,
           {NamedExpression(
                "covar_samp",
                StatAggregate(AggregationType::kCovarSamp, "y", "x")),
            NamedExpression(
                "covar_pop",
                StatAggregate(AggregationType::kCovarPop, "y", "x"))})) {
    ASSERT_FALSE(result[0].IsNull());
    EXPECT_EQ(result[0].value.double_value, -inf);
    ASSERT_FALSE(result[1].IsNull());
    EXPECT_EQ(result[1].value.double_value, -inf);
  }
  const std::vector<Row> corr_rows = {Row({Value(1.0), Value(-1.0)}),
                                      Row({Value(2.2e154), Value(-2.2e154)})};
  for (const Row& result : RunStatAggregation(
           schema, corr_rows,
           {NamedExpression(
               "corr", StatAggregate(AggregationType::kCorr, "y", "x"))})) {
    ExpectStatValue(result, 0, -1.0);
  }
}

TEST(StatAggregateTest, CorrZeroOverZeroIsNaN) {
  const Schema schema(
      "t", {Column("y", ValueType::kDouble), Column("x", ValueType::kDouble)});
  // Constant on both sides: 0/0 must surface as NaN, not NULL and not an
  // error.
  const std::vector<Row> rows = {Row({Value(1.0), Value(2.0)}),
                                 Row({Value(1.0), Value(2.0)})};
  for (const Row& result : RunStatAggregation(
           schema, rows,
           {NamedExpression(
               "corr", StatAggregate(AggregationType::kCorr, "y", "x"))})) {
    ExpectStatNaN(result, 0);
  }
}

TEST(StatAggregateTest, VarianceAndStddevAcrossPaths) {
  const Schema schema("t", {Column("x", ValueType::kDouble)});
  auto variance_aggregates = [] {
    return std::vector<NamedExpression>{
        NamedExpression("var_samp",
                        AggregateExpressionExp(AggregationType::kVarSamp,
                                               ColumnValueExp("x"))),
        NamedExpression("var_pop",
                        AggregateExpressionExp(AggregationType::kVarPop,
                                               ColumnValueExp("x"))),
        NamedExpression("stddev_samp",
                        AggregateExpressionExp(AggregationType::kStddevSamp,
                                               ColumnValueExp("x"))),
        NamedExpression("stddev_pop",
                        AggregateExpressionExp(AggregationType::kStddevPop,
                                               ColumnValueExp("x")))};
  };
  // VAR_SAMP([50,60,70])=100, VAR_POP=66.66.., STDDEV_SAMP=10, STDDEV_POP
  // = 8.16..; goldens from stat_aggregation.test (var_samp_same_distance...).
  const std::vector<Row> nice = {Row({Value(50.0)}), Row({Value(60.0)}),
                                 Row({Value(70.0)})};
  for (const Row& result :
       RunStatAggregation(schema, nice, variance_aggregates())) {
    ExpectStatValue(result, 0, 100.0);
    ExpectStatValue(result, 1, 200.0 / 3.0);
    ExpectStatValue(result, 2, 10.0);
    ExpectStatValue(result, 3, 10.0 * std::sqrt(2.0 / 3.0));
  }
  // Same values: zero variance everywhere.
  const std::vector<Row> same = {Row({Value(1.0)}), Row({Value(1.0)})};
  for (const Row& result :
       RunStatAggregation(schema, same, variance_aggregates())) {
    ExpectStatValue(result, 0, 0.0);
    ExpectStatValue(result, 1, 0.0);
    ExpectStatValue(result, 2, 0.0);
    ExpectStatValue(result, 3, 0.0);
  }
  // A single non-finite value: the sample forms are NULL, and the population
  // forms surface NaN (inf - inf).
  const double inf = std::numeric_limits<double>::infinity();
  for (const Row& result :
       RunStatAggregation(schema, {Row({Value(inf)})}, variance_aggregates())) {
    ExpectStatNull(result, 0);
    ExpectStatNaN(result, 1);
    ExpectStatNull(result, 2);
    ExpectStatNaN(result, 3);
  }
  // Two rows containing inf: every form is NaN.
  for (const Row& result :
       RunStatAggregation(schema, {Row({Value(1.0)}), Row({Value(inf)})},
                          variance_aggregates())) {
    ExpectStatNaN(result, 0);
    ExpectStatNaN(result, 1);
    ExpectStatNaN(result, 2);
    ExpectStatNaN(result, 3);
  }
  // Empty input: NULL everywhere.
  for (const Row& result :
       RunStatAggregation(schema, {}, variance_aggregates())) {
    ExpectStatNull(result, 0);
    ExpectStatNull(result, 1);
    ExpectStatNull(result, 2);
    ExpectStatNull(result, 3);
  }
  // Extreme spread: VAR_* overflow to inf; STDDEV_SAMP survives as 2.2e304
  // and STDDEV_POP as 1.7962924780409973e304 (GoogleSQL goldens).
  const std::vector<Row> extreme = {Row({Value(1.0)}), Row({Value(2.2e304)}),
                                    Row({Value(-2.2e304)})};
  for (const Row& result :
       RunStatAggregation(schema, extreme, variance_aggregates())) {
    EXPECT_EQ(result[0].value.double_value, inf);
    EXPECT_EQ(result[1].value.double_value, inf);
    ExpectStatValue(result, 2, 2.2e304);
    ExpectStatValue(result, 3, 1.7962924780409973e304);
  }
}

TEST(StatAggregateTest, VarianceOnUnsignedInt64MatchesSerialPath) {
  // ColumnVector stores UINT64 bit patterns in int64_t cells. The parallel
  // stat fast path used to cast them to ExtendedFloat as signed, so values
  // above 2^63 drove every sum negative. Compare against the serial
  // (ground-truth) accumulator with values large enough that the sign flip
  // is unmistakable on every ExtendedFloat implementation.
  const Schema schema("t", {Column("u", ValueType::kInt64)});
  // Mixing small and huge UINT64s is the failing shape: a uniform shift
  // would leave variance unchanged, but a signed cast turns only the huge
  // values negative and collapses the spread.
  const std::vector<Row> rows = {
      Row({Value(int64_t{1}).WithUnsigned()}),
      Row({Value(int64_t{2}).WithUnsigned()}),
      Row({Value(int64_t{-1}).WithUnsigned()})};  // UINT64_MAX
  const std::vector<NamedExpression> aggregates = {
      NamedExpression("var_samp",
                      AggregateExpressionExp(AggregationType::kVarSamp,
                                             ColumnValueExp("u"))),
      NamedExpression("var_pop",
                      AggregateExpressionExp(AggregationType::kVarPop,
                                             ColumnValueExp("u")))};
  const auto results = RunStatAggregation(schema, rows, aggregates);
  ASSERT_EQ(results.size(), 1U);
  ASSERT_FALSE(results[0][0].IsNull());
  ASSERT_FALSE(results[0][1].IsNull());
  // A single UINT64_MAX-class value among small ones yields variance well above
  // 1e20.
  EXPECT_GT(results[0][0].value.double_value, 1.0e20);
  EXPECT_GT(results[0][1].value.double_value, 1.0e20);
}

// The no-error-pointer overload used to skip validation and let the key
// comparator read past the end of a partially materialized key vector.
// A child executor that fails the drain after a bounded number of rows, so
// drain-error propagation can be exercised without a real I/O fault.
class DrainFailingRows final : public ExecutorBase {
 public:
  DrainFailingRows(std::vector<Row> rows, size_t fail_after)
      : rows_(std::move(rows)), fail_after_(fail_after) {}
  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    destination->Reset(Schema("t", {Column("v", ValueType::kInt64)}),
                       std::min(max_rows, rows_.size()));
    if (emitted_ >= fail_after_) {
      (void)FailWith(StatusError(StatusCode::kIOError, "source failed"));
      return 0;
    }
    const size_t limit =
        std::min({max_rows, fail_after_ - emitted_, rows_.size() - emitted_});
    for (size_t i = 0; i < limit; ++i) {
      destination->Append(rows_[emitted_],
                          RowPosition(0, static_cast<slot_t>(emitted_)));
      ++emitted_;
    }
    return limit;
  }
  void Dump(std::ostream& out, int /*indent*/) const override {
    out << "DrainFailingRows";
  }

 private:
  std::vector<Row> rows_;
  size_t fail_after_{0};
  size_t emitted_{0};
};

TEST(AggregateAuditTest, IntegerAvgRoundsExactQuotientOnce) {
  using relational_detail::FinalizeInt128Avg;
  constexpr int64_t n = INT64_MAX;
  constexpr platform::Int128 base = platform::Int128{1} << 53;
  const auto midpoint = (base + 1) * n;

  // One unit on either side of a binary64 tie is lost even in extended
  // precision if the quotient is rounded before the final conversion.
  EXPECT_EQ(FinalizeInt128Avg(midpoint - 1, n), 0x1p53);
  EXPECT_EQ(FinalizeInt128Avg(midpoint, n), 0x1p53);
  EXPECT_EQ(FinalizeInt128Avg(midpoint + 1, n), 0x1p53 + 2);
  EXPECT_EQ(FinalizeInt128Avg(-midpoint - 1, n), -0x1p53 - 2);
  EXPECT_EQ(FinalizeInt128Avg(base + 3, 1), 0x1p53 + 4);
  EXPECT_EQ(FinalizeInt128Avg(platform::Int128{INT64_MIN} * n, n), -0x1p63);
  EXPECT_EQ(FinalizeInt128Avg(1, n), 0x1p-63);
  EXPECT_EQ(FinalizeInt128Avg(0, n), 0.0);
}

TEST(AggregateAuditTest, IntegerAvgRetainsExactPartialNumerator) {
  const auto avg =
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v"));
  using Acc = relational_detail::AggregateAccumulator;
  const auto* expression = &avg->AsAggregateExpression();
  Acc left(expression), right(expression), restored(expression);
  constexpr int64_t large = int64_t{1} << 53;
  ASSERT_EQ(left.Add(Value(large + 1)), Status::kSuccess);
  ASSERT_EQ(left.Add(Value()), Status::kSuccess);
  ASSERT_EQ(right.Add(Value(-large)), Status::kSuccess);

  std::string bytes;
  ASSERT_EQ(left.SerializePartialState(&bytes), Status::kSuccess);
  std::string_view input(bytes);
  ASSERT_EQ(restored.MergeSerializedPartialState(&input), Status::kSuccess);
  ASSERT_EQ(restored.Merge(right), Status::kSuccess);
  const auto result = restored.TryFinish();

  EXPECT_TRUE(input.empty());
  ASSERT_TRUE(result.HasValue());
  EXPECT_EQ(result.Value(), Value(0.5));
}

TEST(AggregateAuditTest, IntegerAvgMergedWithFloatingPartialKeepsLowBits) {
  const auto avg =
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v"));
  using Acc = relational_detail::AggregateAccumulator;
  const auto* expression = &avg->AsAggregateExpression();
  constexpr int64_t large = int64_t{1} << 53;
  Acc integers(expression), floating(expression);
  ASSERT_EQ(integers.Add(Value(large + 1)), Status::kSuccess);
  ASSERT_EQ(floating.Add(Value(-static_cast<double>(large))), Status::kSuccess);

  ASSERT_EQ(floating.Merge(integers), Status::kSuccess);
  const auto result = floating.TryFinish();

  ASSERT_TRUE(result.HasValue());
  EXPECT_EQ(result.Value(), Value(0.5));
}

TEST(AggregateAuditTest, IntegerAvgDistinctFinalizesOnlyAfterDivision) {
  const AggregateExpression avg(AggregationType::kAvg, ColumnValueExp("v"),
                                true);
  relational_detail::AggregateAccumulator state(&avg);
  constexpr int64_t large = int64_t{1} << 53;

  for (const int64_t value : {large + 1, large + 1, -large}) {
    ASSERT_EQ(state.Add(Value(value)), Status::kSuccess);
  }
  const auto result = state.TryFinish();

  ASSERT_TRUE(result.HasValue());
  EXPECT_EQ(result.Value(), Value(0.5));
}

TEST(AggregateAuditTest, MixedSignedUnsignedSumsKeepBothPartialTotals) {
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  for (bool reverse : {false, true}) {
    relational_detail::AggregateAccumulator sequential(
        &sum->AsAggregateExpression());
    relational_detail::AggregateAccumulator left(&sum->AsAggregateExpression());
    relational_detail::AggregateAccumulator right(
        &sum->AsAggregateExpression());
    const Value a = reverse ? Value(7).WithUnsigned() : Value(5);
    const Value b = reverse ? Value(5) : Value(7).WithUnsigned();
    ASSERT_EQ(sequential.Add(a), Status::kSuccess);
    ASSERT_EQ(sequential.Add(b), Status::kSuccess);
    ASSERT_EQ(left.Add(a), Status::kSuccess);
    ASSERT_EQ(right.Add(b), Status::kSuccess);
    ASSERT_EQ(left.Merge(right), Status::kSuccess);
    const auto sequential_result = sequential.TryFinish();
    const auto merged_result = left.TryFinish();
    ASSERT_TRUE(sequential_result.HasValue());
    ASSERT_TRUE(merged_result.HasValue());
    EXPECT_EQ(sequential_result.Value(), Value(12).WithUnsigned());
    EXPECT_EQ(merged_result.Value(), Value(12).WithUnsigned());
  }
}

TEST(AggregateAuditTest, ColumnSpellingDoesNotChangeSignedSumDomain) {
  for (const char* name : {"uint64_label", "x"}) {
    for (bool distinct : {false, true}) {
      const Schema schema("t", {Column(name, ValueType::kInt64)});
      auto sum = std::make_shared<AggregateExpression>(
          AggregationType::kSum, ColumnValueExp(name), distinct);
      relational_detail::AggregateAccumulator accumulator(sum.get(), &schema);
      ASSERT_EQ(accumulator.Add(Value(-1)), Status::kSuccess);
      EXPECT_EQ(accumulator.Add(Value(2)), Status::kSuccess);
      const auto result = accumulator.TryFinish();
      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(result.Value(), Value(1));
      EXPECT_FALSE(result.Value().IsUnsigned());
    }
  }
}

TEST(ProjectionAuditTest, SharedStagesPreserveSelectedRowsAndErrors) {
  const Schema schema("s", {Column("v", ValueType::kInt64)});
  const auto product =
      BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(3)));
  const auto plus = BinaryExpressionExp(product, BinaryOperation::kAdd,
                                        ConstantValueExp(Value(1)));
  const auto minus = BinaryExpressionExp(product, BinaryOperation::kSubtract,
                                         ColumnValueExp("v"));
  DataChunk input(schema);
  input.Append(Row({Value(INT64_MAX)}), RowPosition(4, 0));
  input.Append(Row({Value(7)}), RowPosition(4, 1));
  input.Append(Row({Value()}), RowPosition(4, 2));
  input.Append(Row({Value(-2)}), RowPosition(4, 3));
  const uint32_t selected[] = {3, 1, 2, 1};
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  for (const auto threshold : {size_t{100}, size_t{1}}) {
    input.SetSelection(selected);
    Projection projection(
        {NamedExpression("a", plus), NamedExpression("b", minus)}, schema,
        nullptr, threshold);
    DataChunk output;

    ASSERT_EQ(projection.ProjectChunk(input, &output), 4U);
    ASSERT_EQ(projection.CseUseCounts(), std::vector<size_t>{2});
    for (size_t i = 0; i < input.Size(); ++i) {
      EXPECT_EQ(output.PositionAt(i), input.PositionAt(i));
      EXPECT_EQ(output.ColumnAt(0).ValueAt(i),
                plus->Evaluate(input.RowAt(i), schema));
      EXPECT_EQ(output.ColumnAt(1).ValueAt(i),
                minus->Evaluate(input.RowAt(i), schema));
    }
    EXPECT_EQ(projection.JitBatches(),
              threshold == 1 && JitInt64Kernels::Available() ? 3U : 0U);

    const uint32_t overflow[] = {1, 0};
    input.SetSelection(overflow);
    output.Reset();
    EXPECT_EQ(projection.ProjectChunk(input, &output), 0U);
    EXPECT_EQ(projection.GetStatus(),
              product->TryEvaluate(input.RowAt(1), schema).GetStatus());
    EXPECT_EQ(output.Size(), 0U);
  }
}

TEST(ProjectionAuditTest, AffineFoldingPreservesIntermediateOverflow) {
  const Schema schema("s", {Column("v", ValueType::kInt64)});
  const int64_t max = std::numeric_limits<int64_t>::max();
  for (const int64_t outer : {max, int64_t{0}}) {
    SCOPED_TRACE(outer);
    const Expression expr = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kMultiply,
                            ConstantValueExp(Value(max))),
        BinaryOperation::kMultiply, ConstantValueExp(Value(outer)));
    // Promote the kernel on safe input, then cross the intermediate bound.
    std::vector<Row> rows(2048, Row({Value(0)}));
    rows.emplace_back(Row({Value(2)}));
    Projection projection({NamedExpression("p", expr)}, schema,
                          std::make_shared<ValuesExecutor>(rows), 1);
    DataChunk output;
    while (projection.NextBatch(&output) != 0) {
    }
    EXPECT_EQ(projection.GetStatus(),
              expr->TryEvaluate(Row({Value(2)}), schema).GetStatus());
  }
}

TEST(WindowEvalTest, SlidingIntegerAvgRemovesMinimumWithoutNegatingIt) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("win_evict_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  constexpr int64_t large = int64_t{1} << 53;
  std::vector<Row> rows{
      Row({Value(1), Value(INT64_MIN)}), Row({Value(2), Value(INT64_MAX)}),
      Row({Value(3), Value(INT64_MIN)}), Row({Value(4), Value()}),
      Row({Value(5), Value()}),          Row({Value(6), Value(large + 1)}),
      Row({Value(7), Value(-large)})};
  WindowFunctionCallExpression avg;
  avg.function = "AVG";
  avg.args = {ColumnValueExp("x")};
  avg.order_by = {{.expression = ColumnValueExp("k"),
                   .ascending = true,
                   .nulls_first = std::nullopt}};
  avg.has_frame = true;
  avg.frame_start = {.type = WindowFrameBoundType::kOffsetPreceding,
                     .offset = ConstantValueExp(Value(1))};
  avg.frame_end = {.type = WindowFrameBoundType::kCurrentRow,
                   .offset = nullptr};
  relational_detail::CteMap ctes;
  std::vector<std::vector<Value>> out;

  for (auto unit : {WindowFrameUnit::kRows, WindowFrameUnit::kRange,
                    WindowFrameUnit::kGroups}) {
    SCOPED_TRACE(static_cast<int>(unit));
    avg.frame_unit = unit;
    out.clear();
    ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
        ctx, {&avg}, rows, schema, nullptr, ctes, &out));

    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out.front(),
              (std::vector<Value>{Value(-0x1p63), Value(-0.5), Value(-0.5),
                                  Value(-0x1p63), Value(), Value(0x1p53),
                                  Value(0.5)}));
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(WindowEvalTest, RowsFollowingInt64MaxDoesNotWrap) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("win_rows_max_" + RandomString()));
  TransactionContext ctx = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  std::vector<Row> rows = {
      Row({Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{2}), Value(int64_t{20})}),
      Row({Value(int64_t{3}), Value(int64_t{30})}),
  };
  const int64_t max_i64 = std::numeric_limits<int64_t>::max();
  auto make_sum = [&](WindowFrameBound start, WindowFrameBound end) {
    auto expr = std::make_shared<WindowFunctionCallExpression>();
    expr->function = "SUM";
    expr->args = {ColumnValueExp("x")};
    expr->order_by = {WindowOrderTerm{.expression = ColumnValueExp("k"),
                                      .ascending = true,
                                      .nulls_first = std::nullopt}};
    expr->has_frame = true;
    expr->frame_unit = WindowFrameUnit::kRows;
    expr->frame_start = std::move(start);
    expr->frame_end = std::move(end);
    return expr;
  };
  auto empty_following =
      make_sum(WindowFrameBound{.type = WindowFrameBoundType::kOffsetFollowing,
                                .offset = ConstantValueExp(Value(max_i64))},
               WindowFrameBound{.type = WindowFrameBoundType::kOffsetFollowing,
                                .offset = ConstantValueExp(Value(max_i64))});
  auto tail_following =
      make_sum(WindowFrameBound{.type = WindowFrameBoundType::kCurrentRow,
                                .offset = nullptr},
               WindowFrameBound{.type = WindowFrameBoundType::kOffsetFollowing,
                                .offset = ConstantValueExp(Value(max_i64))});
  relational_detail::CteMap empty_ctes;
  std::vector<std::vector<Value>> out;

  ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
      ctx, {empty_following.get(), tail_following.get()}, rows, schema, nullptr,
      empty_ctes, &out));

  ASSERT_EQ(out.size(), 2U);
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_TRUE(out[0][i].IsNull()) << "row " << i;
  }
  EXPECT_EQ(out[1][0], Value(int64_t{60}));
  EXPECT_EQ(out[1][1], Value(int64_t{50}));
  EXPECT_EQ(out[1][2], Value(int64_t{30}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(TableSampleTest, ReservoirEarlyFailureClearsDestination) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("sample_err_" + RandomString()));
  TransactionContext ctx = db->BeginReadOnlyContext();
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  auto values = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(int64_t{1})})});
  TableSampleSpec bad_spec;
  bad_spec.method = TableSampleMethod::kReservoir;
  bad_spec.unit = TableSampleUnit::kRows;
  bad_spec.size = ConstantValueExp(Value(int64_t{-5}));
  TableSampleExecutor exec(ctx, values, schema, bad_spec);
  DataChunk destination;
  destination.Reset(schema, 4);
  destination.Append(Row({Value(int64_t{999})}), RowPosition());

  const size_t emitted = exec.NextBatch(&destination, 4);

  EXPECT_EQ(emitted, 0U);
  EXPECT_EQ(destination.Size(), 0U);
  EXPECT_NE(exec.GetStatus(), Status::kSuccess);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(FullScanTest, ProjectedAttachRuntimeFilterTranslatesOutputSlot) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("fullscan_rf_" + RandomString()));
  TransactionContext writer = db->BeginContext();
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(writer, schema));
  ASSERT_SUCCESS(
      tbl.Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
          .GetStatus());
  ASSERT_SUCCESS(
      tbl.Insert(writer.txn_, Row({Value(int64_t{2}), Value(int64_t{20})}))
          .GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());

  TransactionContext reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, ro_tbl,
                              reader.GetTable("t"));
  auto group = RuntimeFilterBuilder::FromKeys({20});
  FullScan scan(reader.txn_, *ro_tbl, std::numeric_limits<size_t>::max(), false,
                true, std::nullopt, std::vector<slot_t>{1});

  EXPECT_TRUE(scan.AttachRuntimeFilter(group, 0, ValueType::kInt64));

  DataChunk chunk;
  const size_t n = scan.NextBatch(&chunk, 16);
  EXPECT_EQ(scan.GetStatus(), Status::kSuccess);
  ASSERT_EQ(n, 1U);
  EXPECT_EQ(chunk.RowAt(0), Row({Value(int64_t{20})}));
  EXPECT_EQ(scan.NextBatch(&chunk, 16), 0U);
  ASSERT_SUCCESS(reader.PreCommit());
  db->DeleteAll();
}

TEST(IndexScanTest, EmptyRangesAndZeroMaxRowsReturnNoRows) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("idx_empty_" + RandomString()));
  TransactionContext writer = db->BeginContext();
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(writer, schema));
  ASSERT_SUCCESS(
      tbl.Insert(writer.txn_, Row({Value(int64_t{42})})).GetStatus());
  ASSERT_SUCCESS(db->CreateIndex(
      writer, "t", IndexSchema("k_idx", {0}, {}, IndexMode::kNonUnique)));
  ASSERT_SUCCESS(writer.PreCommit());

  {
    TransactionContext reader = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, ro_tbl,
                                reader.GetTable("t"));
    const Index& index = ro_tbl->GetIndex(0);
    std::vector<std::pair<std::vector<Value>, std::vector<Value>>> empty_ranges;
    IndexScan empty_scan(reader.txn_, *ro_tbl, index, std::move(empty_ranges),
                         true, Expression(), ro_tbl->GetSchema());
    DataChunk chunk;

    EXPECT_EQ(empty_scan.NextBatch(&chunk, 16), 0U);
    EXPECT_EQ(empty_scan.GetStatus(), Status::kSuccess);
    std::ostringstream dump;
    empty_scan.Dump(dump, 0);
    EXPECT_NE(dump.str().find("empty"), std::string::npos);

    IndexScan full_scan(reader.txn_, *ro_tbl, index, Value(), Value(), true,
                        Expression(), ro_tbl->GetSchema());
    EXPECT_EQ(full_scan.NextBatch(&chunk, 0), 0U);
    ASSERT_SUCCESS(reader.PreCommit());
  }
  db->DeleteAll();
}

TEST(InsertExecutorTest, NegativeZeroCanonicalizesAndUpsertLocksBeforeRead) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("ins_pk_" + RandomString()));
  {
    TransactionContext writer = db->BeginContext();
    const Schema dbl_schema("td", {Column("k", ValueType::kDouble)});
    ASSIGN_OR_ASSERT_FAIL(Table, dbl_tbl, db->CreateTable(writer, dbl_schema));
    auto first_neg_zero =
        std::make_shared<ValuesExecutor>(std::vector<Row>{Row({Value(-0.0)})});
    Insert ins1(writer.txn_, &dbl_tbl, first_neg_zero,
                InsertExecutionMode::kDefault, true, {}, -1);
    DataChunk out;
    ASSERT_EQ(ins1.NextBatch(&out, 4), 1U);
    EXPECT_EQ(ins1.GetStatus(), Status::kSuccess);

    auto second_pos_zero =
        std::make_shared<ValuesExecutor>(std::vector<Row>{Row({Value(0.0)})});
    Insert ins2(writer.txn_, &dbl_tbl, second_pos_zero,
                InsertExecutionMode::kDefault, true, {}, -1);
    EXPECT_EQ(ins2.NextBatch(&out, 4), 0U);
    EXPECT_EQ(ins2.GetStatus(), Status::kDuplicates);
    ASSERT_SUCCESS(writer.PreCommit());
  }

  {
    TransactionContext writer = db->BeginContext();
    const Schema int_schema(
        "ti", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, int_tbl, db->CreateTable(writer, int_schema));
    ASSERT_SUCCESS(db->CreateIndex(
        writer, "ti", IndexSchema("ti_pk", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, indexed_tbl,
                          writer.GetTable("ti"));
    auto src1 = std::make_shared<ValuesExecutor>(
        std::vector<Row>{Row({Value(int64_t{7}), Value(int64_t{70})})});
    Insert ins1(writer.txn_, indexed_tbl.get(), src1,
                InsertExecutionMode::kDefault, true, {}, -1);
    DataChunk out;
    ASSERT_EQ(ins1.NextBatch(&out, 4), 1U);
    EXPECT_EQ(ins1.GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(writer.PreCommit());

    TransactionContext writer2 = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, live_tbl,
                          writer2.GetTable("ti"));
    auto dup_src = std::make_shared<ValuesExecutor>(
        std::vector<Row>{Row({Value(int64_t{7}), Value(int64_t{99})})});
    Insert dup_ins(writer2.txn_, live_tbl.get(), dup_src,
                   InsertExecutionMode::kDefault, true, {}, -1);
    EXPECT_EQ(dup_ins.NextBatch(&out, 4), 0U);
    EXPECT_EQ(dup_ins.GetStatus(), Status::kDuplicates);
    ASSERT_SUCCESS(writer2.PreCommit());
  }
  db->DeleteAll();
}

TEST(LateMaterializationJoinTest, CompositeUniquePrefixProbeKeepsAllMatches) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("lm_prefix_" + RandomString()));
  TransactionContext writer = db->BeginContext();
  const Schema right_schema(
      "r", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, right_tbl,
                        db->CreateTable(writer, right_schema));
  ASSERT_SUCCESS(
      right_tbl
          .Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{10}),
                                    Value(int64_t{100})}))
          .GetStatus());
  ASSERT_SUCCESS(
      right_tbl
          .Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{20}),
                                    Value(int64_t{200})}))
          .GetStatus());
  ASSERT_SUCCESS(db->CreateIndex(
      writer, "r", IndexSchema("r_uk", {0, 1}, {}, IndexMode::kUnique)));
  ASSERT_SUCCESS(writer.PreCommit());

  {
    TransactionContext reader = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, ro_right,
                                reader.GetTable("r"));
    const Schema left_schema("l", {Column("k1", ValueType::kInt64)});
    auto left = std::make_shared<ValuesExecutor>(
        std::vector<Row>{Row({Value(int64_t{1})})});
    auto guard =
        reader.txn_.AcquireIndexReadGuard(ro_right->GetIndex(0).Root());
    LateMaterializationJoin join(reader.txn_, left, {0}, *ro_right,
                                 ro_right->GetIndex(0), {0},
                                 left_schema + right_schema, Expression(),
                                 /*unique_winner=*/true, {}, std::move(guard));
    std::vector<Row> results;
    DataChunk chunk;

    while (join.NextBatch(&chunk, 16) != 0) {
      for (size_t i = 0; i < chunk.Size(); ++i) {
        results.push_back(chunk.RowAt(i));
      }
    }

    ASSERT_EQ(join.GetStatus(), Status::kSuccess);
    ASSERT_EQ(results.size(), 2U);
    ASSERT_SUCCESS(reader.PreCommit());
  }
  db->DeleteAll();
}

TEST(ProjectionExtraTest, CseDistinguishesDoublePrecisionAndExistingSlotNames) {
  const Schema schema("t", {Column("x", ValueType::kDouble),
                            Column("$cse0", ValueType::kDouble)});
  auto src = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(1.0), Value(99.0)}),
  });
  Expression e1 =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1.0000001)));
  Expression e2 =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1.0000002)));
  std::vector<NamedExpression> items{
      NamedExpression("a1", e1),
      NamedExpression("a2", e1),
      NamedExpression("b1", e2),
      NamedExpression("b2", e2),
      NamedExpression("orig_cse", ColumnValueExp("$cse0")),
  };

  Projection proj(items, schema, src);
  DataChunk chunk;
  const size_t n = proj.NextBatch(&chunk, 8);

  ASSERT_EQ(n, 1U);
  ASSERT_EQ(proj.GetStatus(), Status::kSuccess);
  EXPECT_DOUBLE_EQ(chunk.RowAt(0)[0].AsDouble(), 2.0000001);
  EXPECT_DOUBLE_EQ(chunk.RowAt(0)[1].AsDouble(), 2.0000001);
  EXPECT_DOUBLE_EQ(chunk.RowAt(0)[2].AsDouble(), 2.0000002);
  EXPECT_DOUBLE_EQ(chunk.RowAt(0)[3].AsDouble(), 2.0000002);
  EXPECT_DOUBLE_EQ(chunk.RowAt(0)[4].AsDouble(), 99.0);
}

TEST(PipelineLoweringExtraTest, LimitPlanClearsScanOrigin) {
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("pipe_limit_origin_" + RandomString()));
  TransactionContext writer = db->BeginContext();
  Schema schema("t", {Column("a", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(writer, schema));
  ASSERT_SUCCESS(tbl.Insert(writer.txn_, Row({Value(int64_t{1})})).GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());

  TransactionContext reader = db->BeginReadOnlyContext();
  auto scan = std::make_shared<FullScanPlan>(tbl, TableStatistics(schema));
  auto limit = std::make_shared<LimitPlan>(scan, 1, 0);
  PipelineGraph graph;
  LoweredStream stream;

  ASSERT_SUCCESS(PipelineLowering::LowerNode(limit, reader, HighBinder{},
                                             &graph, &stream));

  EXPECT_FALSE(stream.scan_origin.has_value());
  ASSERT_SUCCESS(reader.PreCommit());
  db->DeleteAll();
}

TEST(ExecutorExtraTest,
     SelectionSimdStringComparesTimestampShapedTextByByteOrder) {
  const Schema schema("t", {Column("a", ValueType::kVarChar),
                            Column("b", ValueType::kVarChar)});
  const std::vector<Row> rows{
      Row({Value("2024-01-01T10:00:00+09:00"), Value("2024-01-01T01:00:00Z")}),
      Row({Value("2024-01-01T10:00:00+09:00"), Value("2024-01-01T02:00:00Z")})};

  // VARCHAR compares strictly in byte order (instant semantics live on native
  // kTimestamp): "10:00+09:00" != "01:00Z" and '1' > '0'.
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    Expression pred =
        BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                            ConstantValueExp(Value("2024-01-01T01:00:00Z")));
    Selection sel(pred, schema, std::move(src));
    DataChunk out;
    ASSERT_EQ(sel.NextBatch(&out), 0U);
    EXPECT_EQ(sel.GetStatus(), Status::kSuccess);
  }
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    Expression pred = BinaryExpressionExp(
        ColumnValueExp("a"), BinaryOperation::kEquals,
        ConstantValueExp(Value("2024-01-01T10:00:00+09:00")));
    Selection sel(pred, schema, std::move(src));
    DataChunk out;
    ASSERT_EQ(sel.NextBatch(&out), 2U);
    EXPECT_EQ(sel.GetStatus(), Status::kSuccess);
  }

  // Col-col comparison: in byte order both rows have a > b ('1' > '0').
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    Expression pred = BinaryExpressionExp(
        ColumnValueExp("a"), BinaryOperation::kLessThan, ColumnValueExp("b"));
    Selection sel(pred, schema, std::move(src));
    DataChunk out;
    ASSERT_EQ(sel.NextBatch(&out), 0U);
    EXPECT_EQ(sel.GetStatus(), Status::kSuccess);
  }
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    Expression pred =
        BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                            ColumnValueExp("b"));
    Selection sel(pred, schema, std::move(src));
    DataChunk out;
    ASSERT_EQ(sel.NextBatch(&out), 2U);
    EXPECT_EQ(sel.GetStatus(), Status::kSuccess);
  }
}

TEST(ExecutorExtraTest, UnnestExecutorPreservesSpilledRelation) {
  const std::string name = "unnest_spill_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  TransactionContext tx = db->BeginContext();

  std::vector<Value> elems;
  elems.reserve(1500);
  for (int64_t i = 0; i < 1500; ++i) {
    elems.emplace_back(i);
  }
  Expression array_expr =
      ConstantValueExp(Value::Array(std::move(elems), "INT64"));
  auto child = std::make_shared<ConstantExecutor>(std::vector<Row>{Row({})});
  const Schema out_schema("u", {Column("x", ValueType::kInt64)});

  // Tiny query budget forces UnnestValueToRelation's Relation to spill to disk.
  auto& budget = QueryMemoryBudget::Global();
  const size_t previous = budget.Limit();
  const ScopeExit restore([&] { budget.ResetForTest(previous); });
  budget.ResetForTest(8192);
  UnnestExecutor unnest(tx, Schema(), child, array_expr, "u", "",
                        /*left_outer=*/false, out_schema);

  size_t total = 0;
  DataChunk batch;
  while (const size_t n = unnest.NextBatch(&batch)) {
    total += n;
  }

  EXPECT_EQ(unnest.GetStatus(), Status::kSuccess);
  EXPECT_EQ(total, 1500U);
  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(ExecutorExtraTest, ExecutorLoopsPollStatementDeadline) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(64);
  for (int64_t i = 0; i < 64; ++i) {
    rows.push_back(Row({Value(i)}));
  }

  // Selection
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    Selection sel(BinaryExpressionExp(ColumnValueExp("k"),
                                      BinaryOperation::kGreaterThanEquals,
                                      ConstantValueExp(Value(int64_t{0}))),
                  schema, std::move(src));
    const Transaction::ScopedThreadStatementDeadline expired(1);
    DataChunk out;
    EXPECT_EQ(sel.NextBatch(&out), 0U);
    EXPECT_EQ(sel.GetStatus(), Status::kQueryCanceled);
  }

  // Projection
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    Projection proj({NamedExpression("k", ColumnValueExp("k"))}, schema,
                    std::move(src));
    const Transaction::ScopedThreadStatementDeadline expired(1);
    DataChunk out;
    EXPECT_EQ(proj.NextBatch(&out), 0U);
    EXPECT_EQ(proj.GetStatus(), Status::kQueryCanceled);
  }

  // LimitExecutor
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    LimitExecutor lim(std::move(src), /*limit=*/10, /*offset=*/32);
    const Transaction::ScopedThreadStatementDeadline expired(1);
    DataChunk out;
    EXPECT_EQ(lim.NextBatch(&out), 0U);
    EXPECT_EQ(lim.GetStatus(), Status::kQueryCanceled);
  }
}

TEST(ExecSafetyTest, SelectionToleratesConjunctErrorsAfterFailure) {
  const Schema err_schema("err_sel", {Column("a", ValueType::kInt64),
                                      Column("b", ValueType::kInt64)});
  const std::vector<Row> err_rows{Row({Value(int64_t{0}), Value(int64_t{0})}),
                                  Row({Value(int64_t{1}), Value(int64_t{1})})};
  const Expression tolerant_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                              BinaryOperation::kDivide, ColumnValueExp("b")),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1}))));
  Selection tolerant_sel(tolerant_pred, err_schema,
                         std::make_shared<ValuesExecutor>(err_rows));
  DataChunk err_out;
  EXPECT_EQ(tolerant_sel.NextBatch(&err_out), 1U);
  EXPECT_EQ(tolerant_sel.GetStatus(), Status::kSuccess);
}

TEST(ExecNativeTemporalTest, ConstantValuesSelectionAndProjection) {
  const Value ts_pre = Value::Timestamp({-1, 999'999'999, 0});
  const Value ts_zero = Value::Timestamp({0, 0, 0});
  const Value ts_one = Value::Timestamp({0, 1, 0});
  const Value dt_pre = Value::Datetime({-1, 0, 0});
  const Value dt_hi = Value::Datetime({-1, 999'999'999, 0});
  const Value tm_min = Value::TimeFromNanos(kTimeMinNanos);
  const Value tm_mid = Value::TimeFromNanos(3'600'000'000'000LL);
  const Value tm_max = Value::TimeFromNanos(kTimeMaxNanos);
  const Value iv_neg = Value::Interval({-2, 5, -123});
  const Value iv_pos = Value::Interval({1, -3, 456});
  const Value iv_text("0-0 1 0:0:0");

  const std::vector<Row> rows{
      Row({ts_pre, dt_pre, tm_min, tm_mid, iv_neg, iv_text}),
      Row({ts_zero, dt_hi, tm_mid, tm_mid, iv_pos, iv_text}),
      Row({ts_one, dt_hi, tm_max, tm_min, iv_pos, iv_text}),
      Row({Value(), Value(), Value(), tm_mid, Value(), Value()}),
  };

  DataChunk const_chunk;
  ConstantExecutor const_exec(rows);
  ASSERT_EQ(const_exec.NextBatch(&const_chunk), 4U);
  EXPECT_EQ(const_chunk.ColumnAt(0).Type(), ValueType::kTimestamp);
  EXPECT_EQ(const_chunk.ColumnAt(1).Type(), ValueType::kDatetime);
  EXPECT_EQ(const_chunk.ColumnAt(2).Type(), ValueType::kTime);
  EXPECT_EQ(const_chunk.ColumnAt(4).Type(), ValueType::kInterval);
  EXPECT_FALSE(const_chunk.ColumnAt(4).IsHeterogeneous());
  EXPECT_TRUE(const_chunk.RowAt(0)[4].IsInterval());
  EXPECT_EQ(const_chunk.RowAt(0)[5].type, ValueType::kVarChar);
  EXPECT_EQ(const_chunk.RowAt(0)[5], iv_text);

  DataChunk val_chunk;
  ValuesExecutor val_exec(rows);
  ASSERT_EQ(val_exec.NextBatch(&val_chunk), 4U);
  EXPECT_EQ(val_chunk.ColumnAt(4).Type(), ValueType::kInterval);
  EXPECT_FALSE(val_chunk.ColumnAt(4).IsHeterogeneous());
  EXPECT_EQ(val_chunk.RowAt(0)[5].type, ValueType::kVarChar);
  EXPECT_EQ(val_chunk.RowAt(0)[5], iv_text);

  const Schema schema(
      "nt", {Column("ts", ValueType::kTimestamp),
             Column("dt", ValueType::kDatetime), Column("t1", ValueType::kTime),
             Column("t2", ValueType::kTime), Column("iv", ValueType::kInterval),
             Column("iv_text", ValueType::kVarChar)});

  Selection sel_time_const(
      BinaryExpressionExp(ColumnValueExp("t1"),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(tm_mid)),
      schema, std::make_shared<ValuesExecutor>(rows));
  DataChunk sel_out;
  ASSERT_EQ(sel_time_const.NextBatch(&sel_out), 2U);
  EXPECT_EQ(sel_time_const.GetStatus(), Status::kSuccess);
  EXPECT_EQ(sel_out.RowAt(0)[2], tm_mid);
  EXPECT_EQ(sel_out.RowAt(1)[2], tm_max);

  Selection sel_time_col(
      BinaryExpressionExp(ColumnValueExp("t1"), BinaryOperation::kLessThan,
                          ColumnValueExp("t2")),
      schema, std::make_shared<ValuesExecutor>(rows));
  DataChunk sel_col_out;
  ASSERT_EQ(sel_time_col.NextBatch(&sel_col_out), 1U);
  EXPECT_EQ(sel_time_col.GetStatus(), Status::kSuccess);
  EXPECT_EQ(sel_col_out.RowAt(0)[2], tm_min);

  Selection sel_ts(
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kLessThan,
                          ConstantValueExp(ts_zero)),
      schema, std::make_shared<ValuesExecutor>(rows));
  DataChunk sel_ts_out;
  ASSERT_EQ(sel_ts.NextBatch(&sel_ts_out), 1U);
  EXPECT_EQ(sel_ts.GetStatus(), Status::kSuccess);
  EXPECT_EQ(sel_ts_out.RowAt(0)[0], ts_pre);

  // Repeated subexpressions with same seconds and distinct nanos must not
  // collide under Projection CSE; native kInterval columns stay safe.
  const Expression eq_zero =
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kEquals,
                          ConstantValueExp(ts_zero));
  const Expression eq_one = BinaryExpressionExp(
      ColumnValueExp("ts"), BinaryOperation::kEquals, ConstantValueExp(ts_one));
  const Expression eq_tm = BinaryExpressionExp(
      ColumnValueExp("t1"), BinaryOperation::kEquals, ConstantValueExp(tm_max));
  const Expression eq_dt = BinaryExpressionExp(
      ColumnValueExp("dt"), BinaryOperation::kEquals, ConstantValueExp(dt_pre));
  const Expression eq_iv = BinaryExpressionExp(
      ColumnValueExp("iv"), BinaryOperation::kEquals, ConstantValueExp(iv_neg));
  Projection proj(
      {NamedExpression("z1", eq_zero), NamedExpression("z2", eq_zero),
       NamedExpression("o1", eq_one), NamedExpression("t1_eq", eq_tm),
       NamedExpression("t2_eq", eq_tm), NamedExpression("d1_eq", eq_dt),
       NamedExpression("d2_eq", eq_dt), NamedExpression("i1_eq", eq_iv),
       NamedExpression("i2_eq", eq_iv)},
      schema, std::make_shared<ValuesExecutor>(rows));
  DataChunk proj_out;
  ASSERT_EQ(proj.NextBatch(&proj_out), 4U);
  EXPECT_EQ(proj.GetStatus(), Status::kSuccess);
  EXPECT_EQ(proj_out.RowAt(1)[0], Value(int64_t{1}));
  EXPECT_EQ(proj_out.RowAt(1)[1], Value(int64_t{1}));
  EXPECT_EQ(proj_out.RowAt(1)[2], Value(int64_t{0}));
  EXPECT_EQ(proj_out.RowAt(2)[0], Value(int64_t{0}));
  EXPECT_EQ(proj_out.RowAt(2)[2], Value(int64_t{1}));
  EXPECT_EQ(proj_out.RowAt(2)[3], Value(int64_t{1}));
  EXPECT_EQ(proj_out.RowAt(0)[5], Value(int64_t{1}));
  EXPECT_EQ(proj_out.RowAt(0)[7], Value(int64_t{1}));
  EXPECT_EQ(proj_out.RowAt(1)[8], Value(int64_t{0}));
  EXPECT_TRUE(proj_out.RowAt(3)[0].IsNull());
  EXPECT_TRUE(proj_out.RowAt(3)[7].IsNull());
}

TEST(ExecNativeTemporalTest, ForeignKeyScansLookupJoinAndDml) {
  const Value ts0 = Value::Timestamp({-1, 0, 0});
  const Value ts1 = Value::Timestamp({-1, 999'999'999, 0});
  const Value ts2 = Value::Timestamp({10, 0, 0});
  const Value dt0 = Value::Datetime({-1, 0, 0});
  const Value dt1 = Value::Datetime({-1, 999'999'999, 0});
  const Value tm0 = Value::TimeFromNanos(kTimeMinNanos);
  const Value tm1 = Value::TimeFromNanos(1'000'000'000LL);
  const Value tm2 = Value::TimeFromNanos(kTimeMaxNanos);
  const Value iv0 = Value::Interval({-1, 2, -3});
  const Value iv1 = Value::Interval({0, 1, 0});
  const Value iv_text("0-0 1 0:0:0");

  const std::unordered_set<std::string> fk_keys{
      ForeignKeyString(ts0),    ForeignKeyString(ts1), ForeignKeyString(dt0),
      ForeignKeyString(dt1),    ForeignKeyString(tm0), ForeignKeyString(tm1),
      ForeignKeyString(tm2),    ForeignKeyString(iv0), ForeignKeyString(iv1),
      ForeignKeyString(iv_text)};
  EXPECT_EQ(fk_keys.size(), 10U);

  const std::string db_name = "exec_nt_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const Schema t_schema(
      "nt_tbl",
      {Column("id", ValueType::kInt64), Column("ts", ValueType::kTimestamp),
       Column("dt", ValueType::kDatetime), Column("tm", ValueType::kTime),
       Column("iv", ValueType::kInterval)});
  {
    TransactionContext setup = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(setup, t_schema));
    ASSERT_SUCCESS(
        tbl.Insert(setup.txn_, Row({Value(int64_t{1}), ts0, dt0, tm0, Value()}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(setup.txn_, Row({Value(int64_t{2}), ts1, dt1, tm1, Value()}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(setup.txn_, Row({Value(int64_t{3}), ts2, dt1, tm2, Value()}))
            .GetStatus());
    ASSERT_SUCCESS(tbl.Insert(setup.txn_, Row({Value(int64_t{4}), Value(),
                                               Value(), Value(), Value()}))
                       .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        setup, "nt_tbl", IndexSchema("idx_ts", {1}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(
        db->CreateIndex(setup, "nt_tbl",
                        IndexSchema("idx_dt", {2}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        setup, "nt_tbl", IndexSchema("idx_tm", {3}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(
        db->CreateIndex(setup, "nt_tbl",
                        IndexSchema("idx_iv", {4}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(setup.txn_.PreCommit());
  }

  auto drain = [](ExecutorBase& ex) {
    std::vector<Row> out;
    DataChunk chunk;
    while (ex.NextBatch(&chunk) > 0) {
      for (size_t i = 0; i < chunk.Size(); ++i) {
        out.push_back(chunk.RowAt(i));
      }
      chunk.Reset();
    }
    return out;
  };

  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "nt_tbl"));

  // Index-backed FK lookups for kTimestamp/kDatetime/kTime; materialized for
  // kInterval.
  for (const auto& [col, hit, miss] :
       std::vector<std::tuple<size_t, Value, Value>>{
           {1, ts1, Value::Timestamp({99, 0, 0})},
           {2, dt0, Value::Datetime({99, 0, 0})},
           {3, tm2, Value::TimeFromNanos(42)}}) {
    ASSIGN_OR_ASSERT_FAIL(
        ForeignKeyCounts, fk,
        BuildForeignKeyLookup(tbl, ctx.txn_, col, /*allow_index_lookup=*/true));
    EXPECT_TRUE(fk.IndexBacked());
    ASSIGN_OR_ASSERT_FAIL(bool, has_hit, fk.Contains(hit));
    ASSIGN_OR_ASSERT_FAIL(bool, has_miss, fk.Contains(miss));
    ASSIGN_OR_ASSERT_FAIL(bool, has_null, fk.Contains(Value()));
    EXPECT_TRUE(has_hit);
    EXPECT_FALSE(has_miss);
    EXPECT_FALSE(has_null);
  }
  ASSIGN_OR_ASSERT_FAIL(
      ForeignKeyCounts, fk_iv,
      BuildForeignKeyLookup(tbl, ctx.txn_, 4, /*allow_index_lookup=*/true));
  EXPECT_FALSE(fk_iv.IndexBacked());
  ASSERT_SUCCESS(fk_iv.IncrementKey(iv0));
  ASSERT_SUCCESS(fk_iv.IncrementKey(iv1));
  ASSIGN_OR_ASSERT_FAIL(bool, has_iv0, fk_iv.Contains(iv0));
  ASSIGN_OR_ASSERT_FAIL(bool, has_iv_text, fk_iv.Contains(iv_text));
  ASSIGN_OR_ASSERT_FAIL(bool, has_iv_miss,
                        fk_iv.Contains(Value::Interval({9, 0, 0})));
  EXPECT_TRUE(has_iv0);
  EXPECT_FALSE(has_iv_text);
  EXPECT_FALSE(has_iv_miss);
  ASSERT_SUCCESS(fk_iv.DecrementKey(iv0));
  ASSIGN_OR_ASSERT_FAIL(bool, has_iv0_after, fk_iv.Contains(iv0));
  EXPECT_FALSE(has_iv0_after);

  // FullScan reads all 4 native types cleanly.
  {
    FullScan fs(ctx.txn_, tbl);
    EXPECT_EQ(drain(fs).size(), 4U);
    EXPECT_EQ(fs.GetStatus(), Status::kSuccess);
  }

  // IndexScan on kTime with residual compare (must not drop rows via
  // TryPeekInteger) and with single-column + composite runtime filters.
  // Scope each reader so its IndexReadGuard releases before DML below.
  const Index& idx_ts = tbl.GetIndex(0);
  const Index& idx_tm = tbl.GetIndex(2);
  {
    const Expression tm_ge = BinaryExpressionExp(
        ColumnValueExp("tm"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(tm1));
    IndexScan is_pred(ctx.txn_, tbl, idx_tm, tm0, tm2, true, tm_ge, t_schema);
    const auto pred_rows = drain(is_pred);
    EXPECT_EQ(is_pred.GetStatus(), Status::kSuccess);
    ASSERT_EQ(pred_rows.size(), 2U);
    EXPECT_EQ(pred_rows[0][3], tm1);
    EXPECT_EQ(pred_rows[1][3], tm2);
  }

  auto rf_tm = RuntimeFilterBuilder::FromKeys({tm1.value.int_value});
  {
    IndexScan is_rf(ctx.txn_, tbl, idx_tm, tm0, tm2, true, nullptr, t_schema);
    ASSERT_TRUE(is_rf.AttachRuntimeFilter(rf_tm, 3, ValueType::kTime));
    EXPECT_FALSE(is_rf.AttachRuntimeFilter(rf_tm, 3, ValueType::kInt64));
    const auto rf_rows = drain(is_rf);
    ASSERT_EQ(rf_rows.size(), 1U);
    EXPECT_EQ(rf_rows[0][0], Value(int64_t{2}));
  }

  {
    std::string comp_key;
    AppendTupleKeyInt64(&comp_key, 3);
    AppendTupleKeyInt64(&comp_key, tm2.value.int_value);
    StringRuntimeFilterBuilder srf(/*case_insensitive=*/false);
    srf.Observe(comp_key);
    auto comp_rf = srf.Build();
    IndexScan is_crf(ctx.txn_, tbl, idx_tm, tm0, tm2, true, nullptr, t_schema);
    ASSERT_TRUE(is_crf.AttachCompositeRuntimeFilter(
        comp_rf, {0, 3}, {ValueType::kInt64, ValueType::kTime},
        {false, false}));
    const auto crf_rows = drain(is_crf);
    ASSERT_EQ(crf_rows.size(), 1U);
    EXPECT_EQ(crf_rows[0][0], Value(int64_t{3}));
  }

  // IndexOnlyScan on kTime with runtime filter and on kTimestamp.
  {
    IndexOnlyScan ios_tm(ctx.txn_, tbl, idx_tm, tm0, tm2, true, nullptr,
                         t_schema);
    ASSERT_TRUE(ios_tm.AttachRuntimeFilter(rf_tm, 0, ValueType::kTime));
    const auto ios_tm_rows = drain(ios_tm);
    ASSERT_EQ(ios_tm_rows.size(), 1U);
    EXPECT_EQ(ios_tm_rows[0][0], tm1);
  }

  {
    IndexOnlyScan ios_ts(ctx.txn_, tbl, idx_ts, ts0, ts2, true, nullptr,
                         t_schema);
    const auto ios_ts_rows = drain(ios_ts);
    ASSERT_EQ(ios_ts_rows.size(), 3U);
    EXPECT_EQ(ios_ts_rows[0][0], ts0);
    EXPECT_EQ(ios_ts_rows[1][0], ts1);
    EXPECT_EQ(ios_ts_rows[2][0], ts2);
  }

  // LookupJoin range probe on kTimestamp (pre-1970 negative seconds).
  {
    auto left_ts =
        std::make_shared<ValuesExecutor>(std::vector<Row>{Row({ts0, ts1})});
    LookupJoin lj(ctx.txn_, left_ts, {0}, tbl, idx_ts, {1},
                  /*range_position=*/0, BinaryOperation::kGreaterThanEquals,
                  /*second_range_column=*/1, BinaryOperation::kLessThanEquals);
    const auto lj_rows = drain(lj);
    EXPECT_EQ(lj.GetStatus(), Status::kSuccess);
    ASSERT_EQ(lj_rows.size(), 2U);
    EXPECT_EQ(lj_rows[0][3], ts0);
    EXPECT_EQ(lj_rows[1][3], ts1);
  }

  // Insert ON CONFLICT DO UPDATE on unique kTimestamp key (and invalid
  // kVarChar -> kInterval coercion), plus kTimestamp PK duplicate checks on
  // Insert and Update.
  OnConflictConfig oc;
  oc.action = OnConflictExecAction::kDoUpdate;
  oc.target_offsets = {1};
  oc.updates = {{0, ConstantValueExp(Value(int64_t{99}))},
                {3, ConstantValueExp(Value::TimeFromNanos(77))}};
  oc.eval_ctx = &ctx;
  Insert ins_oc(
      ctx.txn_, &tbl,
      std::make_shared<ValuesExecutor>(std::vector<Row>{Row(
          {Value(int64_t{99}), ts0, dt0, Value::TimeFromNanos(77), Value()})}),
      InsertExecutionMode::kDefault, /*enforce_primary_key=*/false, {}, -1, {},
      {}, oc);
  (void)drain(ins_oc);
  EXPECT_EQ(ins_oc.GetStatus(), Status::kSuccess);

  OnConflictConfig bad_oc = oc;
  bad_oc.updates = {{4, ConstantValueExp(Value("not-an-interval"))}};
  Insert ins_bad(
      ctx.txn_, &tbl,
      std::make_shared<ValuesExecutor>(std::vector<Row>{Row(
          {Value(int64_t{100}), ts0, dt0, Value::TimeFromNanos(78), Value()})}),
      InsertExecutionMode::kDefault, /*enforce_primary_key=*/false, {}, -1, {},
      {}, bad_oc);
  (void)drain(ins_bad);
  EXPECT_EQ(ins_bad.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(ins_bad.GetStatus().GetMessage().find(
                "invalid INTERVAL value for column iv"),
            std::string::npos)
      << ins_bad.GetStatus().GetMessage();

  const Schema ts_schema("ts_pk", {Column("k", ValueType::kTimestamp,
                                          Constraint(Constraint::kPrimaryKey)),
                                   Column("v", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, ts_tbl, db->CreateTable(ctx, ts_schema));
  Insert ins_ts1(
      ctx.txn_, &ts_tbl,
      std::make_shared<ValuesExecutor>(std::vector<Row>{
          Row({ts0, Value(int64_t{1})}), Row({ts1, Value(int64_t{2})})}),
      InsertExecutionMode::kDefault, /*enforce_primary_key=*/true, {}, -1);
  (void)drain(ins_ts1);
  ASSERT_EQ(ins_ts1.GetStatus(), Status::kSuccess);

  Insert ins_ts_dup(ctx.txn_, &ts_tbl,
                    std::make_shared<ValuesExecutor>(
                        std::vector<Row>{Row({ts0, Value(int64_t{3})})}),
                    InsertExecutionMode::kDefault, /*enforce_primary_key=*/true,
                    {}, -1);
  (void)drain(ins_ts_dup);
  EXPECT_NE(ins_ts_dup.GetStatus(), Status::kSuccess);

  auto upd_src = std::make_shared<Projection>(
      std::vector<NamedExpression>{NamedExpression("k", ConstantValueExp(ts0)),
                                   NamedExpression("v", ColumnValueExp("v"))},
      ts_schema, std::make_shared<FullScan>(ctx.txn_, ts_tbl));
  Update upd_dup(ctx.txn_, &ts_tbl, std::move(upd_src), -1,
                 /*enforce_primary_key=*/true);
  (void)drain(upd_dup);
  EXPECT_NE(upd_dup.GetStatus(), Status::kSuccess);
}

TEST(PipelineLoweringR7dTest,
     GroupByLimitWiresOutputLimitAndPreservesOverflow) {
  const std::string name = "r7d_lower_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t r = 0; r < 5; ++r) {
      for (int64_t k = 0; k < 10; ++k) {
        ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({Value(k), Value(k * 100 + r)}))
                           .GetStatus());
      }
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  const Schema ov_schema(
      "ov", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, ov_schema));
    for (int64_t k = 0; k < 9; ++k) {
      ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({Value(k), Value(k)})).GetStatus());
    }
    ASSERT_SUCCESS(
        tbl.Insert(w.txn_, Row({Value(int64_t{9}),
                                Value(std::numeric_limits<int64_t>::max())}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl.Insert(w.txn_, Row({Value(int64_t{9}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(reader, "t"));
  ASSIGN_OR_ASSERT_FAIL(Table, ov_tbl, db->GetTable(reader, "ov"));

  auto scan = std::make_shared<FullScanPlan>(tbl, TableStatistics(schema));
  AggregatePayload payload;
  payload.group_keys.emplace_back("k", ColumnValueExp("k"));
  payload.aggregates.emplace_back(
      "cnt", AggregateExpressionExp(AggregationType::kCount, Expression()));
  payload.aggregates.emplace_back(
      "mn", AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v")));
  payload.aggregates.emplace_back(
      "mx", AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v")));
  auto agg = std::make_shared<AggregationPlan>(scan, std::move(payload),
                                               AggregationStrategy::kHash);
  auto lim = std::make_shared<LimitPlan>(agg, /*limit=*/3, /*offset=*/0);
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(lim, reader, {}));
  bool found_agg_sink = false;
  for (const auto& st : graph.stages) {
    if (dynamic_cast<const OocGroupAggSink*>(st.sink.get()) != nullptr) {
      found_agg_sink = true;
    }
  }
  EXPECT_TRUE(found_agg_sink);
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(lim, reader, {}));
  std::vector<Row> rows;
  Row row;
  while (exec->Next(&row, nullptr)) {
    rows.push_back(row);
    row = Row();
  }
  ASSERT_SUCCESS(exec->GetStatus());
  ASSERT_EQ(rows.size(), 3U);
  for (const Row& r : rows) {
    const int64_t k = r[0].value.int_value;
    EXPECT_GE(k, 0);
    EXPECT_LT(k, 10);
    EXPECT_EQ(r[1].value.int_value, 5);
    EXPECT_EQ(r[2].value.int_value, k * 100);
    EXPECT_EQ(r[3].value.int_value, k * 100 + 4);
  }

  auto ov_scan =
      std::make_shared<FullScanPlan>(ov_tbl, TableStatistics(ov_schema));
  AggregatePayload ov_payload;
  ov_payload.group_keys.emplace_back("k", ColumnValueExp("k"));
  ov_payload.aggregates.emplace_back(
      "s", AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")));
  auto ov_agg = std::make_shared<AggregationPlan>(
      ov_scan, std::move(ov_payload), AggregationStrategy::kHash);
  auto ov_lim = std::make_shared<LimitPlan>(ov_agg, /*limit=*/3, /*offset=*/0);
  ASSIGN_OR_ASSERT_FAIL(Executor, ov_exec,
                        PipelineLowering::LowerToExecutor(ov_lim, reader, {}));
  while (ov_exec->Next(&row, nullptr)) {
    row = Row();
  }
  EXPECT_NE(ov_exec->GetStatus(), Status::kSuccess);

  auto hv_scan = std::make_shared<FullScanPlan>(tbl, TableStatistics(schema));
  AggregatePayload hv_payload;
  hv_payload.group_keys.emplace_back("k", ColumnValueExp("k"));
  hv_payload.aggregates.emplace_back(
      "cnt", AggregateExpressionExp(AggregationType::kCount, Expression()));
  hv_payload.having =
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5})));
  auto hv_agg = std::make_shared<AggregationPlan>(
      hv_scan, std::move(hv_payload), AggregationStrategy::kHash);
  auto hv_lim = std::make_shared<LimitPlan>(hv_agg, /*limit=*/3, /*offset=*/0);
  ASSIGN_OR_ASSERT_FAIL(Executor, hv_exec,
                        PipelineLowering::LowerToExecutor(hv_lim, reader, {}));
  std::vector<Row> hv_rows;
  while (hv_exec->Next(&row, nullptr)) {
    hv_rows.push_back(row);
    row = Row();
  }
  ASSERT_SUCCESS(hv_exec->GetStatus());
  ASSERT_EQ(hv_rows.size(), 3U);
  for (const Row& r : hv_rows) {
    EXPECT_GT(r[0].value.int_value, 5);
    EXPECT_EQ(r[1].value.int_value, 5);
  }
  ASSERT_SUCCESS(reader.Abort());
}

TEST(ProjectOpTileCallTest,
     ResidualBuiltinsExecuteWithSelectionNullsAndInactiveErrorSuppression) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("s", ValueType::kVarChar),
            Column("d", ValueType::kDate), Column("origin", ValueType::kDate),
            Column("a", ValueType::kArray)});
  const std::vector<Row> rows{
      Row({Value(int64_t{10}), Value("{\"k\":1}"), Value::DateFromDays(20'000),
           Value::DateFromDays(19'999),
           Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64")}),
      Row({Value(int64_t{-1}), Value("boom"), Value::DateFromDays(20'001),
           Value::DateFromDays(19'999), Value::Array({}, "INT64")}),
      Row({Value(int64_t{20}), Value(), Value(), Value::DateFromDays(19'999),
           Value()}),
  };
  const auto x = ColumnValueExp("x");
  const auto s = ColumnValueExp("s");
  const auto d = ColumnValueExp("d");
  const auto origin = ColumnValueExp("origin");
  const auto a = ColumnValueExp("a");
  const std::vector<NamedExpression> exprs{
      {"d_add",
       FunctionCallExp("date_add",
                       {d, std::make_shared<IntervalExpression>(3, "day")})},
      {"d_bucket",
       FunctionCallExp(
           "date_bucket",
           {d, std::make_shared<IntervalExpression>(7, "day"), origin})},
      {"wk_mon", FunctionCallExp("extract_week(monday)", {d})},
      {"pj", FunctionCallExp("parse_json", {s})},
      {"alen", FunctionCallExp("array_length", {a})},
      {"sha", FunctionCallExp("sha256", {s})},
      {"u64", FunctionCallExp("bit_cast_to_uint64", {x})},
      {"err_inactive", FunctionCallExp("error", {s})},
      {"x_plus_1", BinaryExpressionExp(x, BinaryOperation::kAdd,
                                       ConstantValueExp(Value(int64_t{1})))},
  };
  const TableStatistics stats(schema);
  auto vals = std::make_shared<ValuesPlan>(schema, rows);
  auto sel = std::make_shared<SelectionPlan>(
      vals,
      BinaryExpressionExp(x, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      stats);
  auto name = "tilecall_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  auto reader = db->BeginReadOnlyContext();
  PipelineLoweringOptions opts;
  opts.capture_explain = true;

  // Test non-error residual builtins + mixed arithmetic + selection mask.
  std::vector<NamedExpression> ok_exprs(exprs.begin(), exprs.end());
  ok_exprs.erase(ok_exprs.begin() + 7);
  auto ok_proj = std::make_shared<ProjectionPlan>(sel, ok_exprs);
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(ok_proj, reader, opts));
  std::ostringstream explain;
  ASSERT_FALSE(graph.stages.empty());
  for (const auto& op : graph.stages.back().operators) {
    op->DumpExplain(explain, 0);
  }
  EXPECT_NE(explain.str().find("lamb_tile_calls=7"), std::string::npos)
      << explain.str();
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(ok_proj, reader, {}));
  std::vector<Row> actual;
  Row row;
  while (exec->Next(&row, nullptr)) {
    actual.push_back(row);
    row = Row();
  }
  ASSERT_SUCCESS(exec->GetStatus());
  ASSERT_EQ(actual.size(), 2U);
  for (size_t ri = 0; ri < 2; ++ri) {
    const Row& src = rows[ri == 0 ? 0 : 2];
    for (size_t ci = 0; ci < ok_exprs.size(); ++ci) {
      ASSIGN_OR_ASSERT_FAIL(Value, expected,
                            ok_exprs[ci].expression->TryEvaluate(src, schema));
      EXPECT_EQ(actual[ri][ci], expected) << "row=" << ri << " col=" << ci;
    }
  }

  // Row 1 ("boom") is filtered out by x > 0 so row 0's error fires first.
  std::vector<NamedExpression> err_exprs{{"ev", FunctionCallExp("error", {s})}};
  auto err_proj = std::make_shared<ProjectionPlan>(sel, err_exprs);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, err_ok_exec,
      PipelineLowering::LowerToExecutor(err_proj, reader, {}));
  std::vector<Row> err_rows;
  while (err_ok_exec->Next(&row, nullptr)) {
    err_rows.push_back(row);
    row = Row();
  }
  EXPECT_NE(err_ok_exec->GetStatus(), Status::kSuccess);
  EXPECT_NE(err_ok_exec->GetStatus().GetMessage().find("{\"k\":1}"),
            std::string::npos)
      << err_ok_exec->GetStatus().GetMessage();
  // When all rows (including "boom") are filtered out, ERROR() never fires.
  auto empty_sel = std::make_shared<SelectionPlan>(
      vals,
      BinaryExpressionExp(x, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{999}))),
      stats);
  auto empty_err_proj = std::make_shared<ProjectionPlan>(empty_sel, err_exprs);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, empty_exec,
      PipelineLowering::LowerToExecutor(empty_err_proj, reader, {}));
  std::vector<Row> empty_rows;
  while (empty_exec->Next(&row, nullptr)) {
    empty_rows.push_back(row);
    row = Row();
  }
  ASSERT_SUCCESS(empty_exec->GetStatus());
  EXPECT_TRUE(empty_rows.empty());
  ASSERT_SUCCESS(reader.Abort());
}

TEST(ProjectOpTileCallTest,
     IntervalExpressionArgsPreserveCompositeAndZeroStep) {
  const Schema schema("gda_t", {Column("d1", ValueType::kDate),
                                Column("d2", ValueType::kDate)});
  const std::vector<Row> rows{
      Row({Value::DateFromDays(20'454), Value::DateFromDays(21'000)})};
  const auto vals = std::make_shared<ValuesPlan>(schema, rows);
  const auto d1 = ColumnValueExp("d1");
  const auto d2 = ColumnValueExp("d2");
  const auto name = "tilecall_iv_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  auto reader = db->BeginReadOnlyContext();

  const std::vector<NamedExpression> composite_exprs{
      {"arr", FunctionCallExp("generate_date_array",
                              {d1, d2,
                               std::make_shared<IntervalExpression>(
                                   0, "year to month", "1-2")})}};
  const auto composite_proj =
      std::make_shared<ProjectionPlan>(vals, composite_exprs);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, comp_exec,
      PipelineLowering::LowerToExecutor(composite_proj, reader, {}));
  std::vector<Row> out;
  Row row;
  while (comp_exec->Next(&row, nullptr)) {
    out.push_back(row);
    row = Row();
  }
  ASSERT_SUCCESS(comp_exec->GetStatus());
  ASSERT_EQ(out.size(), 1U);
  ASSIGN_OR_ASSERT_FAIL(
      Value, expected,
      composite_exprs[0].expression->TryEvaluate(rows[0], schema));
  EXPECT_EQ(out[0][0], expected);

  const std::vector<NamedExpression> zero_exprs{
      {"arr", FunctionCallExp(
                  "generate_date_array",
                  {d1, d2, std::make_shared<IntervalExpression>(0, "day")})}};
  const auto zero_proj = std::make_shared<ProjectionPlan>(vals, zero_exprs);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, zero_exec,
      PipelineLowering::LowerToExecutor(zero_proj, reader, {}));
  while (zero_exec->Next(&row, nullptr)) {
  }
  EXPECT_NE(zero_exec->GetStatus(), Status::kSuccess);
  EXPECT_NE(
      zero_exec->GetStatus().GetMessage().find("Sequence step cannot be 0"),
      std::string::npos)
      << zero_exec->GetStatus().GetMessage();

  ASSERT_SUCCESS(reader.Abort());
}

namespace {

std::shared_ptr<LSTableStore> CloneLSTableStore(const LSTableStore& src) {
  auto copy = std::make_shared<LSTableStore>();
  copy->layout_generation.store(
      src.layout_generation.load(std::memory_order_acquire),
      std::memory_order_release);
  copy->first_pid = src.first_pid;
  copy->uncommitted_owner_txn = src.uncommitted_owner_txn;
  copy->total_rows = src.total_rows;
  copy->is_block_lazy = false;
  copy->page_ids = src.page_ids;
  copy->column_offsets = src.column_offsets;
  copy->blocks = src.blocks;
  copy->dictionaries = src.dictionaries;
  copy->integer_columns = src.integer_columns;
  copy->integer_columns_view.resize(copy->integer_columns.size());
  for (size_t c = 0; c < copy->integer_columns.size(); ++c) {
    copy->integer_columns_view[c] = copy->integer_columns[c];
  }
  copy->layout_owner = src.layout_owner;
  copy->column_owners = src.column_owners;
  copy->loaded_columns = src.loaded_columns;
  copy->backing_mmap = src.backing_mmap;
  copy->memory_charge = src.memory_charge;
  copy->owned_column_stats = src.owned_column_stats;
  copy->serialized_column_stats = src.serialized_column_stats;
  for (auto& blk : copy->blocks) {
    for (size_t c = 0; c < blk.columns.size() && c < src.integer_columns.size();
         ++c) {
      const auto& old_col = src.integer_columns[c];
      const auto& old_span = blk.columns[c].int_cells;
      if (old_span.empty() || old_col.empty()) continue;
      const int64_t* base = old_col.data();
      const int64_t* end = base + old_col.size();
      if (old_span.data() >= base && old_span.data() + old_span.size() <= end) {
        const auto off = static_cast<size_t>(old_span.data() - base);
        blk.columns[c].int_cells = std::span<const int64_t>(
            copy->integer_columns[c].data() + off, old_span.size());
      }
    }
  }
  return copy;
}

std::vector<int64_t> RunScanCollectIds(
    Table* table, TransactionContext& reader, const Schema& schema,
    const Expression& predicate, ParallelTableScanSource* prebuilt = nullptr) {
  auto filter =
      relational_detail::CompileScanFilter({predicate}, schema, nullptr, false);
  PipelineContext ctx(&reader, QueryMemoryGrant{});
  std::unique_ptr<ParallelTableScanSource> owned;
  ParallelTableScanSource* scan = prebuilt;
  if (scan == nullptr) {
    owned = std::make_unique<ParallelTableScanSource>(table, schema);
    scan = owned.get();
  }
  scan->SetRowFilter({predicate}, std::move(filter), {});
  EXPECT_EQ(scan->Open(&ctx), Status::kSuccess);
  std::vector<int64_t> ids;
  DataChunk batch;
  for (;;) {
    auto more = pipeline_tile_test::TestNextChunk(*scan, &ctx, &batch, 1024);
    EXPECT_EQ(more.GetStatus(), Status::kSuccess) << more.GetStatus();
    if (more.GetStatus() != Status::kSuccess || !more.Value()) break;
    for (size_t i = 0; i < batch.Size(); ++i) {
      ids.push_back(batch.RowAt(i)[0].value.int_value);
    }
  }
  return ids;
}

}  // namespace

TEST(PaxCodecExecWireTest, IntPredicatesCoverConstRleForBpDict16AndOpDict) {
  using enum BinaryOperation;
  const std::string name = "pax_exec_int_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("x", ValueType::kInt64)});

  constexpr uint32_t kRows = 40;
  std::vector<int64_t> vals_const(kRows, 42);
  std::vector<int64_t> vals_rle(kRows, 0);
  std::vector<int64_t> vals_for(kRows, 0);
  std::vector<int64_t> vals_dict16(kRows, 0);
  std::vector<int64_t> vals_opdict(kRows, 0);
  std::vector<uint8_t> nulls(kRows, 0);
  for (uint32_t i = 0; i < kRows; ++i) {
    vals_rle[i] = static_cast<int64_t>((i / 8U) * 10U + 10U);
    vals_for[i] = 1000 + static_cast<int64_t>((i * 7U) % 50U);
    vals_dict16[i] = static_cast<int64_t>((i % 5U) * 100U) - 200;
    vals_opdict[i] = static_cast<int64_t>((i % 20U) * 11U) - 55;
    if (i % 9U == 0U) nulls[i] = 1U;
  }

  struct Case {
    const char* label;
    PaxChunk::Scheme scheme;
    std::vector<int64_t> values;
    pax_detail::EncodedCol enc;
    bool use_in_memory_block;
  };
  std::vector<Case> cases;
  cases.push_back({"kConst", PaxChunk::Scheme::kConst, vals_const,
                   pax_detail::EncConstI64(42), true});
  cases.push_back({"kRle", PaxChunk::Scheme::kRle, vals_rle,
                   pax_detail::EncRleI64(vals_rle), false});
  cases.push_back({"kForBp", PaxChunk::Scheme::kForBp, vals_for,
                   pax_detail::EncForBp(vals_for), false});
  cases.push_back({"kDict16", PaxChunk::Scheme::kDict, vals_dict16,
                   pax_detail::EncDictI64(vals_dict16), true});
  cases.push_back({"kOpDict20", PaxChunk::Scheme::kOpDict, vals_opdict,
                   pax_detail::EncOpDictI64(vals_opdict), false});

  for (const auto& c : cases) {
    ASSERT_EQ(c.enc.scheme, c.scheme) << c.label;
    {
      auto w = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(w, schema));
      for (uint32_t i = 0; i < kRows; ++i) {
        const Row row({Value(static_cast<int64_t>(i)),
                       nulls[i] ? Value() : Value(c.values[i])});
        ASSERT_SUCCESS(table.Insert(w.txn_, row).GetStatus());
      }
      ASSERT_SUCCESS(w.PreCommit());
    }

    auto r = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(r, "t"));
    const auto base =
        GetOrBuildLSTableStore(r.txn_, table, true, nullptr, false);
    ASSERT_NE(base, nullptr) << c.label;
    ASSERT_EQ(base->blocks.size(), 1U) << c.label;

    PaxNativeBlock pax_blk{.type = ValueType::kInt64,
                           .total_rows = kRows,
                           .subs = {{c.scheme, c.enc.param, kRows, c.enc.buf}}};
    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(pax_blk, &raw)) << c.label;

    auto mut = CloneLSTableStore(*base);
    LSTableColumnBlock& cb = mut->blocks[0].columns[1];
    cb.int_cells = {};
    cb.for_bytes = {};
    cb.for_width = 0;
    // Sentinel base guarantees a fallthrough to for_width==0 fails the test.
    cb.for_base = 999999;
    cb.dict = nullptr;
    cb.dict_codes = {};
    // Wide min/max keeps MatchesZoneMaps open while ensuring ScanPackedView
    // declines for_width==0 so EvalPaxIntSlice handles every predicate.
    cb.has_min_max = true;
    cb.min_int = -10000;
    cb.max_int = 10000;
    cb.has_null = true;
    cb.nulls = nulls;
    cb.nulls_view = {};
    cb.pax_scheme = c.scheme;
    if (c.use_in_memory_block) {
      cb.pax_native =
          std::make_shared<const PaxNativeBlock>(std::move(pax_blk));
      cb.pax_native_bytes = {};
    } else {
      cb.pax_native = nullptr;
      cb.pax_native_bytes = raw;
    }
    table.SetLSTableStore(mut);

    const std::vector<std::pair<BinaryOperation, int64_t>> preds{
        {kEquals, c.values[1]},      {kNotEquals, c.values[1]},
        {kLessThan, c.values[3]},    {kLessThanEquals, c.values[3]},
        {kGreaterThan, c.values[5]}, {kGreaterThanEquals, c.values[5]},
    };
    for (const auto& [op, rhs] : preds) {
      const auto pred = BinaryExpressionExp(ColumnValueExp("x"), op,
                                            ConstantValueExp(Value(rhs)));
      std::vector<int64_t> expected;
      for (uint32_t i = 0; i < kRows; ++i) {
        const Row row({Value(static_cast<int64_t>(i)),
                       nulls[i] ? Value() : Value(c.values[i])});
        ASSIGN_OR_ASSERT_FAIL(Value, keep, pred->TryEvaluate(row, schema));
        if (!keep.IsNull() && keep.Truthy()) expected.push_back(i);
      }

      const std::vector<int64_t> actual =
          RunScanCollectIds(&table, r, schema, pred);

      EXPECT_EQ(actual, expected)
          << c.label << " op=" << static_cast<int>(op) << " rhs=" << rhs;
    }

    ASSERT_SUCCESS(r.Abort());
    auto d = db->BeginContext();
    ASSERT_SUCCESS(db->DropTable(d, "t"));
    ASSERT_SUCCESS(d.PreCommit());
  }
}

TEST(PaxCodecExecWireTest, AlpDoublePredicateHandlesNegZeroNaNAndExceptions) {
  using enum BinaryOperation;
  const std::string name = "pax_exec_alp_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("x", ValueType::kDouble)});

  const double nan = std::numeric_limits<double>::quiet_NaN();
  const std::vector<double> vals{1.5,  2.5,   nan,    -0.0, 0.0,   999.25,
                                 1.5,  1e300, 2.5,    nan,  -3.25, 1.5,
                                 -0.0, 4.75,  999.25, 0.0};
  const std::vector<uint8_t> nulls{0, 0, 0, 0, 0, 0, 1, 0,
                                   0, 0, 0, 0, 0, 0, 0, 1};
  std::vector<uint64_t> bits(vals.size());
  for (size_t i = 0; i < vals.size(); ++i) {
    bits[i] = std::bit_cast<uint64_t>(vals[i]);
  }
  const auto enc = pax_detail::EncAlpF64(bits);
  ASSERT_EQ(enc.scheme, PaxChunk::Scheme::kAlp);
  PaxNativeBlock pax_blk{
      .type = ValueType::kDouble,
      .total_rows = static_cast<uint32_t>(vals.size()),
      .subs = {{PaxChunk::Scheme::kAlp, enc.param,
                static_cast<uint32_t>(vals.size()), enc.buf}}};
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(pax_blk, &raw));

  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(w, schema));
    for (size_t i = 0; i < vals.size(); ++i) {
      const Row row({Value(static_cast<int64_t>(i)),
                     nulls[i] ? Value() : Value(vals[i])});
      ASSERT_SUCCESS(table.Insert(w.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto r = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(r, "t"));
  const auto base = GetOrBuildLSTableStore(r.txn_, table, true, nullptr, false);
  ASSERT_NE(base, nullptr);
  auto mut = CloneLSTableStore(*base);
  LSTableColumnBlock& cb = mut->blocks[0].columns[1];
  cb.int_cells = {};
  cb.for_bytes = {};
  cb.for_width = 0;
  cb.has_min_max = false;
  cb.has_double_min_max = false;
  cb.has_null = true;
  cb.nulls = nulls;
  cb.nulls_view = {};
  cb.pax_scheme = PaxChunk::Scheme::kAlp;
  cb.pax_native = nullptr;
  cb.pax_native_bytes = raw;
  table.SetLSTableStore(mut);

  const std::vector<std::pair<BinaryOperation, double>> preds{
      {kEquals, 0.0},         {kNotEquals, 0.0},   {kLessThan, 2.5},
      {kLessThanEquals, 1.5}, {kGreaterThan, 2.5}, {kGreaterThanEquals, 999.25},
      {kEquals, 1e300},
  };
  for (const auto& [op, rhs] : preds) {
    const auto pred = BinaryExpressionExp(ColumnValueExp("x"), op,
                                          ConstantValueExp(Value(rhs)));
    std::vector<int64_t> expected;
    for (size_t i = 0; i < vals.size(); ++i) {
      const Row row({Value(static_cast<int64_t>(i)),
                     nulls[i] ? Value() : Value(vals[i])});
      ASSIGN_OR_ASSERT_FAIL(Value, keep, pred->TryEvaluate(row, schema));
      if (!keep.IsNull() && keep.Truthy()) expected.push_back(i);
    }

    const std::vector<int64_t> actual =
        RunScanCollectIds(&table, r, schema, pred);

    EXPECT_EQ(actual, expected)
        << "op=" << static_cast<int>(op) << " rhs=" << rhs;
  }

  ASSERT_SUCCESS(r.Abort());
}

TEST(PaxCodecExecWireTest,
     FsstEmptyOnlyPredicatePreservesNullAndSkipsNonEmpty) {
  using enum BinaryOperation;
  const std::string name = "pax_exec_fsst_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("s", ValueType::kVarChar)});

  std::vector<std::string> strs;
  std::vector<uint8_t> nulls;
  std::vector<uint8_t> vbytes;
  std::vector<uint32_t> vends;
  for (uint32_t i = 0; i < 128; ++i) {
    const bool is_null = (i % 11U == 0U);
    std::string s;
    if (!is_null && (i % 5U != 0U)) {
      s = "alpha_beta_gamma_delta_epsilon_prefix_" +
          std::to_string(i * 17U + 3U);
    }
    nulls.push_back(is_null ? 1U : 0U);
    strs.push_back(s);
    vbytes.insert(vbytes.end(), s.begin(), s.end());
    vends.push_back(static_cast<uint32_t>(vbytes.size()));
  }
  const PaxNativeBlock pax_blk = EncodePaxNativeVarcharBlock(
      vbytes, vends, nulls, static_cast<uint32_t>(strs.size()));
  bool saw_fsst = false;
  for (const auto& sub : pax_blk.subs) {
    if (sub.scheme == PaxChunk::Scheme::kFsst) saw_fsst = true;
  }
  ASSERT_TRUE(saw_fsst);
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(pax_blk, &raw));

  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(w, schema));
    for (size_t i = 0; i < strs.size(); ++i) {
      const Row row({Value(static_cast<int64_t>(i)),
                     nulls[i] ? Value() : Value(std::string(strs[i]))});
      ASSERT_SUCCESS(table.Insert(w.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto r = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(r, "t"));
  const auto base = GetOrBuildLSTableStore(r.txn_, table, true, nullptr, false);
  ASSERT_NE(base, nullptr);
  auto mut = CloneLSTableStore(*base);
  LSTableColumnBlock& cb = mut->blocks[0].columns[1];
  cb.dict = nullptr;
  cb.dict_codes = {};
  cb.varchar_bytes.clear();
  cb.varchar_ends.clear();
  cb.varchar_bytes_view = {};
  cb.varchar_ends_view = {};
  cb.has_null = true;
  cb.nulls = nulls;
  cb.nulls_view = {};
  cb.pax_scheme = PaxChunk::Scheme::kFsst;
  cb.pax_native = nullptr;
  cb.pax_native_bytes = raw;
  table.SetLSTableStore(mut);

  for (const auto& pred :
       {BinaryExpressionExp(ColumnValueExp("s"), kEquals,
                            ConstantValueExp(Value(std::string("")))),
        BinaryExpressionExp(ColumnValueExp("s"), kNotEquals,
                            ConstantValueExp(Value(std::string("")))),
        BinaryExpressionExp(ColumnValueExp("s"), kEquals,
                            ConstantValueExp(Value(std::string(
                                "alpha_beta_gamma_delta_epsilon_prefix_20")))),
        BinaryExpressionExp(ColumnValueExp("s"), kLike,
                            ConstantValueExp(Value(std::string("%gamma%"))))}) {
    std::vector<int64_t> expected;
    for (size_t i = 0; i < strs.size(); ++i) {
      const Row row({Value(static_cast<int64_t>(i)),
                     nulls[i] ? Value() : Value(std::string(strs[i]))});
      ASSIGN_OR_ASSERT_FAIL(Value, keep, pred->TryEvaluate(row, schema));
      if (!keep.IsNull() && keep.Truthy()) expected.push_back(i);
    }

    const std::vector<int64_t> actual =
        RunScanCollectIds(&table, r, schema, pred);

    EXPECT_EQ(actual, expected);
  }

  ASSERT_SUCCESS(r.Abort());
}

TEST(PaxCodecExecWireTest, C5AllVisibleSummaryPrunesNonNullBlockOnly) {
  const std::string name = "pax_exec_c5_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("x", ValueType::kInt64)});

  constexpr uint32_t kRows = 20;
  std::vector<int64_t> pax_vals(kRows);
  for (uint32_t i = 0; i < kRows; ++i) {
    pax_vals[i] = 100 + static_cast<int64_t>((i / 5U) * 5U);
  }
  const auto enc = pax_detail::EncRleI64(pax_vals);
  ASSERT_EQ(enc.scheme, PaxChunk::Scheme::kRle);
  PaxNativeBlock pax_blk{
      .type = ValueType::kInt64,
      .total_rows = kRows,
      .subs = {{PaxChunk::Scheme::kRle, enc.param, kRows, enc.buf}}};
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(pax_blk, &raw));

  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(w, schema));
    for (uint32_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(table
                         .Insert(w.txn_, Row({Value(static_cast<int64_t>(i)),
                                              Value(pax_vals[i])}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  std::vector<uint8_t> row_nulls(kRows, 0);
  row_nulls[1] = 1U;
  auto run_rf = [&](bool has_null,
                    bool inject_sentinel_5) -> std::pair<size_t, uint64_t> {
    auto r = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(r, "t"));
    const auto base =
        GetOrBuildLSTableStore(r.txn_, table, true, nullptr, false);
    EXPECT_NE(base, nullptr);
    auto mut = CloneLSTableStore(*base);
    LSTableColumnBlock& cb = mut->blocks[0].columns[1];
    std::vector<int64_t> sentinel_cells = pax_vals;
    if (inject_sentinel_5) {
      // Sentinel distinguishes block-level C5 pruning (0 rows) from safe
      // fallthrough to row-level evaluation (row with value 5 survives).
      sentinel_cells[0] = 5;
      mut->integer_columns.push_back(std::move(sentinel_cells));
      cb.int_cells = mut->integer_columns.back();
    } else {
      cb.int_cells = {};
      cb.for_bytes = {};
      cb.for_width = 0;
    }
    cb.has_min_max = false;
    cb.has_null = has_null;
    if (has_null) {
      cb.nulls = row_nulls;
      cb.nulls_view = {};
    } else {
      cb.nulls.clear();
      cb.nulls_view = {};
    }
    cb.is_unsigned = false;
    cb.pax_scheme = PaxChunk::Scheme::kRle;
    cb.pax_native = nullptr;
    cb.pax_native_bytes = raw;
    table.SetLSTableStore(mut);

    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    parts.push_back(std::make_unique<MinMaxRuntimeFilter>(1, 10, 10));
    auto rf = std::make_shared<RuntimeFilterGroup>(std::move(parts));

    PipelineContext ctx(&r, QueryMemoryGrant{});
    ParallelTableScanSource scan(&table, schema);
    EXPECT_TRUE(scan.AttachRuntimeFilter(rf, 1, ValueType::kInt64));
    EXPECT_EQ(scan.Open(&ctx), Status::kSuccess);
    size_t rows_out = 0;
    DataChunk batch;
    for (;;) {
      auto more = pipeline_tile_test::TestNextChunk(scan, &ctx, &batch, 1024);
      EXPECT_EQ(more.GetStatus(), Status::kSuccess) << more.GetStatus();
      if (more.GetStatus() != Status::kSuccess || !more.Value()) break;
      rows_out += batch.Size();
    }
    EXPECT_EQ(r.Abort(), Status::kSuccess);
    return {rows_out, rf->RejectedRows()};
  };

  // Positive case: clean non-null signed AllVisible block is pruned via C5
  // even when int_cells contains sentinel 5.
  const auto [pruned_rows, pruned_rejected] = run_rf(false, true);
  EXPECT_EQ(pruned_rows, 0U);
  EXPECT_EQ(pruned_rejected, kRows);

  // Positive case with empty int_cells (pure pax_native_bytes).
  const auto [pure_rows, pure_rejected] = run_rf(false, false);
  EXPECT_EQ(pure_rows, 0U);
  EXPECT_EQ(pure_rejected, kRows);

  // Negative guard: has_null must NOT prune via C5.
  const auto [null_rows, null_rejected] = run_rf(true, true);
  EXPECT_EQ(null_rows, 1U);
  EXPECT_EQ(null_rejected, kRows - 1U);

  // TopK fence cases: non-null prunes; has_null with nulls_first does not.
  for (const bool has_null : {false, true}) {
    auto r = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(r, "t"));
    const auto base =
        GetOrBuildLSTableStore(r.txn_, table, true, nullptr, false);
    ASSERT_NE(base, nullptr);
    auto mut = CloneLSTableStore(*base);
    LSTableColumnBlock& cb = mut->blocks[0].columns[1];
    std::vector<int64_t> sentinel_cells = pax_vals;
    sentinel_cells[0] = 40;
    mut->integer_columns.push_back(std::move(sentinel_cells));
    cb.int_cells = mut->integer_columns.back();
    cb.has_min_max = false;
    cb.has_null = has_null;
    if (has_null) {
      cb.nulls = row_nulls;
      cb.nulls_view = {};
    } else {
      cb.nulls.clear();
      cb.nulls_view = {};
    }
    cb.is_unsigned = false;
    cb.pax_scheme = PaxChunk::Scheme::kRle;
    cb.pax_native = nullptr;
    cb.pax_native_bytes = raw;
    table.SetLSTableStore(mut);

    std::vector<OocSortKey> keys{
        {.column_index = 1, .ascending = true, .nulls_first = true}};
    auto fence = std::make_shared<SharedTopKFence>(keys, 1, 1, false);
    fence->MaybeTighten(Row({Value(int64_t{0}), Value(int64_t{50})}));
    PipelineContext ctx(&r, QueryMemoryGrant{});
    ParallelTableScanSource scan(&table, schema);
    scan.SetTopKFence(fence, 1, true, true, ValueType::kInt64);
    ASSERT_SUCCESS(scan.Open(&ctx));
    size_t rows_out = 0;
    DataChunk batch;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(
          bool, more,
          pipeline_tile_test::TestNextChunk(scan, &ctx, &batch, 1024));
      if (!more) break;
      rows_out += batch.Size();
    }
    EXPECT_EQ(rows_out, has_null ? 2U : 0U) << "has_null=" << has_null;
    ASSERT_SUCCESS(r.Abort());
  }
}

TEST(ExtendedRuntimeFilterTest, DoubleCanonicalNegZeroNaNAndRejectsMinMax) {
  const std::string name = "ext_rf_dbl_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("d", ValueType::kDouble)});

  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double pos_inf = std::numeric_limits<double>::infinity();
  const double neg_inf = -pos_inf;
  const std::vector<Value> vals{Value(0.0),  Value(-0.0),    Value(1.5),
                                Value(-2.5), Value(pos_inf), Value(neg_inf),
                                Value(nan),  Value(),        Value(3.25)};
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(w, schema));
    for (size_t i = 0; i < vals.size(); ++i) {
      ASSERT_SUCCESS(
          table.Insert(w.txn_, Row({Value(static_cast<int64_t>(i)), vals[i]}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto r = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(r, "t"));

  // MinMax / string filters must be rejected on kDouble.
  {
    std::vector<std::unique_ptr<RuntimeFilter>> mm_parts;
    mm_parts.push_back(std::make_unique<MinMaxRuntimeFilter>(0, 100, 2));
    auto mm = std::make_shared<RuntimeFilterGroup>(std::move(mm_parts));
    ParallelTableScanSource scan(&table, schema);
    EXPECT_FALSE(scan.AttachRuntimeFilter(mm, 1, ValueType::kDouble));

    StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
    sb.Observe("0");
    auto sf = sb.Build();
    ASSERT_NE(sf, nullptr);
    EXPECT_FALSE(scan.AttachRuntimeFilter(sf, 1, ValueType::kDouble));
  }

  // BlockedBloom built with HashDoubleKey(+0.0, -2.5, +Inf) must keep -0.0
  // (canonical +0.0 == -0.0), NaN (zero false negatives), and drop NULL/misses.
  auto bb = BlockedBloomRuntimeFilter::CreateBudgeted(4096, 4096, nullptr,
                                                      /*split_block=*/true);
  ASSERT_NE(bb, nullptr);
  for (const double k : {0.0, -2.5, pos_inf}) {
    const auto h = BlockedBloomRuntimeFilter::HashDoubleKey(k);
    ASSERT_TRUE(h.has_value());
    bb->InsertHash(*h);
  }
  ASSERT_TRUE(
      bb->FinalizeOrDisable(BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr));
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::move(bb));
  auto rf = std::make_shared<RuntimeFilterGroup>(std::move(parts));

  PipelineContext ctx(&r, QueryMemoryGrant{});
  ParallelTableScanSource scan(&table, schema);
  ASSERT_TRUE(scan.AttachRuntimeFilter(rf, 1, ValueType::kDouble));
  ASSERT_SUCCESS(scan.Open(&ctx));
  std::vector<int64_t> actual;
  DataChunk batch;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(
        bool, more,
        pipeline_tile_test::TestNextChunk(scan, &ctx, &batch, 1024));
    if (!more) break;
    for (size_t i = 0; i < batch.Size(); ++i) {
      actual.push_back(batch.RowAt(i)[0].value.int_value);
    }
  }
  EXPECT_EQ(actual, (std::vector<int64_t>{0, 1, 3, 4, 6}));
  EXPECT_EQ(rf->RejectedRows(), 4U);

  // RejectsAll must emit 0 rows on kDouble.
  std::vector<std::unique_ptr<RuntimeFilter>> empty_parts;
  empty_parts.push_back(std::make_unique<RejectAllRuntimeFilter>());
  auto empty_rf = std::make_shared<RuntimeFilterGroup>(std::move(empty_parts));
  ParallelTableScanSource empty_scan(&table, schema);
  ASSERT_TRUE(empty_scan.AttachRuntimeFilter(empty_rf, 1, ValueType::kDouble));
  ASSERT_SUCCESS(empty_scan.Open(&ctx));
  size_t empty_rows = 0;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(
        bool, more,
        pipeline_tile_test::TestNextChunk(empty_scan, &ctx, &batch, 1024));
    if (!more) break;
    empty_rows += batch.Size();
  }
  EXPECT_EQ(empty_rows, 0U);
  ASSERT_SUCCESS(r.Abort());
}

TEST(ExtendedRuntimeFilterTest,
     BytesAndTemporalTypesPreserveExactMatchAndNulls) {
  const std::string name = "ext_rf_bt_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t",
      {Column("id", ValueType::kInt64), Column("b", ValueType::kBytes),
       Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval)});

  const std::string b0("a\0b", 3);
  const std::string b1("a\0c", 3);
  const std::string b2("AbC", 3);
  const std::string b3("abc", 3);
  const Value ts0 = Value::Timestamp({100, 5, 0});
  const Value ts1 = Value::Timestamp({200, 9, 0});
  const Value dt0 = Value::Datetime({300, 1, 0});
  const Value dt1 = Value::Datetime({400, 2, 0});
  const Value tm0 = Value::TimeFromNanos(1'000'000);
  const Value tm1 = Value::TimeFromNanos(9'000'000);
  const Value iv0 = Value::Interval({1, 2, 3});
  const Value iv1 = Value::Interval({4, 5, 6});

  const std::vector<Row> rows{
      Row({Value(int64_t{0}), Value::Bytes(b0), ts0, dt0, tm0, iv0}),
      Row({Value(int64_t{1}), Value::Bytes(b1), ts1, dt1, tm1, iv1}),
      Row({Value(int64_t{2}), Value::Bytes(b2), ts0, dt1, tm0, iv1}),
      Row({Value(int64_t{3}), Value::Bytes(b3), ts1, dt0, tm1, iv0}),
      Row({Value(int64_t{4}), Value(), Value(), Value(), Value(), Value()})};
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(w, schema));
    for (const Row& row : rows) {
      ASSERT_SUCCESS(table.Insert(w.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto r = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(r, "t"));

  // Case-insensitive string filters must be rejected on BYTES & temporal types.
  {
    StringRuntimeFilterBuilder ci_sb(/*case_insensitive=*/true);
    ci_sb.Observe(b2);
    auto ci_rf = ci_sb.Build();
    ASSERT_NE(ci_rf, nullptr);
    ParallelTableScanSource scan(&table, schema);
    EXPECT_FALSE(scan.AttachRuntimeFilter(ci_rf, 1, ValueType::kBytes));
    EXPECT_FALSE(scan.AttachRuntimeFilter(ci_rf, 2, ValueType::kTimestamp));
    EXPECT_FALSE(scan.AttachRuntimeFilter(ci_rf, 3, ValueType::kDatetime));
    EXPECT_FALSE(scan.AttachRuntimeFilter(ci_rf, 5, ValueType::kInterval));
  }

  auto run_col_rf = [&](slot_t col, ValueType vt,
                        const std::shared_ptr<const RuntimeFilterGroup>& rf)
      -> std::vector<int64_t> {
    PipelineContext ctx(&r, QueryMemoryGrant{});
    ParallelTableScanSource scan(&table, schema);
    EXPECT_TRUE(scan.AttachRuntimeFilter(rf, col, vt))
        << "col=" << col << " vt=" << static_cast<int>(vt);
    EXPECT_EQ(scan.Open(&ctx), Status::kSuccess);
    std::vector<int64_t> ids;
    DataChunk batch;
    for (;;) {
      auto more = pipeline_tile_test::TestNextChunk(scan, &ctx, &batch, 1024);
      EXPECT_EQ(more.GetStatus(), Status::kSuccess) << more.GetStatus();
      if (more.GetStatus() != Status::kSuccess || !more.Value()) break;
      for (size_t i = 0; i < batch.Size(); ++i) {
        ids.push_back(batch.RowAt(i)[0].value.int_value);
      }
    }
    return ids;
  };

  StringRuntimeFilterBuilder b_sb(/*case_insensitive=*/false);
  b_sb.Observe(b0);
  b_sb.Observe(b2);
  EXPECT_EQ(run_col_rf(1, ValueType::kBytes, b_sb.Build()),
            (std::vector<int64_t>{0, 2}));

  StringRuntimeFilterBuilder ts_sb(/*case_insensitive=*/false);
  ts_sb.Observe(ts0.EncodeMemcomparableFormat());
  EXPECT_EQ(run_col_rf(2, ValueType::kTimestamp, ts_sb.Build()),
            (std::vector<int64_t>{0, 2}));

  StringRuntimeFilterBuilder dt_sb(/*case_insensitive=*/false);
  dt_sb.Observe(dt0.EncodeMemcomparableFormat());
  EXPECT_EQ(run_col_rf(3, ValueType::kDatetime, dt_sb.Build()),
            (std::vector<int64_t>{0, 3}));

  RuntimeFilterBuilder tm_b;
  tm_b.Observe(tm0.value.int_value);
  EXPECT_EQ(run_col_rf(4, ValueType::kTime, tm_b.Build()),
            (std::vector<int64_t>{0, 2}));

  StringRuntimeFilterBuilder iv_sb(/*case_insensitive=*/false);
  iv_sb.Observe(iv0.EncodeMemcomparableFormat());
  EXPECT_EQ(run_col_rf(5, ValueType::kInterval, iv_sb.Build()),
            (std::vector<int64_t>{0, 3}));

  // RejectsAll must emit 0 rows on BYTES and TIMESTAMP.
  std::vector<std::unique_ptr<RuntimeFilter>> empty_parts;
  empty_parts.push_back(std::make_unique<RejectAllRuntimeFilter>());
  auto empty_rf = std::make_shared<RuntimeFilterGroup>(std::move(empty_parts));
  EXPECT_EQ(run_col_rf(1, ValueType::kBytes, empty_rf),
            (std::vector<int64_t>{}));
  EXPECT_EQ(run_col_rf(2, ValueType::kTimestamp, empty_rf),
            (std::vector<int64_t>{}));

  ASSERT_SUCCESS(r.Abort());
}

TEST(InsertReturningTest, ReturningRowCountReportsEagerTotalOnEarlyStop) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("ins_ret_cnt_" + RandomString()));
  const Schema sc("t", {Column("id", ValueType::kInt64)});
  TransactionContext w = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, sc));
  constexpr size_t kTotal = 1200;
  std::vector<Row> rows;
  rows.reserve(kTotal);
  for (size_t i = 0; i < kTotal; ++i) {
    rows.emplace_back(std::vector<Value>{Value(static_cast<int64_t>(i))});
  }
  auto src = std::make_shared<ValuesExecutor>(std::move(rows));
  OnConflictConfig oc;
  oc.eval_ctx = &w;
  Insert ins(w.txn_, &tbl, std::move(src), InsertExecutionMode::kDefault, false,
             {}, -1, {}, {}, std::move(oc),
             {NamedExpression("id", ColumnValueExp("id"))});
  EXPECT_EQ(ins.ReturningRowCount(), 0U);

  DataChunk first;
  const size_t emitted = ins.NextBatch(&first, 10);

  ASSERT_SUCCESS(ins.GetStatus());
  EXPECT_EQ(emitted, 10U);
  EXPECT_EQ(ins.ReturningRowCount(), kTotal);

  auto plain_src = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(int64_t{9999})})});
  Insert plain(w.txn_, &tbl, std::move(plain_src));
  DataChunk summary;
  EXPECT_EQ(plain.NextBatch(&summary), 1U);
  ASSERT_SUCCESS(plain.GetStatus());
  EXPECT_EQ(plain.ReturningRowCount(), 0U);
  ASSERT_SUCCESS(w.Abort());
  db->DeleteAll();
}

TEST(ExecutorExtraTest, LookupJoinInnerResidualUsesTolerantEvaluation) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("lj_tol_" + RandomString()));
  const Schema l_sc(
      "l", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema r_sc(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  TransactionContext w = db->BeginContext();
  ASSERT_TRUE(db->CreateTable(w, l_sc).HasValue());
  ASSIGN_OR_ASSERT_FAIL(Table, rtbl, db->CreateTable(w, r_sc));
  ASSERT_TRUE(rtbl.Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
                  .HasValue());
  ASSERT_SUCCESS(db->CreateIndex(
      w, "r", IndexSchema("r_k", {0}, {}, IndexMode::kNonUnique)));
  ASSERT_SUCCESS(w.PreCommit());

  TransactionContext ro = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, r_shared,
                              ro.GetTable("r"));
  const Schema res_sc = l_sc + r_sc;
  const Expression div_gt0 = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide,
                          ColumnValueExp(ColumnName("l", "x"))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
  const Expression residual = BinaryExpressionExp(
      div_gt0, BinaryOperation::kAnd, ConstantValueExp(Value(false)));

  auto left_inner = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{0})})});
  LookupJoin inner_join(ro.txn_, std::move(left_inner), {0}, *r_shared,
                        r_shared->GetIndex(0), {0}, std::nullopt,
                        BinaryOperation::kLessThan, std::nullopt, std::nullopt,
                        {}, JoinKind::kInner, residual, res_sc);
  DataChunk inner_out;
  EXPECT_EQ(inner_join.NextBatch(&inner_out), 0U);
  EXPECT_EQ(inner_join.GetStatus(), Status::kSuccess);

  auto left_outer = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{0})})});
  LookupJoin outer_join(ro.txn_, std::move(left_outer), {0}, *r_shared,
                        r_shared->GetIndex(0), {0}, std::nullopt,
                        BinaryOperation::kLessThan, std::nullopt, std::nullopt,
                        {}, JoinKind::kLeftOuter, residual, res_sc);
  DataChunk outer_out;
  EXPECT_EQ(outer_join.NextBatch(&outer_out), 0U);
  EXPECT_NE(outer_join.GetStatus(), Status::kSuccess);

  ASSERT_SUCCESS(ro.Abort());
  db->DeleteAll();
}

TEST(ExecutorExtraTest, SiblingIndexAndIndexOnlyScansDoNotConflict) {
  const std::string name = "sibling_idx_scan_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const Schema sc("lss_d", {Column("id", ValueType::kInt64),
                            Column("v", ValueType::kInt64)});
  {
    TransactionContext w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, sc).HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "lss_d"));
    ASSERT_SUCCESS(db->CreateIndex(
        w, "lss_d", IndexSchema("pk", {0}, {1}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, indexed, db->GetTable(w, "lss_d"));
    for (int64_t k : {int64_t{10}, int64_t{20}, int64_t{30}}) {
      ASSERT_TRUE(
          indexed.Insert(w.txn_, Row({Value(k), Value(k * 2)})).HasValue());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext ro = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                              ro.GetTable("lss_d"));
  const Index& idx = tbl->GetIndex(0);
  // Pre-acquire and move guards into each scan (matching HighScan::OpenIndex
  // and HighScan::OpenCovering) while all 3 siblings remain alive on 1 thread.
  auto g1 = ro.txn_.AcquireIndexReadGuard(idx.Root());
  IndexScan scan1(ro.txn_, *tbl, idx, Value(int64_t{10}), Value(int64_t{30}),
                  true, nullptr, sc, false, true, std::move(g1));
  auto g2 = ro.txn_.AcquireIndexReadGuard(idx.Root());
  IndexScan scan2(ro.txn_, *tbl, idx, Value(int64_t{20}), Value(int64_t{30}),
                  true, nullptr, sc, false, true, std::move(g2));
  auto g3 = ro.txn_.AcquireIndexReadGuard(idx.Root());
  IndexOnlyScan scan3(ro.txn_, *tbl, idx, Value(int64_t{10}),
                      Value(int64_t{30}), true, nullptr, sc, std::move(g3));

  DataChunk c1, c2, c3;
  EXPECT_EQ(scan1.NextBatch(&c1, 1), 1U);
  EXPECT_EQ(scan2.NextBatch(&c2, 1), 1U);
  EXPECT_EQ(scan3.NextBatch(&c3, 1), 1U);
  EXPECT_EQ(scan1.GetStatus(), Status::kSuccess);
  EXPECT_EQ(scan2.GetStatus(), Status::kSuccess);
  EXPECT_EQ(scan3.GetStatus(), Status::kSuccess);
  EXPECT_EQ(c1.RowAt(0)[0].AsInt64(), 10);
  EXPECT_EQ(c2.RowAt(0)[0].AsInt64(), 20);
  EXPECT_EQ(c3.RowAt(0)[0].AsInt64(), 10);

  // Stale mutation between interleaved NextBatch calls must still report
  // kConflicts on reacquire.
  TransactionContext writer = db->BeginContext();
  writer.txn_.MarkIndexKeysChanged(idx.Root());
  EXPECT_EQ(scan1.NextBatch(&c1, 1), 0U);
  EXPECT_EQ(scan1.GetStatus(), Status::kConflicts);
  EXPECT_EQ(scan3.NextBatch(&c3, 1), 0U);
  EXPECT_EQ(scan3.GetStatus(), Status::kConflicts);
  ASSERT_SUCCESS(writer.Abort());

  ASSERT_SUCCESS(ro.Abort());
  db->DeleteAll();
}

TEST(ExecutorExtraTest,
     SkipScanLookupLateMatSelfIndexScansAndStaleEpochConflict) {
  const std::string name = "self_idx_guards_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const Schema sc(
      "big", {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
              Column("pad", ValueType::kVarChar)});
  {
    TransactionContext w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, sc).HasValue());
    ASSERT_SUCCESS(db->CreateIndex(
        w, "big", IndexSchema("pk", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        w, "big", IndexSchema("idx_g", {1}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, indexed, db->GetTable(w, "big"));
    for (int64_t x = 1; x <= 6; ++x) {
      ASSERT_TRUE(indexed
                      .Insert(w.txn_, Row({Value(x), Value(x % 3),
                                           Value(std::string(8, 'p'))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  // (a) Sibling SkipScanDistinct + IndexScan on the same secondary index.
  {
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ro.GetTable("big"));
    const Index& idx_g = tbl->GetIndex(1);
    SkipScanDistinct distinct(ro.txn_, *tbl, idx_g, std::vector<Value>{},
                              std::vector<Value>{}, true, nullptr, sc, 1);
    IndexScan sibling(ro.txn_, *tbl, idx_g, Value(int64_t{1}),
                      Value(int64_t{1}), true, nullptr, sc);
    DataChunk d_out, s_out;
    EXPECT_EQ(distinct.NextBatch(&d_out, 1), 1U);
    EXPECT_EQ(sibling.NextBatch(&s_out, 1), 1U);
    EXPECT_EQ(distinct.GetStatus(), Status::kSuccess);
    EXPECT_EQ(sibling.GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ro.Abort());
  }

  // (b) LookupJoin and LateMaterializationJoin pulling IndexScan left_ on
  // the same PK index root.
  {
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ro.GetTable("big"));
    const Index& pk = tbl->GetIndex(0);
    auto left_lj =
        std::make_shared<IndexScan>(ro.txn_, *tbl, pk, Value(int64_t{1}),
                                    Value(int64_t{2}), true, nullptr, sc);
    LookupJoin lj(ro.txn_, std::move(left_lj), {0}, *tbl, pk, {0}, std::nullopt,
                  BinaryOperation::kLessThan, std::nullopt, std::nullopt, {},
                  JoinKind::kInner, nullptr, sc + sc);
    DataChunk lj_out;
    EXPECT_EQ(lj.NextBatch(&lj_out, 10), 2U);
    EXPECT_EQ(lj.GetStatus(), Status::kSuccess);

    auto left_lmj =
        std::make_shared<IndexScan>(ro.txn_, *tbl, pk, Value(int64_t{1}),
                                    Value(int64_t{2}), true, nullptr, sc);
    LateMaterializationJoin lmj(ro.txn_, std::move(left_lmj), {0}, *tbl, pk,
                                {0}, sc + sc);
    DataChunk lmj_out;
    EXPECT_EQ(lmj.NextBatch(&lmj_out, 10), 2U);
    EXPECT_EQ(lmj.GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(ro.Abort());
  }

  // (c) Prior non-overlapping mutation (was_stale_=true) followed by a new
  // overlapping mutation between IndexScan batches must report kConflicts.
  {
    TransactionContext prior = db->BeginContext();
    TransactionContext ro = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl,
                                ro.GetTable("big"));
    const Index& pk = tbl->GetIndex(0);
    prior.txn_.MarkIndexKeysChanged(pk.Root(), "non_overlapping_key");
    ASSERT_TRUE(ro.txn_.IndexKeysMayBeStale(pk.Root()));
    IndexScan scan(ro.txn_, *tbl, pk, Value(int64_t{1}), Value(int64_t{6}),
                   true, nullptr, sc);
    DataChunk batch;
    EXPECT_EQ(scan.NextBatch(&batch, 1), 1U);
    EXPECT_EQ(scan.GetStatus(), Status::kSuccess);

    TransactionContext overlap = db->BeginContext();
    overlap.txn_.MarkIndexKeysChanged(pk.Root(), "overlapping_key");
    EXPECT_EQ(scan.NextBatch(&batch, 1), 0U);
    EXPECT_EQ(scan.GetStatus(), Status::kConflicts);
    ASSERT_SUCCESS(overlap.Abort());

    // Repeat keyless mutation from the same `prior` transaction must also bump
    // shard.epoch and fail a reader admitted with was_stale_=true.
    IndexScan scan_keyless(ro.txn_, *tbl, pk, Value(int64_t{1}),
                           Value(int64_t{6}), true, nullptr, sc);
    EXPECT_EQ(scan_keyless.NextBatch(&batch, 1), 1U);
    EXPECT_EQ(scan_keyless.GetStatus(), Status::kSuccess);
    prior.txn_.MarkIndexKeysChanged(pk.Root());
    EXPECT_EQ(scan_keyless.NextBatch(&batch, 1), 0U);
    EXPECT_EQ(scan_keyless.GetStatus(), Status::kConflicts);

    ASSERT_SUCCESS(ro.Abort());
    ASSERT_SUCCESS(prior.Abort());
  }

  db->DeleteAll();
}

TEST(ExecutorExtraTest, IndexScanSparseProjectionReturnsFalseWhenIteratorNull) {
  const std::string name = "idx_sparse_null_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const Schema sc(
      "t", {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    TransactionContext w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, sc).HasValue());
    ASSERT_SUCCESS(db->CreateIndex(
        w, "t", IndexSchema("pk", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl, ro.GetTable("t"));
  std::vector<std::pair<std::vector<Value>, std::vector<Value>>> empty_ranges;
  IndexScan scan(ro.txn_, *tbl, tbl->GetIndex(0), std::move(empty_ranges), true,
                 nullptr, sc);

  EXPECT_FALSE(scan.TrySetSparseProjection({NamedExpression("id")}));
  ASSERT_SUCCESS(ro.Abort());
  db->DeleteAll();
}

TEST(ExecutorExtraTest, ResolveRowAndRowIdLateMatRejectOuterIndexReadGuard) {
  const std::string name = "l3_l2_outer_guard_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const Schema sc(
      "t", {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  RowPosition inserted_pos;
  {
    TransactionContext w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, sc).HasValue());
    ASSERT_SUCCESS(db->CreateIndex(
        w, "t", IndexSchema("pk", {0}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "t"));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, pos,
        tbl.Insert(w.txn_, Row({Value(int64_t{1}), Value(int64_t{42})})));
    inserted_pos = pos;
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext ro = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL_CONST(std::shared_ptr<Table>, tbl, ro.GetTable("t"));
  const Index& pk = tbl->GetIndex(0);
  auto outer_guard = ro.txn_.AcquireIndexReadGuard(pk.Root());
  ASSERT_TRUE(outer_guard.IsSoleOwner());

  IndexScanIterator iter(*tbl, pk, ro.txn_, std::vector<Value>{Value(1)},
                         std::vector<Value>{Value(1)}, /*ascending=*/true,
                         /*resolve_head=*/true);
  ASSERT_TRUE(iter.IsValid());
  const Row& resolved = *iter;
  EXPECT_FALSE(resolved.IsValid());
  EXPECT_EQ(iter.GetStatus(), Status::kConflicts);

  const Schema left_sc("ids", {Column("page", ValueType::kInt64),
                               Column("slot", ValueType::kInt64)});
  const std::vector<Row> left_rows = {
      Row({Value(static_cast<int64_t>(inserted_pos.page_id)),
           Value(static_cast<int64_t>(inserted_pos.slot))})};
  LateMaterializationJoin lmj(
      ro.txn_, std::make_shared<ConstantExecutor>(left_rows), *tbl,
      left_sc + sc,
      LateMaterializationRowIdBinding{.page_column = 0, .slot_column = 1},
      {0, 1});
  DataChunk out;
  EXPECT_EQ(lmj.NextBatch(&out, 4), 0U);
  EXPECT_EQ(lmj.GetStatus(), Status::kConflicts);

  outer_guard = TransactionManager::IndexReadGuard{};
  ASSERT_SUCCESS(ro.Abort());
  db->DeleteAll();
}

}  // namespace tinylamb
