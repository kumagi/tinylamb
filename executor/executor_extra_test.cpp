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
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/aggregation.hpp"
#include "executor/apply.hpp"
#include "executor/batch_nested_loop_join.hpp"
#include "executor/constant_executor.hpp"
#include "executor/cross_join.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/polar_adaptive_router.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/full_scan.hpp"
#include "executor/hash_join.hpp"
#include "executor/incremental_sort.hpp"
#include "executor/index_scan.hpp"
#include "executor/insert.hpp"
#include "executor/late_materialization_join.hpp"
#include "executor/limit.hpp"
#include "executor/merge_append.hpp"
#include "executor/merge_join.hpp"
#include "executor/minmax_index.hpp"
#include "executor/parallel_aggregation.hpp"
#include "executor/parallel_hash_join.hpp"
#include "executor/parallel_merge_join.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/pdqsort.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/query_memory.hpp"
#include "executor/relational.hpp"
#include "executor/selection.hpp"
#include "executor/set_operation.hpp"
#include "executor/sort.hpp"
#include "executor/table_sample.hpp"
#include "executor/topn.hpp"
#include "executor/unnest.hpp"
#include "executor/values.hpp"
#include "executor/window.hpp"
#include "executor/zigzag_join.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "page/row_position.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "query/statement.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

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

TEST(ConcurrentJoinHashTableTest, KeyModeCannotChangeAfterInsertion) {
  ConcurrentJoinHashTable byte_keys;
  byte_keys.Insert(42, "key", Row({Value(1)}), RowPosition{});
  byte_keys.EnableIntKeys(1);
  EXPECT_FALSE(byte_keys.IntKeyMode());
  EXPECT_EQ(byte_keys.IntKeyParts(), 0U);
  const int64_t key = 10;
  byte_keys.FindIntMatches(42, &key, [](const Row&, RowPosition) {
    ADD_FAILURE() << "byte key was matched by an integer probe";
  });

  ConcurrentJoinHashTable int_keys;
  int_keys.EnableIntKeys(1);
  int_keys.InsertInt(42, &key, Row({Value(2)}), RowPosition{});
  int_keys.EnableIntKeys(2);
  ASSERT_EQ(int_keys.IntKeyParts(), 1U);
  size_t found = 0;
  int_keys.FindIntMatches(42, &key, [&](const Row& row, RowPosition) {
    ++found;
    EXPECT_EQ(row[0], Value(2));
  });
  EXPECT_EQ(found, 1U);
}

TEST(JoinHashIndexTest, ByteSpanRetainsOffsetsAboveFourGiB) {
  if (sizeof(size_t) <= sizeof(uint32_t)) {
    GTEST_SKIP() << "The backing string cannot exceed 4 GiB on this platform";
  }
  JoinHashIndex index;
  index.Init(JoinHashIndex::KeyMode::kBytes, 0);
  // Test the actual slot representation without allocating a 4 GiB string.
  auto& span = index.slot_byte_keys_.front();
  const size_t offset = static_cast<size_t>(uint64_t{1} << 32) + 19;
  span = {offset, 7};
  EXPECT_EQ(span.first, offset);
  EXPECT_EQ(span.second, 7U);
}

TEST(JoinHashIndexTest, ByteKeysAndDuplicateChainsSurviveIndexGrowth) {
  JoinHashIndex index;
  index.Init(JoinHashIndex::KeyMode::kBytes, 0);
  for (size_t row = 0; row < 300; ++row) {
    const std::string key = "key-" + std::to_string(row);
    index.Insert(JoinHashIndex::HashBytes(key), 0, key, row);
  }
  const auto hash = JoinHashIndex::HashBytes("key-0");
  index.Insert(hash, 0, "key-0", 300);
  size_t entry = index.Find(hash, 0, "key-0");
  ASSERT_NE(entry, JoinHashIndex::kNil);
  EXPECT_EQ(index.RowIndex(entry), 300U);
  entry = index.ChainNext(entry);
  ASSERT_NE(entry, JoinHashIndex::kNil);
  EXPECT_EQ(index.RowIndex(entry), 0U);
  for (size_t row = 1; row < 300; ++row) {
    const std::string key = "key-" + std::to_string(row);
    entry = index.Find(JoinHashIndex::HashBytes(key), 0, key);
    ASSERT_NE(entry, JoinHashIndex::kNil);
    EXPECT_EQ(index.RowIndex(entry), row);
  }
}

TEST(MinMaxIndexExecutorTest, EmptyAndNullPrefixProduceScalarNull) {
  auto source = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value()}), Row({Value(int64_t{42})})});
  MinMaxIndexExecutor executor(std::move(source), 0);

  Row result;
  EXPECT_TRUE(executor.Next(&result, nullptr));
  ASSERT_EQ(result.values_.size(), 1U);
  EXPECT_EQ(result[0], Value(int64_t{42}));
  EXPECT_FALSE(executor.Next(&result, nullptr));

  MinMaxIndexExecutor empty(
      std::make_shared<ValuesExecutor>(std::vector<Row>{}), 0);
  EXPECT_TRUE(empty.Next(&result, nullptr));
  ASSERT_EQ(result.values_.size(), 1U);
  EXPECT_TRUE(result[0].IsNull());
  EXPECT_FALSE(empty.Next(&result, nullptr));
}

TEST(MinMaxIndexExecutorTest, MissingValueSlotReturnsError) {
  auto source = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(int64_t{42})})});
  MinMaxIndexExecutor executor(std::move(source), 1);

  DataChunk output;
  EXPECT_EQ(executor.NextBatch(&output), 0U);
  EXPECT_TRUE(output.Empty());
  EXPECT_EQ(executor.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(executor.NextBatch(&output), 0U);
}

TEST(MinMaxIndexExecutorTest,
     NullPrefixSpanningMultipleBatchesFindsFirstNonNull) {
  // T3767: the source is pulled in kDefaultVectorSize-sized batches now; a
  // NULL run crossing a batch boundary must keep the scan going instead of
  // stopping at the first all-NULL batch.
  std::vector<Row> rows;
  rows.reserve((2 * kDefaultVectorSize) + 5);
  for (size_t i = 0; i < (2 * kDefaultVectorSize) + 5;
       ++i) {  // NOLINT(readability-math-missing-parentheses)
    rows.emplace_back(std::vector<Value>{
        Value()});  // NOLINT(performance-inefficient-vector-operation)
  }
  rows.emplace_back(std::vector<Value>{Value(int64_t{-7})});
  MinMaxIndexExecutor executor(
      std::make_shared<ValuesExecutor>(std::move(rows)), 0);
  Row result;
  EXPECT_TRUE(executor.Next(&result, nullptr));
  ASSERT_EQ(result.values_.size(), 1U);
  EXPECT_EQ(result[0], Value(int64_t{-7}));
  EXPECT_FALSE(executor.Next(&result, nullptr));
}

TEST(PercentileContTest, OrderedSetAggregationLinearInterpolation) {
  const Schema schema("scores", {Column("val", ValueType::kDouble)});
  auto src = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(10.0)}),
      Row({Value(20.0)}),
      Row({Value(30.0)}),
      Row({Value(40.0)}),
  });

  auto agg_exp = std::make_shared<AggregateExpression>(
      AggregationType::kPercentileCont, ConstantValueExp(Value(0.5)));
  agg_exp->SetInnerOrderBy({WindowOrderTerm(ColumnValueExp("val"), true)});

  std::vector<NamedExpression> aggs = {NamedExpression("median", agg_exp)};
  AggregationExecutor agg_exec(src, schema, aggs);

  Row result;
  RowPosition rp;
  ASSERT_TRUE(agg_exec.Next(&result, &rp));
  EXPECT_DOUBLE_EQ(result[0].value.double_value, 25.0);

  auto agg_25 = std::make_shared<AggregateExpression>(
      AggregationType::kPercentileCont, ConstantValueExp(Value(0.25)));
  agg_25->SetInnerOrderBy({WindowOrderTerm(ColumnValueExp("val"), true)});

  auto src2 = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(10.0)}),
      Row({Value(20.0)}),
      Row({Value(30.0)}),
      Row({Value(40.0)}),
  });
  AggregationExecutor agg_exec2(src2, schema, {NamedExpression("p25", agg_25)});
  ASSERT_TRUE(agg_exec2.Next(&result, &rp));
  EXPECT_DOUBLE_EQ(result[0].value.double_value, 17.5);
}

TEST(VectorizedAggregationExecutorTest, BitwiseAndLogicalAggregation) {
  const Schema schema(
      "data", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto src = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(int64_t{0b1100}), Value(int64_t{1})}),
      Row({Value(int64_t{0b1010}), Value(int64_t{1})}),
      Row({Value(int64_t{0b1001}), Value(int64_t{0})}),
  });

  auto bit_and = std::make_shared<AggregateExpression>(AggregationType::kBitAnd,
                                                       ColumnValueExp("a"));
  auto bit_or = std::make_shared<AggregateExpression>(AggregationType::kBitOr,
                                                      ColumnValueExp("a"));
  auto bit_xor = std::make_shared<AggregateExpression>(AggregationType::kBitXor,
                                                       ColumnValueExp("a"));
  auto log_and = std::make_shared<AggregateExpression>(
      AggregationType::kLogicalAnd, ColumnValueExp("b"));
  auto log_or = std::make_shared<AggregateExpression>(
      AggregationType::kLogicalOr, ColumnValueExp("b"));

  AggregationExecutor agg_exec(
      src, schema,
      {NamedExpression("bit_and", bit_and), NamedExpression("bit_or", bit_or),
       NamedExpression("bit_xor", bit_xor), NamedExpression("log_and", log_and),
       NamedExpression("log_or", log_or)});

  Row result;
  RowPosition rp;
  ASSERT_TRUE(agg_exec.Next(&result, &rp));
  EXPECT_EQ(result[0], Value(int64_t{0b1000}));
  EXPECT_EQ(result[1], Value(int64_t{0b1111}));
  EXPECT_EQ(result[2], Value(int64_t{0b1111}));
  EXPECT_EQ(result[3], Value(int64_t{0}));
  EXPECT_EQ(result[4], Value(int64_t{1}));
}

TEST(SharedBuildParallelHashJoinTest, BasicExecution) {
  std::vector<Row> left_rows = {
      Row({Value(1), Value("a"), Value(10.0)}),
      Row({Value(2), Value("b"), Value(20.0)}),
      Row({Value(3), Value("c"), Value(30.0)}),
      Row({Value(4), Value("d"), Value(40.0)}),
  };
  std::vector<Row> right_rows = {
      Row({Value(1), Value("x"), Value(100.0)}),
      Row({Value(2), Value("y"), Value(200.0)}),
      Row({Value(3), Value("z"), Value(300.0)}),
      Row({Value(4), Value("w"), Value(400.0)}),
  };

  Executor left1 = std::make_shared<ValuesExecutor>(left_rows);
  Executor right1 = std::make_shared<ValuesExecutor>(right_rows);
  SharedBuildParallelHashJoin join_inner(left1, {0}, right1, {0}, 4,
                                         JoinKind::kInner);
  size_t inner_count = 0;
  Row row;
  RowPosition rp;
  while (join_inner.Next(&row, &rp)) {
    ++inner_count;
  }
  EXPECT_EQ(inner_count, 4);

  Executor left2 = std::make_shared<ValuesExecutor>(left_rows);
  Executor right2 = std::make_shared<ValuesExecutor>(right_rows);
  SharedBuildParallelHashJoin join_semi(left2, {0}, right2, {0}, 4,
                                        JoinKind::kSemi);
  size_t semi_count = 0;
  while (join_semi.Next(&row, &rp)) {
    ++semi_count;
  }
  EXPECT_EQ(semi_count, 4);

  Executor left3 = std::make_shared<ValuesExecutor>(left_rows);
  Executor right3 = std::make_shared<ValuesExecutor>(right_rows);
  SharedBuildParallelHashJoin join_anti(left3, {0}, right3, {0}, 4,
                                        JoinKind::kAnti);
  size_t anti_count = 0;
  while (join_anti.Next(&row, &rp)) {
    ++anti_count;
  }
  EXPECT_EQ(anti_count, 0);
}

TEST(BatchNestedLoopJoinTest, RightOuterEmitsUnmatchedRightRows) {
  const Schema left_schema("l", {Column("id", ValueType::kInt64)});
  const Schema right_schema("r", {Column("id", ValueType::kInt64)});
  Executor left = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(1)}), Row({Value(2)})});
  Executor right = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(2)}), Row({Value(3)})});
  Expression predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("r", "id")));
  BatchNestedLoopJoin join(std::move(left), left_schema, std::move(right),
                           right_schema, predicate, JoinKind::kRightOuter, 1);
  Row row;
  RowPosition rp;
  std::vector<Row> out;
  while (join.Next(&row, &rp)) {
    out.push_back(row);
  }
  // (2,2) matched + (NULL,3) unmatched = 2 rows.
  ASSERT_EQ(out.size(), 2);
  size_t null_left = 0;
  for (const Row& r : out) {
    if (r[0].IsNull()) {
      ++null_left;
      EXPECT_EQ(r[1], Value(3));
    }
  }
  EXPECT_EQ(null_left, 1);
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
    EXPECT_EQ(relational_detail::MatchScanFilterWorker(row_pass, schema, filter,
                                                       programs),
              1);
    EXPECT_EQ(relational_detail::MatchScanFilterWorker(row_reject, schema,
                                                       filter, programs),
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
    EXPECT_EQ(relational_detail::MatchScanFilterWorker(row_pass, schema, filter,
                                                       programs),
              0);
    EXPECT_EQ(relational_detail::MatchScanFilterWorker(row_reject, schema,
                                                       filter, programs),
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
  const Row row({Value(int64_t{0}), Value()});

  EXPECT_TRUE(compiled.disjunctive_branches.empty());
  ASSERT_TRUE(programs.complete);
  EXPECT_EQ(
      relational_detail::MatchScanFilterWorker(row, schema, compiled, programs),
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
    // (simple / residual list / residual bytecode / prebuilt compare).
    EXPECT_FALSE(filter.simple.empty() && filter.residual.empty() &&
                 filter.prebuilt_scalar_compare.empty() &&
                 filter.prefix_in.empty() &&
                 filter.prebuilt_membership.empty() &&
                 !filter.residual_bytecode.has_value() &&
                 filter.disjunctive_branches.empty());
  }
}

TEST(SortExecutorTest, UnsignedInt64AscendingAndDescendingOrder) {
  Column unsigned_col("id", ValueType::kInt64);
  unsigned_col.SetUnsigned(true);
  const Schema schema("t", {unsigned_col});

  const Value u0 = Value(0ULL).WithUnsigned();
  const Value u10 = Value(10ULL).WithUnsigned();
  const Value umax = Value(std::numeric_limits<uint64_t>::max()).WithUnsigned();

  // Test single-column path (SingleKey optimization) and multi-column path
  // (AppendEncoded).
  for (bool single_key : {true, false}) {
    auto make_src = [&]() {
      return std::make_shared<ValuesExecutor>(std::vector<Row>{
          Row({umax}),
          Row({u0}),
          Row({u10}),
      });
    };

    // Ascending
    std::vector<SortExecutor::Key> asc_keys;
    if (single_key) {
      asc_keys.push_back(SortExecutor::Key{.expression = ColumnValueExp("id"),
                                           .ascending = true,
                                           .nulls_first = std::nullopt});
    } else {
      asc_keys.push_back(SortExecutor::Key{.expression = ColumnValueExp("id"),
                                           .ascending = true,
                                           .nulls_first = std::nullopt});
      asc_keys.push_back(SortExecutor::Key{.expression = ColumnValueExp("id"),
                                           .ascending = true,
                                           .nulls_first = std::nullopt});
    }
    SortExecutor sort_asc(make_src(), schema, asc_keys);
    sort_asc.MaterializePipeline();
    std::vector<Value> asc_results;
    Row row;
    RowPosition rp;
    while (sort_asc.Next(&row, &rp)) {
      asc_results.push_back(row[0]);
    }
    ASSERT_EQ(asc_results.size(), 3U);
    EXPECT_EQ(asc_results[0], u0);
    EXPECT_EQ(asc_results[1], u10);
    EXPECT_EQ(asc_results[2], umax);

    // Descending
    std::vector<SortExecutor::Key> desc_keys;
    if (single_key) {
      desc_keys.push_back(SortExecutor::Key{.expression = ColumnValueExp("id"),
                                            .ascending = false,
                                            .nulls_first = std::nullopt});
    } else {
      desc_keys.push_back(SortExecutor::Key{.expression = ColumnValueExp("id"),
                                            .ascending = false,
                                            .nulls_first = std::nullopt});
      desc_keys.push_back(SortExecutor::Key{.expression = ColumnValueExp("id"),
                                            .ascending = false,
                                            .nulls_first = std::nullopt});
    }
    SortExecutor sort_desc(make_src(), schema, desc_keys);
    sort_desc.MaterializePipeline();
    std::vector<Value> desc_results;
    while (sort_desc.Next(&row, &rp)) {
      desc_results.push_back(row[0]);
    }
    ASSERT_EQ(desc_results.size(), 3U);
    EXPECT_EQ(desc_results[0], umax);
    EXPECT_EQ(desc_results[1], u10);
    EXPECT_EQ(desc_results[2], u0);
  }
}

TEST(TopNExecutorTest, UnsignedInt64TopNMatchesSort) {
  Column unsigned_col("id", ValueType::kInt64);
  unsigned_col.SetUnsigned(true);
  const Schema schema("t", {unsigned_col});

  const Value u0 = Value(0ULL).WithUnsigned();
  const Value u10 = Value(10ULL).WithUnsigned();
  const Value umax = Value(std::numeric_limits<uint64_t>::max()).WithUnsigned();

  auto make_src = [&]() {
    return std::make_shared<ValuesExecutor>(std::vector<Row>{
        Row({umax}),
        Row({u0}),
        Row({u10}),
    });
  };

  std::vector<TopNExecutor::Key> keys = {
      TopNExecutor::Key{.expression = ColumnValueExp("id"),
                        .ascending = true,
                        .nulls_first = std::nullopt}};

  TopNExecutor topn(make_src(), schema, keys, /*limit=*/2, /*offset=*/0);

  std::vector<Value> results;
  Row row;
  RowPosition rp;
  while (topn.Next(&row, &rp)) {
    results.push_back(row[0]);
  }
  ASSERT_EQ(results.size(), 2U);
  EXPECT_EQ(results[0], u0);
  EXPECT_EQ(results[1], u10);
}

TEST(BatchNestedLoopJoinTest, PredicateErrorPropagatesForAntiJoin) {
  const Schema left_schema("l", {Column("a", ValueType::kInt64)});
  const Schema right_schema("r", {Column("b", ValueType::kInt64)});
  Executor left =
      std::make_shared<ValuesExecutor>(std::vector<Row>{Row({Value(1)})});
  Executor right =
      std::make_shared<ValuesExecutor>(std::vector<Row>{Row({Value(0)})});
  // 1 / 0 throws; it must not be swallowed as FALSE (which would emit the
  // anti-join row instead of erroring).
  Expression predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "a")), BinaryOperation::kDivide,
      ColumnValueExp(ColumnName("r", "b")));
  BatchNestedLoopJoin join(std::move(left), left_schema, std::move(right),
                           right_schema, predicate, JoinKind::kAnti, 16);
  Row row;
  RowPosition rp;
  while (join.Next(&row, &rp)) {
  }
  EXPECT_NE(join.GetStatus(), Status::kSuccess);
}

TEST(BatchNestedLoopJoinTest,
     OuterOrBranchesPreservesOverlapThreeValuedNullAndUnmatched) {
  ScopedEnvVar or_branches_env("TINYLAMB_DISABLE_OUTER_OR_BRANCHES", nullptr);
  const Schema left_schema(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64)});
  const Schema right_schema(
      "r", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("d", ValueType::kInt64)});
  const std::vector<Row> left_rows{
      // Both branches match r[0] -> must emit only ONCE (not duplicated)!
      Row({Value(1), Value(10), Value(1)}),
      // 3VL NULL trap: l.a IS NULL (branch 0 UNKNOWN), l.b = 20 (branch 1 TRUE)
      Row({Value(), Value(20), Value(1)}),
      // Unmatched left row -> NULL-padded in LEFT OUTER JOIN
      Row({Value(99), Value(99), Value(1)}),
      // Residual rejects l.a=1 pair because c <= 0, falls through to b=30 match
      Row({Value(2), Value(30), Value(-5)}),
  };
  const std::vector<Row> right_rows{
      Row({Value(1), Value(10), Value(1)}),
      // Duplicate right row matching branch 1 (20) -> preserves multiplicity 2
      Row({Value(50), Value(20), Value(1)}),
      Row({Value(50), Value(20), Value(2)}),
      Row({Value(2), Value(30), Value(3)}),
  };
  // Predicate: (l.a = r.a AND l.c > 0) OR (l.b = r.b AND r.d < 5)
  Expression b0 = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "a")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("r", "a"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "c")),
                          BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))));
  Expression b1 = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "b")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("r", "b"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("r", "d")),
                          BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{5}))));
  Expression pred = BinaryExpressionExp(b0, BinaryOperation::kOr, b1);

  auto run_join = [&](JoinKind kind, bool disable_opt) -> std::vector<Row> {
    or_branches_env.Set(disable_opt ? "1" : nullptr);
    Executor left = std::make_shared<ValuesExecutor>(left_rows);
    Executor right = std::make_shared<ValuesExecutor>(right_rows);
    BatchNestedLoopJoin join(std::move(left), left_schema, std::move(right),
                             right_schema, pred, kind, 16);
    std::vector<Row> out;
    Row row;
    RowPosition rp;
    while (join.Next(&row, &rp)) {
      out.push_back(row);
    }
    EXPECT_EQ(join.GetStatus(), Status::kSuccess);
    std::ranges::sort(out, [](const Row& x, const Row& y) {
      return x.ToString() < y.ToString();
    });
    return out;
  };

  const std::vector<Row> on_left = run_join(JoinKind::kLeftOuter, false);
  const std::vector<Row> off_left = run_join(JoinKind::kLeftOuter, true);
  EXPECT_EQ(on_left, off_left);
  EXPECT_EQ(on_left.size(), 5U);  // 1 (r0) + 2 (r1,r2) + 1 (NULL pad) + 1 (r3)

  const std::vector<Row> on_inner = run_join(JoinKind::kInner, false);
  const std::vector<Row> off_inner = run_join(JoinKind::kInner, true);
  EXPECT_EQ(on_inner, off_inner);
  EXPECT_EQ(on_inner.size(), 4U);
}

TEST(BatchNestedLoopJoinTest,
     OuterOrBranchesPropagatesErrorsOnNonMatchingRows) {
  ScopedEnvVar or_branches_env("TINYLAMB_DISABLE_OUTER_OR_BRANCHES", nullptr);
  const Schema left_schema(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema right_schema(
      "r", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  // l.a != r.a AND l.b != r.b, yet branch 1 divides 1 / 0 (throws) -> must NOT
  // skip!
  Executor left = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(1), Value(2)})});
  Executor right = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(9), Value(0)})});
  Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "a")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("r", "a"))),
      BinaryOperation::kOr,
      BinaryExpressionExp(
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                              BinaryOperation::kDivide,
                              ColumnValueExp(ColumnName("r", "b"))),
          BinaryOperation::kEquals, ColumnValueExp(ColumnName("l", "b"))));
  BatchNestedLoopJoin join(std::move(left), left_schema, std::move(right),
                           right_schema, pred, JoinKind::kLeftOuter, 16);
  Row row;
  RowPosition rp;
  while (join.Next(&row, &rp)) {
  }
  EXPECT_NE(join.GetStatus(), Status::kSuccess);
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
  std::vector<Row> results;
  AggregationExecutor serial(std::make_shared<ValuesExecutor>(rows), schema,
                             aggregates);
  Row serial_result;
  EXPECT_TRUE(serial.Next(&serial_result, nullptr));
  EXPECT_FALSE(serial.Next(&serial_result, nullptr));
  results.push_back(serial_result);

  ParallelAggregationExecutor parallel(std::make_shared<ValuesExecutor>(rows),
                                       schema, aggregates, 2);
  Row parallel_result;
  EXPECT_TRUE(parallel.Next(&parallel_result, nullptr));
  EXPECT_FALSE(parallel.Next(&parallel_result, nullptr));
  results.push_back(parallel_result);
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
  ASSERT_EQ(results.size(), 2U);
  ASSERT_FALSE(results[0][0].IsNull());
  ASSERT_FALSE(results[1][0].IsNull());
  // A single UINT64_MAX-class value among small ones yields variance well above
  // 1e20.
  EXPECT_GT(results[0][0].value.double_value, 1.0e20);
  EXPECT_EQ(results[0][0].value.double_value, results[1][0].value.double_value);
  EXPECT_EQ(results[0][1].value.double_value, results[1][1].value.double_value);
}

TEST(StatAggregateTest, ParallelGenericPathHandlesExpressionArguments) {
  // COVAR over expressions (not bare columns) exercises the parallel
  // executor's per-row statistical path, including paired NULL skipping.
  const Schema schema(
      "t", {Column("y", ValueType::kDouble), Column("x", ValueType::kDouble)});
  const Value null_value;
  std::vector<Row> rows = {
      Row({Value(1.0), Value(5.0)}),  Row({Value(3.0), Value(9.0)}),
      Row({Value(4.0), Value(7.0)}),  Row({Value(5.0), Value(1.0)}),
      Row({Value(7.0), Value(13.0)}), Row({null_value, Value(42.0)}),
      Row({Value(42.0), null_value})};
  auto y_expr = BinaryExpressionExp(ColumnValueExp("y"), BinaryOperation::kAdd,
                                    ConstantValueExp(Value(0.0)));
  auto x_expr = BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                                    ConstantValueExp(Value(0.0)));
  auto covar = std::make_shared<AggregateExpression>(
      AggregationType::kCovarSamp, std::move(y_expr));
  covar->SetTrailingArgs({std::move(x_expr)});
  std::vector<NamedExpression> aggregates = {NamedExpression("covar", covar)};

  AggregationExecutor serial(std::make_shared<ValuesExecutor>(rows), schema,
                             aggregates);
  Row serial_result;
  ASSERT_TRUE(serial.Next(&serial_result, nullptr));
  ExpectStatValue(serial_result, 0, 4.0);

  ParallelAggregationExecutor parallel(std::make_shared<ValuesExecutor>(rows),
                                       schema, aggregates, 2);
  Row parallel_result;
  ASSERT_TRUE(parallel.Next(&parallel_result, nullptr));
  ExpectStatValue(parallel_result, 0, 4.0);
}

TEST(StatAggregateTest, ParallelPathLargeMixedInputMatchesSerial) {
  // Above the parallel threshold shape: enough rows that workers split the
  // input, mixing INT64 child columns with a DOUBLE trailing column and
  // NULL gaps. Serial and parallel results must agree bit for bit.
  const Schema schema(
      "t", {Column("y", ValueType::kInt64), Column("x", ValueType::kDouble)});
  std::vector<Row> rows;
  for (int64_t i = 0; i < 500; ++i) {
    if (i % 17 == 3) {
      rows.push_back(Row({Value(), Value(static_cast<double>(i))}));
    } else if (i % 17 == 9) {
      rows.push_back(Row({Value(i), Value()}));
    } else {
      rows.push_back(Row({Value(i), Value(static_cast<double>(i) * 1.5)}));
    }
  }
  const std::vector<NamedExpression> aggregates = {
      NamedExpression("corr", StatAggregate(AggregationType::kCorr, "y", "x")),
      NamedExpression("covar_samp",
                      StatAggregate(AggregationType::kCovarSamp, "y", "x")),
      NamedExpression("var_pop",
                      AggregateExpressionExp(AggregationType::kVarPop,
                                             ColumnValueExp("y")))};

  AggregationExecutor serial(std::make_shared<ValuesExecutor>(rows), schema,
                             aggregates);
  Row serial_result;
  ASSERT_TRUE(serial.Next(&serial_result, nullptr));

  ParallelAggregationExecutor parallel(std::make_shared<ValuesExecutor>(rows),
                                       schema, aggregates, 4);
  Row parallel_result;
  ASSERT_TRUE(parallel.Next(&parallel_result, nullptr));

  ASSERT_EQ(serial_result.values_.size(), parallel_result.values_.size());
  for (size_t i = 0; i < serial_result.values_.size(); ++i) {
    SCOPED_TRACE(i);
    if (serial_result[i].IsNull()) {
      ExpectStatNull(parallel_result, i);
    } else {
      EXPECT_EQ(serial_result[i].type, ValueType::kDouble);
      EXPECT_EQ(serial_result[i].value.double_value,
                parallel_result[i].value.double_value);
    }
  }
  // Sanity: the correlation of a perfect line is 1.
  ExpectStatValue(serial_result, 0, 1.0);
}

// ---------------------------------------------------------------------------
// Coverage for previously untested executor building blocks: the
// scalar-subquery guard, the in-memory sort kernel, the
// partitioned bump arena, and the cardinality probe wrapper.
// ---------------------------------------------------------------------------

TEST(PdqSortTest, MatchesOrderingContractAcrossShapes) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});

  // Ascending on the first column, with duplicates preserved.
  std::vector<Row> rows;
  rows.reserve(6);
  for (const int64_t v : {5, 1, 4, 1, 3, 5}) {
    rows.emplace_back(Row({Value(v), Value(v * 10)}));
  }
  PdqSort::Sort(rows, schema,
                {SortExecutor::Key{.expression = ColumnValueExp("a"),
                                   .ascending = true}});
  std::vector<int64_t> keys;
  keys.reserve(rows.size());
  for (const Row& r : rows) {
    keys.push_back(r[0].value.int_value);
  }
  EXPECT_EQ(keys, (std::vector<int64_t>{1, 1, 3, 4, 5, 5}));

  // Descending reverses the order.
  PdqSort::Sort(rows, schema,
                {SortExecutor::Key{.expression = ColumnValueExp("a"),
                                   .ascending = false}});
  keys.clear();
  for (const Row& r : rows) {
    keys.push_back(r[0].value.int_value);
  }
  EXPECT_EQ(keys, (std::vector<int64_t>{5, 5, 4, 3, 1, 1}));
}

TEST(PdqSortTest, TiebreakAndNullPlacement) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  // Ties on `a` fall back to the descending `b` key; a NULL sorts first
  // under the ascending default (nulls_first defaults to ascending).
  std::vector<Row> rows;
  rows.emplace_back(Row({Value(int64_t{2}), Value(int64_t{30})}));
  rows.emplace_back(Row({Value(), Value()}));
  rows.emplace_back(Row({Value(int64_t{2}), Value(int64_t{10})}));
  rows.emplace_back(Row({Value(int64_t{1}), Value(int64_t{99})}));
  PdqSort::Sort(
      rows, schema,
      {SortExecutor::Key{.expression = ColumnValueExp("a"), .ascending = true},
       SortExecutor::Key{.expression = ColumnValueExp("b"),
                         .ascending = false}});
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_TRUE(rows[0][0].IsNull());
  EXPECT_EQ(rows[1][0].value.int_value, 1);
  EXPECT_EQ(rows[2][0].value.int_value, 2);
  EXPECT_EQ(rows[2][1].value.int_value, 30);
  EXPECT_EQ(rows[3][0].value.int_value, 2);
  EXPECT_EQ(rows[3][1].value.int_value, 10);

  // Trivial inputs must be no-ops, not crashes.
  std::vector<Row> none;
  PdqSort::Sort(none, schema,
                {SortExecutor::Key{.expression = ColumnValueExp("a"),
                                   .ascending = true}});
  EXPECT_TRUE(none.empty());
}

TEST(PdqSortTest, KeyEvaluationFailureAbortsBeforeSorting) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  // b == 0 makes the key expression fail.  The comparator cannot abort
  // mid-sort, so the failure must be detected before std::sort runs:
  // otherwise the failing row compares "equal" to everything and breaks
  // strict weak ordering (UB).  The error is reported and the input order
  // is preserved.
  std::vector<Row> rows;
  rows.emplace_back(Row({Value(int64_t{3}), Value(int64_t{1})}));
  rows.emplace_back(Row({Value(int64_t{1}), Value(int64_t{0})}));
  rows.emplace_back(Row({Value(int64_t{2}), Value(int64_t{2})}));
  Status error = Status::kSuccess;
  PdqSort::Sort(
      rows, schema,
      {SortExecutor::Key{.expression = BinaryExpressionExp(
                             ColumnValueExp("a"), BinaryOperation::kDivide,
                             ColumnValueExp("b")),
                         .ascending = true}},
      &error);
  EXPECT_NE(error, Status::kSuccess);
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0].value.int_value, 3);
  EXPECT_EQ(rows[1][0].value.int_value, 1);
  EXPECT_EQ(rows[2][0].value.int_value, 2);
}

// The no-error-pointer overload used to skip validation and let the key
// comparator read past the end of a partially materialized key vector.
TEST(PdqSortTest, FailedKeyWithoutErrorPointerDoesNotReadPastShortVector) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.emplace_back(Row({Value(int64_t{3}), Value(int64_t{1})}));
  rows.emplace_back(Row({Value(int64_t{1}), Value(int64_t{0})}));  // div by 0
  rows.emplace_back(Row({Value(int64_t{2}), Value(int64_t{2})}));
  const std::vector<Row> original = rows;
  PdqSort::Sort(
      rows, schema,
      {SortExecutor::Key{.expression = BinaryExpressionExp(
                             ColumnValueExp("a"), BinaryOperation::kDivide,
                             ColumnValueExp("b")),
                         .ascending = true}});
  // With no failure reported the sort must simply leave the input untouched.
  EXPECT_EQ(rows, original);
}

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

TEST(DrainErrorPropagationTest, AggregationJitSumForwardsChildError) {
  // A JIT'ed SUM over a failing child must fail the whole drain
  // as a sticky error, never as a partial sum emitted with success.
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  AggregationExecutor agg(
      std::make_shared<DrainFailingRows>(
          std::vector<Row>{Row({Value(int64_t{10})}), Row({Value(int64_t{20})}),
                           Row({Value(int64_t{30})})},
          2),
      schema,
      {NamedExpression("total",
                       std::make_shared<AggregateExpression>(
                           AggregationType::kSum, ColumnValueExp("v")))});

  Row row;
  EXPECT_FALSE(agg.Next(&row, nullptr));
  EXPECT_NE(agg.GetStatus(), Status::kSuccess);
}

TEST(DrainErrorPropagationTest, CrossJoinForwardsLeftError) {
  const Schema left_schema("l", {Column("v", ValueType::kInt64)});
  const Schema right_schema("r", {Column("w", ValueType::kInt64)});
  CrossJoin join(
      std::make_shared<DrainFailingRows>(
          std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})},
          1),
      std::make_shared<ValuesExecutor>(
          std::vector<Row>{Row({Value(int64_t{5})})}));

  Row row;
  ASSERT_TRUE(join.Next(&row, nullptr));
  EXPECT_EQ(row[0], Value(int64_t{1}));
  // The left side fails after its last row; the join must report that error
  // instead of ending as a clean EOF with a truncated right pairing.
  EXPECT_FALSE(join.Next(&row, nullptr));
  EXPECT_NE(join.GetStatus(), Status::kSuccess);
}

TEST(DrainErrorPropagationTest, AuditHashJoinReportsSpillReadErrorAtEof) {
  struct Restore {
    size_t budget = QueryMemoryBudget::Global().Limit();
    std::optional<std::string> temp;
    std::filesystem::path directory;
    Restore() {
      if (const char* current = ::tinylamb::platform::GetEnv("TINYLAMB_TEMP")) {
        temp = current;
      }
      directory = std::filesystem::temp_directory_path() /
                  ("tinylamb-audit-spill-" + RandomString());
      platform::SetEnv("TINYLAMB_TEMP", directory.c_str());
      QueryMemoryBudget::Global().ResetForTest(65536);
    }
    Restore(const Restore&) = delete;
    Restore& operator=(const Restore&) = delete;
    Restore(Restore&&) = delete;
    Restore& operator=(Restore&&) = delete;
    ~Restore() {
      QueryMemoryBudget::Global().ResetForTest(budget);
      if (temp) {
        platform::SetEnv("TINYLAMB_TEMP", temp->c_str());
      } else {
        platform::UnsetEnv("TINYLAMB_TEMP");
      }
      std::error_code error;
      std::filesystem::remove_all(directory, error);
    }
  } restore;
  std::vector<Row> probe;
  std::vector<Row> build;
  probe.reserve(10000);
  build.reserve(32);
  for (int64_t i = 0; i < 10000; ++i) {
    probe.emplace_back(Row({Value(i % 32), Value(std::string(128, 'x'))}));
  }
  for (int64_t i = 0; i < 32; ++i) {
    build.emplace_back(Row({Value(i)}));
  }
  HashJoin join(std::make_shared<ValuesExecutor>(std::move(probe)), {0},
                std::make_shared<ValuesExecutor>(std::move(build)), {0},
                HashJoinMode::kInMemory, 1);
  Row row;
  ASSERT_TRUE(join.Next(&row, nullptr));
  size_t files = 0;
  for (const auto& file :
       std::filesystem::directory_iterator(restore.directory)) {
    std::filesystem::remove(file.path());
    ++files;
  }
  ASSERT_GT(files, 0U);
  size_t emitted = 1;
  while (join.Next(&row, nullptr)) {
    ++emitted;
  }
  EXPECT_LT(emitted, 10000U);
  EXPECT_NE(join.GetStatus(), Status::kSuccess);
}

TEST(AggregateAuditTest, TypedOverflowStopsWithoutReplayingTheBatch) {
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  for (bool floating : {false, true}) {
    const Expression argument =
        floating ? ConstantValueExp(Value(1e308)) : ColumnValueExp("v");
    AggregationExecutor aggregate(
        std::make_shared<ValuesExecutor>(
            std::vector<Row>{Row({Value(std::numeric_limits<int64_t>::max())}),
                             Row({Value(1)})}),
        schema,
        {NamedExpression("n", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("*"))),
         NamedExpression(
             "s", AggregateExpressionExp(AggregationType::kSum, argument))});
    Row row;
    EXPECT_NO_THROW(EXPECT_FALSE(aggregate.Next(&row, nullptr)));
    EXPECT_NE(aggregate.GetStatus(), Status::kSuccess);
  }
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

TEST(AggregateAuditTest, ParallelSumOverflowReturnsStatus) {
  const Schema schema("s", {Column("v", ValueType::kInt64)});
  std::vector<Row> rows(8192, Row({Value(int64_t{1} << 50)}));
  ParallelAggregationExecutor aggregate(
      std::make_shared<ValuesExecutor>(rows), schema,
      {NamedExpression("sum", AggregateExpressionExp(AggregationType::kSum,
                                                     ColumnValueExp("v")))},
      2);
  DataChunk output;
  EXPECT_NO_THROW(EXPECT_EQ(aggregate.NextBatch(&output), 0U));
  EXPECT_EQ(aggregate.GetStatus(), Status::kIsInfinity);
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

TEST(JoinAuditTest, BiasedKeysRequireBothSignedIntegerDomains) {
  const Expression predicate = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "v")),
                          BinaryOperation::kAdd, ConstantValueExp(Value(5))),
      BinaryOperation::kEquals, ColumnValueExp(ColumnName("r", "v")));
  const Schema right("r", {Column("v", ValueType::kInt64)});
  Column unsigned_column("v", ValueType::kInt64);
  unsigned_column.SetUnsigned(true);
  for (const Column& column : {unsigned_column, Column("v", ValueType::kDouble),
                               Column("v", ValueType::kVarChar)}) {
    const Schema left("l", {column});
    EXPECT_TRUE(
        relational_detail::EqualityKeys(left, right, {predicate}).empty());
  }
  EXPECT_EQ(
      relational_detail::EqualityKeys(
          Schema("l", {Column("v", ValueType::kInt64)}), right, {predicate})
          .size(),
      1U);
}

class AuditPositionedRows final : public ExecutorBase {
 public:
  AuditPositionedRows(size_t count, page_id_t page)
      : count_(count), page_(page) {}
  size_t NextBatch(DataChunk* output,
                   size_t max_rows = kDefaultVectorSize) override {
    output->Reset();
    while (offset_ < count_ && output->Size() < max_rows) {
      output->Append(Row({Value(1)}),
                     RowPosition(page_, static_cast<slot_t>(offset_++)));
    }
    return output->Size();
  }
  void Dump(std::ostream& output, int /*indent*/) const override {
    output << "AuditPositionedRows";
  }

 private:
  size_t count_;
  page_id_t page_;
  size_t offset_ = 0;
};

TEST(JoinAuditTest, NullAwareAntiIncludesNullProbeForEmptyBuild) {
  const std::vector<Row> rows{Row({Value()}), Row({Value(7)})};
  SharedBuildParallelHashJoin join(
      std::make_shared<ValuesExecutor>(rows), {0},
      std::make_shared<ValuesExecutor>(std::vector<Row>{}), {0}, 2,
      JoinKind::kNullAwareAnti);
  std::vector<Row> result;
  Row row;
  while (join.Next(&row, nullptr)) {
    result.push_back(row);
  }
  EXPECT_EQ(join.GetStatus(), Status::kSuccess);
  EXPECT_EQ(result, rows);
}

TEST(JoinAuditTest, SharedBuildKeepsLeftRowPositionsWhenBuildSideFlips) {
  for (const size_t left_count : {size_t{1}, size_t{100}}) {
    SharedBuildParallelHashJoin join(
        std::make_shared<AuditPositionedRows>(left_count, 11), {0},
        std::make_shared<AuditPositionedRows>(100, 22), {0}, 2,
        JoinKind::kInner);
    Row row;
    RowPosition position;
    size_t count = 0;
    while (join.Next(&row, &position)) {
      EXPECT_EQ(position.page_id, 11U);
      ++count;
    }
    EXPECT_EQ(join.GetStatus(), Status::kSuccess);
    EXPECT_EQ(count, left_count * 100);
  }
}

class AuditThrowingRows final : public ExecutorBase {
 public:
  size_t NextBatch(DataChunk* /*output*/, size_t /*max_rows*/) override {
    throw std::runtime_error("injected worker allocation failure");
  }
  void Dump(std::ostream& output, int /*indent*/) const override {
    output << "AuditThrowingRows";
  }
};

TEST(JoinAuditTest, HashJoinConvertsExceptionsToStickyStatus) {
  HashJoin join(
      std::make_shared<ValuesExecutor>(std::vector<Row>{Row({Value(1)})}), {0},
      std::make_shared<AuditThrowingRows>(), {0});
  DataChunk output;
  EXPECT_NO_THROW(EXPECT_EQ(join.NextBatch(&output), 0U));
  EXPECT_EQ(join.GetStatus(), Status::kRuntimeError);
  EXPECT_NO_THROW(EXPECT_EQ(join.NextBatch(&output), 0U));
  EXPECT_EQ(join.GetStatus(), Status::kRuntimeError);
}

TEST(TopNExecutorTest,
     StreamingWithTiesMatchesFullSortAcrossNullsOffsetAndEvictions) {
  ScopedEnvVar fetch_ties_env("TINYLAMB_DISABLE_OUTER_FETCH_TIES", nullptr);
  const Schema schema("t", {Column("score", ValueType::kInt64),
                            Column("id", ValueType::kInt64)});
  // Mix boundary ties, later strictly better rows evicting prior boundary ties,
  // repeated ties at final boundary, and NULL scores.
  const std::vector<Row> rows{
      Row({Value(int64_t{50}), Value(int64_t{1})}),
      Row({Value(int64_t{30}), Value(int64_t{2})}),
      Row({Value(int64_t{30}), Value(int64_t{3})}),
      Row({Value(int64_t{30}), Value(int64_t{4})}),
      Row({Value(int64_t{40}), Value(int64_t{5})}),  // evicts some 30s
      Row({Value(int64_t{30}), Value(int64_t{6})}),  // evicted/outside capacity
      Row({Value(), Value(int64_t{7})}),
      Row({Value(int64_t{40}), Value(int64_t{8})}),
      Row({Value(int64_t{20}), Value(int64_t{9})}),
      Row({Value(int64_t{40}), Value(int64_t{10})}),
      Row({Value(), Value(int64_t{11})}),
      Row({Value(int64_t{35}), Value(int64_t{12})}),
  };

  auto run_case = [&](bool disable, bool ascending, size_t limit, size_t offset,
                      bool expr_key) -> std::vector<Row> {
    fetch_ties_env.Set(disable ? "1" : nullptr);
    Expression key_expr =
        expr_key ? BinaryExpressionExp(ColumnValueExp(ColumnName("t", "score")),
                                       BinaryOperation::kAdd,
                                       ConstantValueExp(Value(int64_t{0})))
                 : ColumnValueExp(ColumnName("t", "score"));
    TopNExecutor topn(std::make_shared<ValuesExecutor>(rows), schema,
                      {TopNExecutor::Key{.expression = std::move(key_expr),
                                         .ascending = ascending,
                                         .nulls_first = std::nullopt}},
                      limit, offset, /*with_ties=*/true);
    std::vector<Row> out;
    Row row;
    while (topn.Next(&row, nullptr)) {
      out.push_back(std::move(row));
    }
    EXPECT_EQ(topn.GetStatus(), Status::kSuccess);
    return out;
  };

  for (const bool asc : {false, true}) {
    for (const bool expr_key : {false, true}) {
      for (const size_t limit : {size_t{1}, size_t{2}, size_t{3}, size_t{4}}) {
        for (const size_t offset : {size_t{0}, size_t{1}, size_t{2}}) {
          const auto actual = run_case(false, asc, limit, offset, expr_key);
          const auto ref = run_case(true, asc, limit, offset, expr_key);
          EXPECT_EQ(actual, ref) << "asc=" << asc << " expr=" << expr_key
                                 << " limit=" << limit << " offset=" << offset;
        }
      }
    }
  }
}

TEST(WindowEvalTest, EmptyArgsCountMatchesColumnar) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("win_count_empty_" + RandomString()));
  TransactionContext ctx = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("x", ValueType::kInt64)});
  std::vector<Row> rows = {
      Row({Value(), Value()}),
      Row({Value(int64_t{1}), Value()}),
      Row({Value(int64_t{1}), Value(int64_t{42})}),
  };
  Expression win_expr =
      WindowFunctionCallExp("COUNT", {}, {ColumnValueExp("p")}, {});
  const auto* win_ptr =
      dynamic_cast<const WindowFunctionCallExpression*>(win_expr.get());
  ASSERT_NE(win_ptr, nullptr);

  relational_detail::CteMap empty_ctes;
  std::vector<Row> row_copy = rows;
  std::vector<std::vector<Value>> row_out;
  ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
      ctx, {win_ptr}, row_copy, schema, nullptr, empty_ctes, &row_out));

  relational_detail::Relation col_rel;
  col_rel.schema = schema;
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<relational_detail::ColumnarTable>, col_tbl,
      relational_detail::BuildColumnarTableFromRows(schema, rows));
  col_rel.SetColumnarTable(std::move(col_tbl), /*uniform_types=*/true);
  const std::vector<const WindowFunctionCallExpression*> ptrs = {win_ptr};
  const std::vector<std::string> names = {"$win0"};
  ASSIGN_OR_ASSERT_FAIL(
      relational_detail::Relation, col_out,
      relational_detail::ExtendColumnarRelationWithWindows(
          ctx, std::move(col_rel), ptrs, names, nullptr, empty_ctes));
  ASSERT_SUCCESS(col_out.EnsureRowsMaterialized());
  ASSERT_EQ(col_out.rows.size(), rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(row_out[0][i], col_out.rows[i][schema.ColumnCount()])
        << "row " << i;
  }
  EXPECT_EQ(row_out[0][0], Value(int64_t{1}));
  EXPECT_EQ(row_out[0][1], Value(int64_t{2}));
  EXPECT_EQ(row_out[0][2], Value(int64_t{2}));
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

TEST(SetOperationTest, FailedMaterializeLatchesErrorAndNeverReenters) {
  class TransientFailureExecutor : public ExecutorBase {
   public:
    size_t NextBatch(DataChunk* destination, size_t max_rows) override {
      destination->Reset();
      ++calls;
      if (calls == 1) {
        FailWith(StatusError(StatusCode::kIOError, "transient io failure"));
        return 0;
      }
      if (max_rows > 0) {
        destination->Append(Row({Value(int64_t{7})}), RowPosition());
        return 1;
      }
      return 0;
    }
    void Dump(std::ostream& o, int /*indent*/) const override {
      o << "TransientFailureExecutor";
    }
    size_t calls{0};
  };
  auto child = std::make_shared<TransientFailureExecutor>();
  SetOperationExecutor op({child}, SetOperationKind::kUnionAll);
  DataChunk chunk;

  const size_t first = op.NextBatch(&chunk, 8);
  const Status first_status = op.GetStatus();
  const size_t second = op.NextBatch(&chunk, 8);
  const Status second_status = op.GetStatus();

  EXPECT_EQ(first, 0U);
  EXPECT_EQ(first_status, Status::kIOError);
  EXPECT_EQ(second, 0U);
  EXPECT_EQ(chunk.Size(), 0U);
  EXPECT_EQ(second_status, Status::kIOError);
  EXPECT_EQ(child->calls, 1U);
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

TEST(BatchNestedLoopJoinTest, HonorsStatementTimeout) {
  const Schema left_schema("l", {Column("k", ValueType::kInt64)});
  const Schema right_schema("r", {Column("k", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(64);
  for (int64_t i = 0; i < 64; ++i) {
    rows.emplace_back(std::vector<Value>{Value(i)});
  }
  auto left = std::make_shared<ValuesExecutor>(rows);
  auto right = std::make_shared<ValuesExecutor>(rows);
  BatchNestedLoopJoin join(left, left_schema, right, right_schema,
                           ConstantValueExp(Value(int64_t{1})),
                           JoinKind::kInner);
  DataChunk chunk;

  size_t emitted = 0;
  {
    Transaction::ScopedThreadStatementDeadline expired_deadline(1);
    emitted = join.NextBatch(&chunk, 64);
  }

  EXPECT_EQ(emitted, 0U);
  EXPECT_EQ(join.GetStatus(), Status::kQueryCanceled);
}

TEST(SharedBuildParallelHashJoinTest, MatchesArrayKeysContainingNaN) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const Value nan_array = Value::Array({Value(nan)}, "FLOAT64");
  const std::vector<Row> left_rows{Row({nan_array, Value(int64_t{1})})};
  const std::vector<Row> right_rows{Row({nan_array, Value(int64_t{2})})};
  SharedBuildParallelHashJoin join(
      std::make_shared<ValuesExecutor>(left_rows), {0},
      std::make_shared<ValuesExecutor>(right_rows), {0}, 2, JoinKind::kInner);

  std::vector<Row> result;
  Row row;
  while (join.Next(&row, nullptr)) {
    result.push_back(row);
  }

  EXPECT_EQ(join.GetStatus(), Status::kSuccess);
  ASSERT_EQ(result.size(), 1U);
  EXPECT_EQ(result[0][1], Value(int64_t{1}));
  EXPECT_EQ(result[0][3], Value(int64_t{2}));
}

TEST(SharedBuildParallelHashJoinTest, FoldsCaseInsensitiveVarCharKeys) {
  const std::vector<Row> left_rows{
      Row({Value("A").WithCollation(2), Value(int64_t{1})}),
      Row({Value("B"), Value(int64_t{3})})};
  const std::vector<Row> right_rows{
      Row({Value("a").WithCollation(2), Value(int64_t{2})}),
      Row({Value("b").WithCollation(2), Value(int64_t{4})})};
  SharedBuildParallelHashJoin join(
      std::make_shared<ValuesExecutor>(left_rows), {0},
      std::make_shared<ValuesExecutor>(right_rows), {0}, 2, JoinKind::kInner);

  std::vector<Row> result;
  Row row;
  while (join.Next(&row, nullptr)) {
    result.push_back(row);
  }

  EXPECT_EQ(join.GetStatus(), Status::kSuccess);
  EXPECT_EQ(result.size(), 2U);
}

TEST(ParallelAggregationTest, Int64SumDetectsRowOrderOverflowCancelingInBatch) {
  std::vector<Row> rows;
  rows.reserve(1028);
  rows.emplace_back(
      std::vector<Value>{Value(std::numeric_limits<int64_t>::max() - 1)});
  for (int i = 0; i < 1023; ++i) {
    rows.emplace_back(std::vector<Value>{Value(int64_t{0})});
  }
  rows.emplace_back(std::vector<Value>{Value(int64_t{1})});
  rows.emplace_back(std::vector<Value>{Value(int64_t{1})});
  rows.emplace_back(std::vector<Value>{Value(int64_t{-2})});
  rows.emplace_back(std::vector<Value>{Value(int64_t{0})});
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  ParallelAggregationExecutor parallel(
      std::make_shared<ValuesExecutor>(rows), schema,
      std::vector<NamedExpression>{NamedExpression(
          "s",
          AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x")))},
      1);

  Row row;
  const bool produced = parallel.Next(&row, nullptr);

  EXPECT_FALSE(produced);
  EXPECT_EQ(parallel.GetStatus(), Status::kIsInfinity);
}

TEST(AggregationExecutorTest, TypedConstantLogicalAndBitwiseAndUintFallback) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  auto const_src = std::make_shared<ConstantExecutor>(std::vector<Row>{
      Row({Value(int64_t{6})}),
      Row({Value(int64_t{3})}),
      Row({Value()}),
  });
  const std::vector<NamedExpression> aggs{
      NamedExpression("band", AggregateExpressionExp(AggregationType::kBitAnd,
                                                     ColumnValueExp("a"))),
      NamedExpression("bor", AggregateExpressionExp(AggregationType::kBitOr,
                                                    ColumnValueExp("a"))),
      NamedExpression("bxor", AggregateExpressionExp(AggregationType::kBitXor,
                                                     ColumnValueExp("a"))),
      NamedExpression("land",
                      AggregateExpressionExp(AggregationType::kLogicalAnd,
                                             ColumnValueExp("a"))),
      NamedExpression("lor", AggregateExpressionExp(AggregationType::kLogicalOr,
                                                    ColumnValueExp("a"))),
  };
  AggregationExecutor exec(const_src, schema, aggs);
  Row out;

  ASSERT_TRUE(exec.Next(&out, nullptr));
  EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(out[0], Value(int64_t{2}));
  EXPECT_EQ(out[1], Value(int64_t{7}));
  EXPECT_EQ(out[2], Value(int64_t{5}));
  EXPECT_EQ(out[3], Value(int64_t{1}));
  EXPECT_EQ(out[4], Value(int64_t{1}));
  EXPECT_FALSE(exec.Next(&out, nullptr));

  // LogicalOr generic path: false followed by NULL must return 0, not NULL.
  auto false_null_src = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(int64_t{0})}), Row({Value()})});
  AggregationExecutor or_exec(
      false_null_src, schema,
      {NamedExpression("lor",
                       AggregateExpressionExp(AggregationType::kLogicalOr,
                                              ColumnValueExp("a")))});
  ASSERT_TRUE(or_exec.Next(&out, nullptr));
  EXPECT_EQ(or_exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(out[0], Value(int64_t{0}));

  // JIT SUM fallback on runtime-unsigned UINT64 column must detect unsigned
  // overflow rather than silently wrapping signed int64.
  auto uint_src = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(std::numeric_limits<uint64_t>::max()).WithUnsigned()}),
      Row({Value(uint64_t{1}).WithUnsigned()}),
  });
  AggregationExecutor sum_exec(
      uint_src, schema,
      {NamedExpression("s", AggregateExpressionExp(AggregationType::kSum,
                                                   ColumnValueExp("a")))});
  EXPECT_FALSE(sum_exec.Next(&out, nullptr));
  EXPECT_NE(sum_exec.GetStatus(), Status::kSuccess);
}

TEST(ParallelAggregationTest, DistinctAndHeterogeneousColumns) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(64);
  for (int64_t i = 0; i < 64; ++i) {
    rows.push_back(Row({Value(i % 5), Value(i)}));
  }
  auto src = std::make_shared<ValuesExecutor>(rows);
  auto dist_cnt = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                        ColumnValueExp("a"),
                                                        /*distinct=*/true);
  auto dist_sum = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                        ColumnValueExp("a"),
                                                        /*distinct=*/true);
  ParallelAggregationExecutor pagg(
      src, schema,
      {NamedExpression("cnt", dist_cnt), NamedExpression("sum", dist_sum)},
      /*worker_count=*/4);
  Row out;

  ASSERT_TRUE(pagg.Next(&out, nullptr));
  EXPECT_EQ(pagg.GetStatus(), Status::kSuccess);
  EXPECT_EQ(out[0], Value(int64_t{5}));
  EXPECT_EQ(out[1], Value(int64_t{10}));
  EXPECT_FALSE(pagg.Next(&out, nullptr));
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

TEST(ApplyExecutorTest, LatchesErrorWithoutReEmittingOuterRow) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("apply_err_" + RandomString()));
  TransactionContext ctx = db->BeginReadOnlyContext();
  const Schema outer_schema("l", {Column("a", ValueType::kInt64)});
  const Schema inner_schema("r", {Column("b", ValueType::kInt64)});
  auto outer = std::make_shared<ValuesExecutor>(std::vector<Row>{
      Row({Value(int64_t{2})}),
      Row({Value(int64_t{1})}),
  });
  auto inner = std::make_shared<ValuesExecutor>(
      std::vector<Row>{Row({Value(int64_t{1})})});
  Expression diff = BinaryExpressionExp(ColumnValueExp(ColumnName("l", "a")),
                                        BinaryOperation::kSubtract,
                                        ColumnValueExp(ColumnName("r", "b")));
  Expression div_pred = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide, diff),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0})));
  ApplyExecutor apply(ctx, outer_schema, outer, nullptr, "r", inner, div_pred,
                      JoinKind::kLeftOuter, outer_schema + inner_schema,
                      inner_schema);
  DataChunk chunk;

  EXPECT_EQ(apply.NextBatch(&chunk, 8), 0U);
  EXPECT_EQ(apply.GetStatus(), Status::kIsInfinity);
  EXPECT_EQ(apply.NextBatch(&chunk, 8), 0U);
  EXPECT_EQ(apply.GetStatus(), Status::kIsInfinity);
  ASSERT_SUCCESS(ctx.PreCommit());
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

TEST(IncrementalSortExecutorTest, BatchedPullsAndOffsetSkipPropagateCollation) {
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  std::vector<Row> rows{
      Row({Value(int64_t{1}), Value("b")}),
      Row({Value(int64_t{1}), Value("a").WithCollation(2)}),
      Row({Value(int64_t{2}), Value("z")}),
  };
  auto src = std::make_shared<ValuesExecutor>(rows);
  std::vector<SortExecutor::Key> prefix{
      {.expression = ColumnValueExp("p"), .ascending = true}};
  std::vector<SortExecutor::Key> suffix{
      {.expression = ColumnValueExp("s"), .ascending = true}};
  IncrementalSortExecutor inc(src, schema, prefix, suffix);
  EXPECT_TRUE(inc.TryPushOffset(2));
  DataChunk chunk;

  size_t count = 0;
  while (inc.NextBatch(&chunk, 8) != 0) {
    count += chunk.Size();
  }

  EXPECT_EQ(count, 0U);
  EXPECT_NE(inc.GetStatus(), Status::kSuccess);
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

  ASSERT_SUCCESS(PipelineLowering::LowerNode(limit, reader, CustomPlanLowerer{},
                                             &graph, &stream));

  EXPECT_FALSE(stream.scan_origin.has_value());
  ASSERT_SUCCESS(reader.PreCommit());
  db->DeleteAll();
}

TEST(RelationalDerivedExtraTest, PositionalUnionPredicateAndAggChildSafety) {
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("rel_derived_union_" + RandomString()));
  TransactionContext writer = db->BeginContext();
  const Schema s1(
      "t1", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema s2(
      "t2", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, t1, db->CreateTable(writer, s1));
  ASSIGN_OR_ASSERT_FAIL(Table, t2, db->CreateTable(writer, s2));
  ASSERT_SUCCESS(
      t1.Insert(writer.txn_, Row({Value(int64_t{10}), Value(int64_t{20})}))
          .GetStatus());
  ASSERT_SUCCESS(
      t2.Insert(writer.txn_, Row({Value(int64_t{20}), Value(int64_t{10})}))
          .GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());

  TransactionContext reader = db->BeginReadOnlyContext();
  auto head = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression("k", ColumnValueExp("a")),
          NamedExpression("v", ColumnValueExp("b")),
      },
      std::vector<std::string>{"t1"}, Expression{});
  auto branch = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression("v", ColumnValueExp("x")),
          NamedExpression("k", ColumnValueExp("y")),
      },
      std::vector<std::string>{"t2"}, Expression{});
  head->AddSetOperation(SetOperationKind::kUnionAll, branch);

  auto outer = std::make_shared<SelectStatement>();
  outer->SetSources({SelectSource("", "u", head)});
  outer->SetSelectList({NamedExpression("k", ColumnValueExp("k"))});
  outer->SetWhereClause(
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{20}))));

  RelationalExecutor exec(reader, outer);
  DataChunk chunk;
  const size_t n = exec.NextBatch(&chunk, 8);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(n, 1U);
  EXPECT_EQ(chunk.RowAt(0)[0], Value(int64_t{20}));

  auto outer_nested_agg = std::make_shared<SelectStatement>();
  outer_nested_agg->SetSources({SelectSource("", "u", head)});
  outer_nested_agg->SetSelectList({NamedExpression(
      "bad", AggregateExpressionExp(
                 AggregationType::kSum,
                 BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kAdd,
                                     ColumnValueExp("missing_col"))))});
  RelationalExecutor bad_exec(reader, outer_nested_agg);
  DataChunk bad_chunk;
  EXPECT_EQ(bad_exec.NextBatch(&bad_chunk, 8), 0U);
  EXPECT_NE(bad_exec.GetStatus(), Status::kSuccess);

  ASSERT_SUCCESS(reader.PreCommit());
  db->DeleteAll();
}

TEST(RelationalExtraSafetyTest, NextBatchDoesNotRetryAfterFailure) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("rel_no_retry_" + RandomString()));
  TransactionContext writer = db->BeginContext();
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(writer, schema));
  ASSERT_SUCCESS(
      tbl.Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{2})}))
          .GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());

  TransactionContext reader = db->BeginReadOnlyContext();
  auto stmt = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression("missing", ColumnValueExp("missing_col"))},
      std::vector<std::string>{"t"}, Expression{});
  RelationalExecutor exec(reader, stmt);

  DataChunk first;
  EXPECT_EQ(exec.NextBatch(&first, 8), 0U);
  const Status first_status = exec.GetStatus();
  EXPECT_NE(first_status, Status::kSuccess);

  DataChunk second;
  EXPECT_EQ(exec.NextBatch(&second, 8), 0U);
  EXPECT_EQ(exec.GetStatus(), first_status);

  ASSERT_SUCCESS(reader.PreCommit());
  db->DeleteAll();
}

TEST(RelationalExtraSafetyTest, IntersectByNameAlignsColumnsByName) {
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("rel_intersect_byname_" + RandomString()));
  TransactionContext writer = db->BeginContext();
  const Schema s1(
      "t1", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema s2(
      "t2", {Column("b", ValueType::kInt64), Column("a", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, t1, db->CreateTable(writer, s1));
  ASSIGN_OR_ASSERT_FAIL(Table, t2, db->CreateTable(writer, s2));
  ASSERT_SUCCESS(
      t1.Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{2})}))
          .GetStatus());
  ASSERT_SUCCESS(
      t2.Insert(writer.txn_, Row({Value(int64_t{2}), Value(int64_t{1})}))
          .GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());

  TransactionContext reader = db->BeginReadOnlyContext();
  auto head = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("a", ColumnValueExp("a")),
                                   NamedExpression("b", ColumnValueExp("b"))},
      std::vector<std::string>{"t1"}, Expression{});
  auto branch = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("b", ColumnValueExp("b")),
                                   NamedExpression("a", ColumnValueExp("a"))},
      std::vector<std::string>{"t2"}, Expression{});
  SetOperationMatch by_name_match;
  by_name_match.by_name = true;
  head->AddSetOperation(SetOperationKind::kIntersect, branch, by_name_match);

  RelationalExecutor exec(reader, head);
  DataChunk chunk;
  const size_t n = exec.NextBatch(&chunk, 8);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(n, 1U);
  EXPECT_EQ(chunk.RowAt(0)[0], Value(int64_t{1}));
  EXPECT_EQ(chunk.RowAt(0)[1], Value(int64_t{2}));

  ASSERT_SUCCESS(reader.PreCommit());
  db->DeleteAll();
}

TEST(RelationalExtraSafetyTest, RecursiveCteAppliesOrderByLimitAndOffset) {
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("rel_rec_cte_order_" + RandomString()));
  TransactionContext writer = db->BeginContext();
  const Schema s("seed", {Column("v", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, seed, db->CreateTable(writer, s));
  ASSERT_SUCCESS(
      seed.Insert(writer.txn_, Row({Value(int64_t{1})})).GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());

  auto cte_body = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("n", ColumnValueExp("v"))},
      std::vector<std::string>{"seed"}, Expression{});
  auto rec_branch = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression(
          "n", BinaryExpressionExp(ColumnValueExp("n"), BinaryOperation::kAdd,
                                   ConstantValueExp(Value(int64_t{1}))))},
      std::vector<std::string>{"r"},
      BinaryExpressionExp(ColumnValueExp("n"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{4}))));
  cte_body->AddUnionAll(rec_branch);
  SelectStatement::OrderByTerm desc_n;
  desc_n.expression = ColumnValueExp("n");
  desc_n.ascending = false;
  cte_body->SetOrderBy({desc_n});
  cte_body->SetLimit(1);
  cte_body->SetOffset(1);

  auto outer = std::make_shared<SelectStatement>();
  outer->AddRecursiveWithQuery("r", cte_body);
  outer->SetSources(
      {SelectSource("r", "r", nullptr, JoinType::kCross, nullptr)});
  outer->SetSelectList({NamedExpression("n", ColumnValueExp("n"))});

  TransactionContext reader = db->BeginReadOnlyContext();
  RelationalExecutor exec(reader, outer);
  DataChunk chunk;
  const size_t n = exec.NextBatch(&chunk, 8);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(n, 1U);
  EXPECT_EQ(chunk.RowAt(0)[0], Value(int64_t{3}));

  ASSERT_SUCCESS(reader.PreCommit());
  db->DeleteAll();
}

TEST(RelationalExtraSafetyTest, GroupedCteDistinctOnAndBranchForUpdateSafety) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("rel_cte_diston_" + RandomString()));
  TransactionContext writer = db->BeginContext();
  const Schema sc("items", {Column("k", ValueType::kInt64),
                            Column("grp", ValueType::kInt64)});
  const Schema sp("peer", {Column("k", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, items, db->CreateTable(writer, sc));
  ASSIGN_OR_ASSERT_FAIL(Table, peer, db->CreateTable(writer, sp));
  ASSERT_SUCCESS(
      items.Insert(writer.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
          .GetStatus());
  ASSERT_SUCCESS(
      items.Insert(writer.txn_, Row({Value(int64_t{2}), Value(int64_t{10})}))
          .GetStatus());
  ASSERT_SUCCESS(
      peer.Insert(writer.txn_, Row({Value(int64_t{2})})).GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());

  auto cte_body = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression("k", ColumnValueExp("k")),
          NamedExpression("grp", ColumnValueExp("grp")),
          NamedExpression("c", AggregateExpressionExp(AggregationType::kCount,
                                                      ColumnValueExp("*")))},
      std::vector<std::string>{"items"}, Expression{});
  cte_body->SetGroupBy({ColumnValueExp("k"), ColumnValueExp("grp")});
  cte_body->SetDistinctOn({ColumnValueExp("grp")});
  SelectStatement::OrderByTerm asc_grp;
  asc_grp.expression = ColumnValueExp("grp");
  asc_grp.ascending = true;
  SelectStatement::OrderByTerm asc_k;
  asc_k.expression = ColumnValueExp("k");
  asc_k.ascending = true;
  cte_body->SetOrderBy({asc_grp, asc_k});

  auto outer = std::make_shared<SelectStatement>();
  outer->AddWithQuery("g", cte_body);
  outer->SetSources(
      {SelectSource("g", "g", nullptr, JoinType::kCross, nullptr),
       SelectSource("peer", "peer", nullptr, JoinType::kCross, nullptr)});
  outer->SetSelectList(
      {NamedExpression("gk", ColumnValueExp(ColumnName("g", "k")))});
  outer->SetWhereClause(BinaryExpressionExp(
      ColumnValueExp(ColumnName("g", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("peer", "k"))));

  TransactionContext reader = db->BeginReadOnlyContext();
  RelationalExecutor exec(reader, outer);
  DataChunk chunk;
  const size_t n = exec.NextBatch(&chunk, 8);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(n, 0U);

  ASSERT_SUCCESS(reader.PreCommit());
  db->DeleteAll();
}

TEST(ParallelScanLSTableTimeoutTest, FoldAndWorkerPathsPollStatementDeadline) {
  const std::string db_name = "lstable_timeout_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext writer = db->BeginContext();
    const Schema schema("items", {Column("v", ValueType::kInt64),
                                  Column("tag", ValueType::kVarChar)});
    ASSERT_SUCCESS(db->CreateTable(writer, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(writer, "items"));
    for (int64_t i = 0; i < 600; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(writer.txn_,
                     Row({Value(i), Value("tag_" + std::to_string(i % 7))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }

  TransactionContext reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(reader, "items"));
  ASSERT_NE(BuildLSTableStore(reader.txn_, tbl), nullptr);

  const Transaction::ScopedThreadStatementDeadline expired(-1);
  ASSERT_EQ(Transaction::CheckThreadStatementTimeout(),
            StatusCode::kQueryCanceled);

  {
    ParallelScan scan(reader.txn_, tbl, 2);
    auto folded = scan.TryFoldLSTableBlocks(
        2, [](size_t, const LSTablePageBlock&, const uint32_t*, size_t) {
          return Status::kSuccess;
        });
    EXPECT_EQ(folded.GetStatus(), StatusCode::kQueryCanceled);
    EXPECT_EQ(scan.GetStatus(), StatusCode::kQueryCanceled);
  }

  {
    ParallelScan scan(reader.txn_, tbl, 2, 8, std::vector<slot_t>{0});
    auto folded = scan.TryFoldTypedMorsels(
        [](size_t, const TypedCellBatch&) { return Status::kSuccess; });
    EXPECT_EQ(folded.GetStatus(), StatusCode::kQueryCanceled);
    EXPECT_EQ(scan.GetStatus(), StatusCode::kQueryCanceled);
  }

  {
    ParallelScan scan(reader.txn_, tbl, 2);
    const Expression pred =
        BinaryExpressionExp(ColumnValueExp("tag"), BinaryOperation::kEquals,
                            ConstantValueExp(Value("tag_1")));
    std::vector<Expression> conjuncts{pred};
    auto filter =
        relational_detail::CompileScanFilter(conjuncts, tbl.GetSchema());
    auto programs =
        relational_detail::CompileWorkerFilter(filter, tbl.GetSchema());
    ASSERT_TRUE(programs.complete);
    scan.SetRowFilter(std::move(conjuncts), std::move(filter),
                      std::move(programs));
    auto counted = scan.TryCountDictionaryMatches();
    EXPECT_EQ(counted.GetStatus(), StatusCode::kQueryCanceled);
    EXPECT_EQ(scan.GetStatus(), StatusCode::kQueryCanceled);
  }

  {
    ParallelScan scan(reader.txn_, tbl, 2);
    DataChunk chunk;
    EXPECT_EQ(scan.NextBatch(&chunk, 64), 0U);
    EXPECT_EQ(scan.GetStatus(), StatusCode::kQueryCanceled);
  }

  ASSERT_SUCCESS(reader.Abort());
  db->DeleteAll();
}

TEST(ExecutorExtraTest, ParallelScanSetRowFilterGuardsOrderedAndStarted) {
  const std::string name = "ps_rowfilter_guard_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const Schema schema("t", {Column("id", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(tx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(tx, "t"));
    ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value(int64_t{1})})).GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  TransactionContext reader = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(reader, "t"));
  const Expression pred =
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));

  {
    ParallelScan ordered_scan(reader.txn_, tbl, 2, 8, std::nullopt, {},
                              /*ordered=*/true);
    std::vector<Expression> conjuncts{pred};
    auto filter =
        relational_detail::CompileScanFilter(conjuncts, tbl.GetSchema());
    auto programs =
        relational_detail::CompileWorkerFilter(filter, tbl.GetSchema());
    ordered_scan.SetRowFilter(std::move(conjuncts), std::move(filter),
                              std::move(programs));
    EXPECT_EQ(ordered_scan.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  }

  {
    ParallelScan started_scan(reader.txn_, tbl, 2);
    DataChunk chunk;
    (void)started_scan.NextBatch(&chunk, 16);
    std::vector<Expression> conjuncts{pred};
    auto filter =
        relational_detail::CompileScanFilter(conjuncts, tbl.GetSchema());
    auto programs =
        relational_detail::CompileWorkerFilter(filter, tbl.GetSchema());
    started_scan.SetRowFilter(std::move(conjuncts), std::move(filter),
                              std::move(programs));
    EXPECT_EQ(started_scan.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  }

  ASSERT_SUCCESS(reader.Abort());
  db->DeleteAll();
}

TEST(ExecutorExtraTest, FullScanTryFoldTypedBatchesReleasesLockDuringCallback) {
  const std::string name = "fs_fold_reentrant_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const Schema schema("t", {Column("id", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(tx, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(tx, "t"));
    ASSERT_SUCCESS(tbl.Insert(tx.txn_, Row({Value(int64_t{10})})).GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  TransactionContext reader = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(reader, "t"));
  FullScan scan(reader.txn_, tbl);

  size_t seen = 0;
  auto folded = scan.TryFoldTypedBatches([&](size_t, const TypedCellBatch& b) {
    seen += b.rows;
    // Re-entering a state_mutex_-guarded method must not self-deadlock.
    EXPECT_FALSE(scan.AttachRuntimeFilter(nullptr, 0, ValueType::kInt64));
    return Status::kSuccess;
  });

  ASSERT_TRUE(folded.HasValue());
  EXPECT_TRUE(folded.Value());
  EXPECT_EQ(seen, 1U);
  ASSERT_SUCCESS(reader.Abort());
  db->DeleteAll();
}

TEST(ExecutorExtraTest,
     CollectAndCountTableRefsVisitSampleVectorSearchDistinctOn) {
  SelectStatement stmt;
  SelectSource src;
  src.table = "base_t";
  TableSampleSpec sample;
  auto sample_sub = std::make_shared<SelectStatement>();
  sample_sub->SetSources({SelectSource("sample_dim", "")});
  sample.size =
      std::make_shared<QueryExpression>(sample_sub, nullptr, false, false);
  src.sample = std::move(sample);

  VectorSearchSpec vs;
  vs.table = "base_t";
  vs.column = "emb";
  auto vs_sub = std::make_shared<SelectStatement>();
  vs_sub->SetSources({SelectSource("vs_dim", "")});
  vs.query = std::make_shared<QueryExpression>(vs_sub, nullptr, false, false);
  src.vector_search = std::move(vs);
  stmt.SetSources({std::move(src)});

  auto dist_sub = std::make_shared<SelectStatement>();
  dist_sub->SetSources({SelectSource("distinct_dim", "")});
  stmt.SetDistinctOn(
      {std::make_shared<QueryExpression>(dist_sub, nullptr, false, false)});

  std::unordered_set<std::string> refs;
  relational_detail::CollectStatementTableRefs(stmt, {}, &refs);
  std::unordered_map<std::string, size_t> counts;
  relational_detail::CountStatementTables(stmt, &counts);

  EXPECT_TRUE(refs.contains("base_t"));
  EXPECT_TRUE(refs.contains("sample_dim"));
  EXPECT_TRUE(refs.contains("vs_dim"));
  EXPECT_TRUE(refs.contains("distinct_dim"));
  EXPECT_EQ(counts["base_t"], 1U);
  EXPECT_EQ(counts["sample_dim"], 1U);
  EXPECT_EQ(counts["vs_dim"], 1U);
  EXPECT_EQ(counts["distinct_dim"], 1U);
}

TEST(ExecutorExtraTest, MergeJoinFullOuterEmptyLeftRecoversPadWidth) {
  const Schema left_schema(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema right_schema("r", {Column("k", ValueType::kInt64)});
  const Schema combined = left_schema + right_schema;
  MergeJoin join(
      std::make_shared<ConstantExecutor>(std::vector<Row>{}), {0},
      std::make_shared<ConstantExecutor>(std::vector<Row>{Row({Value(7)})}),
      {0}, JoinKind::kFullOuter, /*left_width=*/0, /*right_width=*/0,
      Expression(), combined);

  DataChunk out;
  ASSERT_EQ(join.NextBatch(&out), 1U);
  ASSERT_EQ(join.GetStatus(), Status::kSuccess);
  const Row row = out.RowAt(0);
  ASSERT_EQ(row.values_.size(), 3U);
  EXPECT_TRUE(row[0].IsNull());
  EXPECT_TRUE(row[1].IsNull());
  EXPECT_EQ(row[2], Value(int64_t{7}));
}

TEST(ExecutorExtraTest, SelectionSimdStringHandlesTimestampTextSemantics) {
  const Schema schema("t", {Column("a", ValueType::kVarChar),
                            Column("b", ValueType::kVarChar)});
  const std::vector<Row> rows{
      Row({Value("2024-01-01T10:00:00+09:00"), Value("2024-01-01T01:00:00Z")}),
      Row({Value("2024-01-01T10:00:00+09:00"), Value("2024-01-01T02:00:00Z")})};

  // Const comparison: 10:00+09 == 01:00Z in instant order, not byte order.
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    Expression pred =
        BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                            ConstantValueExp(Value("2024-01-01T01:00:00Z")));
    Selection sel(pred, schema, std::move(src));
    DataChunk out;
    ASSERT_EQ(sel.NextBatch(&out), 2U);
    EXPECT_EQ(sel.GetStatus(), Status::kSuccess);
  }

  // Col-col comparison: 10:00+09 == 01:00Z for row 0, and 10:00+09 < 02:00Z for
  // row 1 (byte order would invert the '<').
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    Expression pred = BinaryExpressionExp(
        ColumnValueExp("a"), BinaryOperation::kLessThan, ColumnValueExp("b"));
    Selection sel(pred, schema, std::move(src));
    DataChunk out;
    ASSERT_EQ(sel.NextBatch(&out), 1U);
    EXPECT_EQ(sel.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.RowAt(0)[1], Value("2024-01-01T02:00:00Z"));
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

  // TopNExecutor
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    TopNExecutor topn(std::move(src), schema,
                      {TopNExecutor::Key{.expression = ColumnValueExp("k"),
                                         .ascending = true,
                                         .nulls_first = std::nullopt}},
                      /*limit=*/5, /*offset=*/0);
    const Transaction::ScopedThreadStatementDeadline expired(1);
    DataChunk out;
    EXPECT_EQ(topn.NextBatch(&out), 0U);
    EXPECT_EQ(topn.GetStatus(), Status::kQueryCanceled);
  }

  // MergeAppendExecutor
  {
    auto s1 = std::make_shared<ConstantExecutor>(rows);
    auto s2 = std::make_shared<ConstantExecutor>(rows);
    MergeAppendExecutor ma({std::move(s1), std::move(s2)}, {schema, schema},
                           schema,
                           {SortExecutor::Key{.expression = ColumnValueExp("k"),
                                              .ascending = true,
                                              .nulls_first = std::nullopt}});
    const Transaction::ScopedThreadStatementDeadline expired(1);
    DataChunk out;
    EXPECT_EQ(ma.NextBatch(&out), 0U);
    EXPECT_EQ(ma.GetStatus(), Status::kQueryCanceled);
  }

  // ParallelAggregationExecutor (worker deadline inheritance + poll)
  {
    auto src = std::make_shared<ConstantExecutor>(rows);
    ParallelAggregationExecutor pagg(
        std::move(src), schema,
        {NamedExpression("c", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("k")))},
        /*worker_count=*/2);
    const Transaction::ScopedThreadStatementDeadline expired(1);
    DataChunk out;
    EXPECT_EQ(pagg.NextBatch(&out), 0U);
    EXPECT_EQ(pagg.GetStatus(), Status::kQueryCanceled);
  }

  // ZigZagJoin LoadLeft poll (all-NULL left input)
  {
    std::vector<Row> null_left(16, Row({Value()}));
    auto left = std::make_shared<ConstantExecutor>(null_left);
    auto right = std::make_shared<ConstantExecutor>(std::vector<Row>{});
    ZigZagJoin zz(
        std::move(left), 0, std::move(right), 0, BinaryOperation::kLessThan,
        ConstantValueExp(Value(int64_t{1})), schema + schema, schema + schema);
    const Transaction::ScopedThreadStatementDeadline expired(1);
    DataChunk out;
    EXPECT_EQ(zz.NextBatch(&out), 0U);
    EXPECT_EQ(zz.GetStatus(), Status::kQueryCanceled);
  }
}

TEST(ExecSafetyTest, SetOperationCanonicalizesStructAndBytes) {
  const std::string nul_a("x\0y", 3);
  const std::string nul_b("x\0z", 3);
  const Value struct_left_ci = Value::Struct(
      {{"a", ApplyCollation(Value("Alpha"), Collation::kCaseInsensitive)},
       {"b", Value(std::numeric_limits<double>::quiet_NaN())},
       {"c", Value(-0.0)},
       {"d",
        Value::Array({ApplyCollation(Value("Hi"), Collation::kCaseInsensitive)},
                     "STRING")}});
  const Value struct_right_ci = Value::Struct(
      {{"renamed_a", Value("alpha")},
       {"renamed_b", Value(std::numeric_limits<double>::quiet_NaN())},
       {"renamed_c", Value(0.0)},
       {"renamed_d", Value::Array({Value("hi")}, "STRING")}});
  const Value struct_distinct =
      Value::Struct({{"a", Value("beta")},
                     {"b", Value(1.0)},
                     {"c", Value(0.0)},
                     {"d", Value::Array({Value("lo")}, "STRING")}});
  const std::vector<Row> left_rows{
      Row({struct_left_ci, Value::Bytes(nul_a)}),
      Row({struct_distinct, Value::VectorFromPayload("vec")}),
      Row({struct_distinct, Value::Bytes("vec")})};
  const std::vector<Row> right_rows{
      Row({struct_right_ci, Value::Bytes(nul_a)}),
      Row({struct_distinct, Value::Bytes(nul_b)})};
  auto drain_set = [&](SetOperationKind kind, size_t budget_limit) {
    auto& budget = QueryMemoryBudget::Global();
    const size_t prev_limit = budget.Limit();
    const ScopeExit restore([&] { budget.ResetForTest(prev_limit); });
    if (budget_limit != 0) {
      budget.ResetForTest(budget_limit);
    }
    SetOperationExecutor exec({std::make_shared<ValuesExecutor>(left_rows),
                               std::make_shared<ValuesExecutor>(right_rows)},
                              kind);
    std::vector<Row> out;
    Row row;
    while (exec.Next(&row, nullptr)) {
      out.push_back(std::move(row));
      row = Row();
    }
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    return out;
  };

  const auto union_resident = drain_set(SetOperationKind::kUnion, 0);
  const auto union_spilled = drain_set(SetOperationKind::kUnion, 128);
  const auto intersect_spilled = drain_set(SetOperationKind::kIntersect, 128);
  const auto except_spilled = drain_set(SetOperationKind::kExcept, 128);

  EXPECT_EQ(union_resident.size(), 4U);
  EXPECT_EQ(union_spilled.size(), 4U);
  ASSERT_EQ(intersect_spilled.size(), 1U);
  EXPECT_EQ(intersect_spilled[0][1], Value::Bytes(nul_a));
  EXPECT_EQ(except_spilled.size(), 2U);
}

TEST(ExecSafetyTest, AggregationDistinctAndExtremaStructBytesAndOom) {
  const Schema schema("agg_safety", {Column("s", ValueType::kStruct),
                                     Column("b", ValueType::kBytes)});
  const std::vector<Row> rows{
      Row({Value::Struct({{"k", ApplyCollation(Value("One"),
                                               Collation::kCaseInsensitive)},
                          {"d", Value(-0.0)}}),
           Value::Bytes(std::string("p\0a", 3))}),
      Row({Value::Struct(
               {{"other_k",
                 ApplyCollation(Value("one"), Collation::kCaseInsensitive)},
                {"d", Value(0.0)}}),
           Value::VectorFromPayload(std::string("p\0a", 3))}),
      Row({Value::Struct({{"k", Value("two")}, {"d", Value(2.0)}}),
           Value::Bytes(std::string("p\0a", 3))})};
  AggregationExecutor distinct_exec(
      std::make_shared<ValuesExecutor>(rows), schema,
      {NamedExpression("ds", AggregateExpressionExp(AggregationType::kCount,
                                                    ColumnValueExp("s"),
                                                    /*distinct=*/true)),
       NamedExpression("db", AggregateExpressionExp(AggregationType::kCount,
                                                    ColumnValueExp("b"),
                                                    /*distinct=*/true)),
       NamedExpression("min_b", AggregateExpressionExp(AggregationType::kMin,
                                                       ColumnValueExp("b"))),
       NamedExpression("max_b", AggregateExpressionExp(AggregationType::kMax,
                                                       ColumnValueExp("b")))});

  Row out;
  ASSERT_TRUE(distinct_exec.Next(&out, nullptr));
  EXPECT_EQ(distinct_exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(out[0], Value(int64_t{2}));
  EXPECT_EQ(out[1], Value(int64_t{2}));
  EXPECT_EQ(out[2], Value::Bytes(std::string("p\0a", 3)));
  EXPECT_EQ(out[3], Value::VectorFromPayload(std::string("p\0a", 3)));

  const Schema mixed_schema("mixed", {Column("v", ValueType::kNull)});
  AggregationExecutor bad_min(
      std::make_shared<ValuesExecutor>(
          std::vector<Row>{Row({Value::Struct({{"a", Value(int64_t{1})}})}),
                           Row({Value::Struct({{"a", Value("str")}})})}),
      mixed_schema,
      {NamedExpression("m", AggregateExpressionExp(AggregationType::kMin,
                                                   ColumnValueExp("v")))});
  Row bad_row;
  EXPECT_NO_THROW(EXPECT_FALSE(bad_min.Next(&bad_row, nullptr)));
  EXPECT_EQ(bad_min.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  auto& budget = QueryMemoryBudget::Global();
  const size_t prev_limit = budget.Limit();
  const ScopeExit restore([&] { budget.ResetForTest(prev_limit); });
  budget.ResetForTest(32);
  std::vector<Row> big_distinct;
  for (int64_t i = 0; i < 64; ++i) {
    big_distinct.push_back(
        Row({Value::Struct(
                 {{"k", Value(std::string(64, 'a') + std::to_string(i))}}),
             Value::Bytes("x_" + std::to_string(i))}));
  }
  AggregationExecutor oom_agg(
      std::make_shared<ValuesExecutor>(big_distinct), schema,
      {NamedExpression("ds", AggregateExpressionExp(AggregationType::kCount,
                                                    ColumnValueExp("s"),
                                                    /*distinct=*/true))});
  Row oom_row;
  EXPECT_FALSE(oom_agg.Next(&oom_row, nullptr));
  EXPECT_EQ(oom_agg.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(budget.Used(), 0U);
}

TEST(ExecSafetyTest, WindowStructBytesParityAndBudgetOom) {
  const std::string db_name = "win_safety_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext tx = db->BeginContext();
  const Schema out_schema(
      "win",
      {Column("p", ValueType::kStruct), Column("b", ValueType::kBytes),
       Column("v", ValueType::kInt64), Column("$win0", ValueType::kInt64)});
  auto win = std::make_shared<WindowFunctionCallExpression>();
  win->function = "SUM";
  win->args = {ColumnValueExp("v")};
  win->partition_by = {ColumnValueExp("p"), ColumnValueExp("b")};
  const std::vector<Row> rows{
      Row({Value::Struct({{"k", Value(int64_t{1})}}),
           Value::Bytes(std::string("a\0b", 3)), Value(int64_t{10})}),
      Row({Value::Struct({{"other", Value(int64_t{1})}}),
           Value::VectorFromPayload(std::string("a\0b", 3)),
           Value(int64_t{5})}),
      Row({Value::Struct({{"other", Value(int64_t{1})}}),
           Value::Bytes(std::string("a\0b", 3)), Value(int64_t{20})}),
      Row({Value::Struct({{"k", Value(int64_t{1})}}),
           Value::VectorFromPayload(std::string("a\0b", 3)),
           Value(int64_t{7})})};
  auto run_window = [&](WindowExecutor::Options opts,
                        std::vector<Row>* collected, Status* status) {
    WindowExecutor exec(tx, std::make_shared<ValuesExecutor>(rows), out_schema,
                        {NamedExpression("$win0", win)}, opts);
    Row row;
    while (exec.Next(&row, nullptr)) {
      collected->push_back(std::move(row));
      row = Row();
    }
    *status = exec.GetStatus();
  };

  std::vector<Row> buffered_out;
  Status buffered_st;
  run_window(WindowExecutor::Options{}, &buffered_out, &buffered_st);
  std::vector<Row> spilled_out;
  Status spilled_st;
  run_window(WindowExecutor::Options{.memory_budget_bytes = 1,
                                     .spill_partition_count = 4},
             &spilled_out, &spilled_st);

  ASSERT_EQ(buffered_st, Status::kSuccess);
  ASSERT_EQ(spilled_st, Status::kSuccess);
  ASSERT_EQ(buffered_out.size(), 4U);
  EXPECT_EQ(buffered_out[0][3], Value(int64_t{30}));
  EXPECT_EQ(buffered_out[1][3], Value(int64_t{12}));
  EXPECT_EQ(spilled_out.size(), 4U);

  auto& budget = QueryMemoryBudget::Global();
  const size_t prev_limit = budget.Limit();
  const size_t baseline_used = budget.Used();
  const ScopeExit restore([&] { budget.ResetForTest(prev_limit); });
  budget.ResetForTest(baseline_used + 64);
  for (bool spill : {false, true}) {
    std::vector<Row> oom_out;
    Status oom_st;
    run_window(spill ? WindowExecutor::Options{.memory_budget_bytes = 1,
                                               .spill_partition_count = 2}
                     : WindowExecutor::Options{},
               &oom_out, &oom_st);
    EXPECT_EQ(oom_st.GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_TRUE(oom_out.empty());
  }
  EXPECT_EQ(budget.Used(), baseline_used);
  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(ExecSafetyTest, TryAddOomAcrossOperatorsAndSortBytesVectorOrder) {
  const Schema key_schema("k", {Column("b", ValueType::kBytes)});
  const std::vector<Row> bytes_rows{
      Row({Value::VectorFromPayload("aaa")}),
      Row({Value::Bytes(std::string("z\0b", 3))}),
      Row({Value::Bytes(std::string("z\0a", 3))})};

  SortExecutor bytes_sort(std::make_shared<ValuesExecutor>(bytes_rows),
                          key_schema,
                          {SortExecutor::Key{.expression = ColumnValueExp("b"),
                                             .ascending = true}});
  std::vector<Row> sorted_bytes;
  Row row;
  while (bytes_sort.Next(&row, nullptr)) {
    sorted_bytes.push_back(std::move(row));
    row = Row();
  }

  ASSERT_EQ(bytes_sort.GetStatus(), Status::kSuccess);
  ASSERT_EQ(sorted_bytes.size(), 3U);
  EXPECT_EQ(sorted_bytes[0][0], Value::Bytes(std::string("z\0a", 3)));
  EXPECT_EQ(sorted_bytes[1][0], Value::Bytes(std::string("z\0b", 3)));
  EXPECT_EQ(sorted_bytes[2][0], Value::VectorFromPayload("aaa"));

  std::vector<Row> join_left{
      Row({Value::Struct({{"x", Value(int64_t{1})}}),
           Value::Bytes(std::string("a\0b", 3))}),
      Row({Value::Struct({{"x", Value(int64_t{1})}}),
           Value::VectorFromPayload(std::string("a\0b", 3))})};
  std::vector<Row> join_right{
      Row({Value::Struct({{"y", Value(int64_t{1})}}),
           Value::VectorFromPayload(std::string("a\0b", 3))})};
  HashJoin struct_bytes_join(std::make_shared<ValuesExecutor>(join_left),
                             {0, 1},
                             std::make_shared<ValuesExecutor>(join_right),
                             {0, 1}, HashJoinMode::kInMemory, 1);
  std::vector<Row> join_out;
  while (struct_bytes_join.Next(&row, nullptr)) {
    join_out.push_back(std::move(row));
    row = Row();
  }
  EXPECT_EQ(struct_bytes_join.GetStatus(), Status::kSuccess);
  ASSERT_EQ(join_out.size(), 1U);
  EXPECT_EQ(join_out[0][1], Value::VectorFromPayload(std::string("a\0b", 3)));

  auto& budget = QueryMemoryBudget::Global();
  const size_t prev_limit = budget.Limit();
  const ScopeExit restore([&] { budget.ResetForTest(prev_limit); });
  std::vector<Row> payload_rows;
  for (int64_t i = 0; i < 32; ++i) {
    payload_rows.push_back(Row({Value(i), Value(std::string(64, 'p'))}));
  }
  const Schema pair_schema(
      "p", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});

  budget.ResetForTest(16);
  {
    SortExecutor sort_oom(std::make_shared<ValuesExecutor>(payload_rows),
                          pair_schema,
                          {SortExecutor::Key{.expression = ColumnValueExp("k"),
                                             .ascending = true}});
    DataChunk out;
    EXPECT_EQ(sort_oom.NextBatch(&out), 0U);
    EXPECT_EQ(sort_oom.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }
  EXPECT_EQ(budget.Used(), 0U);

  budget.ResetForTest(16);
  {
    IncrementalSortExecutor inc_oom(
        std::make_shared<ValuesExecutor>(payload_rows), pair_schema,
        {SortExecutor::Key{.expression = ColumnValueExp("k"),
                           .ascending = true}},
        {SortExecutor::Key{.expression = ColumnValueExp("v"),
                           .ascending = true}});
    inc_oom.MaterializePipeline();
    EXPECT_EQ(inc_oom.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }
  EXPECT_EQ(budget.Used(), 0U);

  budget.ResetForTest(2048);
  {
    std::vector<Row> dup_rows;
    dup_rows.reserve(16);
    for (int64_t i = 0; i < 16; ++i) {
      dup_rows.push_back(Row({Value(i % 2), Value(std::string(64, 'p'))}));
    }
    ParallelMergeJoin pmj_oom(std::make_shared<ValuesExecutor>(dup_rows), {0},
                              std::make_shared<ValuesExecutor>(dup_rows), {0},
                              1);
    pmj_oom.MaterializePipeline();
    EXPECT_EQ(pmj_oom.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }
  EXPECT_EQ(budget.Used(), 0U);

  budget.ResetForTest(16);
  {
    HashJoin hybrid_oom(std::make_shared<ValuesExecutor>(payload_rows), {0},
                        std::make_shared<ValuesExecutor>(payload_rows), {0},
                        HashJoinMode::kHybrid, 1);
    DataChunk out;
    EXPECT_EQ(hybrid_oom.NextBatch(&out), 0U);
    EXPECT_EQ(hybrid_oom.GetStatus().GetCode(),
              StatusCode::kMemoryLimitExceeded);
  }
  EXPECT_EQ(budget.Used(), 0U);

  {
    const Transaction::ScopedThreadStatementDeadline expired(1);
    ParallelMergeJoin pmj_timeout(
        std::make_shared<ValuesExecutor>(payload_rows), {0},
        std::make_shared<ValuesExecutor>(payload_rows), {0}, 1);
    pmj_timeout.MaterializePipeline();
    EXPECT_EQ(pmj_timeout.GetStatus(), Status::kQueryCanceled);

    IncrementalSortExecutor inc_timeout(
        std::make_shared<ValuesExecutor>(payload_rows), pair_schema,
        {SortExecutor::Key{.expression = ColumnValueExp("k"),
                           .ascending = true}},
        {SortExecutor::Key{.expression = ColumnValueExp("v"),
                           .ascending = true}});
    inc_timeout.MaterializePipeline();
    EXPECT_EQ(inc_timeout.GetStatus(), Status::kQueryCanceled);

    SortExecutor sort_timeout(
        std::make_shared<ValuesExecutor>(payload_rows), pair_schema,
        {SortExecutor::Key{.expression = ColumnValueExp("k"),
                           .ascending = true}});
    DataChunk timeout_out;
    EXPECT_EQ(sort_timeout.NextBatch(&timeout_out), 0U);
    EXPECT_EQ(sort_timeout.GetStatus(), Status::kQueryCanceled);
  }
}

TEST(ExecSafetyTest, SelectionFusedBytecodeAndPolarCompatibility) {
  const Schema schema(
      "sel_safety",
      {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("c", ValueType::kInt64), Column("d", ValueType::kInt64),
       Column("s", ValueType::kVarChar)});
  std::vector<Row> rows;
  std::vector<int64_t> expected_a;
  constexpr size_t kTotalRows = kDefaultVectorSize * 10;
  rows.reserve(kTotalRows);
  for (size_t i = 0; i < kTotalRows; ++i) {
    const auto v = static_cast<int64_t>(i);
    const int64_t a = (i % 3 == 0) ? 1 : 0;
    const int64_t b = (i % 5 == 0) ? 2 : 0;
    const int64_t c = (i % 7 == 0) ? 3 : 0;
    const int64_t d = (i % 2 == 0) ? 4 : 0;
    const bool s_ok = (i % 11 != 0);
    rows.push_back(Row(
        {Value(a), Value(b), Value(c), Value(d), Value(s_ok ? "ok" : "no")}));
    if (a == 1 && b == 2 && c == 3 && d == 4 && s_ok) {
      expected_a.push_back(v);
    }
  }
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(
              BinaryExpressionExp(
                  BinaryExpressionExp(ColumnValueExp("a"),
                                      BinaryOperation::kEquals,
                                      ConstantValueExp(Value(int64_t{1}))),
                  BinaryOperation::kAnd,
                  BinaryExpressionExp(ColumnValueExp("b"),
                                      BinaryOperation::kEquals,
                                      ConstantValueExp(Value(int64_t{2})))),
              BinaryOperation::kAnd,
              BinaryExpressionExp(ColumnValueExp("c"), BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{3})))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{4})))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("ok"))));
  auto run_sel = [&](const char* polar_env, size_t* out_count,
                     uint64_t* activations) {
    ScopedEnvVar env("TINYLAMB_ENABLE_POLAR_ROUTER", polar_env);
    ScopedEnvVar disable("TINYLAMB_DISABLE_POLAR_ROUTER", nullptr);
    ResetPolarRouterActivationsForTest();
    Selection sel(pred, schema, std::make_shared<ValuesExecutor>(rows));
    DataChunk chunk;
    *out_count = 0;
    while (const size_t n = sel.NextBatch(&chunk)) {
      *out_count += n;
    }
    EXPECT_EQ(sel.GetStatus(), Status::kSuccess);
    *activations = PolarRouterActivationsForTest();
  };

  size_t fused_count = 0;
  uint64_t fused_activations = 0;
  size_t polar_count = 0;
  uint64_t polar_activations = 0;
  run_sel(nullptr, &fused_count, &fused_activations);
  run_sel("1", &polar_count, &polar_activations);

  EXPECT_EQ(fused_count, expected_a.size());
  EXPECT_EQ(polar_count, expected_a.size());
  EXPECT_EQ(fused_activations, 0U);
  EXPECT_GT(polar_activations, 0U);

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

}  // namespace tinylamb
