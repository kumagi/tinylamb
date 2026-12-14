/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
// The operator half of the window memory shapes (executor/window.hpp): the
// buffered shape keeps the whole input and emits it in input order, the
// partitioned spill shape routes the drained input through PARTITION BY hash
// spill files and keeps one file resident at a time.
//
// The contract under test:
//   * spilling never changes an answer: the same rows and the same per-row
//     window values come out, in any order (the plan gives up the ordering
//     claim for this shape, see plan/window_shape_test.cpp);
//   * the buffered shape keeps the child's row order, which is what its
//     ordering claim rests on;
//   * the resident set is bounded by one spill file, not by the input;
//   * the batched path crosses spill-file boundaries without losing a row;
//   * calls that do not share one PARTITION BY list stay buffered, because a
//     file chosen from one call's key would cut another call's partition.
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/query_memory.hpp"
#include "executor/values.hpp"
#include "executor/window.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "page/row_position.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

constexpr int64_t kRows = 120;
constexpr int64_t kGroups = 3;
constexpr int64_t kPerGroup = kRows / kGroups;

std::shared_ptr<WindowFunctionCallExpression> RowNumberByGroup() {
  auto window = std::make_shared<WindowFunctionCallExpression>();
  window->function = "ROW_NUMBER";
  window->partition_by = {ColumnValueExp(ColumnName("g"))};
  WindowOrderTerm term;
  term.expression = ColumnValueExp(ColumnName("k"));
  window->order_by = {term};
  return window;
}

std::shared_ptr<WindowFunctionCallExpression> SumByGroup() {
  auto window = std::make_shared<WindowFunctionCallExpression>();
  window->function = "SUM";
  window->args = {ColumnValueExp(ColumnName("k"))};
  window->partition_by = {ColumnValueExp(ColumnName("g"))};
  return window;
}

std::shared_ptr<WindowFunctionCallExpression> SumByKey() {
  auto window = std::make_shared<WindowFunctionCallExpression>();
  window->function = "SUM";
  window->args = {ColumnValueExp(ColumnName("k"))};
  window->partition_by = {ColumnValueExp(ColumnName("k"))};
  return window;
}

// Input laid out so a group's rows are never contiguous: g = k % 3.
std::vector<Row> InputRows() {
  std::vector<Row> rows;
  rows.reserve(static_cast<size_t>(kRows));
  for (int64_t k = 0; k < kRows; ++k) {
    rows.emplace_back(Row({Value(k % kGroups), Value(k)}));
  }
  return rows;
}

Schema WindowSchema(size_t output_count) {
  std::vector<Column> columns = {Column("g", ValueType::kInt64),
                                 Column("k", ValueType::kInt64)};
  for (size_t i = 0; i < output_count; ++i) {
    columns.emplace_back("$win" + std::to_string(i), ValueType::kNull);
  }
  return {"w", std::move(columns)};
}

// SUM(k) over each g: k runs g, g+3, ... so the sum is per_group*g plus
// kGroups*(0+..+per_group-1).
int64_t ExpectedGroupSum(int64_t g) {
  return (kPerGroup * g) + (kGroups * ((kPerGroup - 1) * kPerGroup / 2));
}

}  // namespace

class WindowSpillTest : public ::testing::Test {
 protected:
  void SetUp() override {
    database_ = Database::Create("window_spill-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  }
  void TearDown() override {
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  static std::vector<Row> Drain(ExecutorBase* exec) {
    std::vector<Row> rows;
    Row row;
    RowPosition rp;
    while (exec->Next(&row, &rp)) {
      rows.push_back(row);
    }
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    return rows;
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
};

TEST_F(WindowSpillTest, IntegerPartitionsKeepNullsAndCompositeOrderPeers) {
  const Schema schema(
      "keys", {Column("g", ValueType::kInt64), Column("a", ValueType::kInt64),
               Column("b", ValueType::kVarChar)});
  std::vector<Row> rows{
      Row({Value(-1), Value(2), Value("b")}),
      Row({Value(), Value(1), Value("z")}),
      Row({Value(-1), Value(1), Value("a")}),
      Row({Value(), Value(1), Value("a")}),
      Row({Value(-1), Value(1), Value("a")}),
      Row({Value(std::numeric_limits<int64_t>::max()), Value(), Value("x")})};
  WindowFunctionCallExpression rank;
  rank.function = "RANK";
  rank.partition_by = {ColumnValueExp("g")};
  rank.order_by = {{.expression = ColumnValueExp("a")},
                   {.expression = ColumnValueExp("b"), .ascending = false}};
  std::vector<Value> result;
  ASSERT_EQ(relational_detail::ComputeOneWindow(*context_, rank, rows, schema,
                                                nullptr, {}, &result),
            Status::kSuccess);
  EXPECT_EQ(result, (std::vector<Value>{Value(3), Value(1), Value(1), Value(2),
                                        Value(1), Value(1)}));
  rank.order_by.clear();
  EXPECT_NE(relational_detail::ComputeOneWindow(*context_, rank, rows, schema,
                                                nullptr, {}, &result),
            Status::kSuccess);
}

// Heterogeneous order keys used to collapse into one comparator equivalence
// class: ValueLess swallowed operator<'s type-mismatch throw as "not less",
// so stable_sort kept physical order across the type boundary and the window
// order contradicted ORDER BY's cross-type ranking. The fallback now uses
// the ORDER BY total order (CompareForOrderBy): INT64 keys rank before
// VARCHAR keys, each class ordered by value.
TEST_F(WindowSpillTest, MixedTypeOrderKeysFollowOrderByRanking) {
  const Schema schema("mixed", {Column("k", ValueType::kInt64),
                                Column("s", ValueType::kVarChar)});
  // CASE WHEN k < 10 THEN k ELSE s END: INT64 keys for one group, VARCHAR
  // keys for the other, physically interleaved.
  std::vector<Row> rows{
      Row({Value(1), Value("z")}), Row({Value(50), Value("a")}),
      Row({Value(2), Value("y")}), Row({Value(51), Value("b")}),
      Row({Value(3), Value("x")}), Row({Value(52), Value("c")})};
  WindowFunctionCallExpression rank;
  rank.function = "ROW_NUMBER";
  rank.order_by = {{.expression = CaseExpressionExp(
                        {{BinaryExpressionExp(
                              ColumnValueExp("k"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{10}))),
                          ColumnValueExp("k")}},
                        ColumnValueExp("s"))}};
  std::vector<Value> result;
  ASSERT_EQ(relational_detail::ComputeOneWindow(*context_, rank, rows, schema,
                                                nullptr, {}, &result),
            Status::kSuccess);
  EXPECT_EQ(result, (std::vector<Value>{Value(1), Value(4), Value(2), Value(5),
                                        Value(3), Value(6)}));
}

TEST_F(WindowSpillTest, LongPeerRunsKeepRankAndCumulativeRange) {
  const Schema schema("peers", {Column("k", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(20000);
  for (int64_t i = 0; i < 20000; ++i) {
    rows.emplace_back(Row({i < 10000 ? Value() : Value(1)}));
  }
  WindowFunctionCallExpression rank;
  rank.function = "RANK";
  rank.order_by = {{.expression = ColumnValueExp("k"),
                    .ascending = true,
                    .nulls_first = true}};
  std::vector<Value> values;
  ASSERT_EQ(relational_detail::ComputeOneWindow(*context_, rank, rows, schema,
                                                nullptr, {}, &values),
            Status::kSuccess);
  ASSERT_EQ(values.size(), rows.size());
  EXPECT_EQ(values.front(), Value(1));
  EXPECT_EQ(values[9999], Value(1));
  EXPECT_EQ(values[10000], Value(10001));
  EXPECT_EQ(values.back(), Value(10001));
  rank.order_by.clear();
  EXPECT_NE(relational_detail::ComputeOneWindow(*context_, rank, rows, schema,
                                                nullptr, {}, &values),
            Status::kSuccess);
}

TEST_F(WindowSpillTest, BorrowedPartitionKeysMatchComputedKeys) {
  const Schema schema("keys", {Column("s", ValueType::kVarChar),
                               Column("d", ValueType::kDouble)});
  const double nan = std::numeric_limits<double>::quiet_NaN();
  std::vector<Row> rows{
      Row({Value("independently allocated long text"), Value(nan)}),
      Row({Value("independently allocated long text"), Value(-nan)}),
      Row({Value("zero"), Value(-0.0)}),
      Row({Value("zero"), Value(0.0)}),
      Row({Value("UPPER").WithCollation(2), Value(1.0)}),
      Row({Value("upper").WithCollation(2), Value(1.0)}),
      Row({Value("1-0 0 0:0:0"), Value(2.0)}),
      Row({Value("01-00 0 00:00:00"), Value(2.0)}),
      Row({Value(), Value()}),
      Row({Value(), Value()})};
  const size_t pattern = rows.size();
  for (size_t i = pattern; i < 512; ++i) {
    rows.push_back(rows[i % pattern]);
  }
  for (const auto& keys : std::vector<std::vector<Expression>>{
           {ColumnValueExp("s")},
           {ColumnValueExp("s"), ColumnValueExp("d")},
           {}}) {
    WindowFunctionCallExpression window;
    window.function = "COUNT";
    window.args = {ConstantValueExp(Value(1))};
    window.partition_by = keys;
    std::vector<Value> actual, expected;
    ASSERT_EQ(relational_detail::ComputeOneWindow(*context_, window, rows,
                                                  schema, nullptr, {}, &actual),
              Status::kSuccess);
    for (auto& key : window.partition_by) {
      key = std::make_shared<FunctionCallExpression>(
          "COALESCE", std::vector<Expression>{key, ConstantValueExp(Value())});
    }
    ASSERT_EQ(relational_detail::ComputeOneWindow(
                  *context_, window, rows, schema, nullptr, {}, &expected),
              Status::kSuccess);
    EXPECT_EQ(actual, expected);
  }
}

TEST_F(WindowSpillTest, PrefixAggregatesMatchGeneralFrames) {
  const Schema schema("prefix", {Column("k", ValueType::kInt64),
                                 Column("v", ValueType::kDouble)});
  for (const auto& values : std::vector<std::vector<Value>>{
           {Value(), Value(2.0), Value(-3.0), Value(), Value(8.0)},
           {Value(), Value(2), Value(-3), Value(), Value(8)},
           {Value(2), Value(0.5), Value(), Value(-3)},
           {Value(1.0), Value(std::numeric_limits<double>::quiet_NaN()),
            Value(4.0)},
           {Value(std::numeric_limits<int64_t>::max()), Value(1)}}) {
    std::vector<Row> rows;
    rows.reserve(values.size());
    for (size_t i = 0; i < values.size(); ++i) {
      rows.emplace_back(Row({Value(static_cast<int64_t>(i)), values[i]}));
    }
    for (const std::string function : {"SUM", "AVG", "MIN", "MAX", "COUNT"}) {
      SCOPED_TRACE(function);
      WindowFunctionCallExpression window;
      window.function = function;
      window.args = {ColumnValueExp("v")};
      window.order_by = {{.expression = ColumnValueExp("k")}};
      window.has_frame = true;
      window.frame_unit = WindowFrameUnit::kRows;
      window.frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
      window.frame_end.type = WindowFrameBoundType::kCurrentRow;
      std::vector<Value> prefix, reference;
      const auto actual = relational_detail::ComputeOneWindow(
          *context_, window, rows, schema, nullptr, {}, &prefix);
      window.frame_start.type = WindowFrameBoundType::kOffsetPreceding;
      window.frame_start.offset = ConstantValueExp(Value(100));
      const auto expected = relational_detail::ComputeOneWindow(
          *context_, window, rows, schema, nullptr, {}, &reference);
      ASSERT_EQ(actual, expected);
      if (actual != Status::kSuccess) {
        continue;
      }
      ASSERT_EQ(prefix.size(), reference.size());
      for (size_t i = 0; i < prefix.size(); ++i) {
        EXPECT_EQ(prefix[i].type, reference[i].type);
        EXPECT_EQ(CompareForOrderBy(prefix[i], reference[i]), 0);
      }
    }
  }
}

TEST_F(WindowSpillTest, BothShapesRejectAnOutputSchemaNarrowerThanTheCalls) {
  const std::vector<NamedExpression> outputs{
      NamedExpression("$win0", Expression(RowNumberByGroup()))};
  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    auto window = std::make_shared<WindowExecutor>(
        *context_, std::make_shared<ValuesExecutor>(InputRows()), Schema(),
        outputs,
        WindowExecutor::Options{.memory_budget_bytes = spill ? 1U : 0U,
                                .spill_partition_count = 4});
    EXPECT_EQ(window->SpillEnabled(), spill);
    DataChunk output;
    EXPECT_EQ(window->NextBatch(&output), 0U);
    EXPECT_EQ(window->GetStatus(), StatusCode::kInvalidArgument);
    EXPECT_EQ(output.Size(), 0U);
  }
}

TEST_F(WindowSpillTest, PartitionedSpillMatchesTheBufferedShape) {
  std::vector<NamedExpression> outputs{
      NamedExpression("$win0", Expression(RowNumberByGroup())),
      NamedExpression("$win1", Expression(SumByGroup()))};
  const Schema schema = WindowSchema(outputs.size());

  auto buffered = std::make_shared<WindowExecutor>(
      *context_, std::make_shared<ValuesExecutor>(InputRows()), schema,
      outputs);
  EXPECT_FALSE(buffered->SpillEnabled());
  const std::vector<Row> buffered_rows = Drain(buffered.get());
  ASSERT_EQ(buffered_rows.size(), static_cast<size_t>(kRows));

  auto spilled = std::make_shared<WindowExecutor>(
      *context_, std::make_shared<ValuesExecutor>(InputRows()), schema, outputs,
      WindowExecutor::Options{.memory_budget_bytes = 1,
                              .spill_partition_count = 4});
  EXPECT_TRUE(spilled->SpillEnabled());
  const std::vector<Row> spilled_rows = Drain(spilled.get());
  ASSERT_EQ(spilled_rows.size(), static_cast<size_t>(kRows));

  // The buffered shape still walks the child's rows in order.
  for (size_t i = 0; i < buffered_rows.size(); ++i) {
    EXPECT_EQ(buffered_rows[i][0], Value(static_cast<int64_t>(i) % kGroups));
    EXPECT_EQ(buffered_rows[i][1], Value(static_cast<int64_t>(i)));
  }

  // The spilled shape reorders rows by file, so compare row by row after
  // keying on (g, k): same rows, same computed values, no duplicates.
  std::map<std::pair<int64_t, int64_t>, std::pair<int64_t, int64_t>> got;
  for (const Row& row : spilled_rows) {
    const int64_t g = row[0].value.int_value;
    const int64_t k = row[1].value.int_value;
    const bool inserted = got.emplace(std::make_pair(g, k),
                                      std::make_pair(row[2].value.int_value,
                                                     row[3].value.int_value))
                              .second;
    EXPECT_TRUE(inserted) << "duplicate row for g=" << g << " k=" << k;
  }
  EXPECT_EQ(got.size(), static_cast<size_t>(kRows));
  for (int64_t k = 0; k < kRows; ++k) {
    const int64_t g = k % kGroups;
    const auto found = got.find(std::make_pair(g, k));
    ASSERT_NE(found, got.end()) << "missing row for g=" << g << " k=" << k;
    // Within a partition the order key is k, so the rank is the row's index
    // in its group.
    EXPECT_EQ(found->second.first, ((k - g) / kGroups) + 1) << "k=" << k;
    EXPECT_EQ(found->second.second, ExpectedGroupSum(g)) << "k=" << k;
  }
  EXPECT_EQ(buffered_rows.size(), spilled_rows.size());

  // The memory bound is one file, not the whole input.
  EXPECT_GE(spilled->SpillFileCount(), 2U);
  EXPECT_LT(spilled->PeakResidentRows(), static_cast<size_t>(kRows));

  std::ostringstream dump;
  spilled->Dump(dump, 0);
  EXPECT_NE(dump.str().find("spill=partitioned"), std::string::npos)
      << dump.str();
  EXPECT_NE(dump.str().find("resident-rows="), std::string::npos) << dump.str();
}

TEST_F(WindowSpillTest, BatchedEmissionCrossesSpillFilesWithoutLosingRows) {
  std::vector<NamedExpression> outputs{
      NamedExpression("$win0", Expression(RowNumberByGroup())),
      NamedExpression("$win1", Expression(SumByGroup()))};
  const Schema schema = WindowSchema(outputs.size());
  auto spilled = std::make_shared<WindowExecutor>(
      *context_, std::make_shared<ValuesExecutor>(InputRows()), schema, outputs,
      WindowExecutor::Options{.memory_budget_bytes = 1,
                              .spill_partition_count = 4});
  ASSERT_TRUE(spilled->SpillEnabled());

  DataChunk chunk(schema);
  std::map<std::pair<int64_t, int64_t>, std::pair<int64_t, int64_t>> got;
  size_t batches = 0;
  while (true) {
    const size_t count = spilled->NextBatch(&chunk, 7);
    if (count == 0) {
      break;
    }
    ++batches;
    for (size_t i = 0; i < count; ++i) {
      const Row row = chunk.RowAt(i);
      const bool inserted =
          got.emplace(
                 std::make_pair(row[0].value.int_value, row[1].value.int_value),
                 std::make_pair(row[2].value.int_value, row[3].value.int_value))
              .second;
      EXPECT_TRUE(inserted) << "duplicate row at batch " << batches;
    }
  }
  EXPECT_EQ(spilled->GetStatus(), Status::kSuccess);
  EXPECT_GT(batches, 1U);
  EXPECT_EQ(got.size(), static_cast<size_t>(kRows));
  for (int64_t k = 0; k < kRows; ++k) {
    const int64_t g = k % kGroups;
    const auto found = got.find(std::make_pair(g, k));
    ASSERT_NE(found, got.end()) << "missing row for g=" << g << " k=" << k;
    EXPECT_EQ(found->second.first, ((k - g) / kGroups) + 1);
    EXPECT_EQ(found->second.second, ExpectedGroupSum(g));
  }
}

TEST_F(WindowSpillTest, EndOfStreamIsStickyForBothShapes) {
  std::vector<NamedExpression> outputs{
      NamedExpression("$win0", Expression(RowNumberByGroup())),
      NamedExpression("$win1", Expression(SumByGroup()))};
  const Schema schema = WindowSchema(outputs.size());
  struct Shape {
    WindowExecutor::Options options;
    const char* name;
  };
  const std::vector<Shape> shapes = {
      {WindowExecutor::Options{}, "buffered"},
      {WindowExecutor::Options{.memory_budget_bytes = 1,
                               .spill_partition_count = 4},
       "spill"}};
  for (const Shape& shape : shapes) {
    SCOPED_TRACE(shape.name);
    auto exec = std::make_shared<WindowExecutor>(
        *context_, std::make_shared<ValuesExecutor>(InputRows()), schema,
        outputs, shape.options);
    size_t emitted = 0;
    Row row;
    RowPosition rp;
    while (exec->Next(&row, &rp)) {
      ++emitted;
    }
    EXPECT_EQ(emitted, static_cast<size_t>(kRows));
    // A materializing parent keeps pulling after the end (it takes an empty
    // batch as "retry"). Rewinding the buffered chunk instead of staying
    // exhausted would replay every row, so both entry points have to keep
    // answering "nothing".
    for (int attempt = 0; attempt < 3; ++attempt) {
      EXPECT_FALSE(exec->Next(&row, &rp)) << "attempt " << attempt;
      DataChunk chunk(schema);
      EXPECT_EQ(exec->NextBatch(&chunk, 8), 0U) << "attempt " << attempt;
    }
  }
}

TEST_F(WindowSpillTest, CallsWithoutOnePartitionKeyStayBuffered) {
  std::vector<NamedExpression> outputs{
      NamedExpression("$win0", Expression(RowNumberByGroup())),
      NamedExpression("$win1", Expression(SumByKey()))};
  const Schema schema = WindowSchema(outputs.size());
  auto exec = std::make_shared<WindowExecutor>(
      *context_, std::make_shared<ValuesExecutor>(InputRows()), schema, outputs,
      WindowExecutor::Options{.memory_budget_bytes = 1,
                              .spill_partition_count = 4});
  // The budget is finite but the calls disagree about the partition, so there
  // is no safe place to split the input: the buffered shape stays.
  EXPECT_FALSE(exec->SpillEnabled());
  const std::vector<Row> rows = Drain(exec.get());
  ASSERT_EQ(rows.size(), static_cast<size_t>(kRows));
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(rows[i][1], Value(static_cast<int64_t>(i))) << "row " << i;
    // SUM(k) PARTITION BY k over one row per key is just k.
    EXPECT_EQ(rows[i][3], Value(static_cast<int64_t>(i))) << "row " << i;
  }
}

TEST_F(WindowSpillTest, PercentileContRespectNullsInterpolatesNonNullEndpoint) {
  const Schema schema("p", {Column("v", ValueType::kDouble)});
  std::vector<Row> rows = {Row({Value()}), Row({Value(10.0)}),
                           Row({Value(20.0)}), Row({Value(30.0)})};
  auto win = std::make_shared<WindowFunctionCallExpression>();
  win->function = "PERCENTILE_CONT";
  win->args = {ColumnValueExp("v"), ConstantValueExp(Value(0.25))};
  win->respect_nulls = true;
  std::vector<Value> out;

  const Status status = relational_detail::ComputeOneWindow(
      *context_, *win, rows, schema, nullptr, {}, &out);

  ASSERT_EQ(status, Status::kSuccess) << status.GetMessage();
  ASSERT_EQ(out.size(), 4U);
  for (const Value& v : out) {
    EXPECT_DOUBLE_EQ(v.AsDouble(), 10.0);
  }
}

TEST_F(WindowSpillTest, PercentileContWindowRejectsDateInput) {
  const Schema schema("d", {Column("dt", ValueType::kDate)});
  std::vector<Row> rows = {
      Row({Value::Date("2026-01-01")}),
      Row({Value::Date("2026-12-01")}),
  };
  auto win = std::make_shared<WindowFunctionCallExpression>();
  win->function = "PERCENTILE_CONT";
  win->args = {ColumnValueExp("dt"), ConstantValueExp(Value(0.5))};
  std::vector<Value> out;

  const Status status = relational_detail::ComputeOneWindow(
      *context_, *win, rows, schema, nullptr, {}, &out);

  EXPECT_NE(status, Status::kSuccess);
}

TEST_F(WindowSpillTest, WindowValidationRejectsInvalidFramesOrderAndNtile) {
  const Schema schema(
      "w", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> rows = {Row({Value(int64_t{1}), Value(int64_t{10})}),
                           Row({Value(int64_t{2}), Value(int64_t{20})})};
  std::vector<Value> out;

  auto bad_start = std::make_shared<WindowFunctionCallExpression>();
  bad_start->function = "SUM";
  bad_start->args = {ColumnValueExp("v")};
  bad_start->has_frame = true;
  bad_start->frame_unit = WindowFrameUnit::kRows;
  bad_start->frame_start.type = WindowFrameBoundType::kUnboundedFollowing;
  bad_start->frame_end.type = WindowFrameBoundType::kUnboundedFollowing;

  auto inverted = std::make_shared<WindowFunctionCallExpression>();
  inverted->function = "SUM";
  inverted->args = {ColumnValueExp("v")};
  inverted->has_frame = true;
  inverted->frame_unit = WindowFrameUnit::kRows;
  inverted->frame_start.type = WindowFrameBoundType::kOffsetFollowing;
  inverted->frame_start.offset = ConstantValueExp(Value(int64_t{1}));
  inverted->frame_end.type = WindowFrameBoundType::kOffsetPreceding;
  inverted->frame_end.offset = ConstantValueExp(Value(int64_t{1}));

  auto rank_no_order = std::make_shared<WindowFunctionCallExpression>();
  rank_no_order->function = "RANK";

  auto non_const_ntile = std::make_shared<WindowFunctionCallExpression>();
  non_const_ntile->function = "NTILE";
  non_const_ntile->args = {ColumnValueExp("k")};
  non_const_ntile->order_by = {
      WindowOrderTerm{.expression = ColumnValueExp("k"), .ascending = true}};

  EXPECT_NE(relational_detail::ComputeOneWindow(*context_, *bad_start, rows,
                                                schema, nullptr, {}, &out),
            Status::kSuccess);
  EXPECT_NE(relational_detail::ComputeOneWindow(*context_, *inverted, rows,
                                                schema, nullptr, {}, &out),
            Status::kSuccess);
  EXPECT_NE(relational_detail::ComputeOneWindow(*context_, *rank_no_order, rows,
                                                schema, nullptr, {}, &out),
            Status::kSuccess);
  EXPECT_NE(relational_detail::ComputeOneWindow(
                *context_, *non_const_ntile, rows, schema, nullptr, {}, &out),
            Status::kSuccess);
}

TEST_F(WindowSpillTest, WindowMinMaxRejectsArrayArguments) {
  const Schema schema("a", {Column("arr", ValueType::kArray)});
  std::vector<Row> rows = {
      Row({Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64")}),
      Row({Value::Array({Value(int64_t{3})}, "INT64")}),
  };
  auto win_min = std::make_shared<WindowFunctionCallExpression>();
  win_min->function = "MIN";
  win_min->args = {ColumnValueExp("arr")};
  auto win_max = std::make_shared<WindowFunctionCallExpression>();
  win_max->function = "MAX";
  win_max->args = {ColumnValueExp("arr")};
  std::vector<Value> out;

  EXPECT_NE(relational_detail::ComputeOneWindow(*context_, *win_min, rows,
                                                schema, nullptr, {}, &out),
            Status::kSuccess);
  EXPECT_NE(relational_detail::ComputeOneWindow(*context_, *win_max, rows,
                                                schema, nullptr, {}, &out),
            Status::kSuccess);
}

TEST_F(WindowSpillTest, WindowSumAndAvgSupportNumeric) {
  auto num = [](std::string_view s) {
    auto parsed = Numeric128::Parse(s);
    EXPECT_TRUE(parsed.HasValue());
    return Value::Numeric(parsed.MoveValue());
  };

  const Schema schema(
      "n", {Column("p", ValueType::kInt64), Column("v", ValueType::kNumeric)});
  std::vector<Row> rows = {
      Row({Value(int64_t{1}), num("1.25")}),
      Row({Value(int64_t{1}), num("2.75")}),
      Row({Value(int64_t{1}), Value()}),
      Row({Value(int64_t{2}), num("10.50")}),
  };

  auto win_sum = std::make_shared<WindowFunctionCallExpression>();
  win_sum->function = "SUM";
  win_sum->args = {ColumnValueExp("v")};
  win_sum->partition_by = {ColumnValueExp("p")};

  auto win_avg = std::make_shared<WindowFunctionCallExpression>();
  win_avg->function = "AVG";
  win_avg->args = {ColumnValueExp("v")};
  win_avg->partition_by = {ColumnValueExp("p")};

  std::vector<Value> sum_out;
  std::vector<Value> avg_out;

  ASSERT_EQ(relational_detail::ComputeOneWindow(*context_, *win_sum, rows,
                                                schema, nullptr, {}, &sum_out),
            Status::kSuccess);
  ASSERT_EQ(relational_detail::ComputeOneWindow(*context_, *win_avg, rows,
                                                schema, nullptr, {}, &avg_out),
            Status::kSuccess);

  ASSERT_EQ(sum_out.size(), 4U);
  EXPECT_EQ(sum_out[0], num("4.00"));
  EXPECT_EQ(sum_out[1], num("4.00"));
  EXPECT_EQ(sum_out[2], num("4.00"));
  EXPECT_EQ(sum_out[3], num("10.50"));

  ASSERT_EQ(avg_out.size(), 4U);
  EXPECT_EQ(avg_out[0], num("2"));
  EXPECT_EQ(avg_out[1], num("2"));
  EXPECT_EQ(avg_out[2], num("2"));
  EXPECT_EQ(avg_out[3], num("10.50"));
}

TEST_F(WindowSpillTest, WindowArrayAggOnBytesLabelsElementTypeAsBytes) {
  const Schema schema("b", {Column("p", ValueType::kInt64),
                            Column("payload", ValueType::kBytes)});
  std::vector<Row> rows = {
      Row({Value(int64_t{1}), Value::Bytes("ab")}),
      Row({Value(int64_t{1}), Value::Bytes("cd")}),
      Row({Value(int64_t{2}), Value::Bytes("ef")}),
  };

  auto win_array_agg = std::make_shared<WindowFunctionCallExpression>();
  win_array_agg->function = "ARRAY_AGG";
  win_array_agg->args = {ColumnValueExp("payload")};
  win_array_agg->partition_by = {ColumnValueExp("p")};

  auto win_quantiles = std::make_shared<WindowFunctionCallExpression>();
  win_quantiles->function = "APPROX_QUANTILES";
  win_quantiles->args = {ColumnValueExp("payload"),
                         ConstantValueExp(Value(int64_t{2}))};
  win_quantiles->partition_by = {ColumnValueExp("p")};

  std::vector<Value> agg_out;
  std::vector<Value> quant_out;

  ASSERT_EQ(relational_detail::ComputeOneWindow(*context_, *win_array_agg, rows,
                                                schema, nullptr, {}, &agg_out),
            Status::kSuccess);
  ASSERT_EQ(
      relational_detail::ComputeOneWindow(*context_, *win_quantiles, rows,
                                          schema, nullptr, {}, &quant_out),
      Status::kSuccess);

  ASSERT_EQ(agg_out.size(), 3U);
  for (const Value& v : agg_out) {
    ASSERT_TRUE(v.IsArray());
    EXPECT_EQ(v.ArrayElementSqlType(), "BYTES");
  }
  EXPECT_EQ(agg_out[0],
            Value::Array({Value::Bytes("ab"), Value::Bytes("cd")}, "BYTES"));
  EXPECT_EQ(agg_out[2], Value::Array({Value::Bytes("ef")}, "BYTES"));

  ASSERT_EQ(quant_out.size(), 3U);
  for (const Value& v : quant_out) {
    ASSERT_TRUE(v.IsArray());
    EXPECT_EQ(v.ArrayElementSqlType(), "BYTES");
  }
}

TEST_F(WindowSpillTest, OocWindowSinkChargesInMemoryOutputColumnsAndSpills) {
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(0);
  // Input rows (~120 bytes each * 64 = ~8 KiB) fit well within B_op/2 (~16
  // KiB), but 8 wide STRING_AGG / FIRST_VALUE output columns push total > B_op
  // (32 KiB), forcing the in-memory fast path to spill into OOC mode instead of
  // bypassing the budget.
  budget.SetTestOpMemoryBytes(size_t{32} << 10);

  Schema in_schema(
      "w", {Column("p", ValueType::kInt64), Column("o", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  std::vector<NamedExpression> outputs;
  std::vector<Column> out_cols = {Column("p", ValueType::kInt64),
                                  Column("o", ValueType::kInt64),
                                  Column("s", ValueType::kVarChar)};
  for (int i = 0; i < 8; ++i) {
    auto win = std::make_shared<WindowFunctionCallExpression>();
    win->function = "FIRST_VALUE";
    win->args = {ColumnValueExp("s")};
    win->partition_by = {ColumnValueExp("p")};
    win->order_by = {{ColumnValueExp("o"), true, false}};
    outputs.emplace_back("w" + std::to_string(i), std::move(win));
    out_cols.emplace_back("w" + std::to_string(i), ValueType::kVarChar);
  }
  Schema out_schema("w_out", std::move(out_cols));

  OocWindowSink sink(in_schema, out_schema, outputs,
                     /*preserve_input_order=*/false,
                     /*spill_capable_plan=*/true);
  PipelineContext pctx(context_.get(), QueryMemoryGrant{});
  ASSERT_EQ(sink.Init(&pctx, 1), Status::kSuccess);

  DataChunk chunk;
  for (int64_t i = 0; i < 48; ++i) {
    chunk.Append(Row({Value(i % 4), Value(i), Value(std::string(128, 'a'))}),
                 RowPosition());
  }
  ASSERT_EQ(sink.Consume(&pctx, 0, chunk), Status::kSuccess);
  ASSERT_EQ(sink.Combine(&pctx), Status::kSuccess);
  auto src_or = sink.Finalize(&pctx);
  ASSERT_TRUE(src_or.HasValue()) << src_or.GetStatus().GetMessage();
  auto src = src_or.MoveValue();

  ASSERT_EQ(src->Open(&pctx), Status::kSuccess);
  size_t out_rows = 0;
  DataChunk out_chunk;
  while (true) {
    auto has_or = src->NextBatch(&pctx, &out_chunk, 64);
    ASSERT_TRUE(has_or.HasValue()) << has_or.GetStatus().GetMessage();
    if (!has_or.Value()) {
      break;
    }
    out_rows += out_chunk.Size();
  }

  EXPECT_EQ(out_rows, 48U);
  EXPECT_TRUE(sink.Spilled());

  budget.ResetTestKnobs();
}

TEST_F(WindowSpillTest, SkewedPartitionEvaluatesGroupsOffsetAndExcludeFrames) {
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(0);
  budget.SetTestAlwaysSpill(true);
  budget.SetTestOpMemoryBytes(size_t{16} << 10);

  Schema in_schema(
      "g", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  // 5 peer groups: k in {10, 20, 30, 40, 50}, 3 rows per peer group (15 rows).
  for (int64_t g = 1; g <= 5; ++g) {
    for (int64_t r = 1; r <= 3; ++r) {
      rows.emplace_back(
          std::vector<Value>{Value(g * 10), Value((g * 100) + r)});
    }
  }

  auto make_groups_win = [](WindowFrameExclusion excl) {
    auto win = std::make_shared<WindowFunctionCallExpression>();
    win->function = "SUM";
    win->args = {ColumnValueExp("v")};
    win->order_by = {{ColumnValueExp("k"), true, false}};
    win->has_frame = true;
    win->frame_unit = WindowFrameUnit::kGroups;
    win->frame_start = {.type = WindowFrameBoundType::kOffsetPreceding,
                        .offset = ConstantValueExp(Value(int64_t{1}))};
    win->frame_end = {.type = WindowFrameBoundType::kOffsetFollowing,
                      .offset = ConstantValueExp(Value(int64_t{1}))};
    win->exclusion = excl;
    return win;
  };

  auto win_none = make_groups_win(WindowFrameExclusion::kNone);
  auto win_excl_cur = make_groups_win(WindowFrameExclusion::kCurrentRow);
  auto win_excl_grp = make_groups_win(WindowFrameExclusion::kGroup);

  std::vector<Value> expected_none;
  std::vector<Value> expected_cur;
  std::vector<Value> expected_grp;
  ASSERT_EQ(
      relational_detail::ComputeOneWindow(*context_, *win_none, rows, in_schema,
                                          nullptr, {}, &expected_none),
      Status::kSuccess);
  ASSERT_EQ(relational_detail::ComputeOneWindow(*context_, *win_excl_cur, rows,
                                                in_schema, nullptr, {},
                                                &expected_cur),
            Status::kSuccess);
  ASSERT_EQ(relational_detail::ComputeOneWindow(*context_, *win_excl_grp, rows,
                                                in_schema, nullptr, {},
                                                &expected_grp),
            Status::kSuccess);

  std::vector<NamedExpression> outputs = {
      {"s_none", win_none},
      {"s_cur", win_excl_cur},
      {"s_grp", win_excl_grp},
  };
  Schema out_schema(
      "g_out",
      {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
       Column("s_none", ValueType::kInt64), Column("s_cur", ValueType::kInt64),
       Column("s_grp", ValueType::kInt64)});

  OocWindowSink sink(in_schema, out_schema, outputs,
                     /*preserve_input_order=*/true,
                     /*spill_capable_plan=*/true);
  PipelineContext pctx(context_.get(), QueryMemoryGrant{});
  ASSERT_EQ(sink.Init(&pctx, 1), Status::kSuccess);

  DataChunk chunk;
  for (const Row& r : rows) {
    chunk.Append(r, RowPosition());
  }
  ASSERT_EQ(sink.Consume(&pctx, 0, chunk), Status::kSuccess);
  ASSERT_EQ(sink.Combine(&pctx), Status::kSuccess);
  auto src_or = sink.Finalize(&pctx);
  ASSERT_TRUE(src_or.HasValue()) << src_or.GetStatus().GetMessage();
  auto src = src_or.MoveValue();

  ASSERT_EQ(src->Open(&pctx), Status::kSuccess);
  std::vector<Row> actual;
  DataChunk out_chunk;
  while (true) {
    auto has_or = src->NextBatch(&pctx, &out_chunk, 64);
    ASSERT_TRUE(has_or.HasValue()) << has_or.GetStatus().GetMessage();
    if (!has_or.Value()) {
      break;
    }
    for (size_t i = 0; i < out_chunk.Size(); ++i) {
      actual.push_back(out_chunk.RowAt(i));
    }
  }

  ASSERT_EQ(actual.size(), rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(actual[i][2], expected_none[i]) << "row " << i;
    EXPECT_EQ(actual[i][3], expected_cur[i]) << "row " << i;
    EXPECT_EQ(actual[i][4], expected_grp[i]) << "row " << i;
  }
  EXPECT_TRUE(sink.Spilled());

  budget.ResetTestKnobs();
}

TEST_F(WindowSpillTest,
       PartitionStreamFlushSorterFailureDoesNotDropPartitionOnRetry) {
  auto& budget = ProcessMemoryBudget::Global();
  const Schema in_schema("ps_sort_fail", {Column("p", ValueType::kInt64),
                                          Column("o", ValueType::kInt64),
                                          Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "ps_sort_fail_out",
      {Column("p", ValueType::kInt64), Column("o", ValueType::kInt64),
       Column("v", ValueType::kInt64), Column("s1", ValueType::kInt64),
       Column("s2", ValueType::kInt64)});

  auto w1 = std::make_shared<WindowFunctionCallExpression>();
  w1->function = "SUM";
  w1->args = {ColumnValueExp("v")};
  w1->partition_by = {ColumnValueExp("p")};
  w1->order_by = {
      WindowOrderTerm{.expression = ColumnValueExp("o"), .ascending = true}};

  auto w2 = std::make_shared<WindowFunctionCallExpression>();
  w2->function = "SUM";
  w2->args = {ColumnValueExp("v")};
  w2->partition_by = {ColumnValueExp("p")};
  w2->order_by = {
      WindowOrderTerm{.expression = ColumnValueExp("o"), .ascending = false}};

  const std::vector<NamedExpression> outputs{{"s1", w1}, {"s2", w2}};
  const std::vector<Row> rows{
      Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{20})}),
      Row({Value(int64_t{2}), Value(int64_t{1}), Value(int64_t{30})}),
      Row({Value(int64_t{2}), Value(int64_t{2}), Value(int64_t{40})}),
  };

  bool saw_injected_failure = false;
  for (uint64_t countdown = 1; countdown <= 16; ++countdown) {
    budget.ResetTestKnobs();
    budget.SetTestOpMemoryBytes(size_t{64} << 10);
    budget.SetTestAlwaysSpill(true);

    OocWindowSink sink(in_schema, out_schema, outputs,
                       /*preserve_input_order=*/true,
                       /*spill_capable_plan=*/true,
                       /*plan_memory_budget_bytes=*/0,
                       /*input_partition_ordered=*/true);
    PipelineContext pctx(context_.get(), QueryMemoryGrant{});
    ASSERT_EQ(sink.Init(&pctx, 1), Status::kSuccess);

    DataChunk chunk;
    for (const Row& r : rows) {
      chunk.Append(r, RowPosition());
    }
    ASSERT_EQ(sink.Consume(&pctx, 0, chunk), Status::kSuccess);
    ASSERT_EQ(sink.Combine(&pctx), Status::kSuccess);

    budget.SetTestSpillIoFailCountdown(countdown);
    auto first = sink.Finalize(&pctx);
    budget.SetTestSpillIoFailCountdown(0);
    if (first.HasValue()) {
      continue;
    }
    saw_injected_failure = true;

    // Retrying Finalize after a sorter-drain spill failure must never silently
    // succeed with a dropped partition.
    auto retry = sink.Finalize(&pctx);
    if (retry.HasValue()) {
      auto src = retry.MoveValue();
      ASSERT_EQ(src->Open(&pctx), Status::kSuccess);
      std::vector<Row> actual;
      DataChunk out_chunk;
      while (true) {
        auto has_or = src->NextBatch(&pctx, &out_chunk, 64);
        ASSERT_TRUE(has_or.HasValue()) << has_or.GetStatus().GetMessage();
        if (!has_or.Value()) {
          break;
        }
        for (size_t i = 0; i < out_chunk.Size(); ++i) {
          actual.push_back(out_chunk.RowAt(i));
        }
      }
      EXPECT_EQ(actual.size(), rows.size()) << "countdown=" << countdown;
    } else {
      EXPECT_NE(retry.GetStatus(), Status::kSuccess);
    }
  }
  budget.ResetTestKnobs();
  EXPECT_TRUE(saw_injected_failure);
}

TEST_F(WindowSpillTest,
       PartitionStreamInMemoryAppendFailureDoesNotCorruptOnRetry) {
  auto& budget = ProcessMemoryBudget::Global();
  const Schema in_schema("ps_mem_fail", {Column("p", ValueType::kInt64),
                                         Column("v", ValueType::kInt64),
                                         Column("pad", ValueType::kVarChar)});
  const Schema out_schema(
      "ps_mem_fail_out",
      {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
       Column("pad", ValueType::kVarChar), Column("s", ValueType::kInt64)});

  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "SUM";
  call->args = {ColumnValueExp("v")};
  call->partition_by = {ColumnValueExp("p")};
  const std::vector<NamedExpression> outputs{{"s", call}};

  std::vector<Row> rows;
  uint64_t rng = 0x9e3779b97f4a7c15ULL;
  for (int64_t i = 0; i < 96; ++i) {
    std::string payload(2048, '\0');
    for (char& ch : payload) {
      rng ^= rng >> 12;
      rng ^= rng << 25;
      rng ^= rng >> 27;
      ch = static_cast<char>('!' + ((rng * 0x2545f4914f6cdd1dULL) % 90));
    }
    rows.push_back(
        Row({Value(int64_t{1}), Value(i + 1), Value(std::move(payload))}));
  }

  bool saw_append_failure = false;
  for (uint64_t countdown = 1; countdown <= 12; ++countdown) {
    budget.ResetTestKnobs();
    budget.SetTestOpMemoryBytes(size_t{512} << 10);
    OocWindowSink sink(in_schema, out_schema, outputs,
                       /*preserve_input_order=*/true,
                       /*spill_capable_plan=*/false,
                       /*plan_memory_budget_bytes=*/0,
                       /*input_partition_ordered=*/true);
    PipelineContext pctx(context_.get(), QueryMemoryGrant{});
    ASSERT_EQ(sink.Init(&pctx, 1), Status::kSuccess);

    DataChunk chunk;
    for (const Row& r : rows) {
      chunk.Append(r, RowPosition());
    }
    ASSERT_EQ(sink.Consume(&pctx, 0, chunk), Status::kSuccess);
    ASSERT_EQ(sink.Combine(&pctx), Status::kSuccess);

    // Force streamed_output_store_ to spill during in-memory AppendRow and
    // inject a spill I/O failure mid-partition.
    budget.SetTestAlwaysSpill(true);
    budget.SetTestSpillIoFailCountdown(countdown);
    auto first = sink.Finalize(&pctx);
    budget.SetTestSpillIoFailCountdown(0);
    if (first.HasValue()) {
      continue;
    }

    // If failure occurred during AppendRow (before StreamedPartitionCount
    // incremented), retrying Finalize must fail with the recorded error instead
    // of re-evaluating partially-emptied cur_part_rows_ and duplicating rows.
    auto retry = sink.Finalize(&pctx);
    if (sink.StreamedPartitionCount() == 0) {
      saw_append_failure = true;
      EXPECT_FALSE(retry.HasValue()) << "countdown=" << countdown;
    } else if (retry.HasValue()) {
      auto src = retry.MoveValue();
      ASSERT_EQ(src->Open(&pctx), Status::kSuccess);
      std::vector<Row> actual;
      DataChunk out_chunk;
      while (true) {
        auto has_or = src->NextBatch(&pctx, &out_chunk, 64);
        ASSERT_TRUE(has_or.HasValue()) << has_or.GetStatus().GetMessage();
        if (!has_or.Value()) {
          break;
        }
        for (size_t i = 0; i < out_chunk.Size(); ++i) {
          actual.push_back(out_chunk.RowAt(i));
        }
      }
      EXPECT_EQ(actual.size(), rows.size()) << "countdown=" << countdown;
    }
  }
  budget.ResetTestKnobs();
  EXPECT_TRUE(saw_append_failure);
}

TEST_F(WindowSpillTest,
       OocWindowStreamSourceLoadNextPartitionFailureDoesNotCorruptLookahead) {
  auto& budget = ProcessMemoryBudget::Global();
  const Schema in_schema("src_la_fail", {Column("p", ValueType::kInt64),
                                         Column("v", ValueType::kInt64),
                                         Column("pad", ValueType::kVarChar)});
  const Schema out_schema(
      "src_la_fail_out",
      {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
       Column("pad", ValueType::kVarChar), Column("s", ValueType::kInt64)});

  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "SUM";
  call->args = {ColumnValueExp("v")};
  call->partition_by = {ColumnValueExp("p")};
  const std::vector<NamedExpression> outputs{{"s", call}};

  std::vector<Row> rows;
  const std::string payload(512, 'y');
  for (int64_t p = 1; p <= 2; ++p) {
    for (int64_t i = 0; i < 6; ++i) {
      rows.push_back(
          Row({Value(p), Value(i + 1), Value(std::string(payload))}));
    }
  }

  bool saw_injected_failure = false;
  for (uint64_t countdown = 1; countdown <= 12; ++countdown) {
    budget.ResetTestKnobs();
    budget.SetTestOpMemoryBytes(size_t{64} << 10);
    budget.SetTestAlwaysSpill(true);

    OocWindowSink sink(in_schema, out_schema, outputs,
                       /*preserve_input_order=*/false,
                       /*spill_capable_plan=*/true);
    PipelineContext pctx(context_.get(), QueryMemoryGrant{});
    ASSERT_EQ(sink.Init(&pctx, 1), Status::kSuccess);

    DataChunk chunk;
    for (const Row& r : rows) {
      chunk.Append(r, RowPosition());
    }
    ASSERT_EQ(sink.Consume(&pctx, 0, chunk), Status::kSuccess);
    ASSERT_EQ(sink.Combine(&pctx), Status::kSuccess);
    auto src_or = sink.Finalize(&pctx);
    ASSERT_TRUE(src_or.HasValue()) << src_or.GetStatus().GetMessage();
    auto src = src_or.MoveValue();
    ASSERT_EQ(src->Open(&pctx), Status::kSuccess);

    budget.SetTestSpillIoFailCountdown(countdown);
    DataChunk out_chunk;
    StatusOr<bool> first = src->NextBatch(&pctx, &out_chunk, 64);
    budget.SetTestSpillIoFailCountdown(0);
    if (first.HasValue()) {
      continue;
    }
    saw_injected_failure = true;

    // Retrying NextBatch after LoadNextPartition failed on push_row must fail
    // cleanly rather than reading a moved-from lookahead_row_.
    StatusOr<bool> retry = src->NextBatch(&pctx, &out_chunk, 64);
    EXPECT_FALSE(retry.HasValue()) << "countdown=" << countdown;
  }
  budget.ResetTestKnobs();
  EXPECT_TRUE(saw_injected_failure);
}

TEST_F(WindowSpillTest, ApplyWindowsStreamsSpilledInputByPartitionBuckets) {
  auto& budget = ProcessMemoryBudget::Global();
  struct Guard {
    ProcessMemoryBudget& proc_budget;
    ~Guard() {
      proc_budget.ResetTestKnobs();
      QueryMemoryBudget::Global().ResetForTest(0);
    }
  } guard{budget};

  const Schema schema(
      "apply_spill",
      {Column("p", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("v", ValueType::kInt64), Column("pad", ValueType::kVarChar)});
  auto sum_win = SumByGroup();
  sum_win->args = {ColumnValueExp("v")};
  sum_win->partition_by = {ColumnValueExp("p")};
  auto rn_win = RowNumberByGroup();
  rn_win->partition_by = {ColumnValueExp("p")};
  const SelectStatement stmt({{"p", ColumnValueExp("p")},
                              {"k", ColumnValueExp("k")},
                              {"s", sum_win},
                              {"rn", rn_win}},
                             {}, Expression(), {});

  const std::string pad(512, 'z');
  const auto build_input = [&](bool spill) {
    relational_detail::Relation rel(context_->execution_runtime());
    rel.schema = schema;
    for (int64_t i = 0; i < 96; ++i) {
      rel.AddRow(
          Row({Value(i % 8), Value(i), Value(i + 1), Value(std::string(pad))}));
    }
    if (spill) {
      rel.EnsureSpill();
    }
    EXPECT_EQ(rel.FinishSpill(), Status::kSuccess);
    EXPECT_EQ(rel.HasSpill(), spill);
    return rel;
  };

  auto collect_sorted = [](relational_detail::Relation& rel) {
    std::vector<Row> rows;
    EXPECT_EQ(rel.ForEachRow([&](const Row& r) { rows.push_back(r); }),
              Status::kSuccess);
    std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
      return a[1].value.int_value < b[1].value.int_value;
    });
    return rows;
  };

  budget.ResetTestKnobs();
  relational_detail::Relation mem_in = build_input(false);
  auto expected_or = relational_detail::ApplyWindows(
      *context_, stmt, std::move(mem_in), nullptr, {});
  ASSERT_TRUE(expected_or.HasValue()) << expected_or.GetStatus().GetMessage();
  const std::vector<Row> expected = collect_sorted(expected_or.Value().input);

  budget.SetTestOpMemoryBytes(size_t{32} << 10);
  budget.SetTestAlwaysSpill(true);
  relational_detail::Relation spill_in = build_input(true);
  auto actual_or = relational_detail::ApplyWindows(
      *context_, stmt, std::move(spill_in), nullptr, {});
  ASSERT_TRUE(actual_or.HasValue()) << actual_or.GetStatus().GetMessage();
  const std::vector<Row> actual = collect_sorted(actual_or.Value().input);

  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(actual[i][0], expected[i][0]);
    EXPECT_EQ(actual[i][1], expected[i][1]);
    EXPECT_EQ(actual[i][4], expected[i][4]);
    EXPECT_EQ(actual[i][5], expected[i][5]);
  }

  relational_detail::Relation tight_in = build_input(true);
  QueryMemoryBudget::Global().ResetForTest(512);
  auto tight_or = relational_detail::ApplyWindows(
      *context_, stmt, std::move(tight_in), nullptr, {});

  ASSERT_TRUE(tight_or.HasValue()) << tight_or.GetStatus().GetMessage();
  EXPECT_TRUE(tight_or.Value().input.HasSpill());
  const std::vector<Row> tight_rows = collect_sorted(tight_or.Value().input);
  ASSERT_EQ(tight_rows.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(tight_rows[i][0], expected[i][0]);
    EXPECT_EQ(tight_rows[i][1], expected[i][1]);
    EXPECT_EQ(tight_rows[i][4], expected[i][4]);
    EXPECT_EQ(tight_rows[i][5], expected[i][5]);
  }
}

}  // namespace tinylamb
