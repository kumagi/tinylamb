/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/explain_format.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/unary_expression.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

Expression MakeCol(const char* table, const char* name) {
  return std::make_shared<ColumnValue>(ColumnName(table, name));
}

Expression MakeConstInt(int64_t val) {
  return std::make_shared<ConstantValue>(Value(val));
}

Expression MakeBin(Expression lhs, BinaryOperation op, Expression rhs) {
  return std::make_shared<BinaryExpression>(std::move(lhs), op, std::move(rhs));
}

Expression MakeUnaryMinusInt(int64_t val) {
  return std::make_shared<UnaryExpression>(MakeConstInt(val),
                                           UnaryOperation::kMinus);
}

relational_detail::Relation MakeIntPairRel(
    const char* table_name, const std::vector<std::pair<int64_t, bool>>& keys,
    const std::vector<int64_t>& ids) {
  relational_detail::Relation rel;
  rel.schema = Schema(
      table_name, {Column(ColumnName(table_name, "k"), ValueType::kInt64),
                   Column(ColumnName(table_name, "id"), ValueType::kInt64)});
  for (size_t i = 0; i < keys.size(); ++i) {
    rel.AddRow(
        Row({keys[i].second ? Value() : Value(keys[i].first), Value(ids[i])}));
  }
  return rel;
}

// T996: these tests pin the EXPLAIN byte formatter, whose unit cutoffs
// silently shift EXPLAIN ANALYZE / spill diagnostics text when touched.
TEST(ExecutorOpsExtraTest, FormatBytesUsesBinaryUnitsAtExactCutoffs) {
  EXPECT_EQ(relational_detail::FormatBytes(0), "0B");
  EXPECT_EQ(relational_detail::FormatBytes(1), "1B");
  EXPECT_EQ(relational_detail::FormatBytes(1023), "1023B");
  EXPECT_EQ(relational_detail::FormatBytes(1024), "1.0KiB");
  EXPECT_EQ(relational_detail::FormatBytes((1U << 20) - 1), "1024.0KiB");
  EXPECT_EQ(relational_detail::FormatBytes(1U << 20), "1.0MiB");
  EXPECT_EQ(relational_detail::FormatBytes((1U << 30) - 1), "1024.0MiB");
  EXPECT_EQ(relational_detail::FormatBytes(1U << 30), "1.0GiB");
  EXPECT_EQ(relational_detail::FormatBytes(size_t{3} * (size_t{1} << 30) / 2),
            "1.5GiB");
}

TEST(ExecutorOpsExtraTest, FormatBytesKeepsLargestUnitPastGibibyteScale) {
  const size_t four_gib = size_t{4} * (size_t{1} << 30);
  EXPECT_EQ(relational_detail::FormatBytes(four_gib), "4.0GiB");
  EXPECT_EQ(relational_detail::FormatBytes(four_gib * 1024), "4096.0GiB");
}

TEST(ExecutorOpsExtraTest,
     ShiftedInt64EquijoinMatchesNullsDuplicatesAndReversedSides) {
  auto db = Database::Create("ops_extra_" + RandomString()).MoveValue();
  TransactionContext context = db->BeginContext();
  const std::vector<std::pair<int64_t, bool>> left_keys = {
      {100, false}, {100, false}, {200, false}, {999, false}, {0, true}};
  const std::vector<int64_t> left_ids = {1, 2, 3, 4, 5};
  const std::vector<std::pair<int64_t, bool>> right_keys = {
      {152, false}, {152, false}, {252, false}, {888, false}, {0, true}};
  const std::vector<int64_t> right_ids = {10, 20, 30, 40, 50};
  const std::vector<Expression> forms = {
      MakeBin(MakeCol("a", "k"), BinaryOperation::kEquals,
              MakeBin(MakeCol("b", "k"), BinaryOperation::kSubtract,
                      MakeConstInt(52))),
      MakeBin(MakeBin(MakeCol("b", "k"), BinaryOperation::kSubtract,
                      MakeConstInt(52)),
              BinaryOperation::kEquals, MakeCol("a", "k")),
      MakeBin(
          MakeBin(MakeCol("a", "k"), BinaryOperation::kAdd, MakeConstInt(52)),
          BinaryOperation::kEquals, MakeCol("b", "k")),
      MakeBin(
          MakeBin(MakeConstInt(52), BinaryOperation::kAdd, MakeCol("a", "k")),
          BinaryOperation::kEquals, MakeCol("b", "k")),
      MakeBin(
          MakeCol("a", "k"), BinaryOperation::kEquals,
          MakeBin(MakeCol("b", "k"), BinaryOperation::kAdd, MakeConstInt(-52))),
      MakeBin(MakeCol("a", "k"), BinaryOperation::kEquals,
              MakeBin(MakeCol("b", "k"), BinaryOperation::kAdd,
                      MakeUnaryMinusInt(52))),
      MakeBin(
          MakeBin(MakeCol("a", "k"), BinaryOperation::kAdd, MakeConstInt(10)),
          BinaryOperation::kEquals,
          MakeBin(MakeCol("b", "k"), BinaryOperation::kSubtract,
                  MakeConstInt(42))),
  };

  for (const Expression& pred : forms) {
    relational_detail::Relation left = MakeIntPairRel("a", left_keys, left_ids);
    relational_detail::Relation right =
        MakeIntPairRel("b", right_keys, right_ids);

    StatusOr<relational_detail::Relation> joined = relational_detail::InnerJoin(
        context, std::move(left), std::move(right), {pred}, nullptr, {});

    ASSERT_TRUE(joined.HasValue()) << joined.GetStatus();
    std::map<std::pair<int64_t, int64_t>, int> counts;
    ASSERT_SUCCESS(joined.Value().ForEachRow([&](const Row& row) {
      ++counts[{row[1].value.int_value, row[3].value.int_value}];
    }));
    const std::map<std::pair<int64_t, int64_t>, int> expected = {
        {{1, 10}, 1}, {{1, 20}, 1}, {{2, 10}, 1}, {{2, 20}, 1}, {{3, 30}, 1}};
    EXPECT_EQ(counts, expected);
  }

  relational_detail::Relation big_left = MakeIntPairRel("a", {{1, false}}, {1});
  relational_detail::Relation big_right = MakeIntPairRel(
      "b", {{int64_t{2000000000001LL}, false}, {5, false}}, {10, 20});
  const Expression big_pred =
      MakeBin(MakeCol("a", "k"), BinaryOperation::kEquals,
              MakeBin(MakeCol("b", "k"), BinaryOperation::kSubtract,
                      MakeConstInt(int64_t{2000000000000LL})));
  StatusOr<relational_detail::Relation> big_joined =
      relational_detail::InnerJoin(context, std::move(big_left),
                                   std::move(big_right), {big_pred}, nullptr,
                                   {});
  ASSERT_TRUE(big_joined.HasValue()) << big_joined.GetStatus();
  EXPECT_EQ(big_joined.Value().TotalRows(), 1U);
  EXPECT_EQ(big_joined.Value().join_comparisons, 1U);

  EXPECT_EQ(context.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(ExecutorOpsExtraTest,
     ShiftedEquijoinOverflowErrorsWithoutWrappingAndHonorsMultiConjuncts) {
  auto db = Database::Create("ops_overflow_" + RandomString()).MoveValue();
  TransactionContext context = db->BeginContext();
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();

  const auto make_side =
      [](const char* table_name,
         const std::vector<std::pair<std::string, Value>>& rows) {
        relational_detail::Relation rel;
        rel.schema =
            Schema(table_name,
                   {Column(ColumnName(table_name, "s"), ValueType::kVarChar),
                    Column(ColumnName(table_name, "k"), ValueType::kInt64),
                    Column(ColumnName(table_name, "z"), ValueType::kInt64)});
        for (const auto& [s, k] : rows) {
          rel.AddRow(Row({Value(std::string(s)), k, Value(int64_t{0})}));
        }
        return rel;
      };

  {
    relational_detail::Relation left =
        make_side("a", {{"x", Value(int64_t{5})}, {"n", Value()}});
    relational_detail::Relation right =
        make_side("b", {{"y", Value(kMin)}, {"y", Value(int64_t{6})}});
    const Expression single_pred =
        MakeBin(MakeCol("a", "k"), BinaryOperation::kEquals,
                MakeBin(MakeCol("b", "k"), BinaryOperation::kSubtract,
                        MakeConstInt(1)));

    StatusOr<relational_detail::Relation> res = relational_detail::InnerJoin(
        context, std::move(left), std::move(right), {single_pred}, nullptr, {});

    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.GetStatus(), StatusCode::kIsInfinity);
  }

  {
    relational_detail::Relation left = make_side("a", {{"x", Value(kMin)}});
    relational_detail::Relation right =
        make_side("b", {{"y", Value(int64_t{5})}});
    const Expression reversed_pred = MakeBin(
        MakeBin(MakeCol("a", "k"), BinaryOperation::kSubtract, MakeConstInt(1)),
        BinaryOperation::kEquals, MakeCol("b", "k"));

    StatusOr<relational_detail::Relation> res =
        relational_detail::InnerJoin(context, std::move(left), std::move(right),
                                     {reversed_pred}, nullptr, {});

    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.GetStatus(), StatusCode::kIsInfinity);
  }

  {
    relational_detail::Relation empty_left = make_side("a", {});
    relational_detail::Relation right = make_side("b", {{"y", Value(kMin)}});
    const Expression single_pred =
        MakeBin(MakeCol("a", "k"), BinaryOperation::kEquals,
                MakeBin(MakeCol("b", "k"), BinaryOperation::kSubtract,
                        MakeConstInt(1)));

    StatusOr<relational_detail::Relation> res = relational_detail::InnerJoin(
        context, std::move(empty_left), std::move(right), {single_pred},
        nullptr, {});

    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    EXPECT_EQ(res.Value().TotalRows(), 0U);
  }

  {
    relational_detail::Relation left =
        make_side("a", {{"s1", Value(int64_t{5})}});
    relational_detail::Relation right = make_side("b", {{"s2", Value(kMin)}});
    const std::vector<Expression> preds = {
        MakeBin(MakeCol("a", "s"), BinaryOperation::kEquals, MakeCol("b", "s")),
        MakeBin(MakeCol("a", "k"), BinaryOperation::kEquals,
                MakeBin(MakeCol("b", "k"), BinaryOperation::kSubtract,
                        MakeConstInt(1)))};

    StatusOr<relational_detail::Relation> res = relational_detail::InnerJoin(
        context, std::move(left), std::move(right), preds, nullptr, {});

    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    EXPECT_EQ(res.Value().TotalRows(), 0U);
  }

  {
    relational_detail::Relation left =
        make_side("a", {{"same", Value(int64_t{5})}});
    relational_detail::Relation right = make_side("b", {{"same", Value(kMin)}});
    const std::vector<Expression> preds = {
        MakeBin(MakeCol("a", "s"), BinaryOperation::kEquals, MakeCol("b", "s")),
        MakeBin(MakeCol("a", "k"), BinaryOperation::kEquals,
                MakeBin(MakeCol("b", "k"), BinaryOperation::kSubtract,
                        MakeConstInt(1)))};

    StatusOr<relational_detail::Relation> res = relational_detail::InnerJoin(
        context, std::move(left), std::move(right), preds, nullptr, {});

    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.GetStatus(), StatusCode::kIsInfinity);
  }

  {
    relational_detail::Relation left =
        make_side("a", {{"same", Value(int64_t{5})}});
    relational_detail::Relation right = make_side("b", {{"same", Value(kMin)}});
    const std::vector<Expression> preds = {
        MakeBin(MakeCol("a", "s"), BinaryOperation::kEquals, MakeCol("b", "s")),
        MakeBin(MakeCol("a", "k"), BinaryOperation::kEquals,
                MakeBin(MakeCol("b", "k"), BinaryOperation::kSubtract,
                        MakeConstInt(1))),
        MakeBin(MakeCol("a", "z"), BinaryOperation::kEquals, MakeConstInt(1))};

    StatusOr<relational_detail::Relation> res = relational_detail::InnerJoin(
        context, std::move(left), std::move(right), preds, nullptr, {});

    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    EXPECT_EQ(res.Value().TotalRows(), 0U);
  }

  EXPECT_EQ(context.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(ExecutorOpsExtraTest, ShiftedDateEquijoinMatchesAndDetectsOutOfRange) {
  auto db = Database::Create("ops_date_" + RandomString()).MoveValue();
  TransactionContext context = db->BeginContext();

  {
    relational_detail::Relation left, right;
    left.schema =
        Schema("a", {Column(ColumnName("a", "d"), ValueType::kDate),
                     Column(ColumnName("a", "id"), ValueType::kInt64)});
    right.schema =
        Schema("b", {Column(ColumnName("b", "d"), ValueType::kDate),
                     Column(ColumnName("b", "id"), ValueType::kInt64)});
    left.AddRow(Row({Value::DateFromDays(10000), Value(int64_t{1})}));
    left.AddRow(Row({Value::DateFromDays(10000), Value(int64_t{2})}));
    left.AddRow(Row({Value(), Value(int64_t{3})}));
    left.AddRow(Row({Value::DateFromDays(10099), Value(int64_t{4})}));
    right.AddRow(Row({Value::DateFromDays(10052), Value(int64_t{10})}));
    right.AddRow(Row({Value::DateFromDays(10052), Value(int64_t{20})}));
    right.AddRow(Row({Value(), Value(int64_t{30})}));
    right.AddRow(Row({Value::DateFromDays(10200), Value(int64_t{40})}));
    const Expression pred =
        MakeBin(MakeCol("a", "d"), BinaryOperation::kEquals,
                MakeBin(MakeCol("b", "d"), BinaryOperation::kSubtract,
                        MakeConstInt(52)));

    StatusOr<relational_detail::Relation> joined = relational_detail::InnerJoin(
        context, std::move(left), std::move(right), {pred}, nullptr, {});

    ASSERT_TRUE(joined.HasValue()) << joined.GetStatus();
    EXPECT_EQ(joined.Value().TotalRows(), 4U);
    EXPECT_EQ(joined.Value().join_comparisons, 4U);
  }

  {
    relational_detail::Relation left, right;
    left.schema = Schema("a", {Column(ColumnName("a", "d"), ValueType::kDate)});
    right.schema =
        Schema("b", {Column(ColumnName("b", "d"), ValueType::kDate)});
    left.AddRow(Row({Value::DateFromDays(0)}));
    right.AddRow(Row({Value::DateFromDays(kDateMinDays)}));
    const Expression pred =
        MakeBin(MakeCol("a", "d"), BinaryOperation::kEquals,
                MakeBin(MakeCol("b", "d"), BinaryOperation::kSubtract,
                        MakeConstInt(1)));

    StatusOr<relational_detail::Relation> res = relational_detail::InnerJoin(
        context, std::move(left), std::move(right), {pred}, nullptr, {});

    ASSERT_FALSE(res.HasValue());
  }

  EXPECT_EQ(context.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(ExecutorOpsExtraTest,
     ShiftedMultiKeyParallelInnerJoinMatchesQ59ShapeAndDeterminism) {
  auto db = Database::Create("ops_q59_" + RandomString()).MoveValue();
  TransactionContext context = db->BeginContext();
  const auto build_rel = [](const char* table_name, int64_t week_offset) {
    relational_detail::Relation rel;
    rel.schema = Schema(
        table_name, {Column(ColumnName(table_name, "s"), ValueType::kVarChar),
                     Column(ColumnName(table_name, "w"), ValueType::kInt64),
                     Column(ColumnName(table_name, "v"), ValueType::kInt64)});
    for (int i = 0; i < 4500; ++i) {
      const int store = i % 12;
      const int week = (i / 12) % 125;
      rel.AddRow(
          Row({i % 97 == 0 ? Value() : Value("store_" + std::to_string(store)),
               i % 101 == 0 ? Value()
                            : Value(static_cast<int64_t>(week + week_offset)),
               Value(static_cast<int64_t>(i))}));
    }
    return rel;
  };
  const std::vector<Expression> preds = {
      MakeBin(MakeCol("y", "s"), BinaryOperation::kEquals, MakeCol("x", "s")),
      MakeBin(MakeCol("y", "w"), BinaryOperation::kEquals,
              MakeBin(MakeCol("x", "w"), BinaryOperation::kSubtract,
                      MakeConstInt(52)))};

  std::vector<std::string> serial_rows;
  {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, 1);
    StatusOr<relational_detail::Relation> serial = relational_detail::InnerJoin(
        context, build_rel("y", 0), build_rel("x", 52), preds, nullptr, {});
    ASSERT_TRUE(serial.HasValue()) << serial.GetStatus();
    EXPECT_GT(serial.Value().TotalRows(), 10000U);
    EXPECT_EQ(serial.Value().join_comparisons, serial.Value().TotalRows());
    ASSERT_SUCCESS(serial.Value().ForEachRow(
        [&](const Row& r) { serial_rows.push_back(r.ToString()); }));
  }

  std::vector<std::string> parallel_rows;
  {
    std::atomic<size_t> active{0};
    ScopedQueryParallelismBudget budget(&active, 4);
    StatusOr<relational_detail::Relation> parallel =
        relational_detail::InnerJoin(context, build_rel("y", 0),
                                     build_rel("x", 52), preds, nullptr, {});
    ASSERT_TRUE(parallel.HasValue()) << parallel.GetStatus();
    EXPECT_EQ(parallel.Value().join_comparisons, parallel.Value().TotalRows());
    ASSERT_SUCCESS(parallel.Value().ForEachRow(
        [&](const Row& r) { parallel_rows.push_back(r.ToString()); }));
  }

  EXPECT_EQ(parallel_rows, serial_rows);
  EXPECT_EQ(context.Abort(), Status::kSuccess);
  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
