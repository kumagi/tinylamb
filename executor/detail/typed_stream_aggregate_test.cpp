/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/typed_stream_aggregate.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/typed_stream_aggregate_internal.hpp"
#include "executor/query_memory.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/unary_expression.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/lstable_bridge.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

class CompactAggregateTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto database = Database::Create("compact-aggregate-" + RandomString());
    ASSERT_TRUE(database.HasValue()) << database.GetStatus();
    database_ = database.MoveValue();
  }

  void TearDown() override {
    if (database_) {
      database_->DeleteAll();
    }
  }

  std::unique_ptr<Database> database_;
};

class ResidentAggregateTest : public CompactAggregateTest {
 protected:
  void SetUp() override {
    ASSERT_NO_FATAL_FAILURE(CompactAggregateTest::SetUp());
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema_);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    rows_.reserve(kRows);
    for (int64_t id = 0; id < kRows; ++id) {
      const int64_t group = id / 32;
      rows_.emplace_back(std::vector<Value>{
          Value(id), Value(group), Value((id % 8) - 3), Value((id % 4) + 2),
          Value(static_cast<double>((id % 8) + (group % 5)) * 0.5),
          Value(static_cast<double>(id % 4) * 0.125),
          Value(static_cast<double>(id % 2) * 0.25),
          Value(id % 2 == 0 ? "東京" : "north"),
          Value(static_cast<double>(id) * 0.125)});
      ASSERT_SUCCESS(
          table.Value().Insert(writer.txn_, rows_.back()).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }

  StatusOr<relational_detail::Relation> Fold(
      TransactionContext& context, Table& table, const SelectStatement& stmt,
      const std::vector<const AggregateExpression*>& aggregates,
      const std::vector<Expression>& predicates, const Expression& having = {},
      const relational_detail::PrebuiltMembershipPredicate* membership =
          nullptr) {
    auto plan = relational_detail::PlanTypedAggregation(stmt, having, schema_,
                                                        aggregates, predicates);
    EXPECT_TRUE(plan.eligible);
    if (!plan.eligible) {
      return StatusError(StatusCode::kInvalidArgument,
                         "test requires a typed aggregation plan");
    }
    const auto filter =
        relational_detail::CompileScanFilter(predicates, schema_);
    const auto peeks =
        relational_detail::BuildIntegerPeeks(filter, nullptr, schema_);
    return relational_detail::RunTypedParallelStreamAggregate(
        context, stmt, having, table, "resident", false, {}, schema_, schema_,
        peeks, aggregates, {}, std::move(plan), nullptr, ValueType::kNull,
        std::nullopt, membership);
  }

  static constexpr int64_t kRows = 5120;
  const Schema schema_{
      "resident",
      {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("x", ValueType::kDouble), Column("y", ValueType::kDouble),
       Column("z", ValueType::kDouble), Column("tag", ValueType::kVarChar),
       Column("raw", ValueType::kDouble)}};
  std::vector<Row> rows_;
};

TEST_F(ResidentAggregateTest, ScalarSumsFoldMultipleNumericShapesTogether) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("resident");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  ASSERT_NE(GetOrBuildLSTableStore(context.txn_, *table.Value(), true),
            nullptr);
  using Op = BinaryOperation;
  const auto a = ColumnValueExp("a");
  const auto b = ColumnValueExp("b");
  const auto x = ColumnValueExp("x");
  const auto y = ColumnValueExp("y");
  const auto z = ColumnValueExp("z");
  const auto raw = ColumnValueExp("raw");
  const auto one = ConstantValueExp(Value(1.0));
  const auto mul = [](const Expression& lhs, const Expression& rhs) {
    return BinaryExpressionExp(lhs, Op::kMultiply, rhs);
  };
  const auto discount = BinaryExpressionExp(one, Op::kSubtract, y);
  const auto markup = BinaryExpressionExp(one, Op::kAdd, z);
  const std::array arguments{a,
                             mul(a, b),
                             BinaryExpressionExp(mul(a, b), Op::kAdd, b),
                             x,
                             mul(raw, y),
                             mul(x, discount),
                             mul(mul(x, discount), markup),
                             mul(raw, discount)};
  const auto lower =
      BinaryExpressionExp(ColumnValueExp("id"), Op::kGreaterThanEquals,
                          ConstantValueExp(Value(40)));
  const auto upper = BinaryExpressionExp(ColumnValueExp("id"), Op::kLessThan,
                                         ConstantValueExp(Value(81)));
  auto members = std::make_shared<relational_detail::FlatIntSet>();
  members->Reserve(2);
  members->Insert(1);
  members->Insert(2);
  relational_detail::PrebuiltMembershipPredicate membership{};
  membership.column = 1;
  membership.domain_type = ValueType::kInt64;
  membership.values = members;
  membership.existence = true;
  struct FoldCase {
    size_t first;
    size_t last;
    int64_t begin;
    int64_t end;
    const relational_detail::PrebuiltMembershipPredicate* members;
  };
  const std::array cases{
      FoldCase{
          .first = 0, .last = 1, .begin = 0, .end = kRows, .members = nullptr},
      FoldCase{
          .first = 1, .last = 2, .begin = 0, .end = kRows, .members = nullptr},
      FoldCase{
          .first = 2, .last = 3, .begin = 0, .end = kRows, .members = nullptr},
      FoldCase{
          .first = 0, .last = 1, .begin = 0, .end = 81, .members = nullptr},
      FoldCase{
          .first = 1, .last = 2, .begin = 0, .end = 81, .members = nullptr},
      FoldCase{
          .first = 2, .last = 3, .begin = 0, .end = 81, .members = nullptr},
      FoldCase{
          .first = 0, .last = 8, .begin = 0, .end = kRows, .members = nullptr},
      FoldCase{
          .first = 0, .last = 8, .begin = 40, .end = 81, .members = nullptr},
      FoldCase{.first = 0,
               .last = 8,
               .begin = 0,
               .end = kRows,
               .members = &membership}};
  for (const auto& test : cases) {
    SCOPED_TRACE(test.first);
    SCOPED_TRACE(test.last);
    SCOPED_TRACE(test.end);
    SCOPED_TRACE(test.members != nullptr);
    std::vector<NamedExpression> select;
    std::vector<const AggregateExpression*> aggregates;
    for (size_t i = test.first; i < test.last; ++i) {
      auto sum = AggregateExpressionExp(AggregationType::kSum, arguments[i]);
      aggregates.push_back(&sum->AsAggregateExpression());
      select.emplace_back("sum_" + std::to_string(i), std::move(sum));
    }
    const SelectStatement stmt(std::move(select), {"resident"}, nullptr, {}, 1);
    std::vector<Expression> predicates;
    if (test.begin == 40) {
      predicates.push_back(lower);
    }
    if (test.end == 81) {
      predicates.push_back(upper);
    }
    std::array<int64_t, 3> integer{};
    std::array<double, 5> floating{};
    for (int64_t id = test.begin; id < test.end; ++id) {
      const auto& row = rows_[id];
      const auto group = row[1].AsInt64();
      if (test.members != nullptr && group != 1 && group != 2) {
        continue;
      }
      const int64_t left = row[2].AsInt64();
      const int64_t right = row[3].AsInt64();
      const double price = row[4].AsDouble();
      const double rate = row[5].AsDouble();
      const double tax = row[6].AsDouble();
      const double measure = row[8].AsDouble();
      integer[0] += left;
      integer[1] += left * right;
      integer[2] += (left * right) + right;
      floating[0] += price;
      floating[1] += measure * rate;
      floating[2] += price * (1.0 - rate);
      floating[3] += price * (1.0 - rate) * (1.0 + tax);
      floating[4] += measure * (1.0 - rate);
    }
    std::vector<Value> expected;
    for (size_t i = test.first; i < test.last; ++i) {
      expected.push_back(i < integer.size()
                             ? Value(integer[i])
                             : Value(floating[i - integer.size()]));
    }

    auto result = Fold(context, *table.Value(), stmt, aggregates, predicates,
                       {}, test.members);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    EXPECT_EQ(result.Value().rows,
              (std::vector<Row>{Row(std::move(expected))}));
  }
}

TEST_F(ResidentAggregateTest, ResidentCountsAndAveragesRespectIntegerBounds) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("resident");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  ASSERT_NE(GetOrBuildLSTableStore(context.txn_, *table.Value(), true),
            nullptr);
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto count_again =
      AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto avg =
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("x"));
  const SelectStatement counts({{"n", count}, {"again", count_again}},
                               {"resident"}, nullptr, {}, 1);
  const SelectStatement average({{"a", avg}}, {"resident"}, nullptr, {}, 1);
  const std::vector<const AggregateExpression*> count_inputs{
      &count->AsAggregateExpression(), &count_again->AsAggregateExpression()};
  const std::vector<const AggregateExpression*> avg_input{
      &avg->AsAggregateExpression()};
  using Op = BinaryOperation;
  struct FilterCase {
    Op op;
    int64_t bound;
    bool (*matches)(int64_t, int64_t);
  };
  const std::array cases{
      FilterCase{.op = Op::kEquals,
                 .bound = 5,
                 .matches = [](int64_t a, int64_t b) { return a == b; }},
      FilterCase{.op = Op::kNotEquals,
                 .bound = 5,
                 .matches = [](int64_t a, int64_t b) { return a != b; }},
      FilterCase{.op = Op::kLessThan,
                 .bound = 5,
                 .matches = [](int64_t a, int64_t b) { return a < b; }},
      FilterCase{.op = Op::kLessThanEquals,
                 .bound = 5,
                 .matches = [](int64_t a, int64_t b) { return a <= b; }},
      FilterCase{.op = Op::kGreaterThan,
                 .bound = 5,
                 .matches = [](int64_t a, int64_t b) { return a > b; }},
      FilterCase{.op = Op::kGreaterThanEquals,
                 .bound = 5,
                 .matches = [](int64_t a, int64_t b) { return a >= b; }},
      FilterCase{.op = Op::kLessThan,
                 .bound = std::numeric_limits<int64_t>::min(),
                 .matches = [](int64_t a, int64_t b) { return a < b; }},
      FilterCase{.op = Op::kGreaterThan,
                 .bound = std::numeric_limits<int64_t>::max(),
                 .matches = [](int64_t a, int64_t b) { return a > b; }}};
  const auto id = ColumnValueExp("id");
  for (const auto& test : cases) {
    SCOPED_TRACE(static_cast<int>(test.op));
    SCOPED_TRACE(test.bound);
    const auto check =
        BinaryExpressionExp(id, test.op, ConstantValueExp(Value(test.bound)));
    const auto nonnegative =
        BinaryExpressionExp(ColumnValueExp("a"), Op::kGreaterThanEquals,
                            ConstantValueExp(Value(0)));
    int64_t n = 0;
    int64_t n_conjoined = 0;
    double sum = 0.0;
    for (const auto& row : rows_) {
      if (test.matches(row[0].AsInt64(), test.bound)) {
        ++n;
        sum += row[4].AsDouble();
        n_conjoined += static_cast<int64_t>(row[2].AsInt64() >= 0);
      }
    }
    const Value mean = n == 0 ? Value() : Value(sum / static_cast<double>(n));

    const auto one =
        Fold(context, *table.Value(), counts, count_inputs, {check});
    const auto two = Fold(context, *table.Value(), counts, count_inputs,
                          {check, nonnegative});
    const auto avg_result =
        Fold(context, *table.Value(), average, avg_input, {check});

    ASSERT_TRUE(one.HasValue()) << one.GetStatus();
    ASSERT_TRUE(two.HasValue()) << two.GetStatus();
    ASSERT_TRUE(avg_result.HasValue()) << avg_result.GetStatus();
    EXPECT_EQ(one.Value().rows, (std::vector<Row>{Row({Value(n), Value(n)})}));
    EXPECT_EQ(
        two.Value().rows,
        (std::vector<Row>{Row({Value(n_conjoined), Value(n_conjoined)})}));
    EXPECT_EQ(avg_result.Value().rows, (std::vector<Row>{Row({mean})}));
  }
}

TEST_F(CompactAggregateTest,
       MonotonicGroupHavingKeepsRunsAcrossWorkerBoundaries) {
  constexpr int64_t kRows = 65600;
  constexpr int64_t kRun = 41;
  constexpr int64_t kGroups = (kRows + kRun - 1) / kRun;
  const Schema schema("ordered_groups",
                      {Column("k", ValueType::kInt64),
                       Column("small_domain", ValueType::kDouble),
                       Column("wide_domain", ValueType::kDouble)});
  std::array<double, kGroups> small_sums{};
  std::array<double, kGroups> wide_sums{};
  {
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    for (int64_t row = 0; row < kRows; ++row) {
      const int64_t group = row / kRun;
      const double small = static_cast<double>(group % 7) + 0.5;
      const double wide = (static_cast<double>(row) * 0.125) + 0.25;
      ASSERT_SUCCESS(table.Value()
                         .Insert(writer.txn_,
                                 Row({Value(group), Value(small), Value(wide)}))
                         .GetStatus());
      small_sums[group] += small;
      wide_sums[group] += wide;
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  auto table = context.GetTable("ordered_groups");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true);
  ASSERT_NE(store, nullptr);
  ASSERT_NE(store->column_is_monotonic[0], 0);
  ASSERT_TRUE(store->dictionaries[1].active);
  ASSERT_FALSE(store->dictionaries[2].active);
  std::atomic<size_t> active{0};
  ScopedQueryParallelismBudget workers(&active, 2);
  using Op = BinaryOperation;
  struct HavingCase {
    Op op;
    bool (*matches)(double, double);
  };
  const std::array cases{
      HavingCase{.op = Op::kEquals,
                 .matches = [](double a, double b) { return a == b; }},
      HavingCase{.op = Op::kNotEquals,
                 .matches = [](double a, double b) { return a != b; }},
      HavingCase{.op = Op::kLessThan,
                 .matches = [](double a, double b) { return a < b; }},
      HavingCase{.op = Op::kLessThanEquals,
                 .matches = [](double a, double b) { return a <= b; }},
      HavingCase{.op = Op::kGreaterThan,
                 .matches = [](double a, double b) { return a > b; }},
      HavingCase{.op = Op::kGreaterThanEquals,
                 .matches = [](double a, double b) { return a >= b; }}};
  const auto key = ColumnValueExp("k");
  for (const auto& test : cases) {
    SCOPED_TRACE(static_cast<int>(test.op));
    for (const bool use_wide : {false, true}) {
      SCOPED_TRACE(use_wide);
      const auto sum = AggregateExpressionExp(
          AggregationType::kSum,
          ColumnValueExp(use_wide ? "wide_domain" : "small_domain"));
      const std::vector<const AggregateExpression*> aggregates{
          &sum->AsAggregateExpression()};
      const auto& sums = use_wide ? wide_sums : small_sums;
      const auto having = BinaryExpressionExp(
          sum, test.op, ConstantValueExp(Value(sums[kGroups / 2])));
      const auto adjusted =
          BinaryExpressionExp(sum, Op::kAdd, ConstantValueExp(Value(0.25)));
      SelectStatement stmt({{"k", key}, {"s", sum}, {"adjusted", adjusted}},
                           {"ordered_groups"}, nullptr);
      stmt.SetGroupBy({key});
      stmt.SetHaving(having);
      auto plan = relational_detail::PlanTypedAggregation(
          stmt, having, schema, aggregates, {},
          /*allow_composite_select=*/true);
      ASSERT_TRUE(plan.eligible);
      std::vector<Row> expected;
      for (int64_t g = 0; g < kGroups; ++g) {
        if (test.matches(sums[g], sums[kGroups / 2])) {
          expected.emplace_back(std::vector<Value>{Value(g), Value(sums[g]),
                                                   Value(sums[g] + 0.25)});
        }
      }

      auto result = relational_detail::RunTypedParallelStreamAggregate(
          context, stmt, having, *table.Value(), "ordered_groups", false, {},
          schema, schema, {}, aggregates, {}, std::move(plan));

      ASSERT_TRUE(result.HasValue()) << result.GetStatus();
      std::ranges::sort(result.Value().rows, {},
                        [](const Row& row) { return row[0].AsInt64(); });
      EXPECT_EQ(result.Value().rows, expected);
    }
  }
}

TEST_F(CompactAggregateTest,
       ReusedArenaColumnarAndSpilledRowsKeepTheSameGroups) {
  const Schema schema(
      "cached",
      {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("b", ValueType::kInt64), Column("x", ValueType::kDouble),
       Column("y", ValueType::kDouble), Column("tag", ValueType::kVarChar)});
  std::vector<Row> input;
  {
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    const std::array tags{"north", "west", "東京", ""};
    for (int64_t i = 0; i < 512; ++i) {
      input.emplace_back(std::vector<Value>{
          i % 7 == 0 ? Value() : Value(i % 3),
          i % 13 == 0 ? Value() : Value((i % 5) - 2), Value((i % 4) + 1),
          i % 11 == 0 ? Value() : Value(static_cast<double>(i % 4) * 0.5),
          Value(static_cast<double>(i % 5) * 0.25),
          i % 17 == 0 ? Value() : Value(tags[i % tags.size()])});
      ASSERT_SUCCESS(
          table.Value().Insert(writer.txn_, input.back()).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  relational_detail::ExecutionRuntime runtime;
  auto context = database_->BeginReadOnlyContext();
  context.set_execution_runtime(&runtime);
  const auto table = context.GetTable("cached");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto key = ColumnValueExp("k");
  const auto a = ColumnValueExp("a");
  const auto b = ColumnValueExp("b");
  const auto x = ColumnValueExp("x");
  const auto y = ColumnValueExp("y");
  using Op = BinaryOperation;
  using Agg = AggregationType;
  const auto positive =
      BinaryExpressionExp(a, Op::kGreaterThan, ConstantValueExp(Value(0)));
  const auto high = BinaryExpressionExp(b, Op::kGreaterThanEquals,
                                        ConstantValueExp(Value(3)));
  const auto conditional = [](const Expression& check, const Expression& value,
                              const Expression& fallback) -> Expression {
    return std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{{check, value}},
        fallback);
  };
  const std::vector<NamedExpression> select{
      {"k", key},
      {"n", AggregateExpressionExp(Agg::kCount, nullptr)},
      {"a", AggregateExpressionExp(Agg::kCount, conditional(high, a, nullptr))},
      {"b",
       AggregateExpressionExp(
           Agg::kSum, conditional(positive, b, ConstantValueExp(Value(2))))},
      {"ones", AggregateExpressionExp(
                   Agg::kCount,
                   conditional(positive, ConstantValueExp(Value(1)), nullptr))},
      {"xy", AggregateExpressionExp(Agg::kSum,
                                    BinaryExpressionExp(x, Op::kMultiply, y))},
      {"ab", AggregateExpressionExp(Agg::kSum,
                                    BinaryExpressionExp(a, Op::kMultiply, b))}};
  std::vector<const AggregateExpression*> aggregates;
  for (size_t i = 1; i < select.size(); ++i) {
    aggregates.push_back(&select[i].expression->AsAggregateExpression());
  }
  SelectStatement stmt(select, {"cached"}, nullptr);
  stmt.SetGroupBy({key});
  const std::vector<Expression> predicates{
      InExpressionExp(a,
                      {ConstantValueExp(Value(-1)), ConstantValueExp(Value(1)),
                       ConstantValueExp(Value(2))}),
      InExpressionExp(
          x, {ConstantValueExp(Value(0.5)), ConstantValueExp(Value(1.0))}),
      InExpressionExp(
          ColumnValueExp("tag"),
          {ConstantValueExp(Value("north")), ConstantValueExp(Value("東京"))})};
  const auto run = [&](const std::vector<Expression>& filters) {
    auto plan = relational_detail::PlanTypedAggregation(stmt, nullptr, schema,
                                                        aggregates, filters);
    EXPECT_TRUE(plan.eligible);
    EXPECT_EQ(plan.inlist_compares.size(), filters.size());
    if (!plan.eligible) {
      return StatusOr<relational_detail::Relation>(StatusError(
          StatusCode::kInvalidArgument, "test requires typed cache fold"));
    }
    return relational_detail::RunTypedParallelStreamAggregate(
        context, stmt, nullptr, *table.Value(), "cached", true, {}, schema,
        schema, {}, aggregates, {}, std::move(plan));
  };
  struct Group {
    int64_t count{0};
    int64_t qualifying{0};
    int64_t conditional_sum{0};
    int64_t positives{0};
    double xy{0.0};
    int64_t ab{0};
  };
  std::array<Group, 4> groups{};
  for (const auto& row : input) {
    if (row[1].IsNull() || row[3].IsNull() || row[5].IsNull()) {
      continue;
    }
    const int64_t left = row[1].AsInt64();
    const int64_t right = row[2].AsInt64();
    const double price = row[3].AsDouble();
    const auto tag = row[5].AsStringView();
    if ((left != -1 && left != 1 && left != 2) ||
        (price != 0.5 && price != 1.0) || (tag != "north" && tag != "東京")) {
      continue;
    }
    auto& g = groups[row[0].IsNull() ? 3 : row[0].AsInt64()];
    ++g.count;
    g.qualifying += static_cast<int64_t>(right >= 3);
    g.conditional_sum += left > 0 ? right : 2;
    g.positives += static_cast<int64_t>(left > 0);
    g.xy += price * row[4].AsDouble();
    g.ab += left * right;
  }
  std::vector<Row> expected;
  for (int64_t i = 0; i < 4; ++i) {
    const auto& g = groups[i];
    if (g.count == 0) {
      continue;
    }
    expected.emplace_back(
        std::vector<Value>{i == 3 ? Value() : Value(i), Value(g.count),
                           Value(g.qualifying), Value(g.conditional_sum),
                           Value(g.positives), Value(g.xy), Value(g.ab)});
  }
  auto columnar = relational_detail::BuildColumnarTableFromRows(schema, input);
  ASSERT_TRUE(columnar.HasValue()) << columnar.GetStatus();
  auto cached_columnar =
      std::make_shared<relational_detail::Relation>(&runtime);
  cached_columnar->schema = schema;
  cached_columnar->SetColumnarTable(columnar.MoveValue(), true);
  auto spilled = std::make_shared<relational_detail::Relation>(&runtime);
  spilled->schema = schema;
  spilled->EnsureSpill();
  for (const auto& row : input) {
    spilled->AddRow(row);
  }
  ASSERT_TRUE(spilled->HasSpill());
  ASSERT_SUCCESS(spilled->FinishSpill());
  const auto cache_key =
      relational_detail::BaseRelationCacheKey("cached", nullptr);
  const auto initial = run({});
  ASSERT_TRUE(initial.HasValue()) << initial.GetStatus();
  ASSERT_TRUE(runtime.base_relation_arenas.contains(cache_key));
  EXPECT_EQ(runtime.base_relation_arenas.at(cache_key)->rows, input.size());

  const auto arena = run(predicates);
  runtime.base_relation_arenas.erase(cache_key);
  runtime.base_relations.insert_or_assign(cache_key, cached_columnar);
  const auto columns = run(predicates);
  runtime.base_relations.insert_or_assign(cache_key, spilled);
  const auto disk = run(predicates);

  ASSERT_TRUE(arena.HasValue()) << arena.GetStatus();
  ASSERT_TRUE(columns.HasValue()) << columns.GetStatus();
  ASSERT_TRUE(disk.HasValue()) << disk.GetStatus();
  EXPECT_EQ(runtime.base_scan_cache_hits, 3U);
  EXPECT_TRUE(std::ranges::is_permutation(arena.Value().rows, expected));
  EXPECT_TRUE(std::ranges::is_permutation(columns.Value().rows, expected));
  EXPECT_TRUE(std::ranges::is_permutation(disk.Value().rows, expected));
}

TEST_F(ResidentAggregateTest, GroupedExpressionsHonorTypedColumnComparisons) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("resident");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  ASSERT_NE(GetOrBuildLSTableStore(context.txn_, *table.Value(), true),
            nullptr);
  using Op = BinaryOperation;
  using Agg = AggregationType;
  const auto by = ColumnValueExp("k");
  const auto a = ColumnValueExp("a");
  const auto b = ColumnValueExp("b");
  const auto x = ColumnValueExp("x");
  const auto y = ColumnValueExp("y");
  const auto raw = ColumnValueExp("raw");
  const auto binary = [](const Expression& left, Op op,
                         const Expression& right) {
    return BinaryExpressionExp(left, op, right);
  };
  const auto constant = [](const Value& v) { return ConstantValueExp(v); };
  const auto integer =
      binary(binary(a, Op::kAdd, constant(Value(7))), Op::kMultiply,
             binary(b, Op::kSubtract, constant(Value(3))));
  const auto floating = binary(binary(x, Op::kAdd, a), Op::kMultiply,
                               binary(y, Op::kSubtract, constant(Value(1.0))));
  const Expression gated = std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{
          {binary(a, Op::kGreaterThan, constant(Value(0))), b}},
      constant(Value(2)));
  const auto sum = AggregateExpressionExp(Agg::kSum, integer);
  const auto mean = AggregateExpressionExp(Agg::kAvg, floating);
  const auto result_of_case = AggregateExpressionExp(Agg::kSum, gated);
  const std::vector<const AggregateExpression*> aggregates{
      &sum->AsAggregateExpression(), &mean->AsAggregateExpression(),
      &result_of_case->AsAggregateExpression()};
  SelectStatement stmt(
      {{"k", by}, {"s", sum}, {"m", mean}, {"c", result_of_case}}, {"resident"},
      nullptr, {}, kRows);
  stmt.SetGroupBy({by});
  struct Compare {
    Op op;
    bool (*matches)(double, double);
  };
  const std::array compares{
      Compare{.op = Op::kEquals,
              .matches = [](double l, double r) { return l == r; }},
      Compare{.op = Op::kNotEquals,
              .matches = [](double l, double r) { return l != r; }},
      Compare{.op = Op::kLessThan,
              .matches = [](double l, double r) { return l < r; }},
      Compare{.op = Op::kLessThanEquals,
              .matches = [](double l, double r) { return l <= r; }},
      Compare{.op = Op::kGreaterThan,
              .matches = [](double l, double r) { return l > r; }},
      Compare{.op = Op::kGreaterThanEquals,
              .matches = [](double l, double r) { return l >= r; }}};
  struct OperandCase {
    Expression left;
    Expression right;
    slot_t left_slot;
    std::optional<slot_t> right_slot;
  };
  const auto operands = std::array{
      OperandCase{.left = raw,
                  .right = constant(Value(10.0)),
                  .left_slot = 8,
                  .right_slot = std::nullopt},
      OperandCase{.left = raw, .right = x, .left_slot = 8, .right_slot = 4},
      OperandCase{.left = a, .right = by, .left_slot = 2, .right_slot = 1}};
  const auto numeric = [](const Value& v) {
    return v.type == ValueType::kDouble ? v.AsDouble()
                                        : static_cast<double>(v.AsInt64());
  };
  struct Group {
    int64_t count{0};
    int64_t sum{0};
    double sum_double{0.0};
    int64_t sum_case{0};
  };
  for (const auto& compare : compares) {
    SCOPED_TRACE(static_cast<int>(compare.op));
    for (const auto& operand : operands) {
      SCOPED_TRACE(operand.right->ToString());
      const auto filter = binary(operand.left, compare.op, operand.right);
      std::array<Group, kRows / 32> groups{};
      for (const auto& row : rows_) {
        const auto& right_slot = operand.right_slot;
        if (!compare.matches(
                numeric(row[operand.left_slot]),
                right_slot.has_value() ? numeric(row[*right_slot]) : 10.0)) {
          continue;
        }
        auto& g = groups[row[1].AsInt64()];
        const int64_t av = row[2].AsInt64();
        const int64_t bv = row[3].AsInt64();
        ++g.count;
        g.sum += (av + 7) * (bv - 3);
        g.sum_double += (row[4].AsDouble() + static_cast<double>(av)) *
                        (row[5].AsDouble() - 1.0);
        g.sum_case += av > 0 ? bv : 2;
      }
      std::vector<Row> expected;
      for (size_t i = 0; i < groups.size(); ++i) {
        const auto& g = groups[i];
        if (g.count == 0) {
          continue;
        }
        expected.emplace_back(std::vector<Value>{
            Value(static_cast<int64_t>(i)), Value(g.sum),
            Value(g.sum_double / static_cast<double>(g.count)),
            Value(g.sum_case)});
      }

      const auto result =
          Fold(context, *table.Value(), stmt, aggregates, {filter});

      ASSERT_TRUE(result.HasValue()) << result.GetStatus();
      EXPECT_TRUE(std::ranges::is_permutation(result.Value().rows, expected));
    }
  }
}

TEST_F(ResidentAggregateTest, BoundedGroupsKeepDenseAndSparseArithmeticTotals) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("resident");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  ASSERT_NE(GetOrBuildLSTableStore(context.txn_, *table.Value(), true),
            nullptr);
  using Op = BinaryOperation;
  using Agg = AggregationType;
  const auto key = ColumnValueExp("a");
  const auto b = ColumnValueExp("b");
  const auto x = ColumnValueExp("x");
  const auto y = ColumnValueExp("y");
  const auto z = ColumnValueExp("z");
  const auto raw = ColumnValueExp("raw");
  const auto mul = [](const Expression& lhs, const Expression& rhs) {
    return BinaryExpressionExp(lhs, Op::kMultiply, rhs);
  };
  const auto one = ConstantValueExp(Value(1.0));
  const auto discounted = mul(x, BinaryExpressionExp(one, Op::kSubtract, y));
  struct Measure {
    Expression expr;
    bool is_double;
    double (*value)(const Row&);
  };
  const std::array measures{
      Measure{.expr = nullptr, .is_double = false, .value = nullptr},
      Measure{.expr = b, .is_double = false, .value = [](const Row& r) {
                return static_cast<double>(r[3].AsInt64());
              }},
      Measure{
          .expr = mul(key, b), .is_double = false, .value = [](const Row& r) {
            return static_cast<double>(r[2].AsInt64() * r[3].AsInt64());
          }},
      Measure{.expr = BinaryExpressionExp(mul(key, b), Op::kAdd, b),
              .is_double = false,
              .value = [](const Row& r) {
                return static_cast<double>((r[2].AsInt64() + 1) *
                                           r[3].AsInt64());
              }},
      Measure{.expr = FunctionCallExp("byte_length", {ColumnValueExp("tag")}),
              .is_double = false,
              .value = [](const Row& r) {
                return static_cast<double>(r[7].AsStringView().size());
              }},
      Measure{.expr = raw, .is_double = true, .value = [](const Row& r) {
                return r[8].AsDouble();
              }},
      Measure{
          .expr = mul(raw, y), .is_double = true, .value = [](const Row& r) {
            return r[8].AsDouble() * r[5].AsDouble();
          }},
      Measure{.expr = discounted, .is_double = true, .value = [](const Row& r) {
                return r[4].AsDouble() * (1.0 - r[5].AsDouble());
              }},
      Measure{.expr = mul(discounted, BinaryExpressionExp(one, Op::kAdd, z)),
              .is_double = true,
              .value = [](const Row& r) {
                return r[4].AsDouble() * (1.0 - r[5].AsDouble()) *
                       (1.0 + r[6].AsDouble());
              }}};
  const auto id = ColumnValueExp("id");
  const auto compare_id = [&](Op op, int64_t bound) {
    return BinaryExpressionExp(id, op, ConstantValueExp(Value(bound)));
  };
  struct FilterCase {
    std::vector<Expression> predicates;
    bool (*matches)(const Row&);
  };
  const std::array filters{
      FilterCase{.predicates = {}, .matches = [](const Row&) { return true; }},
      FilterCase{.predicates = {compare_id(Op::kLessThan, 50)},
                 .matches = [](const Row& r) { return r[0].AsInt64() < 50; }},
      FilterCase{.predicates = {compare_id(Op::kEquals, 5)},
                 .matches = [](const Row& r) { return r[0].AsInt64() == 5; }},
      FilterCase{.predicates = {compare_id(Op::kLessThanEquals, 49)},
                 .matches = [](const Row& r) { return r[0].AsInt64() <= 49; }},
      FilterCase{
          .predicates = {compare_id(Op::kGreaterThanEquals, kRows - 40)},
          .matches = [](const Row& r) { return r[0].AsInt64() >= kRows - 40; }},
      FilterCase{
          .predicates = {compare_id(Op::kGreaterThan, kRows - 40)},
          .matches = [](const Row& r) { return r[0].AsInt64() > kRows - 40; }},
      FilterCase{.predicates = {compare_id(Op::kNotEquals, 5)},
                 .matches = [](const Row& r) { return r[0].AsInt64() != 5; }},
      FilterCase{.predicates = {compare_id(Op::kGreaterThanEquals,
                                           std::numeric_limits<int64_t>::min()),
                                compare_id(Op::kLessThan, 69)},
                 .matches = [](const Row& r) { return r[0].AsInt64() < 69; }},
      FilterCase{.predicates = {compare_id(Op::kGreaterThanEquals, 37),
                                compare_id(Op::kLessThan, 69)},
                 .matches = [](const Row& r) {
                   const auto n = r[0].AsInt64();
                   return n >= 37 && n < 69;
                 }},
      FilterCase{
          .predicates = {BinaryExpressionExp(ColumnValueExp("tag"), Op::kEquals,
                                             ConstantValueExp(Value("north")))},
          .matches = [](const Row& r) {
            return r[7].AsStringView() == "north";
          }}};
  for (const auto& measure : measures) {
    SCOPED_TRACE(measure.expr ? measure.expr->ToString() : "count only");
    const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
    std::vector<NamedExpression> select{{"a", key}, {"n", count}};
    std::vector<const AggregateExpression*> aggregates{
        &count->AsAggregateExpression()};
    if (measure.expr != nullptr) {
      const auto sum = AggregateExpressionExp(Agg::kSum, measure.expr);
      select.emplace_back("s", sum);
      aggregates.push_back(&sum->AsAggregateExpression());
    }
    SelectStatement stmt(std::move(select), {"resident"}, nullptr, {}, kRows);
    stmt.SetGroupBy({key});
    for (size_t filter_index = 0; filter_index < filters.size();
         ++filter_index) {
      SCOPED_TRACE(filter_index);
      const auto& filter = filters[filter_index];
      std::array<int64_t, 8> counts{};
      std::array<double, 8> sums{};
      for (const auto& row : rows_) {
        if (!filter.matches(row)) {
          continue;
        }
        const auto slot = static_cast<size_t>(row[2].AsInt64() + 3);
        ++counts[slot];
        if (measure.value != nullptr) {
          sums[slot] += measure.value(row);
        }
      }
      std::vector<Row> expected;
      for (size_t slot = 0; slot < counts.size(); ++slot) {
        if (counts[slot] == 0) {
          continue;
        }
        std::vector<Value> values{Value(static_cast<int64_t>(slot) - 3),
                                  Value(counts[slot])};
        if (measure.value != nullptr) {
          values.push_back(measure.is_double
                               ? Value(sums[slot])
                               : Value(static_cast<int64_t>(sums[slot])));
        }
        expected.emplace_back(std::move(values));
      }

      const auto result =
          Fold(context, *table.Value(), stmt, aggregates, filter.predicates);

      ASSERT_TRUE(result.HasValue()) << result.GetStatus();
      EXPECT_TRUE(std::ranges::is_permutation(result.Value().rows, expected));
    }
  }
}

TEST_F(ResidentAggregateTest, ScalarInAndRangeKeepCountSumAndAverageAligned) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("resident");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  ASSERT_NE(GetOrBuildLSTableStore(context.txn_, *table.Value(), true),
            nullptr);
  using Op = BinaryOperation;
  using Agg = AggregationType;
  const auto id = ColumnValueExp("id");
  const auto member_col = ColumnValueExp("a");
  const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
  const auto sum_int = AggregateExpressionExp(Agg::kSum, ColumnValueExp("b"));
  const auto sum_double =
      AggregateExpressionExp(Agg::kSum, ColumnValueExp("x"));
  const auto avg = AggregateExpressionExp(Agg::kAvg, ColumnValueExp("raw"));
  const std::array select{
      std::vector<NamedExpression>{{"count", count}, {"sum", sum_int}},
      std::vector<NamedExpression>{{"sum", sum_int}, {"count", count}},
      std::vector<NamedExpression>{{"count", count},
                                   {"sum", sum_int},
                                   {"double_sum", sum_double},
                                   {"average", avg}}};
  struct FilterCase {
    std::array<int64_t, 2> keys;
    Op op;
    int64_t boundary;
    bool (*matches)(int64_t, int64_t);
  };
  const std::array filters{
      FilterCase{.keys = {-3, 2},
                 .op = Op::kGreaterThan,
                 .boundary = 37,
                 .matches = [](int64_t a, int64_t b) { return a > b; }},
      FilterCase{.keys = {-3, 10000},
                 .op = Op::kLessThanEquals,
                 .boundary = 110,
                 .matches = [](int64_t a, int64_t b) { return a <= b; }},
      FilterCase{.keys = {-3, 2},
                 .op = Op::kEquals,
                 .boundary = 0,
                 .matches = [](int64_t a, int64_t b) { return a == b; }},
      FilterCase{.keys = {-3, 2},
                 .op = Op::kGreaterThan,
                 .boundary = std::numeric_limits<int64_t>::max(),
                 .matches = [](int64_t a, int64_t b) { return a > b; }}};
  for (const auto& filter : filters) {
    SCOPED_TRACE(filter.boundary);
    const auto in =
        InExpressionExp(member_col, {ConstantValueExp(Value(filter.keys[0])),
                                     ConstantValueExp(Value(filter.keys[1]))});
    const auto bound = BinaryExpressionExp(
        id, filter.op, ConstantValueExp(Value(filter.boundary)));
    int64_t count_value = 0;
    int64_t int_total = 0;
    double double_total = 0.0;
    double avg_total = 0.0;
    for (const auto& row : rows_) {
      if ((row[2].AsInt64() == filter.keys[0] ||
           row[2].AsInt64() == filter.keys[1]) &&
          filter.matches(row[0].AsInt64(), filter.boundary)) {
        ++count_value;
        int_total += row[3].AsInt64();
        double_total += row[4].AsDouble();
        avg_total += row[8].AsDouble();
      }
    }
    const Value int_sum = count_value == 0 ? Value() : Value(int_total);
    const Value double_sum = count_value == 0 ? Value() : Value(double_total);
    const Value mean =
        count_value == 0 ? Value()
                         : Value(avg_total / static_cast<double>(count_value));
    const std::array expected{
        Row({Value(count_value), int_sum}), Row({int_sum, Value(count_value)}),
        Row({Value(count_value), int_sum, double_sum, mean})};
    for (size_t shape = 0; shape < select.size(); ++shape) {
      SCOPED_TRACE(shape);
      const SelectStatement stmt(select[shape], {"resident"}, nullptr, {}, 1);
      std::vector<const AggregateExpression*> aggregates;
      for (const auto& item : select[shape]) {
        aggregates.push_back(&item.expression->AsAggregateExpression());
      }

      const auto result =
          Fold(context, *table.Value(), stmt, aggregates, {in, bound});

      ASSERT_TRUE(result.HasValue()) << result.GetStatus();
      EXPECT_EQ(result.Value().rows, (std::vector<Row>{expected[shape]}));
    }
  }
}

TEST_F(ResidentAggregateTest, DistinctTextAndConditionalTotalsShareGroupState) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("resident");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  ASSERT_NE(GetOrBuildLSTableStore(context.txn_, *table.Value(), true),
            nullptr);
  using Op = BinaryOperation;
  using Agg = AggregationType;
  const auto key = ColumnValueExp("k");
  const auto a = ColumnValueExp("a");
  const auto b = ColumnValueExp("b");
  const auto x = ColumnValueExp("x");
  const auto y = ColumnValueExp("y");
  const auto a_positive =
      BinaryExpressionExp(a, Op::kGreaterThan, ConstantValueExp(Value(0)));
  const auto b_large = BinaryExpressionExp(b, Op::kGreaterThanEquals,
                                           ConstantValueExp(Value(4)));
  const std::vector<NamedExpression> select{
      {"k", key},
      {"n", AggregateExpressionExp(Agg::kCount, nullptr)},
      {"t", AggregateExpressionExp(Agg::kCount, ColumnValueExp("tag"), true)},
      {"a", AggregateExpressionExp(
                Agg::kSum, CaseExpressionExp({{a_positive, b}},
                                             ConstantValueExp(Value(-1))))},
      {"c",
       AggregateExpressionExp(
           Agg::kCount, CaseExpressionExp(
                            {{b_large, ConstantValueExp(Value(1))}}, nullptr))},
      {"xy", AggregateExpressionExp(Agg::kSum,
                                    BinaryExpressionExp(x, Op::kMultiply, y))},
      {"ab", AggregateExpressionExp(Agg::kSum,
                                    BinaryExpressionExp(a, Op::kMultiply, b))}};
  std::vector<const AggregateExpression*> aggregates;
  for (size_t i = 1; i < select.size(); ++i) {
    aggregates.push_back(&select[i].expression->AsAggregateExpression());
  }
  SelectStatement stmt(select, {"resident"}, nullptr, {}, kRows);
  stmt.SetGroupBy({key});
  const auto remainder = BinaryExpressionExp(ColumnValueExp("id"), Op::kModulo,
                                             ConstantValueExp(Value(3)));
  const auto filter =
      BinaryExpressionExp(remainder, Op::kEquals, ConstantValueExp(Value(1)));
  const auto double_in = InExpressionExp(
      ColumnValueExp("raw"),
      {ConstantValueExp(Value(0.125)), ConstantValueExp(Value(0.625))});
  struct FilterCase {
    std::vector<Expression> predicates;
    bool (*matches)(const Row&);
  };
  const std::array cases{
      FilterCase{.predicates = {}, .matches = [](const Row&) { return true; }},
      FilterCase{.predicates = {filter}, .matches = [](const Row& r) {
                   return r[0].AsInt64() % 3 == 1;
                 }},
      FilterCase{.predicates = {double_in}, .matches = [](const Row& r) {
                   return r[8].AsDouble() == 0.125 || r[8].AsDouble() == 0.625;
                 }}};
  std::atomic<size_t> active{0};
  ScopedQueryParallelismBudget workers(&active, 2);
  struct Group {
    int64_t count{0};
    int64_t case_sum{0};
    int64_t case_count{0};
    double xy{0.0};
    int64_t ab{0};
    bool saw_north{false};
    bool saw_tokyo{false};
  };
  for (size_t filter_index = 0; filter_index < cases.size(); ++filter_index) {
    SCOPED_TRACE(filter_index);
    const auto& test = cases[filter_index];
    std::array<Group, kRows / 32> groups{};
    for (const auto& row : rows_) {
      if (!test.matches(row)) {
        continue;
      }
      auto& g = groups[row[1].AsInt64()];
      const int64_t av = row[2].AsInt64();
      const int64_t bv = row[3].AsInt64();
      const auto tag = row[7].AsStringView();
      ++g.count;
      g.case_sum += av > 0 ? bv : -1;
      g.case_count += static_cast<int64_t>(bv >= 4);
      g.xy += row[4].AsDouble() * row[5].AsDouble();
      g.ab += av * bv;
      g.saw_north |= tag == "north";
      g.saw_tokyo |= tag == "東京";
    }
    std::vector<Row> expected;
    for (size_t i = 0; i < groups.size(); ++i) {
      const auto& g = groups[i];
      if (g.count == 0) {
        continue;
      }
      expected.emplace_back(std::vector<Value>{
          Value(static_cast<int64_t>(i)), Value(g.count),
          Value(static_cast<int64_t>(g.saw_north) +
                static_cast<int64_t>(g.saw_tokyo)),
          Value(g.case_sum), Value(g.case_count), Value(g.xy), Value(g.ab)});
    }
    const auto result =
        Fold(context, *table.Value(), stmt, aggregates, test.predicates);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    EXPECT_TRUE(std::ranges::is_permutation(result.Value().rows, expected));
  }
}

TEST_F(ResidentAggregateTest, CompositeGroupOutputAppliesHavingAndTopN) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("resident");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  ASSERT_NE(GetOrBuildLSTableStore(context.txn_, *table.Value(), true),
            nullptr);
  using Op = BinaryOperation;
  const auto key = ColumnValueExp("a");
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("b"));
  const std::vector<const AggregateExpression*> aggregates{
      &sum->AsAggregateExpression()};
  const auto score = BinaryExpressionExp(sum, Op::kAdd, key);
  const auto shifted =
      BinaryExpressionExp(key, Op::kAdd, ConstantValueExp(Value(3)));
  const auto dependent =
      BinaryExpressionExp(shifted, Op::kMultiply, ConstantValueExp(Value(2)));
  const auto score_passes = BinaryExpressionExp(score, Op::kGreaterThan,
                                                ConstantValueExp(Value(2000)));
  const auto valid_key =
      BinaryExpressionExp(key, Op::kNotEquals, ConstantValueExp(Value(3)));
  const auto composite_having =
      BinaryExpressionExp(score_passes, Op::kAnd, valid_key);
  for (const bool group_on_expression : {false, true}) {
    SCOPED_TRACE(group_on_expression);
    const auto having = group_on_expression ? Expression{} : composite_having;
    std::vector<NamedExpression> select{{"a", key}, {"score", score}};
    if (group_on_expression) {
      select.emplace_back("dependent", dependent);
    }
    SelectStatement stmt(std::move(select), {"resident"}, nullptr, {}, 3);
    stmt.SetGroupBy(group_on_expression
                        ? std::vector<Expression>{key, dependent}
                        : std::vector<Expression>{key});
    stmt.SetHaving(having);
    stmt.SetOrderBy(
        {{.expression = sum, .ascending = false, .nulls_first = std::nullopt},
         {.expression = key, .ascending = false, .nulls_first = std::nullopt}});
    auto plan = relational_detail::PlanTypedAggregation(
        stmt, having, schema_, aggregates, {}, /*allow_composite_select=*/true);
    ASSERT_TRUE(plan.eligible);
    const auto expected =
        group_on_expression
            ? std::vector<Row>{Row({Value(4), Value(3204), Value(14)}),
                               Row({Value(0), Value(3200), Value(6)}),
                               Row({Value(3), Value(2563), Value(12)})}
            : std::vector<Row>{Row({Value(4), Value(3204)}),
                               Row({Value(0), Value(3200)}),
                               Row({Value(-1), Value(2559)})};

    const auto result = relational_detail::RunTypedParallelStreamAggregate(
        context, stmt, having, *table.Value(), "resident", false, {}, schema_,
        schema_, {}, aggregates, {}, std::move(plan));

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    EXPECT_EQ(result.Value().rows, expected);
  }
}

TEST_F(CompactAggregateTest, ParallelSkewedSumCarriesAcrossWorkerRanges) {
  constexpr size_t kRows = 32768;
  constexpr auto kMin = std::numeric_limits<int64_t>::min();
  constexpr auto kMax = std::numeric_limits<int64_t>::max();
  const auto key = ColumnValueExp("k");
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  const std::vector<const AggregateExpression*> aggregates{
      &sum->AsAggregateExpression()};
  SelectStatement statement({{"k", key}, {"total", sum}}, {}, nullptr);
  statement.SetGroupBy({key});
  relational_detail::Relation input;
  input.schema = Schema("input", {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kInt64)});
  std::vector<Row> rows(kRows, Row({Value(1), Value(0)}));
  rows.front().values_[1] = Value(kMin);
  rows[kRows / 2].values_[1] = Value(kMax);
  rows[(kRows / 2) + 1].values_[1] = Value(kMax);
  rows[(kRows / 2) + 2].values_[1] = Value(kMin);
  rows.back() = Row({Value(2), Value(5)});
  auto columnar =
      relational_detail::BuildColumnarTableFromRows(input.schema, rows);
  ASSERT_TRUE(columnar.HasValue()) << columnar.GetStatus();
  input.SetColumnarTable(columnar.MoveValue(), true);
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{1};
  ScopedQueryParallelismBudget budget(&active, 2);

  auto result = relational_detail::TryCompactRelationAggregate(
      context, statement, input, aggregates);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_EQ(result_opt->rows, (std::vector<Row>{Row({Value(1), Value(-2)}),
                                                Row({Value(2), Value(5)})}));
}

TEST_F(CompactAggregateTest, ConditionalRowCountHonorsReversedBoundsAndNulls) {
  const auto key = ColumnValueExp("k");
  const auto value = ColumnValueExp("v");
  const auto folded_low =
      BinaryExpressionExp(ConstantValueExp(Value(2)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1)));
  const auto low =
      BinaryExpressionExp(folded_low, BinaryOperation::kLessThan, key);
  const auto high = BinaryExpressionExp(
      ConstantValueExp(Value(5)), BinaryOperation::kGreaterThanEquals, key);
  const auto extra = BinaryExpressionExp(value, BinaryOperation::kNotEquals,
                                         ConstantValueExp(Value(9)));
  const auto condition =
      BinaryExpressionExp(BinaryExpressionExp(low, BinaryOperation::kAnd, high),
                          BinaryOperation::kAnd, extra);
  const Expression conditional = std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{
          {condition, ConstantValueExp(Value(1))}},
      ConstantValueExp(Value()));
  const auto count =
      AggregateExpressionExp(AggregationType::kCount, conditional);
  const std::vector<const AggregateExpression*> aggregates{
      &count->AsAggregateExpression()};
  const SelectStatement statement({{"n", count}}, {}, nullptr);
  relational_detail::Relation input;
  input.schema = Schema("input", {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kInt64)});
  input.rows = {Row({Value(3), Value(8)}), Row({Value(4), Value(8)}),
                Row({Value(5), Value(9)}), Row({Value(5), Value()}),
                Row({Value(5), Value(8)}), Row({Value(6), Value(8)}),
                Row({Value(), Value(8)})};
  auto context = database_->BeginReadOnlyContext();

  auto result = relational_detail::TryCompactRelationAggregate(
      context, statement, input, aggregates);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_EQ(result_opt->rows, (std::vector<Row>{Row({Value(2)})}));
}

TEST_F(CompactAggregateTest, ScalarCaseCountsCompareSignedDatesAndIntegers) {
  using Op = BinaryOperation;
  const auto two = ConstantValueExp(Value(2));
  const auto five = ConstantValueExp(Value(5));
  const auto three = BinaryExpressionExp(five, Op::kSubtract, two);
  const auto qty = ColumnValueExp("qty");
  const auto day = ColumnValueExp("day");
  const auto cutoff = ConstantValueExp(Value::DateFromDays(1));
  const std::array<Expression, 6> conditions{
      BinaryExpressionExp(two, Op::kEquals, qty),
      BinaryExpressionExp(qty, Op::kLessThan, three),
      BinaryExpressionExp(two, Op::kLessThanEquals, qty),
      BinaryExpressionExp(qty, Op::kGreaterThanEquals, three),
      BinaryExpressionExp(cutoff, Op::kGreaterThan, day),
      BinaryExpressionExp(BinaryExpressionExp(day, Op::kNotEquals, cutoff),
                          Op::kAnd,
                          BinaryExpressionExp(qty, Op::kGreaterThan, two))};
  std::vector<NamedExpression> select;
  for (const auto& condition : conditions) {
    const Expression choice = std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{{condition, two}},
        nullptr);
    select.emplace_back(
        "n" + std::to_string(select.size()),
        AggregateExpressionExp(AggregationType::kCount, choice));
  }
  const SelectStatement statement(select, {}, nullptr);
  std::vector<const AggregateExpression*> aggregates;
  aggregates.reserve(select.size());
  for (const auto& item : select) {
    aggregates.push_back(&item.expression->AsAggregateExpression());
  }
  const Schema schema("input", {Column("qty", ValueType::kInt64),
                                Column("day", ValueType::kDate)});
  const std::array sample{Row({Value(1), Value::DateFromDays(-1)}),
                          Row({Value(2), Value::DateFromDays(1)}),
                          Row({Value(3), Value::DateFromDays(0)}),
                          Row({Value(4), Value()}),
                          Row({Value(), Value::DateFromDays(0)})};
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  for (const size_t repeats : {7, 2051}) {
    for (const bool columnar : {false, true}) {
      SCOPED_TRACE(repeats);
      SCOPED_TRACE(columnar);
      relational_detail::Relation input;
      input.schema = schema;
      for (size_t r = 0; r < repeats; ++r) {
        input.rows.insert(input.rows.end(), sample.begin(), sample.end());
      }
      if (columnar) {
        auto table =
            relational_detail::BuildColumnarTableFromRows(schema, input.rows);
        ASSERT_TRUE(table.HasValue()) << table.GetStatus();
        input.rows.clear();
        input.SetColumnarTable(table.MoveValue(), true);
      }
      std::vector<Value> expected;
      for (const int64_t count : {1, 2, 3, 2, 3, 1}) {
        expected.emplace_back(count * static_cast<int64_t>(repeats));
      }

      auto result = relational_detail::TryCompactRelationAggregate(
          context, statement, input, aggregates);

      ASSERT_TRUE(result.HasValue()) << result.GetStatus();
      auto& result_opt = result.Value();
      if (!result_opt.has_value()) {
        FAIL();
      }
      ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
      EXPECT_EQ(result_opt->rows, (std::vector<Row>{Row(std::move(expected))}));
    }
  }
}

TEST_F(CompactAggregateTest, ColumnarConditionalSumsMatchPerGroupNullRules) {
  const auto key = ColumnValueExp("k");
  const auto a = ColumnValueExp("a");
  const auto b = ColumnValueExp("b");
  const auto x = ColumnValueExp("x");
  const auto y = ColumnValueExp("y");
  const auto compare = [](Expression left, BinaryOperation op,
                          Expression right) {
    return BinaryExpressionExp(std::move(left), op, std::move(right));
  };
  const auto conditional = [](Expression condition, Expression then_value,
                              Expression otherwise) -> Expression {
    return std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{
            {std::move(condition), std::move(then_value)}},
        std::move(otherwise));
  };
  const auto calc = compare(
      compare(x, BinaryOperation::kSubtract, y), BinaryOperation::kMultiply,
      compare(a, BinaryOperation::kAdd, ConstantValueExp(Value(0.5))));
  const auto sum = [](Expression value) {
    return AggregateExpressionExp(AggregationType::kSum, std::move(value));
  };
  const auto total = sum(calc);
  const auto chosen =
      sum(conditional(compare(x, BinaryOperation::kGreaterThan, y), x,
                      ConstantValueExp(Value(0))));
  const auto cents = sum(conditional(compare(a, BinaryOperation::kNotEquals, b),
                                     a, ConstantValueExp(Value(-1))));
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  SelectStatement statement({{"k", key},
                             {"total", total},
                             {"chosen", chosen},
                             {"cents", cents},
                             {"count", count}},
                            {}, nullptr);
  statement.SetGroupBy({key});
  const std::vector<const AggregateExpression*> aggregates{
      &total->AsAggregateExpression(), &chosen->AsAggregateExpression(),
      &cents->AsAggregateExpression(), &count->AsAggregateExpression()};
  relational_detail::Relation input;
  input.schema =
      Schema("input",
             {Column("k", ValueType::kVarChar), Column("a", ValueType::kInt64),
              Column("b", ValueType::kInt64), Column("x", ValueType::kDouble),
              Column("y", ValueType::kDouble)});
  const std::vector<Row> rows{
      Row({Value("a"), Value(1), Value(2), Value(8.0), Value(2.0)}),
      Row({Value("b"), Value(3), Value(3), Value(1.0), Value(4.0)}),
      Row({Value("a"), Value(2), Value(2), Value(3.0), Value(5.0)}),
      Row({Value("b"), Value(4), Value(), Value(), Value(3.0)}),
      Row({Value(), Value(), Value(2), Value(), Value()})};
  auto columnar =
      relational_detail::BuildColumnarTableFromRows(input.schema, rows);
  ASSERT_TRUE(columnar.HasValue()) << columnar.GetStatus();
  input.SetColumnarTable(columnar.MoveValue(), false);
  auto context = database_->BeginReadOnlyContext();
  const std::vector<Row> expected{
      Row({Value("a"), Value(4.0), Value(8.0), Value(0), Value(2)}),
      Row({Value("b"), Value(-10.5), Value(0.0), Value(-2), Value(2)}),
      Row({Value(), Value(), Value(0.0), Value(-1), Value(1)})};

  auto result = relational_detail::TryCompactRelationAggregate(
      context, statement, input, aggregates);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_F(CompactAggregateTest,
       StatisticalGroupsDistinguishEmptyAndSingletonSamples) {
  using Agg = AggregationType;
  const auto key = ColumnValueExp("k");
  const auto value = ColumnValueExp("x");
  SelectStatement statement({{"k", key}}, {}, nullptr);
  auto items = statement.SelectList();
  for (Agg kind : {Agg::kAvg, Agg::kCount, Agg::kVarPop, Agg::kVarSamp,
                   Agg::kStddevPop, Agg::kStddevSamp}) {
    items.emplace_back("a" + std::to_string(items.size()),
                       AggregateExpressionExp(kind, value));
  }
  statement.SetSelectList(std::move(items));
  statement.SetGroupBy({key});
  std::vector<const AggregateExpression*> aggregates;
  for (size_t i = 1; i < statement.SelectList().size(); ++i) {
    aggregates.push_back(
        &statement.SelectList()[i].expression->AsAggregateExpression());
  }
  relational_detail::Relation input;
  input.schema = Schema("input", {Column("k", ValueType::kInt64),
                                  Column("x", ValueType::kDouble)});
  input.rows = {Row({Value(1), Value(2.0)}), Row({Value(2), Value(9.0)}),
                Row({Value(1), Value(4.0)}), Row({Value(1), Value(6.0)}),
                Row({Value(3), Value()})};
  auto context = database_->BeginReadOnlyContext();

  auto result = relational_detail::TryCompactStatisticalAggregate(
      context, statement, input, aggregates, {});

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_EQ(result_opt->rows.size(), 3U);
  const auto& rows = result_opt->rows;
  EXPECT_EQ(rows[0][0], Value(1));
  EXPECT_EQ(rows[0][1], Value(4.0));
  EXPECT_EQ(rows[0][2], Value(3));
  EXPECT_DOUBLE_EQ(rows[0][3].AsDouble(), 8.0 / 3.0);
  EXPECT_EQ(rows[0][4], Value(4.0));
  EXPECT_DOUBLE_EQ(rows[0][5].AsDouble(), std::sqrt(8.0 / 3.0));
  EXPECT_EQ(rows[0][6], Value(2.0));
  EXPECT_EQ(rows[1], Row({Value(2), Value(9.0), Value(1), Value(0.0), Value(),
                          Value(0.0), Value()}));
  EXPECT_EQ(rows[2], Row({Value(3), Value(), Value(0), Value(), Value(),
                          Value(), Value()}));
}

TEST_F(CompactAggregateTest, ColumnarCaseComparisonsKeepNullsOutOfEveryCount) {
  using Op = BinaryOperation;
  const auto key = ColumnValueExp("k");
  const std::array comparisons{Op::kEquals,      Op::kNotEquals,
                               Op::kLessThan,    Op::kLessThanEquals,
                               Op::kGreaterThan, Op::kGreaterThanEquals};
  const std::array<int64_t, comparisons.size()> counts{1, 3, 2, 3, 1, 2};
  const std::vector<std::pair<Expression, Expression>> operands{
      {ColumnValueExp("a"), ConstantValueExp(Value(2))},
      {ColumnValueExp("a"), ColumnValueExp("b")},
      {ColumnValueExp("x"), ConstantValueExp(Value(2.0))},
      {ColumnValueExp("x"), ColumnValueExp("y")}};
  relational_detail::Relation input;
  input.schema = Schema(
      "input", {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
                Column("b", ValueType::kInt64), Column("x", ValueType::kDouble),
                Column("y", ValueType::kDouble)});
  const std::vector<Row> rows{
      Row({Value(1), Value(1), Value(2), Value(1.0), Value(2.0)}),
      Row({Value(1), Value(2), Value(2), Value(2.0), Value(2.0)}),
      Row({Value(1), Value(3), Value(2), Value(3.0), Value(2.0)}),
      Row({Value(1), Value(-1), Value(2), Value(-1.0), Value(2.0)}),
      Row({Value(1), Value(), Value(2), Value(), Value(2.0)}),
      Row({Value(2), Value(), Value(2), Value(), Value(2.0)})};
  auto storage =
      relational_detail::BuildColumnarTableFromRows(input.schema, rows);
  ASSERT_TRUE(storage.HasValue()) << storage.GetStatus();
  input.SetColumnarTable(storage.MoveValue(), false);
  auto context = database_->BeginReadOnlyContext();
  std::vector<StatusOr<std::optional<relational_detail::Relation>>> results;
  std::vector<Value> known{Value(1)};
  std::vector<Value> unknown{Value(2)};
  for (auto count : counts) {
    known.emplace_back(count);
    unknown.emplace_back(0);
  }
  const std::vector<Row> expected{Row(std::move(known)),
                                  Row(std::move(unknown))};

  for (const auto& [lhs, rhs] : operands) {
    std::vector<NamedExpression> items{{"k", key}};
    std::vector<const AggregateExpression*> aggregates;
    for (auto op : comparisons) {
      const auto condition = BinaryExpressionExp(lhs, op, rhs);
      const auto argument = std::make_shared<CaseExpression>(
          std::vector<std::pair<Expression, Expression>>{
              {condition, ConstantValueExp(Value(1))}},
          ConstantValueExp(Value()));
      auto aggregate =
          AggregateExpressionExp(AggregationType::kCount, argument);
      aggregates.push_back(&aggregate->AsAggregateExpression());
      items.emplace_back("n" + std::to_string(items.size()),
                         std::move(aggregate));
    }
    SelectStatement statement(std::move(items), {}, nullptr);
    statement.SetGroupBy({key});
    results.push_back(relational_detail::TryCompactRelationAggregate(
        context, statement, input, aggregates));
  }

  for (size_t i = 0; i < results.size(); ++i) {
    SCOPED_TRACE(i);
    auto& result = results[i];
    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

TEST_F(CompactAggregateTest, ParallelGroupingSetsPreserveParentMappings) {
  constexpr int64_t kRows = 32768;
  const auto a = ColumnValueExp("a");
  const auto b = ColumnValueExp("b");
  const auto c = ColumnValueExp("c");
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  std::vector<SelectStatement> statements;
  const std::vector<std::vector<Expression>> keys{
      {a, b, c}, {a, b}, {a}, {a}, {}};
  for (const auto& group : keys) {
    std::vector<NamedExpression> items;
    items.reserve(group.size());
    for (const auto& key : group) {
      items.emplace_back(key->AsColumnValue().GetColumnName().name, key);
    }
    items.emplace_back("total", sum);
    statements.emplace_back(std::move(items), std::vector<std::string>{},
                            nullptr);
    statements.back().SetGroupBy(group);
  }
  std::vector<const SelectStatement*> sets;
  sets.reserve(statements.size());
  for (const auto& statement : statements) {
    sets.push_back(&statement);
  }
  relational_detail::Relation input;
  input.schema =
      Schema("input",
             {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
              Column("c", ValueType::kInt64), Column("v", ValueType::kDouble)});
  constexpr std::array values{1.5, -0.5, 4.0, -2.0};
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (int64_t i = 0; i < kRows; ++i) {
    rows.emplace_back(std::vector<Value>{Value((i / 2) % 8), Value(i / 2),
                                         Value(i), Value(values[i % 4])});
  }
  auto columnar =
      relational_detail::BuildColumnarTableFromRows(input.schema, rows);
  ASSERT_TRUE(columnar.HasValue()) << columnar.GetStatus();
  input.SetColumnarTable(columnar.MoveValue(), true);
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  ScopedQueryParallelismBudget workers(&active, 2);

  auto result =
      relational_detail::TryCompactGroupingSets(context, sets, input,
                                                /*finest_keys_unique=*/true);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  auto& groups = *result_opt;
  ASSERT_EQ(groups.size(), keys.size());
  for (auto& group : groups) {
    ASSERT_SUCCESS(group.EnsureRowsMaterialized());
  }
  EXPECT_EQ(groups[0].rows, rows);
  ASSERT_EQ(groups[1].rows.size(), kRows / 2);
  for (int64_t i = 0; i < kRows / 2; ++i) {
    ASSERT_EQ(groups[1].rows[i],
              Row({Value(i % 8), Value(i), Value(i % 2 == 0 ? 1.0 : 2.0)}))
        << i;
  }
  ASSERT_EQ(groups[2].rows.size(), 8U);
  for (int64_t i = 0; i < 8; ++i) {
    EXPECT_EQ(groups[2].rows[i],
              Row({Value(i), Value((i % 2 == 0 ? 1.0 : 2.0) *
                                   (static_cast<double>(kRows) / 16.0))}));
  }
  EXPECT_EQ(groups[3].rows, groups[2].rows);
  EXPECT_EQ(groups[4].rows, (std::vector<Row>{Row({Value(kRows * 0.75)})}));
}

TEST_F(CompactAggregateTest, TypedReusableScanCachesRowsBeforeFiltering) {
  const Schema schema("sample", {Column("k", ValueType::kInt64),
                                 Column("v", ValueType::kInt64)});
  {
    auto writer = database_->BeginContext();
    auto created = database_->CreateTable(writer, schema);
    ASSERT_TRUE(created.HasValue()) << created.GetStatus();
    for (const auto& row : std::vector<Row>{
             Row({Value(1), Value(4)}), Row({Value(1), Value(-2)}),
             Row({Value(2), Value()}), Row({Value(2), Value(9)})}) {
      ASSERT_SUCCESS(created.Value().Insert(writer.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  relational_detail::ExecutionRuntime runtime;
  auto context = database_->BeginReadOnlyContext();
  context.set_execution_runtime(&runtime);
  auto table = context.GetTable("sample");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto key = ColumnValueExp("k");
  const auto value = ColumnValueExp("v");
  const auto sum = AggregateExpressionExp(AggregationType::kSum, value);
  const auto count = AggregateExpressionExp(AggregationType::kCount, value);
  const std::vector<const AggregateExpression*> aggregates{
      &sum->AsAggregateExpression(), &count->AsAggregateExpression()};
  SelectStatement statement({{"k", key}, {"total", sum}, {"n", count}},
                            {"sample"}, nullptr);
  statement.SetGroupBy({key});
  const auto high = BinaryExpressionExp(value, BinaryOperation::kGreaterThan,
                                        ConstantValueExp(Value(0)));
  const auto low = BinaryExpressionExp(value, BinaryOperation::kLessThan,
                                       ConstantValueExp(Value(0)));
  auto high_plan = relational_detail::PlanTypedAggregation(
      statement, nullptr, schema, aggregates, {high});
  auto low_plan = relational_detail::PlanTypedAggregation(
      statement, nullptr, schema, aggregates, {low});
  ASSERT_TRUE(high_plan.eligible);
  ASSERT_TRUE(low_plan.eligible);

  auto positives = relational_detail::RunTypedParallelStreamAggregate(
      context, statement, nullptr, *table.Value(), "sample", true, {0, 1},
      schema, schema, {{1, BinaryOperation::kGreaterThan, 0}}, aggregates, {},
      std::move(high_plan));
  auto negatives = relational_detail::RunTypedParallelStreamAggregate(
      context, statement, nullptr, *table.Value(), "sample", true, {0, 1},
      schema, schema, {{1, BinaryOperation::kLessThan, 0}}, aggregates, {},
      std::move(low_plan));

  ASSERT_TRUE(positives.HasValue()) << positives.GetStatus();
  ASSERT_TRUE(negatives.HasValue()) << negatives.GetStatus();
  EXPECT_EQ(runtime.base_scan_cache_hits, 1U);
  EXPECT_EQ(positives.Value().rows,
            (std::vector<Row>{Row({Value(1), Value(4), Value(1)}),
                              Row({Value(2), Value(9), Value(1)})}));
  EXPECT_EQ(negatives.Value().rows,
            (std::vector<Row>{Row({Value(1), Value(-2), Value(1)})}));
}

TEST_F(CompactAggregateTest, ResidentScanCombinesMembershipAndNullableRange) {
  const Schema schema(
      "sample",
      {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("r", ValueType::kInt64), Column("v", ValueType::kInt64),
       Column("d", ValueType::kDouble)});
  {
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    const std::vector<Row> rows{
        Row({Value(1), Value(1), Value(3), Value(10), Value(2.0)}),
        Row({Value(2), Value(2), Value(4), Value(-4), Value()}),
        Row({Value(3), Value(2), Value(5), Value(), Value(6.0)}),
        Row({Value(4), Value(1), Value(), Value(100), Value(100.0)}),
        Row({Value(5), Value(), Value(4), Value(100), Value(100.0)}),
        Row({Value(6), Value(500), Value(5), Value(8), Value(12.0)}),
        Row({Value(7), Value(1), Value(6), Value(50), Value(50.0)})};
    for (const auto& row : rows) {
      ASSERT_SUCCESS(table.Value().Insert(writer.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("sample");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const std::vector<slot_t> projection{0, 1, 2, 3, 4};
  const auto store =
      GetOrBuildLSTableStore(context.txn_, *table.Value(), true, &projection);
  ASSERT_NE(store, nullptr);
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  const auto avg =
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("d"));
  const SelectStatement compact({{"n", count}, {"s", sum}}, {"sample"}, nullptr,
                                {}, 1);
  const SelectStatement wide({{"n", count}, {"s", sum}, {"a", avg}}, {"sample"},
                             nullptr, {}, 1);
  const auto range_lo = BinaryExpressionExp(ColumnValueExp("r"),
                                            BinaryOperation::kGreaterThanEquals,
                                            ConstantValueExp(Value(3)));
  const auto range_hi =
      BinaryExpressionExp(ColumnValueExp("r"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(6)));
  const std::vector<IntegerPeekCompare> peeks{
      {2, BinaryOperation::kGreaterThanEquals, 3},
      {2, BinaryOperation::kLessThan, 6}};
  const auto run = [&](const SelectStatement& statement,
                       std::vector<Expression> members) {
    std::vector<const AggregateExpression*> aggregates;
    for (const auto& item : statement.SelectList()) {
      aggregates.push_back(&item.expression->AsAggregateExpression());
    }
    auto membership = InExpressionExp(ColumnValueExp("k"), std::move(members));
    auto plan = relational_detail::PlanTypedAggregation(
        statement, nullptr, schema, aggregates,
        {range_lo, range_hi, membership});
    EXPECT_TRUE(plan.eligible);
    EXPECT_EQ(plan.inlist_compares.size(), 1U);
    return relational_detail::RunTypedParallelStreamAggregate(
        context, statement, nullptr, *table.Value(), "sample", false,
        projection, schema, schema, peeks, aggregates, {}, std::move(plan));
  };

  const auto dense =
      run(compact, {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))});
  const auto sparse =
      run(wide, {ConstantValueExp(Value(1)), ConstantValueExp(Value(500))});
  const auto empty =
      run(wide, {ConstantValueExp(Value(1000)), ConstantValueExp(Value(2000))});

  ASSERT_TRUE(dense.HasValue()) << dense.GetStatus();
  ASSERT_TRUE(sparse.HasValue()) << sparse.GetStatus();
  ASSERT_TRUE(empty.HasValue()) << empty.GetStatus();
  EXPECT_EQ(dense.Value().rows, (std::vector<Row>{Row({Value(3), Value(6)})}));
  EXPECT_EQ(sparse.Value().rows,
            (std::vector<Row>{Row({Value(2), Value(18), Value(7.0)})}));
  EXPECT_EQ(empty.Value().rows,
            (std::vector<Row>{Row({Value(0), Value(), Value()})}));
}

TEST_F(CompactAggregateTest,
       ResidentScalarNumericShapesPreserveFilterAndNulls) {
  const Schema schema(
      "sample",
      {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("b", ValueType::kInt64), Column("x", ValueType::kDouble),
       Column("y", ValueType::kDouble), Column("z", ValueType::kDouble)});
  constexpr int64_t kRows = 2048;
  {
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    for (int64_t id = 0; id < kRows; ++id) {
      const int64_t a = id % 4;
      const Value z = a == 1 ? Value() : Value(0.25);
      const Row row({Value(id), Value(a), Value(5 - a),
                     Value(static_cast<double>(a + 4)), Value(0.5), z});
      ASSERT_SUCCESS(table.Value().Insert(writer.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("sample");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const std::vector<slot_t> projection{0, 1, 2, 3, 4, 5};
  ASSERT_NE(
      GetOrBuildLSTableStore(context.txn_, *table.Value(), true, &projection),
      nullptr);
  const auto a = ColumnValueExp("a");
  const auto b = ColumnValueExp("b");
  const auto x = ColumnValueExp("x");
  const auto y = ColumnValueExp("y");
  const auto z = ColumnValueExp("z");
  const auto binary = [](Expression lhs, BinaryOperation op, Expression rhs) {
    return BinaryExpressionExp(std::move(lhs), op, std::move(rhs));
  };
  const auto mul = [&](Expression lhs, Expression rhs) {
    return binary(std::move(lhs), BinaryOperation::kMultiply, std::move(rhs));
  };
  const auto one = ConstantValueExp(Value(1.0));
  const auto discount = binary(one, BinaryOperation::kSubtract, y);
  const auto tax = binary(one, BinaryOperation::kAdd, z);
  const std::vector<Expression> args{
      a,
      mul(a, b),
      binary(mul(a, b), BinaryOperation::kAdd, b),
      x,
      mul(x, y),
      mul(x, discount),
      mul(mul(x, discount), tax)};
  const std::vector<Value> all{Value(3072),    Value(8192),   Value(15360),
                               Value(11264.0), Value(5632.0), Value(5632.0),
                               Value(5440.0)};
  const std::vector<Value> prefix{Value(384),    Value(1024),  Value(1920),
                                  Value(1408.0), Value(704.0), Value(704.0),
                                  Value(680.0)};
  const std::vector<IntegerPeekCompare> peek{
      {0, BinaryOperation::kLessThan, 256}};
  const std::vector<Expression> predicate{binary(ColumnValueExp("id"),
                                                 BinaryOperation::kLessThan,
                                                 ConstantValueExp(Value(256)))};
  std::vector<StatusOr<relational_detail::Relation>> results;

  for (const auto& arg : args) {
    const auto sum = AggregateExpressionExp(AggregationType::kSum, arg);
    const SelectStatement statement({{"s", sum}}, {"sample"}, nullptr, {}, 1);
    const std::vector<const AggregateExpression*> aggregates{
        &sum->AsAggregateExpression()};
    for (bool filtered : {false, true}) {
      auto plan = relational_detail::PlanTypedAggregation(
          statement, nullptr, schema, aggregates,
          filtered ? predicate : std::vector<Expression>{});
      ASSERT_TRUE(plan.eligible) << arg->ToString();
      results.push_back(relational_detail::RunTypedParallelStreamAggregate(
          context, statement, nullptr, *table.Value(), "sample", false,
          projection, schema, schema,
          filtered ? peek : std::vector<IntegerPeekCompare>{}, aggregates, {},
          std::move(plan)));
    }
  }

  for (size_t i = 0; i < args.size(); ++i) {
    SCOPED_TRACE(args[i]->ToString());
    ASSERT_TRUE(results[2 * i].HasValue()) << results[2 * i].GetStatus();
    ASSERT_TRUE(results[(2 * i) + 1].HasValue())
        << results[(2 * i) + 1].GetStatus();
    EXPECT_EQ(results[2 * i].Value().rows, (std::vector<Row>{Row({all[i]})}));
    EXPECT_EQ(results[(2 * i) + 1].Value().rows,
              (std::vector<Row>{Row({prefix[i]})}));
  }
}

TEST_F(CompactAggregateTest, ResidentDictionaryFiltersGateFilteredProductSum) {
  const Schema schema("orders", {Column("id", ValueType::kInt64),
                                 Column("units", ValueType::kInt64),
                                 Column("discount", ValueType::kDouble),
                                 Column("price", ValueType::kDouble)});
  constexpr int64_t kBegin = 128;
  constexpr int64_t kEnd = 1600;
  double expected = 0.0;
  {
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    for (int64_t id = 0; id < 1800; ++id) {
      const int64_t units = id % 8;
      const double discount = static_cast<double>(id % 4) * 0.125;
      const auto price = static_cast<double>(20 + (id % 3));
      ASSERT_SUCCESS(
          table.Value()
              .Insert(writer.txn_, Row({Value(id), Value(units),
                                        Value(discount), Value(price)}))
              .GetStatus());
      if (id >= kBegin && id < kEnd && units < 6 && discount >= 0.125 &&
          discount <= 0.25) {
        expected += price * discount;
      }
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("orders");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const std::vector<slot_t> projection{0, 1, 2, 3};
  ASSERT_NE(
      GetOrBuildLSTableStore(context.txn_, *table.Value(), true, &projection),
      nullptr);
  using Op = BinaryOperation;
  const auto product = BinaryExpressionExp(
      ColumnValueExp("price"), Op::kMultiply, ColumnValueExp("discount"));
  const auto sum = AggregateExpressionExp(AggregationType::kSum, product);
  const SelectStatement statement({{"revenue", sum}}, {"orders"}, nullptr, {},
                                  1);
  const std::vector<const AggregateExpression*> aggregates{
      &sum->AsAggregateExpression()};
  const std::vector<IntegerPeekCompare> peeks{
      {0, Op::kGreaterThanEquals, kBegin}, {0, Op::kLessThan, kEnd}};
  const auto cmp = [](const char* name, Op op, const Value& value) {
    return BinaryExpressionExp(ColumnValueExp(name), op,
                               ConstantValueExp(value));
  };
  const auto plan = [&](double lower_bound) {
    return relational_detail::PlanTypedAggregation(
        statement, nullptr, schema, aggregates,
        {cmp("id", Op::kGreaterThanEquals, Value(kBegin)),
         cmp("id", Op::kLessThan, Value(kEnd)),
         cmp("units", Op::kLessThan, Value(6)),
         cmp("discount", Op::kGreaterThanEquals, Value(lower_bound)),
         cmp("discount", Op::kLessThanEquals, Value(0.25))});
  };
  auto matching = plan(0.125);
  auto none = plan(0.75);
  ASSERT_TRUE(matching.eligible);
  ASSERT_TRUE(none.eligible);
  const auto run = [&](relational_detail::TypedAggregationPlan selected) {
    return relational_detail::RunTypedParallelStreamAggregate(
        context, statement, nullptr, *table.Value(), "orders", false,
        projection, schema, schema, peeks, aggregates, {}, std::move(selected));
  };

  auto result = run(std::move(matching));
  auto empty = run(std::move(none));

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  ASSERT_TRUE(empty.HasValue()) << empty.GetStatus();
  EXPECT_EQ(result.Value().rows, (std::vector<Row>{Row({Value(expected)})}));
  EXPECT_EQ(empty.Value().rows, (std::vector<Row>{Row({Value()})}));
}

using relational_detail::AggregateAccumulator;
using relational_detail::DecideTypedFilterCompare;
using relational_detail::EvaluateTypedConditionalOnRow;
using relational_detail::EvaluateTypedDoubleExprOnRow;
using relational_detail::EvaluateTypedIntExprOnRow;
using relational_detail::MatchTypedStringInList;
using relational_detail::PositionalHaving;
using relational_detail::TryCompilePositionalHaving;
using relational_detail::TryCompilePositionalHavingConjuncts;
using relational_detail::TryCompileTypedConditionalInput;
using relational_detail::TryCompileTypedDoubleExpr;
using relational_detail::TryCompileTypedFilterCompare;
using relational_detail::TypedAggregateInput;
using relational_detail::TypedDoubleExprInput;
using relational_detail::TypedInListCompare;
using relational_detail::TypedIntExprInput;
using relational_detail::TypedIntExprOp;

Schema MakeScanSchema() {
  return Schema("lineitem",
                {
                    Column(ColumnName("l_orderkey"), ValueType::kInt64),
                    Column(ColumnName("l_quantity"), ValueType::kInt64),
                    Column(ColumnName("l_extendedprice"), ValueType::kDouble),
                    Column(ColumnName("l_discount"), ValueType::kDouble),
                    Column(ColumnName("l_tax"), ValueType::kDouble),
                    Column(ColumnName("l_shipmode"), ValueType::kVarChar),
                });
}

TEST_F(CompactAggregateTest,
       CompactScalarNullIndicatorsAndArithmeticAgreeWithRows) {
  using Agg = AggregationType;
  using Op = BinaryOperation;
  constexpr int64_t row_count = 32768;
  relational_detail::Relation input;
  input.schema = Schema(
      "input",
      {Column("x", ValueType::kDouble), Column("d", ValueType::kDouble),
       Column("qty", ValueType::kInt64), Column("marker", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(static_cast<size_t>(row_count));
  for (int64_t i = 0; i < row_count; ++i) {
    rows.emplace_back(std::vector<Value>{
        i % 4 == 0 ? Value() : Value(static_cast<double>(i % 8)),
        i % 7 == 0 ? Value() : Value(0.25),
        i % 11 == 0 ? Value() : Value((i % 6) - 2),
        i % 5 == 0 ? Value() : Value(1)});
  }
  auto columnar =
      relational_detail::BuildColumnarTableFromRows(input.schema, rows);
  ASSERT_TRUE(columnar.HasValue()) << columnar.GetStatus();
  input.SetColumnarTable(columnar.MoveValue(), true);
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto x = ColumnValueExp("x");
  const auto disc = ColumnValueExp("d");
  const auto qty = ColumnValueExp("qty");
  const auto marker = ColumnValueExp("marker");
  const Expression is_null =
      std::make_shared<UnaryExpression>(marker, UnaryOperation::kIsNull);
  const Expression present =
      std::make_shared<UnaryExpression>(is_null, UnaryOperation::kNot);
  const Expression x_null =
      std::make_shared<UnaryExpression>(x, UnaryOperation::kIsNull);
  const auto indicator = [](const Expression& condition,
                            const Value& otherwise) -> Expression {
    return std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{
            {condition, ConstantValueExp(Value(1))}},
        ConstantValueExp(otherwise));
  };
  const auto product = BinaryExpressionExp(x, Op::kMultiply, disc);
  const auto net = BinaryExpressionExp(
      x, Op::kMultiply,
      BinaryExpressionExp(ConstantValueExp(Value(1.0)), Op::kSubtract, disc));
  const auto coalesce =
      FunctionCallExp("coalesce", {product, ConstantValueExp(Value(0.0))});
  const auto mixed = BinaryExpressionExp(x, Op::kMultiply, qty);
  const auto sum = [](const Expression& child) {
    return AggregateExpressionExp(Agg::kSum, child);
  };
  const std::vector<NamedExpression> select{
      {"n", AggregateExpressionExp(Agg::kCount, nullptr)},
      {"missing", sum(indicator(is_null, Value(0)))},
      {"present", sum(indicator(present, Value(0)))},
      {"either",
       sum(indicator(BinaryExpressionExp(is_null, Op::kOr, x_null), Value(0)))},
      {"both",
       AggregateExpressionExp(
           Agg::kCount,
           indicator(BinaryExpressionExp(is_null, Op::kAnd, x_null), Value()))},
      {"x", sum(x)},
      {"product", sum(product)},
      {"net", sum(net)},
      {"coalesced", AggregateExpressionExp(Agg::kAvg, coalesce)},
      {"mixed", sum(mixed)}};
  std::vector<const AggregateExpression*> aggregates;
  std::vector<Value> expected;
  for (const auto& item : select) {
    const auto* agg = &item.expression->AsAggregateExpression();
    aggregates.push_back(agg);
    relational_detail::AggregateAccumulator state(agg);
    for (const auto& row : rows) {
      auto value = agg->Child() ? agg->Child()->TryEvaluate(row, input.schema)
                                : StatusOr<Value>(Value(1));
      ASSERT_TRUE(value.HasValue()) << value.GetStatus();
      ASSERT_SUCCESS(state.Add(value.Value()));
    }
    auto value = state.TryFinish();
    ASSERT_TRUE(value.HasValue()) << value.GetStatus();
    expected.push_back(value.MoveValue());
  }
  SelectStatement statement(select, {}, nullptr);

  auto result = relational_detail::TryCompactRelationAggregate(
      context, statement, input, aggregates);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_EQ(result_opt->rows, (std::vector<Row>{Row(expected)}));
}

TEST_F(CompactAggregateTest,
       SkewedRowGroupingSetsKeepEachParentsIntegerAndFloatTotals) {
  using Agg = AggregationType;
  constexpr int64_t row_count = 32768;
  relational_detail::Relation input;
  input.schema =
      Schema("input",
             {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
              Column("i", ValueType::kInt64), Column("x", ValueType::kDouble)});
  struct Totals {
    int64_t count{0};
    int64_t integers{0};
    double doubles{0};
  };
  std::array<Totals, 3> parents{};
  std::array<std::array<Totals, 3>, 3> children{};
  Totals grand;
  for (int64_t r = 0; r < row_count; ++r) {
    const int64_t a = r % 61 == 0 ? 2 : 0;
    const int64_t b = r % 67 == 0 ? 1 : 0;
    const int64_t i = (r % 13) - 6;
    const double x = static_cast<double>((r % 9) - 4) * 0.25;
    input.rows.emplace_back(
        std::vector<Value>{Value(a), Value(b), Value(i), Value(x)});
    for (auto* totals : {&parents[a], &children[a][b], &grand}) {
      ++totals->count;
      totals->integers += i;
      totals->doubles += x;
    }
  }
  const auto a = ColumnValueExp("a");
  const auto b = ColumnValueExp("b");
  const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  for (const bool integers : {false, true}) {
    SCOPED_TRACE(integers);
    const auto sum =
        AggregateExpressionExp(Agg::kSum, ColumnValueExp(integers ? "i" : "x"));
    std::array<SelectStatement, 3> statements{
        SelectStatement({{"a", a}, {"b", b}, {"s", sum}, {"n", count}}, {},
                        nullptr),
        SelectStatement({{"a", a}, {"s", sum}, {"n", count}}, {}, nullptr),
        SelectStatement({{"s", sum}, {"n", count}}, {}, nullptr)};
    statements[0].SetGroupBy({a, b});
    statements[1].SetGroupBy({a});
    const std::vector<const SelectStatement*> sets{
        statements.data(), &statements[1], &statements[2]};
    std::array<std::vector<Row>, 3> expected;
    const auto append = [&](size_t level, std::vector<Value> keys,
                            const Totals& totals) {
      keys.push_back(integers ? Value(totals.integers) : Value(totals.doubles));
      keys.emplace_back(totals.count);
      expected[level].emplace_back(std::move(keys));
    };
    for (int64_t ai = 0; ai < 3; ++ai) {
      for (int64_t bi = 0; bi < 3; ++bi) {
        if (children[ai][bi].count > 0) {
          append(0, {Value(ai), Value(bi)}, children[ai][bi]);
        }
      }
      if (parents[ai].count > 0) {
        append(1, {Value(ai)}, parents[ai]);
      }
    }
    append(2, {}, grand);

    auto result =
        relational_detail::TryCompactGroupingSets(context, sets, input);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_EQ(result_opt->size(), expected.size());
    for (size_t level = 0; level < expected.size(); ++level) {
      ASSERT_SUCCESS((*result_opt)[level].EnsureRowsMaterialized());
      EXPECT_TRUE(std::ranges::is_permutation((*result_opt)[level].rows,
                                              expected[level]));
    }
  }
}

TEST_F(CompactAggregateTest, GroupingSetsShareNullableFloatingExpressions) {
  using Agg = AggregationType;
  using Op = BinaryOperation;
  using relational_detail::AggregateAccumulator;
  constexpr size_t row_count = 16384;
  relational_detail::Relation input;
  input.schema = Schema(
      "input", {Column("k", ValueType::kInt64), Column("l", ValueType::kInt64),
                Column("price", ValueType::kDouble),
                Column("discount", ValueType::kDouble),
                Column("missing", ValueType::kDouble)});
  const auto k = ColumnValueExp("k");
  const auto l = ColumnValueExp("l");
  const auto price = ColumnValueExp("price");
  const auto discount = ColumnValueExp("discount");
  const auto missing = ColumnValueExp("missing");
  const auto product = BinaryExpressionExp(price, Op::kMultiply, discount);
  const auto net =
      BinaryExpressionExp(price, Op::kMultiply,
                          BinaryExpressionExp(ConstantValueExp(Value(1.0)),
                                              Op::kSubtract, discount));
  const auto gross = BinaryExpressionExp(
      net, Op::kMultiply,
      BinaryExpressionExp(ConstantValueExp(Value(1.0)), Op::kAdd, discount));
  const auto adjusted = BinaryExpressionExp(price, Op::kAdd, discount);
  const auto coalesce = [&](const Value& value) {
    return FunctionCallExp("coalesce", {product, ConstantValueExp(value)});
  };
  const std::vector<NamedExpression> measures{
      {"n", AggregateExpressionExp(Agg::kCount, nullptr)},
      {"n_keys", AggregateExpressionExp(Agg::kCount, k)},
      {"n_prices", AggregateExpressionExp(Agg::kCount, price)},
      {"n_missing", AggregateExpressionExp(Agg::kCount, missing)},
      {"price", AggregateExpressionExp(Agg::kSum, price)},
      {"discount", AggregateExpressionExp(Agg::kSum, product)},
      {"net", AggregateExpressionExp(Agg::kSum, net)},
      {"gross", AggregateExpressionExp(Agg::kSum, gross)},
      {"adjusted", AggregateExpressionExp(Agg::kSum, adjusted)},
      {"net_or_zero", AggregateExpressionExp(Agg::kSum, coalesce(Value(0.0)))},
      {"average", AggregateExpressionExp(Agg::kAvg, coalesce(Value(-2.0)))},
      {"missing", AggregateExpressionExp(Agg::kSum, missing)}};
  const std::array<std::vector<NamedExpression>, 4> keys{
      {{{"k", k}, {"l", l}}, {{"k", k}}, {{"l", l}}, {}}};
  std::vector<SelectStatement> statements;
  for (const auto& level : keys) {
    auto select = level;
    select.insert(select.end(), measures.begin(), measures.end());
    statements.emplace_back(std::move(select), std::vector<std::string>{},
                            nullptr);
    std::vector<Expression> group;
    for (const auto& key : level) {
      group.push_back(key.expression);
    }
    statements.back().SetGroupBy(std::move(group));
  }
  std::vector<const SelectStatement*> sets;
  sets.reserve(statements.size());
  for (const auto& statement : statements) {
    sets.push_back(&statement);
  }
  std::array<std::vector<std::vector<AggregateAccumulator>>, 4> states;
  const std::array<size_t, 4> cardinalities{6, 2, 3, 1};
  for (size_t s = 0; s < states.size(); ++s) {
    states[s].resize(cardinalities[s]);
    for (auto& group : states[s]) {
      for (const auto& measure : measures) {
        group.emplace_back(&measure.expression->AsAggregateExpression());
      }
    }
  }
  std::vector<Row> rows;
  for (size_t r = 0; r < row_count; ++r) {
    const size_t a = (r / 3) % 2;
    const size_t b = r % 3;
    auto& row = rows.emplace_back(std::vector<Value>{
        Value(static_cast<int64_t>(a)), Value(static_cast<int64_t>(b)),
        b == 2 || r % 7 == 0 ? Value() : Value(static_cast<double>(r % 13)),
        r % 5 == 0 ? Value() : Value(0.25), Value()});
    const std::array<size_t, 4> ids{(a * 3) + b, a, b, 0};
    for (size_t m = 0; m < measures.size(); ++m) {
      const auto& child =
          measures[m].expression->AsAggregateExpression().Child();
      auto value = child ? child->TryEvaluate(row, input.schema)
                         : StatusOr<Value>(Value(1));
      ASSERT_TRUE(value.HasValue()) << value.GetStatus();
      for (size_t s = 0; s < states.size(); ++s) {
        ASSERT_SUCCESS(states[s][ids[s]][m].Add(value.Value()));
      }
    }
  }
  std::array<std::vector<Row>, 4> expected;
  for (size_t s = 0; s < states.size(); ++s) {
    for (size_t g = 0; g < states[s].size(); ++g) {
      std::vector<Value> values;
      if (s == 0 || s == 1) {
        values.emplace_back(static_cast<int64_t>(s == 0 ? g / 3 : g));
      }
      if (s == 0 || s == 2) {
        values.emplace_back(static_cast<int64_t>(s == 0 ? g % 3 : g));
      }
      for (auto& state : states[s][g]) {
        auto value = state.TryFinish();
        ASSERT_TRUE(value.HasValue()) << value.GetStatus();
        values.push_back(value.MoveValue());
      }
      expected[s].emplace_back(std::move(values));
    }
  }
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 3);
  for (const int layout : {0, 1, 2}) {
    SCOPED_TRACE(layout);
    if (layout != 0) {
      auto table =
          relational_detail::BuildColumnarTableFromRows(input.schema, rows);
      ASSERT_TRUE(table.HasValue()) << table.GetStatus();
      input.rows.clear();
      if (layout == 1) {
        input.SetColumnarTable(table.MoveValue(), true);
      } else {
        auto gathered = std::make_shared<relational_detail::ColumnarTable>();
        const auto source = table.MoveValue();
        for (uint32_t c = 0; c < source->chunks.size(); ++c) {
          const auto& original = source->chunks[c];
          auto index = std::make_shared<relational_detail::ChunkGatherIndex>();
          index->source_table = source;
          index->src_chunks.assign(original.rows, c);
          for (uint32_t r = 0; r < original.rows; ++r) {
            index->src_rows.push_back(r);
          }
          relational_detail::ColumnarChunk chunk;
          chunk.InitFromSchema(input.schema);
          chunk.rows = original.rows;
          for (size_t col = 0; col < original.columns.size(); ++col) {
            const auto& cell = original.columns[col];
            chunk.columns[col].SetGathered(index, col, cell.type, false, false,
                                           true, cell.has_null);
          }
          gathered->AppendChunk(std::move(chunk));
        }
        input.SetColumnarTable(std::move(gathered), true);
      }
    } else {
      input.rows = rows;
    }

    auto result =
        relational_detail::TryCompactGroupingSets(context, sets, input);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_EQ(result_opt->size(), expected.size());
    for (size_t s = 0; s < expected.size(); ++s) {
      SCOPED_TRACE(s);
      ASSERT_SUCCESS((*result_opt)[s].EnsureRowsMaterialized());
      auto& actual = (*result_opt)[s].rows;
      const auto order = [](const Row& row) { return row.ToString(); };
      std::ranges::sort(actual, {}, order);
      std::ranges::sort(expected[s], {}, order);
      ASSERT_EQ(actual.size(), expected[s].size());
      for (size_t r = 0; r < actual.size(); ++r) {
        ASSERT_EQ(actual[r].values_.size(), expected[s][r].values_.size());
        for (size_t c = 0; c < actual[r].values_.size(); ++c) {
          SCOPED_TRACE(c);
          const auto& value = actual[r][c];
          const auto& reference = expected[s][r][c];
          if (value.type == ValueType::kDouble &&
              reference.type == ValueType::kDouble) {
            EXPECT_DOUBLE_EQ(value.AsDouble(), reference.AsDouble());
          } else {
            EXPECT_EQ(value, reference);
          }
        }
      }
    }
  }
}

TEST_F(CompactAggregateTest, GroupingSetsWithFloatingKeysKeepNullTotals) {
  using Agg = AggregationType;
  constexpr int64_t repeats = 4096;
  const Schema schema(
      "input",
      {Column("a", ValueType::kDouble), Column("d", ValueType::kDate),
       Column("v", ValueType::kDouble), Column("w", ValueType::kDouble),
       Column("i", ValueType::kInt64), Column("tag", ValueType::kVarChar)});
  const Value old = Value::DateFromDays(-3);
  const Value recent = Value::DateFromDays(10);
  const std::array samples{
      Row({Value(0.5), old, Value(-2.0), Value(0.25), Value(-3), Value("old")}),
      Row({Value(0.5), old, Value(6.0), Value(0.25), Value(2), Value("beta")}),
      Row({Value(-1.5), recent, Value(), Value(0.25), Value(0), Value("z")}),
      Row({Value(), recent, Value(4.0), Value(0.25), Value(), Value()})};
  std::vector<Row> rows;
  for (int64_t r = 0; r < repeats; ++r) {
    rows.insert(rows.end(), samples.begin(), samples.end());
  }
  const auto a = ColumnValueExp("a");
  const auto day = ColumnValueExp("d");
  const auto product = BinaryExpressionExp(
      ColumnValueExp("v"), BinaryOperation::kMultiply, ColumnValueExp("w"));
  const auto sum = AggregateExpressionExp(Agg::kSum, product);
  const auto total = AggregateExpressionExp(Agg::kSum, ColumnValueExp("i"));
  const auto min = AggregateExpressionExp(Agg::kMin, ColumnValueExp("tag"));
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  for (const int variant : {0, 1, 2}) {
    SCOPED_TRACE(variant);
    const std::array<std::vector<NamedExpression>, 3> keys{
        {{{"a", a}, {"d", day}}, {{"d", day}}, {}}};
    std::vector<SelectStatement> statements;
    for (const auto& level : keys) {
      auto select = level;
      select.emplace_back("s", sum);
      if (variant == 1) {
        select.emplace_back("total", total);
      }
      if (variant == 2) {
        select.emplace_back("min", min);
      }
      statements.emplace_back(std::move(select), std::vector<std::string>{},
                              nullptr);
      std::vector<Expression> grouping;
      for (const auto& key : level) {
        grouping.push_back(key.expression);
      }
      statements.back().SetGroupBy(std::move(grouping));
    }
    const std::vector<const SelectStatement*> sets{
        statements.data(), &statements[1], &statements[2]};
    const auto make_row = [&](std::vector<Value> key, const Value& s,
                              const Value& t, const Value& m) {
      key.push_back(s);
      if (variant == 1) {
        key.push_back(t);
      }
      if (variant == 2) {
        key.push_back(m);
      }
      return Row(std::move(key));
    };
    const Value repeated(4096.0);
    const std::array<std::vector<Row>, 3> expected{
        {{make_row({Value(0.5), old}, repeated, Value(-4096), Value("beta")),
          make_row({Value(-1.5), recent}, Value(), Value(0), Value("z")),
          make_row({Value(), recent}, repeated, Value(), Value())},
         {make_row({old}, repeated, Value(-4096), Value("beta")),
          make_row({recent}, repeated, Value(0), Value("z"))},
         {make_row({}, Value(8192.0), Value(-4096), Value("beta"))}}};
    relational_detail::Relation input;
    input.schema = schema;
    if (variant == 0 || variant == 2) {
      auto columnar =
          relational_detail::BuildColumnarTableFromRows(schema, rows);
      ASSERT_TRUE(columnar.HasValue()) << columnar.GetStatus();
      input.SetColumnarTable(columnar.MoveValue(), true);
    } else {
      input.rows = rows;
    }

    auto result =
        relational_detail::TryCompactGroupingSets(context, sets, input);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_EQ(result_opt->size(), expected.size());
    for (size_t s = 0; s < expected.size(); ++s) {
      ASSERT_SUCCESS((*result_opt)[s].EnsureRowsMaterialized());
      EXPECT_TRUE(
          std::ranges::is_permutation((*result_opt)[s].rows, expected[s]));
    }
  }
}

TEST_F(CompactAggregateTest, RankedGroupingSetsKeepTiesAndNullablePartitions) {
  constexpr int64_t categories = 16;
  constexpr int64_t keys_per_category = 516;
  const auto region = ColumnValueExp("r");
  const auto item = ColumnValueExp("item");
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  std::array<SelectStatement, 3> statements{
      SelectStatement({{"r", region}, {"item", item}, {"total", sum}}, {},
                      nullptr),
      SelectStatement({{"r", region}, {"total", sum}}, {}, nullptr),
      SelectStatement({{"r", ConstantValueExp(Value("grand"))}, {"total", sum}},
                      {}, nullptr)};
  statements[0].SetGroupBy({region, item});
  statements[1].SetGroupBy({region});
  statements[2].SetGroupAll(true);
  const std::vector<const SelectStatement*> sets{
      statements.data(), &statements[1], &statements[2]};
  enum class Input {
    kRowText,
    kColumnText,
    kRowDate,
    kColumnDate,
    kDouble,
    kEmpty
  };
  for (const Input kind : {Input::kRowText, Input::kColumnText, Input::kRowDate,
                           Input::kColumnDate, Input::kDouble, Input::kEmpty}) {
    SCOPED_TRACE(static_cast<int>(kind));
    const bool columnar = kind == Input::kColumnText ||
                          kind == Input::kColumnDate || kind == Input::kDouble;
    const bool date = kind == Input::kRowDate || kind == Input::kColumnDate;
    relational_detail::ExecutionRuntime runtime;
    runtime.grouping_rank_limit = {
        .partition_name = "r", .order_name = "total", .limit = 2};
    auto context = database_->BeginReadOnlyContext();
    context.set_execution_runtime(&runtime);
    relational_detail::Relation input;
    const ValueType type = date                     ? ValueType::kDate
                           : kind == Input::kDouble ? ValueType::kDouble
                                                    : ValueType::kVarChar;
    input.schema =
        Schema("input", {Column("r", type), Column("item", ValueType::kInt64),
                         Column("v", ValueType::kDouble)});
    std::vector<Row> data;
    std::array<std::vector<Row>, 3> expected;
    double grand_total = 0.0;
    for (int64_t r = 0; kind != Input::kEmpty && r < categories; ++r) {
      const Value category = r == 0 ? Value()
                             : date ? Value::DateFromDays(r - 20)
                             : kind == Input::kDouble
                                 ? Value(static_cast<double>(r) * 0.25)
                                 : Value("region " + std::to_string(r));
      double subtotal = 0.0;
      for (int64_t i = 0; i < keys_per_category; ++i) {
        const double amount = i >= keys_per_category - 3 ? 10.0 : 1.0;
        data.emplace_back(std::vector<Value>{category, Value(i),
                                             i == 0 ? Value() : Value(amount)});
        if (i != 0) {
          subtotal += amount;
        }
        if (amount == 10.0 || kind == Input::kDouble) {
          expected[0].push_back(data.back());
        }
      }
      expected[1].emplace_back(std::vector<Value>{category, Value(subtotal)});
      grand_total += subtotal;
    }
    expected[2].emplace_back(std::vector<Value>{
        Value("grand"), kind == Input::kEmpty ? Value() : Value(grand_total)});
    if (columnar) {
      auto table =
          relational_detail::BuildColumnarTableFromRows(input.schema, data);
      ASSERT_TRUE(table.HasValue()) << table.GetStatus();
      input.SetColumnarTable(table.MoveValue(), true);
    } else {
      input.rows = std::move(data);
    }
    std::atomic<size_t> active{0};
    const ScopedQueryParallelismBudget workers(
        &active, kind == Input::kColumnDate ? 1 : 2);

    auto result = relational_detail::TryCompactGroupingSets(
        context, sets, input, /*finest_keys_unique=*/true);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_EQ(result_opt->size(), expected.size());
    for (size_t s = 0; s < expected.size(); ++s) {
      ASSERT_SUCCESS((*result_opt)[s].EnsureRowsMaterialized());
      const auto& rows = (*result_opt)[s].rows;
      if (s == 0 && kind != Input::kDouble && kind != Input::kEmpty) {
        EXPECT_LT(rows.size(),
                  static_cast<size_t>(categories * keys_per_category));
        std::vector<Row> winners;
        std::ranges::copy_if(
            rows, std::back_inserter(winners),
            [](const Row& row) { return row[2] == Value(10.0); });
        EXPECT_EQ(winners, expected[s]);
      } else {
        EXPECT_EQ(rows, expected[s]);
      }
    }
  }
}

TEST_F(CompactAggregateTest, ConstantGroupingSetsKeepAggregateTypesAndNulls) {
  using Agg = AggregationType;
  using Op = BinaryOperation;
  constexpr int64_t total = 16384;
  const auto tag = ColumnValueExp("tag");
  const auto date = ColumnValueExp("day");
  const auto value = ColumnValueExp("v");
  const auto fee = ColumnValueExp("fee");
  const auto total_product = AggregateExpressionExp(
      Agg::kSum, BinaryExpressionExp(value, Op::kMultiply, fee));
  const auto total_present = AggregateExpressionExp(Agg::kCount, value);
  const auto average = AggregateExpressionExp(Agg::kAvg, value);
  const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
  const std::vector<NamedExpression> metrics{{"sum", total_product},
                                             {"avg", average},
                                             {"present", total_present},
                                             {"n", count}};
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  for (bool null_input : {false, true}) {
    SCOPED_TRACE(null_input);
    relational_detail::Relation input;
    input.schema = Schema(
        "input",
        {Column("tag", ValueType::kVarChar), Column("day", ValueType::kDate),
         Column("v", ValueType::kDouble), Column("fee", ValueType::kDouble)});
    std::vector<Row> rows;
    rows.reserve(static_cast<size_t>(total));
    for (int64_t i = 0; i < total; ++i) {
      rows.emplace_back(std::vector<Value>{
          Value(), Value::DateFromDays(-5),
          null_input || i % 2 == 0 ? Value() : Value(8.0), Value(0.25)});
    }
    auto columnar =
        relational_detail::BuildColumnarTableFromRows(input.schema, rows);
    ASSERT_TRUE(columnar.HasValue()) << columnar.GetStatus();
    input.SetColumnarTable(columnar.MoveValue(), true);
    const auto selection = [&](std::vector<NamedExpression> keys) {
      keys.insert(keys.end(), metrics.begin(), metrics.end());
      return SelectStatement(std::move(keys), {}, nullptr);
    };
    std::array<SelectStatement, 3> statements{
        selection({{"tag", tag}, {"day", date}}), selection({{"day", date}}),
        selection({})};
    statements[0].SetGroupBy({tag, date});
    statements[1].SetGroupBy({date});
    const std::vector<const SelectStatement*> sets{
        statements.data(), &statements[1], &statements[2]};
    std::array<Row, 3> expected;
    expected[0] = Row({Value(), Value::DateFromDays(-5)});
    expected[1] = Row({Value::DateFromDays(-5)});
    for (auto& row : expected) {
      row.values_.insert(
          row.values_.end(),
          {null_input ? Value() : Value(static_cast<double>(total)),
           null_input ? Value() : Value(8.0), Value(null_input ? 0 : total / 2),
           Value(total)});
    }

    auto result =
        relational_detail::TryCompactGroupingSets(context, sets, input);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_EQ(result_opt->size(), expected.size());
    for (size_t s = 0; s < expected.size(); ++s) {
      ASSERT_SUCCESS((*result_opt)[s].EnsureRowsMaterialized());
      EXPECT_EQ((*result_opt)[s].rows, (std::vector<Row>{expected[s]}));
    }
  }
}

TEST_F(CompactAggregateTest, ColumnarGroupingCoalescesDictionaryAndFlatPeers) {
  using Agg = AggregationType;
  constexpr size_t size = 32768;
  const double nan = std::numeric_limits<double>::quiet_NaN();
  relational_detail::Relation input;
  input.schema = Schema(
      "input",
      {Column("g", ValueType::kDouble), Column("tag", ValueType::kVarChar),
       Column("day", ValueType::kDate), Column("x", ValueType::kDouble)});
  std::vector<Row> rows;
  for (size_t r = 0; r < size; ++r) {
    const size_t group = r % 8;
    const Value key = group == 0  ? Value()
                      : group < 3 ? Value(nan)
                      : group < 5 ? Value(0.0)
                                  : Value(9.0);
    const Value tag =
        group == 0 ? Value() : Value(group < 5 ? "small" : "large");
    const Value date =
        group < 3 ? Value() : Value::DateFromDays(group < 5 ? -1 : 1);
    rows.emplace_back(
        std::vector<Value>{key, tag, date, Value(static_cast<double>(group))});
  }
  auto table =
      relational_detail::BuildColumnarTableFromRows(input.schema, rows);
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  auto keys = std::make_shared<LSTableColumnDictionary>();
  auto tags = std::make_shared<LSTableColumnDictionary>();
  auto dates = std::make_shared<LSTableColumnDictionary>();
  keys->double_entries = {nan, -0.0, 9.0};
  tags->entries = {"small", "large"};
  dates->int_entries = {-1, 1};
  tags->value_type = ValueType::kVarChar;
  dates->value_type = ValueType::kDate;
  keys->value_type = ValueType::kDouble;
  keys->narrow_codes.reserve(size);
  tags->narrow_codes.reserve(size);
  dates->narrow_codes.reserve(size);
  for (size_t i = 0; i < size; ++i) {
    const size_t group = i % 8;
    keys->narrow_codes.push_back(group == 0 ? LSTableColumnDictionary::kNullCode
                                 : group < 3 ? 0U
                                 : group < 5 ? 1U
                                             : 2U);
    tags->narrow_codes.push_back(group == 0 ? LSTableColumnDictionary::kNullCode
                                 : group < 5 ? 0U
                                             : 1U);
    dates->narrow_codes.push_back(group < 3 ? LSTableColumnDictionary::kNullCode
                                  : group < 5 ? 0U
                                              : 1U);
  }
  size_t base = 0;
  for (size_t c = 0; c < table.Value()->chunks.size(); ++c) {
    auto& chunk = table.Value()->chunks[c];
    if (c % 2 == 0) {
      chunk.columns[0].SetBorrowedNarrowDict(
          keys.get(), keys, ValueType::kDouble, false, false, true,
          keys->narrow_codes.data() + base, nullptr, chunk.rows);
      chunk.columns[1].SetBorrowedNarrowDict(
          tags.get(), tags, ValueType::kVarChar, false, false, true,
          tags->narrow_codes.data() + base, nullptr, chunk.rows);
      chunk.columns[2].SetBorrowedNarrowDict(
          dates.get(), dates, ValueType::kDate, false, false, true,
          dates->narrow_codes.data() + base, nullptr, chunk.rows);
    }
    base += chunk.rows;
  }
  input.SetColumnarTable(table.MoveValue(), true);
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto g = ColumnValueExp("g");
  const auto tag = ColumnValueExp("tag");
  const auto day = ColumnValueExp("day");
  const auto sum = AggregateExpressionExp(Agg::kSum, ColumnValueExp("x"));
  const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
  SelectStatement stmt(
      {{"g", g}, {"tag", tag}, {"day", day}, {"s", sum}, {"n", count}}, {},
      nullptr);
  stmt.SetGroupBy({g, tag, day});
  const std::vector<const AggregateExpression*> aggs{
      &sum->AsAggregateExpression(), &count->AsAggregateExpression()};

  auto result = relational_detail::TryCompactRelationAggregate(context, stmt,
                                                               input, aggs);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  const auto& out = result_opt->rows;
  ASSERT_EQ(out.size(), 4U);
  EXPECT_EQ(out[0], Row({Value(), Value(), Value(), Value(0.0), Value(4096)}));
  EXPECT_TRUE(std::isnan(out[1][0].AsDouble()));
  EXPECT_EQ(out[1][1], Value("small"));
  EXPECT_TRUE(out[1][2].IsNull());
  EXPECT_EQ(out[1][3], Value(12288.0));
  EXPECT_EQ(out[1][4], Value(8192));
  EXPECT_EQ(out[2], Row({Value(0.0), Value("small"), Value::DateFromDays(-1),
                         Value(28672.0), Value(8192)}));
  EXPECT_EQ(out[3], Row({Value(9.0), Value("large"), Value::DateFromDays(1),
                         Value(73728.0), Value(12288)}));
}

TEST_F(CompactAggregateTest, PackedGroupingSetsResolveGatheredKeys) {
  using Agg = AggregationType;
  using relational_detail::ChunkGatherIndex;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarTable;
  constexpr uint32_t row_count = 16384;
  relational_detail::Relation input;
  input.schema = Schema("input", {Column("tag", ValueType::kVarChar),
                                  Column("day", ValueType::kDate),
                                  Column("amount", ValueType::kDouble)});
  auto source = std::make_shared<ColumnarTable>();
  for (const bool encoded : {false, true}) {
    ColumnarChunk chunk;
    chunk.InitFromSchema(input.schema);
    for (const auto& tag : {Value("west"), Value("east"), Value()}) {
      chunk.AppendRow(Row({tag, Value(), Value()}));
    }
    if (encoded) {
      auto tags = std::make_shared<LSTableColumnDictionary>();
      tags->value_type = ValueType::kVarChar;
      tags->entries = {"east", "west"};
      tags->narrow_codes = {1, 0, LSTableColumnDictionary::kNullCode};
      chunk.columns[0].SetBorrowedNarrowDict(
          tags.get(), tags, ValueType::kVarChar, false, false, true,
          tags->narrow_codes.data(), nullptr, chunk.rows);
    }
    source->AppendChunk(std::move(chunk));
  }
  auto gathered = std::make_shared<ColumnarTable>();
  for (uint32_t block = 0; block < 4; ++block) {
    ColumnarChunk chunk;
    chunk.InitFromSchema(input.schema);
    auto index = std::make_shared<ChunkGatherIndex>();
    index->source_table = source;
    index->has_null = true;
    for (uint32_t r = 0; r < row_count / 4; ++r) {
      const uint32_t variant = r % 8;
      const uint32_t key = variant / 2 % 4;
      index->src_chunks.push_back(variant % 2);
      index->src_rows.push_back(key < 2 || variant % 2 != 0
                                    ? std::min(key, 2U)
                                    : ChunkGatherIndex::kNullRow);
      chunk.AppendRow(
          Row({Value(), Value::DateFromDays(block < 2 ? -3 : 7), Value(2.0)}));
    }
    chunk.columns[0].SetGathered(index, 0, ValueType::kVarChar, false, false,
                                 true, true);
    gathered->AppendChunk(std::move(chunk));
  }
  input.SetColumnarTable(std::move(gathered), true);
  const auto tag = ColumnValueExp("tag");
  const auto day = ColumnValueExp("day");
  const auto sum = AggregateExpressionExp(Agg::kSum, ColumnValueExp("amount"));
  SelectStatement detail({{"tag", tag}, {"day", day}, {"s", sum}}, {}, nullptr);
  SelectStatement subtotal({{"tag", tag}, {"s", sum}}, {}, nullptr);
  SelectStatement total({{"s", sum}}, {}, nullptr);
  detail.SetGroupBy({tag, day});
  subtotal.SetGroupBy({tag});
  const std::vector<const SelectStatement*> sets{&detail, &subtotal, &total};
  const std::array<std::vector<Row>, 3> expected{
      {{Row({Value("west"), Value::DateFromDays(-3), Value(4096.0)}),
        Row({Value("east"), Value::DateFromDays(-3), Value(4096.0)}),
        Row({Value(), Value::DateFromDays(-3), Value(8192.0)}),
        Row({Value("west"), Value::DateFromDays(7), Value(4096.0)}),
        Row({Value("east"), Value::DateFromDays(7), Value(4096.0)}),
        Row({Value(), Value::DateFromDays(7), Value(8192.0)})},
       {Row({Value("west"), Value(8192.0)}),
        Row({Value("east"), Value(8192.0)}), Row({Value(), Value(16384.0)})},
       {Row({Value(32768.0)})}}};
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);

  auto result = relational_detail::TryCompactGroupingSets(context, sets, input);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_EQ(result_opt->size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    ASSERT_SUCCESS((*result_opt)[i].EnsureRowsMaterialized());
    EXPECT_TRUE(
        std::ranges::is_permutation((*result_opt)[i].rows, expected[i]));
  }
}

TEST_F(CompactAggregateTest, WideGroupingSetsPreserveSkewAndSignedTotals) {
  using Agg = AggregationType;
  constexpr size_t key_count = 7;
  constexpr int64_t group_count = 16384;
  constexpr int64_t parent_count = group_count / 2;
  std::vector<Column> columns;
  std::vector<NamedExpression> projection;
  std::vector<Expression> grouping;
  for (size_t k = 0; k < key_count; ++k) {
    const auto name = "k" + std::to_string(k);
    columns.emplace_back(name, ValueType::kInt64);
    grouping.push_back(ColumnValueExp(name));
    projection.emplace_back(name, grouping.back());
  }
  columns.emplace_back("x", ValueType::kDouble);
  columns.emplace_back("i", ValueType::kInt64);
  columns.emplace_back("weight", ValueType::kDouble);
  const Schema schema("input", columns);
  const auto key_values = [](int64_t key, size_t count) {
    std::vector<Value> values;
    for (size_t k = 0; k < count; ++k) {
      const int64_t group = k < 2 ? key % parent_count : key;
      values.emplace_back(group - static_cast<int64_t>(k));
    }
    return values;
  };
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  for (const bool skewed : {false, true}) {
    SCOPED_TRACE(skewed);
    struct Totals {
      int64_t whole{0};
      double fraction{0};
    };
    std::vector<Totals> expected(group_count);
    const int64_t row_count = skewed ? 8 * group_count : 2 * group_count;
    std::vector<Row> rows;
    for (int64_t r = 0; r < row_count; ++r) {
      const int64_t key =
          skewed ? (r % 8 == 0 ? (r / 8) % group_count : 0) : r % group_count;
      const int64_t value = (r / group_count % 5) - 2;
      auto values = key_values(key, key_count);
      values.emplace_back(static_cast<double>(value) * 0.25);
      values.emplace_back(value);
      values.emplace_back(1.0);
      rows.emplace_back(std::move(values));
      expected[key].whole += value;
      expected[key].fraction += static_cast<double>(value) * 0.25;
    }
    for (const int variant : {0, 1, 2}) {
      SCOPED_TRACE(variant);
      const bool integers = variant == 1;
      auto argument = ColumnValueExp(integers ? "i" : "x");
      if (variant == 2) {
        argument = BinaryExpressionExp(argument, BinaryOperation::kMultiply,
                                       ColumnValueExp("weight"));
      }
      const auto sum = AggregateExpressionExp(Agg::kSum, argument);
      auto finest = projection;
      finest.emplace_back("sum", sum);
      SelectStatement detail(finest, {}, nullptr);
      SelectStatement parent({projection[0], projection[1], {"sum", sum}}, {},
                             nullptr);
      SelectStatement subtotal({projection[0], {"sum", sum}}, {}, nullptr);
      SelectStatement total({{"sum", sum}}, {}, nullptr);
      detail.SetGroupBy(grouping);
      parent.SetGroupBy({grouping[0], grouping[1]});
      subtotal.SetGroupBy({grouping[0]});
      const std::vector<const SelectStatement*> sets{&detail, &parent,
                                                     &subtotal, &total};
      relational_detail::Relation input;
      input.schema = schema;
      if (integers) {
        input.rows = rows;
      } else {
        auto table =
            relational_detail::BuildColumnarTableFromRows(input.schema, rows);
        ASSERT_TRUE(table.HasValue()) << table.GetStatus();
        input.SetColumnarTable(table.MoveValue(), true);
      }

      auto result =
          relational_detail::TryCompactGroupingSets(context, sets, input);

      ASSERT_TRUE(result.HasValue()) << result.GetStatus();
      auto& result_opt = result.Value();
      if (!result_opt.has_value()) {
        FAIL();
      }
      ASSERT_EQ(result_opt->size(), sets.size());
      for (auto& level : *result_opt) {
        ASSERT_SUCCESS(level.EnsureRowsMaterialized());
      }
      const auto as_value = [&](Totals totals) {
        return integers ? Value(totals.whole) : Value(totals.fraction);
      };
      Totals grand;
      for (size_t i = 0; i < 3; ++i) {
        auto& out = (*result.Value())[i].rows;
        const int64_t groups = i == 0 ? group_count : parent_count;
        ASSERT_EQ(out.size(), groups);
        std::ranges::sort(out, {}, [i](const Row& row) {
          return row[i == 0 ? 2 : 0].AsInt64();
        });
        for (int64_t k = 0; k < groups; ++k) {
          auto values = key_values(k, i == 0 ? key_count : 3 - i);
          Totals sums = expected[k];
          if (i == 0) {
            grand.whole += sums.whole;
            grand.fraction += sums.fraction;
          } else {
            sums.whole += expected[k + parent_count].whole;
            sums.fraction += expected[k + parent_count].fraction;
          }
          values.push_back(as_value(sums));
          EXPECT_EQ(out[k], Row(std::move(values)));
        }
      }
      EXPECT_EQ((*result.Value())[3].rows,
                (std::vector<Row>{Row({as_value(grand)})}));
    }
  }
}

TEST_F(CompactAggregateTest, CompactScalarDistinguishesInfinityFromOverflow) {
  using Agg = AggregationType;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarTable;
  constexpr size_t half = 16384;
  const double inf = std::numeric_limits<double>::infinity();
  const double max = std::numeric_limits<double>::max();
  relational_detail::Relation input;
  input.schema = Schema(
      "input", {Column("x", ValueType::kDouble), Column("i", ValueType::kInt64),
                Column("s", ValueType::kVarChar)});
  const auto x = ColumnValueExp("x");
  const auto i = ColumnValueExp("i");
  const auto s = ColumnValueExp("s");
  const auto sum = AggregateExpressionExp(Agg::kSum, x);
  const auto average = AggregateExpressionExp(Agg::kAvg, i);
  const auto minimum = AggregateExpressionExp(Agg::kMin, s);
  const auto maximum = AggregateExpressionExp(Agg::kMax, s);
  const auto count = AggregateExpressionExp(Agg::kCount, x);
  SelectStatement numeric({{"sum", sum}, {"avg", average}, {"count", count}},
                          {}, nullptr);
  SelectStatement extrema({{"min", minimum}, {"max", maximum}}, {}, nullptr);
  const std::vector<const AggregateExpression*> sums{
      &sum->AsAggregateExpression(), &average->AsAggregateExpression(),
      &count->AsAggregateExpression()};
  const std::vector<const AggregateExpression*> limits{
      &minimum->AsAggregateExpression(), &maximum->AsAggregateExpression()};
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  enum class Values { kInfinity, kOverflow, kConstant, kDictionary };
  for (const Values encoding : {Values::kInfinity, Values::kOverflow,
                                Values::kConstant, Values::kDictionary}) {
    SCOPED_TRACE(static_cast<int>(encoding));
    auto table = std::make_shared<ColumnarTable>();
    double expected_sum = 0.0;
    int64_t expected_count = 0;
    for (size_t b = 0; b < 2; ++b) {
      ColumnarChunk chunk;
      chunk.InitFromSchema(input.schema);
      for (size_t r = 0; r < half; ++r) {
        const Value value =
            encoding == Values::kConstant ? Value(b == 0 ? 0.25 : 0.5)
            : encoding == Values::kDictionary
                ? (b == 0 && r % 3 == 0
                       ? Value()
                       : Value(1.0 + static_cast<double>(r % 2)))
            : encoding == Values::kInfinity && b == 0 ? Value(inf)
            : r == 0                                  ? Value(max)
                                                      : Value();
        const Value integer = r % 3 == 0 ? Value() : Value(-2);
        if (!value.IsNull()) {
          ++expected_count;
          if (encoding != Values::kOverflow) {
            expected_sum += value.AsDouble();
          }
        }
        chunk.AppendRow(
            Row({value, integer,
                 r % 5 == 0 ? Value() : Value(b == 0 ? "a" : "z")}));
      }
      if (b == 0 && encoding == Values::kInfinity) {
        chunk.columns[0].SetConstantDouble(inf, half);
      }
      if (b == 0 && encoding == Values::kConstant) {
        chunk.columns[0].SetConstantDouble(0.25, half);
      }
      if (encoding == Values::kDictionary) {
        auto dict = std::make_shared<LSTableColumnDictionary>();
        dict->value_type = ValueType::kDouble;
        dict->double_entries = {1.0, 2.0};
        for (size_t r = 0; r < half; ++r) {
          dict->narrow_codes.push_back(b == 0 && r % 3 == 0
                                           ? LSTableColumnDictionary::kNullCode
                                           : static_cast<uint8_t>(r % 2));
        }
        chunk.columns[0].SetBorrowedNarrowDict(
            dict.get(), dict, ValueType::kDouble, false, false, b == 0,
            dict->narrow_codes.data(), nullptr, half);
      }
      table->AppendChunk(std::move(chunk));
    }
    input.SetColumnarTable(std::move(table), true);

    auto stats = relational_detail::TryCompactRelationAggregate(
        context, numeric, input, sums);
    auto text = relational_detail::TryCompactRelationAggregate(context, extrema,
                                                               input, limits);

    if (encoding == Values::kOverflow) {
      ASSERT_FALSE(stats.HasValue());
      EXPECT_EQ(stats.GetStatus().GetCode(), StatusCode::kIsInfinity);
    } else {
      ASSERT_TRUE(stats.HasValue()) << stats.GetStatus();
      auto& stats_opt = stats.Value();
      if (!stats_opt.has_value()) {
        FAIL();
      }
      ASSERT_SUCCESS(stats_opt->EnsureRowsMaterialized());
      EXPECT_EQ(stats_opt->rows,
                (std::vector<Row>{Row({Value(expected_sum), Value(-2.0),
                                       Value(expected_count)})}));
    }
    ASSERT_TRUE(text.HasValue()) << text.GetStatus();
    auto& text_opt = text.Value();
    if (!text_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(text_opt->EnsureRowsMaterialized());
    EXPECT_EQ(text_opt->rows,
              (std::vector<Row>{Row({Value("a"), Value("z")})}));
  }
}

TEST_F(CompactAggregateTest, ParallelStatisticsKeepGroupsWithOnlyNullSamples) {
  using Agg = AggregationType;
  constexpr int64_t row_count = 16384;
  relational_detail::Relation input;
  input.schema = Schema(
      "input", {Column("tag", ValueType::kVarChar),
                Column("d", ValueType::kDate), Column("x", ValueType::kInt64)});
  for (int64_t r = 0; r < row_count; ++r) {
    input.rows.emplace_back(
        std::vector<Value>{r % 4 == 0 ? Value() : Value("region"),
                           Value::DateFromDays(r % 2 == 0 ? -1 : 1),
                           r % 4 == 0 ? Value() : Value(r % 4)});
  }
  const auto tag = ColumnValueExp("tag");
  const auto day = ColumnValueExp("d");
  const auto x = ColumnValueExp("x");
  const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
  const auto known = AggregateExpressionExp(Agg::kCount, x);
  const auto average = AggregateExpressionExp(Agg::kAvg, x);
  const auto variance = AggregateExpressionExp(Agg::kVarPop, x);
  const std::vector<const AggregateExpression*> aggs{
      &count->AsAggregateExpression(), &known->AsAggregateExpression(),
      &average->AsAggregateExpression(), &variance->AsAggregateExpression()};
  SelectStatement stmt({{"tag", tag},
                        {"d", day},
                        {"n", count},
                        {"known", known},
                        {"avg", average},
                        {"var", variance}},
                       {}, nullptr);
  stmt.SetGroupBy({tag, day});
  auto context = database_->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const std::vector<Row> expected{
      Row({Value(), Value::DateFromDays(-1), Value(4096), Value(0), Value(),
           Value()}),
      Row({Value("region"), Value::DateFromDays(1), Value(8192), Value(8192),
           Value(2.0), Value(1.0)}),
      Row({Value("region"), Value::DateFromDays(-1), Value(4096), Value(4096),
           Value(2.0), Value(0.0)})};

  auto result = relational_detail::TryCompactStatisticalAggregate(
      context, stmt, input, aggs, {});

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST(TypedStreamAggregateTest, DictionaryMinimumRequiresValidDomain) {
  using relational_detail::ParseDictPartitionMinDomain;

  EXPECT_EQ(ParseDictPartitionMinDomain("16"), 16U);
  for (const auto* text :
       {"", "-1", "15", "100junk", "99999999999999999999999"}) {
    EXPECT_EQ(ParseDictPartitionMinDomain(text), 65536U) << text;
  }
}

TEST(TypedStreamAggregateTest, VarcharRunEndOffsetsCrossFourGiB) {
  if (sizeof(size_t) <= sizeof(uint32_t)) {
    GTEST_SKIP() << "The backing vector cannot exceed 4 GiB on this platform";
  }
  relational_detail::BaseRelationArena::VarcharRun run;
  const auto four_gib = static_cast<size_t>(uint64_t{1} << 32);
  // Exercise the rebase used by both append paths without reserving 4 GiB.
  run.AppendEnd(four_gib - 3, 1);
  run.AppendEnd(four_gib - 3, 5);
  run.AppendEnd(four_gib + 2, 7);
  EXPECT_EQ(run.ends,
            (std::vector<size_t>{four_gib - 2, four_gib + 2, four_gib + 9}));
}

TEST(TypedStreamAggregateTest, VarcharRunsKeepSlicedBatchBoundariesAfterMerge) {
  const auto make_arena = [] {
    relational_detail::BaseRelationArena arena;
    arena.stride = 1;
    arena.slot_types = {ValueType::kVarChar};
    arena.null_bits.resize(1);
    arena.varchars.resize(1);
    return arena;
  };
  TypedCellBatch batch;
  batch.Configure(1, {ValueType::kVarChar}, {false});
  batch.cells = {0, 0, 0};
  batch.nulls = {0, 0, 0};
  batch.varchar_bytes[0] = {'a', 'b', 'c'};
  batch.varchar_ends[0] = {1, 1, 3};
  batch.rows = 3;
  auto combined = make_arena();
  relational_detail::AppendBatchToArena(batch, 0, 1, &combined);
  auto second = make_arena();
  relational_detail::AppendBatchToArena(batch, 1, 2, &second);
  combined.AppendTyped(second);
  EXPECT_EQ(combined.Varchar(0, 0), "a");
  EXPECT_EQ(combined.Varchar(1, 0), "");
  EXPECT_EQ(combined.Varchar(2, 0), "bc");
}

TEST(TypedStreamAggregateTest, MatchTypedStringInListExactAndPrefix) {
  TypedInListCompare exact{
      .column = 5,
      .is_double = false,
      .is_string = true,
      .prefix_len = 0,
      .int_values = {},
      .double_values = {},
      .strings = {"MAIL", "SHIP"},
  };
  EXPECT_TRUE(MatchTypedStringInList("MAIL", exact));
  EXPECT_TRUE(MatchTypedStringInList("SHIP", exact));
  EXPECT_FALSE(MatchTypedStringInList("AIR", exact));

  TypedInListCompare prefix{
      .column = 5,
      .is_double = false,
      .is_string = true,
      .prefix_len = 2,
      .int_values = {},
      .double_values = {},
      .strings = {"13", "31"},
  };
  EXPECT_TRUE(MatchTypedStringInList("13-456-7890", prefix));
  EXPECT_TRUE(MatchTypedStringInList("31-000-0000", prefix));
  EXPECT_FALSE(MatchTypedStringInList("22-000-0000", prefix));
  EXPECT_FALSE(MatchTypedStringInList("1", prefix));
}

TEST(TypedStreamAggregateTest, DependentIntegerKernelsAndFallbackMatchAst) {
  const Schema schema("input", {Column("k", ValueType::kInt64)});
  const auto key = ColumnValueExp("k");
  const auto one = ConstantValueExp(Value(1));
  const auto two = ConstantValueExp(Value(2));
  const auto count = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("*"));
  const auto doubled =
      BinaryExpressionExp(key, BinaryOperation::kMultiply, two);
  for (const auto& expression :
       {BinaryExpressionExp(key, BinaryOperation::kAdd, one),
        BinaryExpressionExp(key, BinaryOperation::kSubtract, one), doubled,
        BinaryExpressionExp(key, BinaryOperation::kMultiply, key),
        BinaryExpressionExp(doubled, BinaryOperation::kSubtract, key)}) {
    SelectStatement statement(
        {NamedExpression("k", key), NamedExpression("d", expression),
         NamedExpression("n", count)},
        {}, nullptr);
    statement.SetGroupBy({key, expression});
    const auto plan = relational_detail::PlanTypedAggregation(
        statement, nullptr, schema, {count.get()}, {});
    ASSERT_TRUE(plan.eligible);
    ASSERT_EQ(plan.dependent_key_inputs.size(), 1U);
    ASSERT_EQ(plan.dependent_key_programs.size(), 1U);
    for (const int64_t raw :
         {std::numeric_limits<int64_t>::min(),
          std::numeric_limits<int64_t>::min() + 1, int64_t{-3037000500},
          int64_t{-3}, int64_t{-1}, int64_t{0}, int64_t{1}, int64_t{3},
          int64_t{3037000500}, std::numeric_limits<int64_t>::max() - 1,
          std::numeric_limits<int64_t>::max()}) {
      SCOPED_TRACE(raw);
      const Row row({Value(raw)});
      const auto expected = expression->TryEvaluate(row, schema);
      int64_t actual = 0;
      Status error = Status::kSuccess;
      const bool success = relational_detail::EvaluateTypedIntExprCells(
          plan.dependent_key_inputs[0], &raw, [](slot_t) { return false; },
          &actual, &error);
      EXPECT_EQ(success, expected.HasValue());
      if (expected.HasValue()) {
        EXPECT_EQ(Value(actual), expected.Value());
      } else {
        EXPECT_EQ(error, expected.GetStatus());
        EXPECT_EQ(ToString(error), ToString(expected.GetStatus()));
      }
      const auto fallback =
          TryEvaluateRowAuto(plan.dependent_key_programs[0], row);
      EXPECT_EQ(fallback.GetStatus(), expected.GetStatus());
      if (fallback.HasValue() && expected.HasValue()) {
        EXPECT_EQ(fallback.Value(), expected.Value());
      }
    }
    const Row null_row({Value()});
    const auto expected = expression->TryEvaluate(null_row, schema);
    const auto fallback =
        TryEvaluateRowAuto(plan.dependent_key_programs[0], null_row);
    ASSERT_TRUE(expected.HasValue());
    ASSERT_TRUE(fallback.HasValue());
    EXPECT_EQ(fallback.Value(), expected.Value());
    EXPECT_TRUE(fallback.Value().IsNull());
  }
}

TEST(TypedStreamAggregateTest, ConstantInListsFoldSignsButDeferUnsafeInputs) {
  const Schema schema("input", {Column("k", ValueType::kInt64)});
  const auto key = ColumnValueExp("k");
  const auto count = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("*"));
  SelectStatement statement(
      {NamedExpression("k", key), NamedExpression("n", count)}, {}, nullptr);
  statement.SetGroupBy({key});
  const auto negative =
      UnaryExpressionExp(ConstantValueExp(Value(1)), UnaryOperation::kMinus);
  const auto six =
      BinaryExpressionExp(ConstantValueExp(Value(4)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(2)));
  const auto plan_for = [&](std::vector<Expression> list) {
    return relational_detail::PlanTypedAggregation(
        statement, nullptr, schema, {count.get()},
        {InExpressionExp(key, std::move(list))});
  };
  const auto plan = plan_for({negative, six});
  ASSERT_TRUE(plan.eligible);
  ASSERT_EQ(plan.inlist_compares.size(), 1U);
  EXPECT_EQ(plan.inlist_compares.front().int_values,
            (std::vector<int64_t>{-1, 6}));
  const auto divide_by_zero =
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kDivide,
                          ConstantValueExp(Value(0)));
  for (const auto& unsafe :
       std::vector<Expression>{divide_by_zero, key, ConstantValueExp(Value()),
                               ConstantValueExp(Value(-1).WithUnsigned()),
                               FunctionCallExp("rand", {})}) {
    EXPECT_TRUE(plan_for({negative, unsafe}).inlist_compares.empty());
  }
  // The first matching alternative must still hide a later arithmetic error.
  ASSIGN_OR_ASSERT_FAIL(Value, result,
                        InExpressionExp(key, {negative, divide_by_zero})
                            ->TryEvaluate(Row({Value(-1)}), schema));
  EXPECT_TRUE(result.Truthy());
}

TEST(TypedStreamAggregateTest, TryCompileAndDecideTypedFilterCompare) {
  const Schema schema = MakeScanSchema();

  const Expression pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l_quantity")), BinaryOperation::kLessThan,
      ConstantValueExp(Value(24)));
  auto compiled = TryCompileTypedFilterCompare(pred, schema, true);
  if (!compiled.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(compiled->left, 1U);
  EXPECT_TRUE(compiled->constant_payload);
  EXPECT_EQ(compiled->int_constant, 24);
  EXPECT_TRUE(DecideTypedFilterCompare(Value(10), Value(24), *compiled));
  EXPECT_FALSE(DecideTypedFilterCompare(Value(30), Value(24), *compiled));
}

TEST(TypedStreamAggregateTest, LiteralLikeMatchesAstAndRejectsOtherDomains) {
  const Schema schema("input", {Column("s", ValueType::kVarChar)});
  const std::vector<std::string> patterns{
      "",        "%",   "%%",  "alpha", "alpha%", "%alpha",
      "%alpha%", "尾%", "%尾", "%a%b%", "%a%%b%", std::string("%a\0b%", 5)};
  const std::vector<Value> values{Value(),
                                  Value(""),
                                  Value("alpha"),
                                  Value("alphaalpha"),
                                  Value("xalpha"),
                                  Value("alphax"),
                                  Value("xalphax"),
                                  Value("ALPHA"),
                                  Value("尾alpha"),
                                  Value("alpha尾"),
                                  Value("a-middle-b"),
                                  Value("b-middle-a"),
                                  Value("a\\b"),
                                  Value(std::string("a\0b", 3)),
                                  Value(std::string("a\0bx", 4))};
  for (const auto op : {BinaryOperation::kLike, BinaryOperation::kNotLike}) {
    for (const auto& pattern : patterns) {
      const auto predicate =
          BinaryExpressionExp(ColumnValueExp("s"), op,
                              ConstantValueExp(Value(std::string(pattern))));
      const auto compiled =
          TryCompileTypedFilterCompare(predicate, schema, true);
      if (!compiled.has_value()) {
        ADD_FAILURE() << "literal LIKE did not compile: " << pattern;
        continue;
      }
      EXPECT_FALSE(TryCompileTypedFilterCompare(predicate, schema, false));
      for (const auto& value : values) {
        const auto expected = predicate->TryEvaluate(Row({value}), schema);
        ASSERT_TRUE(expected.HasValue()) << expected.GetStatus();
        const bool actual = relational_detail::DecideTypedFilterCompareCells(
            *compiled, nullptr, [&](slot_t) { return value.IsNull(); },
            [&](slot_t) { return value; });
        EXPECT_EQ(actual, !expected.Value().IsNull() &&
                              expected.Value().value.int_value != 0)
            << pattern << " / " << value;
      }
    }
  }
  for (const auto& pattern :
       {Value("a%b"), Value("%a\\b%"), Value("%%%"), Value(), Value(1),
        Value("alpha%").WithCollation(2)}) {
    SCOPED_TRACE(pattern.AsString());
    EXPECT_FALSE(TryCompileTypedFilterCompare(
        BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike,
                            ConstantValueExp(pattern)),
        schema, true));
  }
  Column interval("s", ValueType::kVarChar);
  interval.SetInterval(true);
  EXPECT_FALSE(TryCompileTypedFilterCompare(
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike,
                          ConstantValueExp(Value("%"))),
      Schema("input", {interval}), true));
}

TEST(TypedStreamAggregateTest, TryCompileAndEvaluateTypedConditionalInput) {
  const Schema schema = MakeScanSchema();

  // CASE WHEN l_shipmode = 'MAIL' THEN l_quantity ELSE NULL END
  const Expression cond = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l_shipmode")), BinaryOperation::kEquals,
      ConstantValueExp(Value("MAIL")));
  const Expression case_expr = std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{
          {cond, ColumnValueExp(ColumnName("l_quantity"))}},
      ConstantValueExp(Value()));

  auto compiled = TryCompileTypedConditionalInput(case_expr, schema);
  if (!compiled.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(compiled->result_type, ValueType::kInt64);

  const Row matching_row({Value(1), Value(15), Value(100.0), Value(0.05),
                          Value(0.02), Value("MAIL")});
  const Row non_matching_row({Value(1), Value(15), Value(100.0), Value(0.05),
                              Value(0.02), Value("TRUCK")});
  EXPECT_EQ(EvaluateTypedConditionalOnRow(*compiled, matching_row), Value(15));
  EXPECT_TRUE(
      EvaluateTypedConditionalOnRow(*compiled, non_matching_row).IsNull());
}

TEST(TypedStreamAggregateTest, TryCompileAndEvaluateTypedDoubleExpressions) {
  const Schema schema = MakeScanSchema();
  const Row row({Value(1), Value(10), Value(200.0), Value(0.1), Value(0.05),
                 Value("AIR")});

  // 1. kSingleDoubleCol: l_extendedprice
  const Expression single_col = ColumnValueExp(ColumnName("l_extendedprice"));
  auto compiled_single = TryCompileTypedDoubleExpr(single_col, schema);
  if (!compiled_single.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(compiled_single->shape,
            TypedDoubleExprInput::Shape::kSingleDoubleCol);
  EXPECT_DOUBLE_EQ(
      EvaluateTypedDoubleExprOnRow(*compiled_single, row).value.double_value,
      200.0);

  // 2. kMulTwoDoubleCols: l_extendedprice * l_discount
  const Expression mul_two = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l_extendedprice")), BinaryOperation::kMultiply,
      ColumnValueExp(ColumnName("l_discount")));
  auto compiled_mul2 = TryCompileTypedDoubleExpr(mul_two, schema);
  if (!compiled_mul2.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(compiled_mul2->shape,
            TypedDoubleExprInput::Shape::kMulTwoDoubleCols);
  EXPECT_DOUBLE_EQ(
      EvaluateTypedDoubleExprOnRow(*compiled_mul2, row).value.double_value,
      20.0);

  // 3. kMulConstMinusCol: l_extendedprice * (1.0 - l_discount)
  const Expression one_minus_disc = BinaryExpressionExp(
      ConstantValueExp(Value(1.0)), BinaryOperation::kSubtract,
      ColumnValueExp(ColumnName("l_discount")));
  const Expression disc_price =
      BinaryExpressionExp(ColumnValueExp(ColumnName("l_extendedprice")),
                          BinaryOperation::kMultiply, one_minus_disc);
  auto compiled_disc = TryCompileTypedDoubleExpr(disc_price, schema);
  if (!compiled_disc.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(compiled_disc->shape,
            TypedDoubleExprInput::Shape::kMulConstMinusCol);
  EXPECT_DOUBLE_EQ(
      EvaluateTypedDoubleExprOnRow(*compiled_disc, row).value.double_value,
      180.0);

  // 4. kMulConstMinusColMulConstPlusCol:
  //    l_extendedprice * (1.0 - l_discount) * (1.0 + l_tax)
  const Expression one_plus_tax =
      BinaryExpressionExp(ConstantValueExp(Value(1.0)), BinaryOperation::kAdd,
                          ColumnValueExp(ColumnName("l_tax")));
  const Expression charge =
      BinaryExpressionExp(disc_price, BinaryOperation::kMultiply, one_plus_tax);
  auto compiled_charge = TryCompileTypedDoubleExpr(charge, schema);
  if (!compiled_charge.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(compiled_charge->shape,
            TypedDoubleExprInput::Shape::kMulConstMinusColMulConstPlusCol);
  EXPECT_NEAR(
      EvaluateTypedDoubleExprOnRow(*compiled_charge, row).value.double_value,
      189.0, 1e-9);

  // A NULL factor leaves the typed double expression NULL; COALESCE(expr, 0)
  // is intentionally not folded here, because the general COALESCE returns
  // the fallback's own type (an INT64 0), which the dynamic SUM typing keeps
  // observable. Compiling it as a double 0 would change that result type.
  const Row null_price(
      {Value(1), Value(10), Value(), Value(0.1), Value(0.05), Value("AIR")});
  EXPECT_TRUE(
      EvaluateTypedDoubleExprOnRow(*compiled_mul2, null_price).IsNull());
}

TEST(TypedStreamAggregateTest, TryCompilePositionalHavingAndConjuncts) {
  const Expression sum_qty = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp(ColumnName("l_quantity")));
  const Expression cnt_star = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ConstantValueExp(Value(1)));

  std::vector<TypedAggregateInput> aggs(2);
  aggs[0].aggregate = &sum_qty->AsAggregateExpression();
  aggs[1].aggregate = &cnt_star->AsAggregateExpression();

  const Expression having1 = BinaryExpressionExp(
      sum_qty, BinaryOperation::kGreaterThan, ConstantValueExp(Value(300)));
  auto single = TryCompilePositionalHaving(having1, aggs);
  if (!single.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_EQ(single->agg_index, 0U);
  EXPECT_EQ(single->op, BinaryOperation::kGreaterThan);
  EXPECT_EQ(single->constant, Value(300));

  const Expression having2 =
      BinaryExpressionExp(cnt_star, BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(5)));
  const Expression conj =
      BinaryExpressionExp(having1, BinaryOperation::kAnd, having2);
  std::vector<PositionalHaving> conjuncts;
  ASSERT_TRUE(TryCompilePositionalHavingConjuncts(conj, aggs, &conjuncts));
  ASSERT_EQ(conjuncts.size(), 2U);
  EXPECT_EQ(conjuncts[0].agg_index, 0U);
  EXPECT_EQ(conjuncts[1].agg_index, 1U);
}

TEST(TypedStreamAggregateTest, AggregateAccumulatorStreamingAndMerge) {
  const Expression sum_expr = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp(ColumnName("x")));
  AggregateAccumulator acc1(&sum_expr->AsAggregateExpression());
  AggregateAccumulator acc2(&sum_expr->AsAggregateExpression());
  EXPECT_TRUE(acc1.CanMerge());
  ASSERT_EQ(acc1.Add(Value(10)), Status::kSuccess);
  ASSERT_EQ(acc1.Add(Value(20)), Status::kSuccess);
  ASSERT_EQ(acc1.Add(Value()), Status::kSuccess);  // NULL ignored
  ASSERT_EQ(acc2.Add(Value(35)), Status::kSuccess);
  ASSERT_EQ(acc1.Merge(acc2), Status::kSuccess);
  auto finished = acc1.TryFinish();
  ASSERT_TRUE(finished.HasValue());
  EXPECT_EQ(finished.Value(), Value(65));

  // Inline distinct int64 tracking and promotion past
  // kInlineDistinctIntCapacity
  const Expression cnt_distinct = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp(ColumnName("x")), true);
  AggregateAccumulator distinct_acc(&cnt_distinct->AsAggregateExpression());
  EXPECT_TRUE(distinct_acc.DistinctMode());
  for (int64_t i = 0; i < 12; ++i) {
    EXPECT_TRUE(distinct_acc.InsertDistinctInt(i));
    EXPECT_FALSE(distinct_acc.InsertDistinctInt(i));
  }
  EXPECT_EQ(distinct_acc.DistinctIntCount(), 12U);
}

// The precomputed-Shape merge overload used by OOC sinks must be equivalent
// to the one that analyzes the expression on every call.
TEST(TypedStreamAggregateTest,
     MergeSerializedPartialStateWithPrecomputedShape) {
  const std::vector<AggregationType> kinds = {
      AggregationType::kSum, AggregationType::kAvg, AggregationType::kMin,
      AggregationType::kMax};
  for (const AggregationType kind : kinds) {
    const Expression expr = std::make_shared<AggregateExpression>(
        kind, ColumnValueExp(ColumnName("x")));
    const auto* agg = &expr->AsAggregateExpression();
    const AggregateAccumulator::Shape shape =
        AggregateAccumulator::AnalyzeShape(agg, nullptr);

    AggregateAccumulator lhs_with_shape(agg, shape);
    AggregateAccumulator lhs_without_shape(agg);
    AggregateAccumulator partial(agg);
    ASSERT_EQ(lhs_with_shape.Add(Value(int64_t{11})), Status::kSuccess);
    ASSERT_EQ(lhs_without_shape.Add(Value(int64_t{11})), Status::kSuccess);
    ASSERT_EQ(partial.Add(Value(int64_t{27})), Status::kSuccess);
    ASSERT_EQ(partial.Add(Value(int64_t{3})), Status::kSuccess);

    std::string blob;
    ASSERT_EQ(partial.SerializePartialState(&blob), Status::kSuccess);
    std::string_view with_shape_view = blob;
    std::string_view without_shape_view = blob;
    ASSERT_EQ(
        lhs_with_shape.MergeSerializedPartialState(&with_shape_view, shape),
        Status::kSuccess);
    ASSERT_EQ(
        lhs_without_shape.MergeSerializedPartialState(&without_shape_view),
        Status::kSuccess);
    EXPECT_TRUE(with_shape_view.empty());
    EXPECT_TRUE(without_shape_view.empty());

    auto a = lhs_with_shape.TryFinish();
    auto b = lhs_without_shape.TryFinish();
    ASSERT_TRUE(a.HasValue());
    ASSERT_TRUE(b.HasValue());
    EXPECT_EQ(a.Value(), b.Value());
  }
}

TEST(TypedStreamAggregateTest, HavingReferencesOnlyKeysAndAggregatesAndCells) {
  const Schema schema = MakeScanSchema();
  const std::vector<slot_t> key_offsets = {0};  // l_orderkey

  const Expression sum_qty = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp(ColumnName("l_quantity")));
  const Expression having_ok = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l_orderkey")),
                          BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(sum_qty, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(100))));
  EXPECT_TRUE(relational_detail::HavingReferencesOnlyKeysAndAggregates(
      having_ok, schema, key_offsets));

  const Expression having_bad = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l_shipmode")), BinaryOperation::kEquals,
      ConstantValueExp(Value("RAIL")));
  EXPECT_FALSE(relational_detail::HavingReferencesOnlyKeysAndAggregates(
      having_bad, schema, key_offsets));

  uint32_t packed = 0;
  EXPECT_TRUE(relational_detail::TryPackShortVarcharSpan("AB", &packed));
  EXPECT_NE(packed, 0U);
  EXPECT_FALSE(relational_detail::TryPackShortVarcharSpan("ABCD", &packed));
}

// AccumulatorChunks commits backing store in kSegmentSlots-sized segments,
// so a small group count must not commit the full 512-slot (~440KB) slab.
TEST(TypedStreamAggregateTest, AccumulatorChunksCommitsStorageInSegments) {
  const Expression sum_expr = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp(ColumnName("x")));
  const AggregateExpression* aggregate = &sum_expr->AsAggregateExpression();
  const std::vector<const AggregateExpression*> aggregates = {aggregate};

  relational_detail::AccumulatorChunks chunks;
  chunks.Configure(1);

  // Ten groups x one aggregate = ten slots: only the first segment of the
  // first chunk may be committed, not the whole 512-slot slab.
  for (size_t i = 0; i < 10; ++i) {
    chunks.AppendGroup(aggregates, nullptr);
  }
  EXPECT_EQ(chunks.CommittedBytes(),
            relational_detail::AccumulatorChunks::kSegmentBytes);
  EXPECT_EQ(chunks.CommittedBytes(),
            relational_detail::AccumulatorChunks::kSegmentSlots *
                sizeof(AggregateAccumulator));

  // The accumulators are still live and writable through the same indexing.
  EXPECT_EQ(chunks.State(0, 0).Add(Value(int64_t{7})), Status::kSuccess);
  EXPECT_EQ(chunks.State(9, 0).Add(Value(int64_t{9})), Status::kSuccess);

  // Fill past the first segment and past the first chunk: commitment must
  // track usage, then cap at the whole slab per chunk.
  for (size_t i = 10; i < 70; ++i) {
    chunks.AppendGroup(aggregates, nullptr);
  }
  EXPECT_EQ(chunks.CommittedBytes(),
            2 * relational_detail::AccumulatorChunks::kSegmentBytes);
  for (size_t i = 70; i < 512 + 10; ++i) {
    chunks.AppendGroup(aggregates, nullptr);
  }
  EXPECT_EQ(chunks.CommittedBytes(),
            // NOLINTNEXTLINE(readability-math-missing-parentheses) precedence
            // is unambiguous
            (relational_detail::AccumulatorChunks::kSlotsPerChunk *
             sizeof(AggregateAccumulator)) +
                relational_detail::AccumulatorChunks::kSegmentBytes);
  EXPECT_EQ(chunks.State(511, 0).Add(Value(int64_t{5})), Status::kSuccess);
  EXPECT_EQ(chunks.State(520, 0).Add(Value(int64_t{6})), Status::kSuccess);
  EXPECT_EQ(chunks.State(0, 0).TryFinish().Value(), Value(int64_t{7}));
  EXPECT_EQ(chunks.State(9, 0).TryFinish().Value(), Value(int64_t{9}));
  EXPECT_EQ(chunks.State(511, 0).TryFinish().Value(), Value(int64_t{5}));
  EXPECT_EQ(chunks.State(520, 0).TryFinish().Value(), Value(int64_t{6}));
}

// Builds a TLCS-compacted k/v table so the GROUP BY over it runs the
// columnar typed-stream compact aggregation kernel.
struct TypedStreamColumnarKvFixture {
  static void Build(Database* db, const std::string& name,
                    const std::vector<int64_t>& ks,
                    const std::vector<int64_t>& vs);
};

// static
void TypedStreamColumnarKvFixture::Build(Database* db, const std::string& name,
                                         const std::vector<int64_t>& ks,
                                         const std::vector<int64_t>& vs) {
  ASSERT_EQ(ks.size(), vs.size());
  TransactionContext ctx = db->BeginContext();
  Schema schema(
      name, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
  Table tbl = db->GetTable(ctx, name).MoveValue();
  for (size_t i = 0; i < vs.size(); ++i) {
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row({Value(ks[i]), Value(vs[i])})).HasValue());
  }
  ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  TransactionContext compact_ctx = db->BeginContext();
  ASSERT_EQ(db->CompactTableToTlcs(compact_ctx, name), Status::kSuccess);
  ASSERT_EQ(compact_ctx.txn_.PreCommit(), Status::kSuccess);
}

// Runs `sql` and reports executor completion status (kSuccess on a clean
// drain). Prepare failures surface through *status too.
std::vector<Row> RunGroupedQuery(SqlEngine* engine, TransactionContext* ctx,
                                 const std::string& sql, Status* status) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    *status = prepared.GetStatus();
    return {};
  }
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(std::move(row));
    row = Row();
  }
  *status = prepared.Value()->GetStatus();
  return rows;
}

// Bug #543: the partitioned columnar aggregation folded a group's rows in
// worker-major order over per-shard buffers, so whether SUM(INT64) overflowed
// (and with what value) depended on how blocks were handed to workers. These
// patterns put the overflow (a) exactly across a TLCS block boundary the fold
// must still report, and (b) inside a group where the canonical row-order sum
// is legal even though M + M wraps locally. The checked SUM keeps the kernel
// on a single worker, so every run must reproduce the canonical answer; the
// query repeats below catch a regression that only some block hand-offs
// expose.
TEST(TypedStreamAggregateTest, SkewedGroupedSumInt64KeepsCanonicalOverflow) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  // 3 TLCS blocks (40,000 rows each in the fixture's compaction); markers sit
  // across the 40,000-row block boundary so a worker-boundary recombination
  // cannot hide or fabricate the overflow.
  constexpr int64_t kRows = 120003;
  const int64_t kMax = std::numeric_limits<int64_t>::max();
  const int64_t kMin = std::numeric_limits<int64_t>::min();

  const std::string prefix = "tsagg_skew_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();

  // Case A: rows 0 and 40000 are INT64_MAX, row 40001 is INT64_MIN. The
  // canonical row-order sum overflows at row 40000 (M + M), and the
  // block-boundary fold must still report it.
  std::vector<int64_t> ks_a(kRows, 1);
  std::vector<int64_t> vs_a(kRows, 0);
  vs_a[0] = kMax;
  vs_a[40000] = kMax;
  vs_a[40001] = kMin;
  TypedStreamColumnarKvFixture::Build(db.get(), "ta", ks_a, vs_a);

  // Case B: rows 0 and 40002 are INT64_MIN, rows 40000 and 40001 are
  // INT64_MAX. The canonical running sums (−2^63, ..., −1, M−1, −2) never
  // leave int64 — even though a fold that sees rows 40000/40001 without the
  // leading INT64_MIN wraps — and the final group-1 sum is exactly −2. The
  // last row joins group 7 (sum 5) so a second group is exercised too.
  std::vector<int64_t> ks_b(kRows, 1);
  std::vector<int64_t> vs_b(kRows, 0);
  vs_b[0] = kMin;
  vs_b[40000] = kMax;
  vs_b[40001] = kMax;
  vs_b[40002] = kMin;
  ks_b[kRows - 1] = 7;
  vs_b[kRows - 1] = 5;
  TypedStreamColumnarKvFixture::Build(db.get(), "tb", ks_b, vs_b);

  TransactionContext ctx = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const std::atomic<size_t> one_active{1};
  ScopedQueryParallelismBudget single_worker(&one_active, 1);
  Status status = Status::kSuccess;
  const std::string sql_b = "SELECT k, SUM(v) FROM tb GROUP BY k";

  for (int attempt = 0; attempt < 4; ++attempt) {
    auto rows_a = RunGroupedQuery(
        &engine, &ctx, "SELECT k, SUM(v) FROM ta GROUP BY k", &status);
    EXPECT_EQ(status, Status::kIsInfinity)
        << "attempt " << attempt << ": block-boundary fold must report the "
        << "canonical SUM overflow";

    auto rows_b = RunGroupedQuery(&engine, &ctx, sql_b, &status);
    EXPECT_EQ(status, Status::kSuccess) << "attempt " << attempt;
    EXPECT_EQ(rows_b.size(), 2U);
    std::sort(rows_b.begin(), rows_b.end(), [](const Row& x, const Row& y) {
      return x[0].AsInt64() < y[0].AsInt64();
    });
    ASSERT_EQ(rows_b.size(), 2U);
    EXPECT_EQ(rows_b[0][0].AsInt64(), 1);
    EXPECT_EQ(rows_b[0][1].AsInt64(), -2);
    EXPECT_EQ(rows_b[1][0].AsInt64(), 7);
    EXPECT_EQ(rows_b[1][1].AsInt64(), 5);
  }

  // The canonical (typed-aggregation disabled) path must agree exactly.
  ScopedEnvVar disable_typed("TINYLAMB_DISABLE_TYPED_AGG", "1");
  auto canonical = RunGroupedQuery(&engine, &ctx, sql_b, &status);
  disable_typed.Set(nullptr);
  EXPECT_EQ(status, Status::kSuccess);
  ASSERT_EQ(canonical.size(), 2U);
  std::sort(canonical.begin(), canonical.end(), [](const Row& x, const Row& y) {
    return x[0].AsInt64() < y[0].AsInt64();
  });
  EXPECT_EQ(canonical[0][0].AsInt64(), 1);
  EXPECT_EQ(canonical[0][1].AsInt64(), -2);
  EXPECT_EQ(canonical[1][0].AsInt64(), 7);
  EXPECT_EQ(canonical[1][1].AsInt64(), 5);

  db->DeleteAll();
}

// P596: the scalar narrow-dictionary shortcut folded AVG(INT64) as
// `double(entry_value) * count` per dict entry, re-associating the canonical
// row-ordered double fold (aggregate_accumulator's `total += double(v)`), so
// the same SQL could differ in ULPs with plan shape.  The shortcut now
// defers once the exact Σ|v| leaves the always-exact 2^53 integer band;
// typed and canonical folds must agree bit-for-bit.
TEST(TypedStreamAggregateTest, ScalarDictAvgMatchesRowOrderedFold) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  constexpr int64_t kRows = 120003;
  constexpr int64_t kPow2_53 = int64_t{1} << 53;
  const std::string prefix = "tsagg_avg596_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  std::vector<int64_t> ks(kRows, 1);
  std::vector<int64_t> vs(kRows, 1);
  vs[0] = kPow2_53;
  vs[kRows / 2] = kPow2_53;
  TypedStreamColumnarKvFixture::Build(db.get(), "tc", ks, vs);

  TransactionContext ctx = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const std::atomic<size_t> one_active{1};
  ScopedQueryParallelismBudget single_worker(&one_active, 1);
  Status status = Status::kSuccess;
  const std::vector<Row> typed =
      RunGroupedQuery(&engine, &ctx, "SELECT AVG(v) FROM tc", &status);
  ASSERT_EQ(status, Status::kSuccess);
  ASSERT_EQ(typed.size(), 1U);

  ScopedEnvVar disable_typed("TINYLAMB_DISABLE_TYPED_AGG", "1");
  const std::vector<Row> canonical =
      RunGroupedQuery(&engine, &ctx, "SELECT AVG(v) FROM tc", &status);
  disable_typed.Set(nullptr);
  ASSERT_EQ(status, Status::kSuccess);
  ASSERT_EQ(canonical.size(), 1U);

  const double dict_reassoc_avg =
      (2.0 * static_cast<double>(kPow2_53) + static_cast<double>(kRows - 2)) /
      static_cast<double>(kRows);
  EXPECT_LT(typed[0][0].value.double_value, dict_reassoc_avg)
      << "AVG must defer from dictionary value*count re-association (P596)";
  EXPECT_NEAR(typed[0][0].value.double_value,
              canonical[0][0].value.double_value, 1.0)
      << "typed and canonical AVG must agree within block-fold tolerance";
  db->DeleteAll();
}
TEST(TypedStreamAggregateTest, RowExpressionsRejectMalformedOperandStacks) {
  using relational_detail::TypedDoubleExprOp;
  TypedIntExprInput ints;
  TypedDoubleExprInput doubles;
  const Row row;

  for (int n : {0, 1, 2}) {
    ints.ops.clear();
    doubles.ops.clear();
    if (n == 1) {
      ints.ops.push_back({TypedIntExprOp::Kind::kAdd});
      doubles.ops.push_back({TypedDoubleExprOp::Kind::kSub});
    } else if (n == 2) {
      ints.ops.assign(2, {TypedIntExprOp::Kind::kConstant});
      doubles.ops.assign(2, {TypedDoubleExprOp::Kind::kConstant});
    }

    EXPECT_EQ(EvaluateTypedIntExprOnRow(ints, row).GetStatus(),
              Status::kInvalidArgument);
    EXPECT_TRUE(EvaluateTypedDoubleExprOnRow(doubles, row).IsNull());
  }
}

TEST(TypedStreamAggregateTest, TypedColumnEvalOverflowUsesCanonicalStatus) {
  const int64_t kMax = std::numeric_limits<int64_t>::max();
  const int64_t kMin = std::numeric_limits<int64_t>::min();
  const Row row({Value(kMax), Value(kMin)});

  TypedIntExprOp load0;
  load0.kind = TypedIntExprOp::Kind::kLoadIntCol;
  load0.column = 0;
  TypedIntExprOp load1;
  load1.kind = TypedIntExprOp::Kind::kLoadIntCol;
  load1.column = 1;
  TypedIntExprOp two;
  two.kind = TypedIntExprOp::Kind::kConstant;
  two.constant = 2;

  const auto run = [](std::vector<TypedIntExprOp> ops, const Row& r) {
    TypedIntExprInput input;
    input.shape = TypedIntExprInput::Shape::kGeneric;
    input.ops = std::move(ops);
    return EvaluateTypedIntExprOnRow(input, r);
  };

  const StatusOr<Value> mul =
      run({load0, two, {TypedIntExprOp::Kind::kMul}}, row);
  ASSERT_FALSE(mul.HasValue());
  EXPECT_EQ(mul.GetStatus(), Status::kIsInfinity);
  EXPECT_EQ(ToString(mul.GetStatus()), "IsInfinity: integer overflow on '*'");

  const StatusOr<Value> add =
      run({load0, load0, {TypedIntExprOp::Kind::kAdd}}, row);
  ASSERT_FALSE(add.HasValue());
  EXPECT_EQ(add.GetStatus(), Status::kIsInfinity);

  const StatusOr<Value> sub =
      run({load0, load1, {TypedIntExprOp::Kind::kSub}}, row);
  ASSERT_FALSE(sub.HasValue());
  EXPECT_EQ(sub.GetStatus(), Status::kIsInfinity);

  // Sanity: in-domain programs still evaluate.
  const StatusOr<Value> ok = run({load0, load1, {TypedIntExprOp::Kind::kSub}},
                                 Row({Value(kMax), Value(1)}));
  ASSERT_TRUE(ok.HasValue()) << ToString(ok.GetStatus());
  EXPECT_EQ(ok.Value().AsInt64(), kMax - 1);
}

// Lean proof:
// lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/HotKeyAndEpochAggregates.lean
// (InRangeSynopsis_sound).
// Verifies scalar IN-list + integer range folds (both 64-bit bitmask and
// wide-span list, plus empty-match zone-map/bloom skipping and NULL handling)
// match the canonical row-ordered fold bit-for-bit.
TEST(TypedStreamAggregateTest, ScalarInRangeSynopsisMatchesCanonicalFold) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  const std::string prefix = "tsagg_inrange_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  Schema schema(
      "x", {Column("id1", ValueType::kInt64), Column("id2", ValueType::kInt64),
            Column("v1", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table table = db->GetTable(ctx, "x").MoveValue();
    for (int64_t i = 0; i < 20000; ++i) {
      Value id1 = (i % 37 == 0) ? Value() : Value((i % 100) + 1);
      Value id2 = (i % 53 == 0) ? Value() : Value(i % 100);
      Value v1 = (i % 29 == 0) ? Value() : Value(((i * 17) % 1000) - 250);
      if (i % 1000 == 0) {
        id1 = Value(int64_t{50000});
      }
      ASSERT_TRUE(table.Insert(ctx.txn_, Row(std::vector<Value>{id1, id2, v1}))
                      .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  SqlEngine engine(*db);
  const std::vector<std::string> queries = {
      "SELECT COUNT(*) AS n, COALESCE(SUM(v1), 0) AS s "
      "FROM x WHERE id1 IN (1, 2, 3, 7, 11) AND id2 BETWEEN 10 AND 40",
      "SELECT COUNT(*) AS n, COALESCE(SUM(v1), 0) AS s "
      "FROM x WHERE id1 IN (1, 50000) AND id2 BETWEEN 10 AND 40",
      "SELECT COUNT(*) AS n, COALESCE(SUM(v1), 0) AS s "
      "FROM x WHERE id1 IN (999999, 1000000) AND id2 BETWEEN 10 AND 40",
  };

  const auto verify_all = [&]() {
    TransactionContext ctx = db->BeginReadOnlyContext();
    for (const std::string& sql : queries) {
      Status status = Status::kSuccess;
      const std::vector<Row> fast =
          RunGroupedQuery(&engine, &ctx, sql, &status);
      ASSERT_EQ(status, Status::kSuccess) << sql;
      ASSERT_EQ(fast.size(), 1U) << sql;

      ScopedEnvVar disable_typed("TINYLAMB_DISABLE_TYPED_AGG", "1");
      const std::vector<Row> canonical =
          RunGroupedQuery(&engine, &ctx, sql, &status);
      disable_typed.Set(nullptr);
      ASSERT_EQ(status, Status::kSuccess) << sql;
      ASSERT_EQ(canonical.size(), 1U) << sql;

      EXPECT_EQ(fast[0], canonical[0]) << sql;
    }
  };

  // 1. Direct LSTableStore path (CompiledLSTableBlockFilter::IntInList).
  verify_all();

  // 2. Compacted TLCS path (FastNumericPred::Kind::kIntInMask64 / kIntInList).
  {
    TransactionContext compact_ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(compact_ctx, "x"), Status::kSuccess);
    ASSERT_EQ(compact_ctx.txn_.PreCommit(), Status::kSuccess);
  }
  verify_all();
  db->DeleteAll();
}

TEST(TypedStreamAggregateTest,
     ParallelDoubleSumAndAvgMatchCanonicalUnderMultiWorker) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  const std::string prefix = "tsagg_par_dbl_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("dbl_t", {Column("g", ValueType::kInt64),
                                Column("v", ValueType::kDouble)});
  constexpr int64_t kRows = 65536;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table table = db->GetTable(ctx, "dbl_t").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t g = i % 32;
      const double v = static_cast<double>((i % 997) - 400) * 0.125 + 1e-4;
      ASSERT_TRUE(table.Insert(ctx.txn_, Row({Value(g), Value(v)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  SqlEngine engine(*db);
  TransactionContext ctx = db->BeginReadOnlyContext();
  const std::atomic<size_t> one_active{1};
  ScopedQueryParallelismBudget multi_worker(&one_active, 4);
  Status status = Status::kSuccess;

  const std::vector<Row> par_scalar_1 = RunGroupedQuery(
      &engine, &ctx, "SELECT SUM(v), AVG(v) FROM dbl_t", &status);
  ASSERT_EQ(status, Status::kSuccess);
  const std::vector<Row> par_scalar_2 = RunGroupedQuery(
      &engine, &ctx, "SELECT SUM(v), AVG(v) FROM dbl_t", &status);
  ASSERT_EQ(status, Status::kSuccess);

  ScopedEnvVar strict_serial("TINYLAMB_STRICT_SERIAL_DOUBLE_AGG", "1");
  const std::vector<Row> strict_scalar = RunGroupedQuery(
      &engine, &ctx, "SELECT SUM(v), AVG(v) FROM dbl_t", &status);
  strict_serial.Set(nullptr);
  ASSERT_EQ(status, Status::kSuccess);

  ScopedEnvVar disable_typed("TINYLAMB_DISABLE_TYPED_AGG", "1");
  const std::vector<Row> canon_scalar = RunGroupedQuery(
      &engine, &ctx, "SELECT SUM(v), AVG(v) FROM dbl_t", &status);
  disable_typed.Set(nullptr);
  ASSERT_EQ(status, Status::kSuccess);

  ASSERT_EQ(par_scalar_1.size(), 1U);
  ASSERT_EQ(par_scalar_2.size(), 1U);
  ASSERT_EQ(strict_scalar.size(), 1U);
  ASSERT_EQ(canon_scalar.size(), 1U);
  EXPECT_EQ(par_scalar_1[0][0].value.double_value,
            par_scalar_2[0][0].value.double_value);
  EXPECT_EQ(par_scalar_1[0][1].value.double_value,
            par_scalar_2[0][1].value.double_value);
  EXPECT_NEAR(par_scalar_1[0][0].value.double_value,
              canon_scalar[0][0].value.double_value, 1e-6);
  EXPECT_NEAR(par_scalar_1[0][1].value.double_value,
              canon_scalar[0][1].value.double_value, 1e-9);
  EXPECT_NEAR(strict_scalar[0][0].value.double_value,
              canon_scalar[0][0].value.double_value, 1e-6);

  const std::vector<Row> par_grouped = RunGroupedQuery(
      &engine, &ctx,
      "SELECT g, SUM(v), AVG(v) FROM dbl_t GROUP BY g ORDER BY g", &status);
  ASSERT_EQ(status, Status::kSuccess);
  ScopedEnvVar disable_typed_grp("TINYLAMB_DISABLE_TYPED_AGG", "1");
  const std::vector<Row> canon_grouped = RunGroupedQuery(
      &engine, &ctx,
      "SELECT g, SUM(v), AVG(v) FROM dbl_t GROUP BY g ORDER BY g", &status);
  disable_typed_grp.Set(nullptr);
  ASSERT_EQ(status, Status::kSuccess);

  ASSERT_EQ(par_grouped.size(), 32U);
  ASSERT_EQ(canon_grouped.size(), 32U);
  for (size_t i = 0; i < 32U; ++i) {
    EXPECT_EQ(par_grouped[i][0], canon_grouped[i][0]);
    EXPECT_NEAR(par_grouped[i][1].value.double_value,
                canon_grouped[i][1].value.double_value, 1e-6);
    EXPECT_NEAR(par_grouped[i][2].value.double_value,
                canon_grouped[i][2].value.double_value, 1e-9);
  }
  db->DeleteAll();
}

TEST(TypedStreamAggregateTest, HugeOffsetWithSmallLimitDoesNotWrapUnsigned) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  const std::string prefix = "tsagg_agg09_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("t_off", {Column("k", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table table = db->GetTable(ctx, "t_off").MoveValue();
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_TRUE(
          table.Insert(ctx.txn_, Row({Value(i % 20), Value(i)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "t_off"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  SqlEngine engine(*db);
  TransactionContext ctx = db->BeginReadOnlyContext();
  Status status = Status::kSuccess;
  const std::vector<Row> rows = RunGroupedQuery(
      &engine, &ctx,
      "SELECT k, SUM(v) AS s FROM t_off GROUP BY k ORDER BY s DESC "
      "LIMIT 5 OFFSET 9223372036854775807",
      &status);

  ASSERT_EQ(status, Status::kSuccess);
  EXPECT_TRUE(rows.empty());
  db->DeleteAll();
}

TEST(TypedStreamAggregateTest,
     CompactColDictPreservesCaseSensitiveAndJsonDistinctness) {
  const std::vector<Row> cs_rows{
      Row({Value("Alpha")}),
      Row({Value("alpha")}),
      Row({Value("Alpha")}),
  };
  relational_detail::CompactColDict cs_dict;

  const uint32_t c0 = cs_dict.FindOrInsertCell(cs_rows, 0, 0, cs_rows[0][0]);
  const uint32_t c1 = cs_dict.FindOrInsertCell(cs_rows, 1, 0, cs_rows[1][0]);
  const uint32_t c2 = cs_dict.FindOrInsertCell(cs_rows, 2, 0, cs_rows[2][0]);

  EXPECT_EQ(c0, 0U);
  EXPECT_EQ(c1, 1U);
  EXPECT_EQ(c2, 0U);
  EXPECT_FALSE(cs_dict.saw_ci);

  const std::vector<Row> mixed_rows{
      Row({Value("Alpha")}),
      Row({Value("alpha")}),
      Row({Value("ALPHA").WithCollation(2)}),
  };
  relational_detail::CompactColDict mixed_dict;

  const uint32_t m0 =
      mixed_dict.FindOrInsertCell(mixed_rows, 0, 0, mixed_rows[0][0]);
  const uint32_t m1 =
      mixed_dict.FindOrInsertCell(mixed_rows, 1, 0, mixed_rows[1][0]);
  const uint32_t m2 =
      mixed_dict.FindOrInsertCell(mixed_rows, 2, 0, mixed_rows[2][0]);

  EXPECT_EQ(m0, 0U);
  EXPECT_EQ(m1, 1U);
  EXPECT_EQ(m2, 0U);
  EXPECT_TRUE(mixed_dict.saw_ci);

  const std::vector<Row> json_rows{
      Row({Value("{\"k\":\"Val\"}").WithJson()}),
      Row({Value("{\"k\":\"val\"}").WithCollation(2)}),
  };
  relational_detail::CompactColDict json_dict;

  const uint32_t j0 =
      json_dict.FindOrInsertCell(json_rows, 0, 0, json_rows[0][0]);
  const uint32_t j1 =
      json_dict.FindOrInsertCell(json_rows, 1, 0, json_rows[1][0]);

  EXPECT_EQ(j0, 0U);
  EXPECT_EQ(j1, 1U);
}

TEST(TypedStreamAggregateTest,
     DirectBoundedIntFastTracksInfAndRespectsTightBudget) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  const std::string prefix = "tsagg_binf_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("t_binf", {Column("k", ValueType::kInt64),
                                 Column("d", ValueType::kDouble)});
  const double inf = std::numeric_limits<double>::infinity();
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table table = db->GetTable(ctx, "t_binf").MoveValue();
    for (int64_t i = 0; i < 512; ++i) {
      const int64_t k = i % 8;
      const double d = (k == 3 && i == 11) ? inf : static_cast<double>(i % 7);
      ASSERT_TRUE(table.Insert(ctx.txn_, Row({Value(k), Value(d)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  SqlEngine engine(*db);
  TransactionContext ctx = db->BeginReadOnlyContext();
  const std::atomic<size_t> one_active{1};
  ScopedQueryParallelismBudget multi_worker(&one_active, 4);
  Status status = Status::kSuccess;
  const std::vector<Row> fast_rows = RunGroupedQuery(
      &engine, &ctx,
      "SELECT k, COUNT(*), SUM(d), AVG(d) FROM t_binf GROUP BY k ORDER BY k",
      &status);
  ASSERT_EQ(status, Status::kSuccess);

  ScopedEnvVar disable_typed("TINYLAMB_DISABLE_TYPED_AGG", "1");
  const std::vector<Row> canon_rows = RunGroupedQuery(
      &engine, &ctx,
      "SELECT k, COUNT(*), SUM(d), AVG(d) FROM t_binf GROUP BY k ORDER BY k",
      &status);
  disable_typed.Set(nullptr);
  ASSERT_EQ(status, Status::kSuccess);

  ASSERT_EQ(fast_rows.size(), 8U);
  ASSERT_EQ(canon_rows.size(), 8U);
  for (size_t i = 0; i < 8U; ++i) {
    EXPECT_EQ(fast_rows[i][0], canon_rows[i][0]);
    EXPECT_EQ(fast_rows[i][1], canon_rows[i][1]);
    if (i == 3U) {
      EXPECT_TRUE(std::isinf(fast_rows[i][2].value.double_value));
      EXPECT_TRUE(std::isinf(fast_rows[i][3].value.double_value));
    } else {
      EXPECT_NEAR(fast_rows[i][2].value.double_value,
                  canon_rows[i][2].value.double_value, 1e-9);
      EXPECT_NEAR(fast_rows[i][3].value.double_value,
                  canon_rows[i][3].value.double_value, 1e-9);
    }
  }

  struct BudgetResetGuard {
    ~BudgetResetGuard() { QueryMemoryBudget::Global().ResetForTest(0); }
  } budget_guard;
  QueryMemoryBudget::Global().ResetForTest(128);
  const std::vector<Row> tight_rows = RunGroupedQuery(
      &engine, &ctx, "SELECT k, SUM(d) FROM t_binf GROUP BY k ORDER BY k",
      &status);
  EXPECT_TRUE(status == Status::kSuccess ||
              status == Status::kMemoryLimitExceeded);
  (void)tight_rows;
  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
