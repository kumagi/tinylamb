/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/fused_grouped_join.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/fused_compact_radix.hpp"
#include "executor/detail/fused_group_probe.hpp"
#include "executor/detail/fused_grouped_join_internal.hpp"
#include "executor/detail/grouped_output_sink.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/typed_stream_aggregate.hpp"
#include "executor/query_memory.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/unary_expression.hpp"
#include "table/lstable_bridge.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

using relational_detail::AddJoinKeyBias;
using relational_detail::ClassifyProgram;
using relational_detail::CollectLoadCells;
using relational_detail::CompositeIntJoinKey;
using relational_detail::CompositeIntKey;
using relational_detail::CompositeIntKeyHash;
using relational_detail::EncodeCompositeIntKey;
using relational_detail::EvaluateProgramValue;
using relational_detail::FlatJoinBuckets;
using relational_detail::ProgramShape;

Column JoinColumn(const char* table, const char* name, ValueType type) {
  return Column(ColumnName(table, name), type);
}

Expression JoinCell(const char* table, const char* name) {
  return ColumnValueExp(ColumnName(table, name));
}

void MakeJoinInputColumnar(relational_detail::Relation* input) {
  auto columnar =
      relational_detail::BuildColumnarTableFromRows(input->schema, input->rows);
  ASSERT_TRUE(columnar.HasValue()) << columnar.GetStatus();
  input->rows.clear();
  input->SetColumnarTable(columnar.MoveValue(), true);
}

class StreamGroupedJoinTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    ASSERT_NO_FATAL_FAILURE(CreateTables());
    if (GetParam()) {
      auto context = database_->BeginContext();
      ASSERT_SUCCESS(database_->CompactTableToTlcs(context, "f"));
      ASSERT_SUCCESS(database_->CompactTableToTlcs(context, "d"));
      ASSERT_SUCCESS(context.PreCommit());
    }
  }

  void TearDown() override {
    if (database_) {
      database_->DeleteAll();
    }
  }

  void CreateTables() {
    auto database = Database::Create("stream-grouped-join-" + RandomString());
    ASSERT_TRUE(database.HasValue()) << database.GetStatus();
    database_ = database.MoveValue();
    auto context = database_->BeginContext();
    auto facts = database_->CreateTable(context, fact_schema_);
    auto dimensions = database_->CreateTable(context, dimension_schema_);
    ASSERT_TRUE(facts.HasValue()) << facts.GetStatus();
    ASSERT_TRUE(dimensions.HasValue()) << dimensions.GetStatus();
    int64_t id = 0;
    for (auto row :
         std::vector<Row>{Row({Value(1), Value(4), Value("abc-tail")}),
                          Row({Value(1), Value(7), Value("abc")}),
                          Row({Value(1), Value(), Value("tail-abc")}),
                          Row({Value(2), Value(-5), Value("abc-middle-tail")}),
                          Row({Value(2), Value(2), Value()}),
                          Row({Value(3), Value(), Value("abc-tail")}),
                          Row({Value(9), Value(100), Value("abc-tail")}),
                          Row({Value(9), Value(100), Value("other")}),
                          Row({Value(), Value(100), Value("abc-tail")})}) {
      row.values_.emplace_back(++id);
      row.values_.emplace_back(static_cast<double>(id) * 2.0);
      row.values_.push_back(id % 3 == 0 ? Value() : Value(1.0));
      ASSERT_SUCCESS(facts.Value().Insert(context.txn_, row).GetStatus());
    }
    for (const auto& row :
         std::vector<Row>{Row({Value(1), Value(10), Value(3)}),
                          Row({Value(2), Value(10), Value(5)}),
                          Row({Value(3), Value(20), Value()}),
                          Row({Value(4), Value(30), Value(9)})}) {
      ASSERT_SUCCESS(dimensions.Value().Insert(context.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(context.PreCommit());
  }

  static SelectStatement JoinStatement(JoinType kind) {
    SelectStatement statement;
    const auto equality = BinaryExpressionExp(
        ColumnValueExp(ColumnName("f", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("d", "k")));
    if (kind == JoinType::kLeft) {
      statement.SetSources({SelectSource("d", "d"),
                            SelectSource("f", "f", nullptr, kind, equality)});
    } else {
      statement.SetSources({SelectSource("f", "f"),
                            SelectSource("d", "d", nullptr, kind, equality)});
    }
    return statement;
  }

  std::vector<relational_detail::Relation> InputSchemas(JoinType kind) {
    std::vector<relational_detail::Relation> inputs(2);
    inputs[0].schema =
        kind == JoinType::kLeft ? dimension_schema_ : fact_schema_;
    inputs[1].schema =
        kind == JoinType::kLeft ? fact_schema_ : dimension_schema_;
    return inputs;
  }

  std::unique_ptr<Database> database_;
  const Schema fact_schema_{
      "f",
      {Column(ColumnName("f", "k"), ValueType::kInt64),
       Column(ColumnName("f", "v"), ValueType::kInt64),
       Column(ColumnName("f", "label"), ValueType::kVarChar),
       Column(ColumnName("f", "id"), ValueType::kInt64),
       Column(ColumnName("f", "price"), ValueType::kDouble),
       Column(ColumnName("f", "fee"), ValueType::kDouble)},
      3};
  const Schema dimension_schema_{
      "d",
      {Column(ColumnName("d", "k"), ValueType::kInt64),
       Column(ColumnName("d", "bucket"), ValueType::kInt64),
       Column(ColumnName("d", "weight"), ValueType::kInt64)}};
};

TEST_P(StreamGroupedJoinTest, DeclinesRowExpansionBeyondQueryBudget) {
  auto context = database_->BeginReadOnlyContext();
  auto& budget = QueryMemoryBudget::Global();
  const size_t limit = budget.Limit();
  const ScopeExit restore([&] { budget.ResetForTest(limit); });
  budget.ResetForTest(1 << 20);
  for (const size_t count : {1024U, 64U}) {
    SCOPED_TRACE(count);
    auto inputs = InputSchemas(JoinType::kInner);
    inputs[1].schema =
        Schema("d", {JoinColumn("d", "k", ValueType::kInt64),
                     JoinColumn("d", "bucket", ValueType::kInt64),
                     JoinColumn("d", "weight", ValueType::kInt64),
                     JoinColumn("d", "label", ValueType::kVarChar)});
    inputs[0].rows.emplace_back(std::vector<Value>{
        Value(1), Value(2), Value("x"), Value(3), Value(4.0), Value(5.0)});
    for (int64_t i = 0; std::cmp_less(i, count); ++i) {
      inputs[1].rows.emplace_back(
          std::vector<Value>{Value(i), Value(i), Value(7),
                             Value(std::string(count == 64 ? 2048 : 0, 'x'))});
    }
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&inputs[1]));
    // Leave the same soft-budget grant for the expansion in both cases. The
    // narrow input exceeds it in row objects alone, the shorter one in text
    // copies.
    constexpr size_t grant = 128 << 10;
    const size_t soft_limit = (budget.Limit() / 5) * 4;
    ASSERT_GT(soft_limit, budget.Used() + grant);
    const size_t pressure_bytes = soft_limit - budget.Used() - grant;
    QueryMemoryCharge pressure(pressure_bytes);
    ASSERT_EQ(pressure.Bytes(), pressure_bytes);
    // Keep the outer join off the collapsed columnar-probe path so the budget
    // gate exercises TryFusedGroupedJoin's columnar-to-row expansion.
    ScopedEnvVar disable_collapsed("TINYLAMB_DISABLE_COLLAPSED_RIGHT_JOIN",
                                   "1");
    auto statement = JoinStatement(JoinType::kInner);
    const auto key = JoinCell("d", "bucket");
    const auto sum =
        AggregateExpressionExp(AggregationType::kSum, JoinCell("d", "weight"));
    statement.SetSelectList({{"bucket", key}, {"total", sum}});
    statement.SetGroupBy({key});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    const auto equality = statement.Sources()[1].join_condition;
    const size_t before = budget.Used();

    auto result = relational_detail::TryFusedGroupedJoin(
        context, inputs[0], inputs[1], {equality}, JoinType::kInner, nullptr,
        {}, &fusion);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    EXPECT_FALSE(result.Value().has_value());
    EXPECT_EQ(budget.Used(), before);
    EXPECT_TRUE(inputs[1].HasColumnarOnly());
    EXPECT_EQ(inputs[1].TotalRows(), count);
  }
}

TEST_P(StreamGroupedJoinTest, SpilledProbeDeclinesBeforeRetainingAllGroups) {
  auto context = database_->BeginReadOnlyContext();
  auto& budget = QueryMemoryBudget::Global();
  const size_t limit = budget.Limit();
  const ScopeExit restore([&] { budget.ResetForTest(limit); });
  budget.ResetForTest(128 << 10);
  auto inputs = InputSchemas(JoinType::kInner);
  auto& left = inputs[0];
  left.EnsureSpill();
  for (int64_t i = 0; i < 1024; ++i) {
    left.AddRow(Row(
        {Value(1), Value(i), Value("x"), Value(i), Value(4.0), Value(5.0)}));
  }
  ASSERT_SUCCESS(left.FinishSpill());
  ASSERT_TRUE(left.HasSpill());
  inputs[1].rows.emplace_back(std::vector<Value>{Value(1), Value(2), Value(7)});
  auto statement = JoinStatement(JoinType::kInner);
  const auto key = JoinCell("f", "v");
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, JoinCell("d", "weight"));
  statement.SetSelectList({{"v", key}, {"total", sum}});
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto equality = statement.Sources()[1].join_condition;
  const size_t before = budget.Used();

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, inputs[1], {equality}, JoinType::kInner, nullptr, {},
      &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  EXPECT_FALSE(result.Value().has_value());
  EXPECT_EQ(budget.Used(), before);
  int64_t seen = 0;
  ASSERT_SUCCESS(left.ForEachRow([&](const Row& row) {
    EXPECT_EQ(row[1], Value(seen));
    ++seen;
  }));
  EXPECT_EQ(seen, 1024);
}

TEST(FusedGroupedJoinTest, FullInt64DomainUsesSparseLookupForCountAndSum) {
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "g", ValueType::kInt64)});
  right.schema = Schema("d", {JoinColumn("d", "k", ValueType::kInt64),
                              JoinColumn("d", "v", ValueType::kInt64)});
  for (int64_t k : {std::numeric_limits<int64_t>::min(),
                    std::numeric_limits<int64_t>::max()}) {
    left.rows.emplace_back(std::vector<Value>{Value(k), Value(7)});
    right.rows.emplace_back(std::vector<Value>{Value(k), Value(3)});
  }
  auto database = Database::Create("join-extremes-" + RandomString());
  ASSERT_TRUE(database.HasValue()) << database.GetStatus();
  auto context = database.Value()->BeginReadOnlyContext();
  const auto equality = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("d", "k"));
  const auto group = JoinCell("p", "g");
  for (bool count : {true, false}) {
    const auto measure =
        count
            ? AggregateExpressionExp(AggregationType::kCount, nullptr)
            : AggregateExpressionExp(AggregationType::kSum, JoinCell("d", "v"));
    SelectStatement statement({{"g", group}, {"m", measure}}, {"p", "d"},
                              nullptr);
    statement.SetGroupBy({group});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, {equality}, JoinType::kInner, nullptr, {},
        &fusion);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& relation = result.Value();
    if (!relation.has_value()) {
      FAIL() << "Grouped join did not fuse";
    }
    ASSERT_SUCCESS(relation->EnsureRowsMaterialized());
    EXPECT_EQ(relation->rows,
              std::vector<Row>{Row({Value(7), Value(count ? 2 : 6)})});
  }
}

TEST_P(StreamGroupedJoinTest, SignedProbeSumAndNullCounts) {
  auto statement = JoinStatement(JoinType::kInner);
  const auto key = ColumnValueExp(ColumnName("d", "bucket"));
  const auto value = ColumnValueExp(ColumnName("f", "v"));
  statement.SetSelectList({
      {"bucket", key},
      {"total", AggregateExpressionExp(AggregationType::kSum, value)},
      {"present", AggregateExpressionExp(AggregationType::kCount, value)},
      {"matches", AggregateExpressionExp(AggregationType::kCount, nullptr)},
  });
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  auto context = database_->BeginReadOnlyContext();
  const auto schemas = InputSchemas(JoinType::kInner);

  auto result = relational_detail::TryStreamGroupedBaseJoin(
      context, statement, nullptr, {}, {{0, 1}, {0, 1}}, schemas, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_TRUE(fusion.fired);
  auto& rows = result_opt->rows;
  std::ranges::sort(rows, {}, [](const Row& row) { return row[0].AsInt64(); });
  EXPECT_EQ(rows,
            (std::vector<Row>{Row({Value(10), Value(8), Value(4), Value(5)}),
                              Row({Value(20), Value(), Value(0), Value(1)})}));
}

TEST_P(StreamGroupedJoinTest, DuplicateDenseBuildDefersPairEnumeration) {
  auto writer = database_->BeginContext();
  auto facts = database_->GetTable(writer, "f");
  auto dims = database_->GetTable(writer, "d");
  ASSERT_TRUE(facts.HasValue());
  ASSERT_TRUE(dims.HasValue());
  for (int64_t i = 0; i < 1100; ++i) {
    ASSERT_SUCCESS(
        facts.Value()
            .Insert(writer.txn_, Row({Value(1), Value(i), Value(),
                                      Value(i + 100), Value(), Value()}))
            .GetStatus());
  }
  for (int i = 0; i < 128; ++i) {
    ASSERT_SUCCESS(
        dims.Value()
            .Insert(writer.txn_, Row({Value(1), Value(i % 4), Value(i)}))
            .GetStatus());
  }
  ASSERT_SUCCESS(database_->RefreshStatistics(writer, "f"));
  ASSERT_SUCCESS(database_->RefreshStatistics(writer, "d"));
  ASSERT_SUCCESS(writer.PreCommit());
  auto statement = JoinStatement(JoinType::kInner);
  const auto key = JoinCell("d", "bucket");
  statement.SetSelectList(
      {{"g", key},
       {"total",
        AggregateExpressionExp(AggregationType::kSum, JoinCell("f", "v"))}});
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  auto context = database_->BeginReadOnlyContext();

  auto result = relational_detail::TryStreamGroupedBaseJoin(
      context, statement, nullptr, {}, {{0, 1}, {0, 1}},
      InputSchemas(JoinType::kInner), &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  EXPECT_FALSE(result.Value().has_value());
  EXPECT_FALSE(fusion.fired);
}

TEST_P(StreamGroupedJoinTest, LeftJoinCountsPreserveUnmatchedBuildGroups) {
  auto statement = JoinStatement(JoinType::kLeft);
  const auto key = ColumnValueExp(ColumnName("d", "k"));
  const auto value = ColumnValueExp(ColumnName("f", "v"));
  statement.SetSelectList({
      {"key", key},
      {"present", AggregateExpressionExp(AggregationType::kCount, value)},
  });
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  auto context = database_->BeginReadOnlyContext();
  const auto schemas = InputSchemas(JoinType::kLeft);

  auto result = relational_detail::TryStreamGroupedBaseJoin(
      context, statement, nullptr, {}, {{0}, {0, 1}}, schemas, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_TRUE(fusion.fired);
  auto& rows = result_opt->rows;
  std::ranges::sort(rows, {}, [](const Row& row) { return row[0].AsInt64(); });
  EXPECT_EQ(rows, (std::vector<Row>{
                      Row({Value(1), Value(2)}), Row({Value(2), Value(2)}),
                      Row({Value(3), Value(0)}), Row({Value(4), Value(0)})}));
}

TEST_P(StreamGroupedJoinTest, ProbeLikeAndBuildFilterPrecedeFrequencyFold) {
  auto statement = JoinStatement(JoinType::kInner);
  const auto key = ColumnValueExp(ColumnName("d", "bucket"));
  const auto weight = ColumnValueExp(ColumnName("d", "weight"));
  const auto like = BinaryExpressionExp(
      ColumnValueExp(ColumnName("f", "label")), BinaryOperation::kLike,
      ConstantValueExp(Value("%abc%tail%")));
  const auto weight_filter = BinaryExpressionExp(
      weight, BinaryOperation::kGreaterThan, ConstantValueExp(Value(3)));
  statement.SetWhereClause(
      BinaryExpressionExp(like, BinaryOperation::kAnd, weight_filter));
  statement.SetSelectList({
      {"bucket", key},
      {"weight", AggregateExpressionExp(AggregationType::kSum, weight)},
      {"matches", AggregateExpressionExp(AggregationType::kCount, nullptr)},
  });
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  auto context = database_->BeginReadOnlyContext();
  const auto schemas = InputSchemas(JoinType::kInner);

  auto result = relational_detail::TryStreamGroupedBaseJoin(
      context, statement, nullptr, {}, {{0, 2}, {0, 1, 2}}, schemas, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_TRUE(fusion.fired);
  EXPECT_EQ(result_opt->rows,
            (std::vector<Row>{Row({Value(10), Value(5), Value(1)})}));
}

TEST_P(StreamGroupedJoinTest, ProbeRangeCountsOnlyMatchingNonNullKeys) {
  auto statement = JoinStatement(JoinType::kInner);
  const auto key = ColumnValueExp(ColumnName("d", "k"));
  const auto value = ColumnValueExp(ColumnName("f", "v"));
  const auto low = BinaryExpressionExp(
      value, BinaryOperation::kGreaterThanEquals, ConstantValueExp(Value(2)));
  const auto high = BinaryExpressionExp(value, BinaryOperation::kLessThan,
                                        ConstantValueExp(Value(7)));
  statement.SetWhereClause(
      BinaryExpressionExp(low, BinaryOperation::kAnd, high));
  statement.SetSelectList({
      {"key", key},
      {"matches", AggregateExpressionExp(AggregationType::kCount, nullptr)},
  });
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  auto context = database_->BeginReadOnlyContext();
  const auto schemas = InputSchemas(JoinType::kInner);

  auto result = relational_detail::TryStreamGroupedBaseJoin(
      context, statement, nullptr, {}, {{0, 1}, {0}}, schemas, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_TRUE(fusion.fired);
  EXPECT_EQ(result_opt->rows, (std::vector<Row>{Row({Value(1), Value(1)}),
                                                Row({Value(2), Value(1)})}));
}

TEST_P(StreamGroupedJoinTest,
       DeferredProbeFoldsDoubleArithmeticAfterFiltering) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 3, 4, 5};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  deferred.integer_peeks = {{3, BinaryOperation::kGreaterThan, 1}};
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(0), fact_schema_.GetColumn(1),
                   fact_schema_.GetColumn(3), fact_schema_.GetColumn(4),
                   fact_schema_.GetColumn(5)});
  right.schema = dimension_schema_;
  right.rows = {Row({Value(1), Value(10), Value(3)}),
                Row({Value(2), Value(10), Value(5)}),
                Row({Value(3), Value(20), Value()})};
  const auto group = ColumnValueExp(ColumnName("f", "v"));
  const auto difference = BinaryExpressionExp(
      ColumnValueExp(ColumnName("f", "price")), BinaryOperation::kSubtract,
      ColumnValueExp(ColumnName("f", "fee")));
  const auto half = BinaryExpressionExp(difference, BinaryOperation::kDivide,
                                        ConstantValueExp(Value(2.0)));
  const auto sum = AggregateExpressionExp(AggregationType::kSum, half);
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  auto statement = JoinStatement(JoinType::kInner);
  statement.SetSelectList({{"value", group}, {"total", sum}, {"n", count}});
  statement.SetGroupBy({group});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const std::vector<Expression> predicates{BinaryExpressionExp(
      ColumnValueExp(ColumnName("f", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("d", "k")))};
  const std::vector<Row> expected{Row({Value(7), Value(1.5), Value(1)}),
                                  Row({Value(), Value(), Value(2)}),
                                  Row({Value(-5), Value(3.5), Value(1)}),
                                  Row({Value(2), Value(4.5), Value(1)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, predicates, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, DeferredDistinctKeepsNullAndSignedKeyPairs) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(0), fact_schema_.GetColumn(1)});
  right.rows.emplace_back();
  const auto key = ColumnValueExp(ColumnName("f", "k"));
  const auto value = ColumnValueExp(ColumnName("f", "v"));
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.eligible = true;
  fusion.group_keys = {key, value};
  fusion.select_items = {key, value};
  fusion.select_names = {"k", "v"};
  fusion.columnar_output = true;
  const std::vector<Row> expected{
      Row({Value(1), Value(4)}),   Row({Value(1), Value(7)}),
      Row({Value(1), Value()}),    Row({Value(2), Value(-5)}),
      Row({Value(2), Value(2)}),   Row({Value(3), Value()}),
      Row({Value(9), Value(100)}), Row({Value(), Value(100)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_TRUE(result_opt->HasColumnarOnly());
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_EQ(result_opt->rows.size(), expected.size());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, DeferredBuildGroupsShareNullableDoubleMeasures) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 3, 4, 5};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(0), fact_schema_.GetColumn(3),
                   fact_schema_.GetColumn(4), fact_schema_.GetColumn(5)});
  right.schema = dimension_schema_;
  right.rows = {Row({Value(1), Value(10), Value(3)}),
                Row({Value(2), Value(10), Value(5)}),
                Row({Value(3), Value(20), Value()})};
  const auto key = ColumnValueExp(ColumnName("d", "bucket"));
  const auto price = ColumnValueExp(ColumnName("f", "price"));
  const auto fee = ColumnValueExp(ColumnName("f", "fee"));
  const auto compare = [](Expression a, BinaryOperation op, Expression b) {
    return BinaryExpressionExp(std::move(a), op, std::move(b));
  };
  const auto sum = [](Expression arg) {
    return AggregateExpressionExp(AggregationType::kSum, std::move(arg));
  };
  const auto condition =
      compare(ColumnValueExp(ColumnName("f", "id")),
              BinaryOperation::kGreaterThan, ConstantValueExp(Value(2)));
  const Expression conditional = std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{{condition, price}},
      ConstantValueExp(Value()));
  auto statement = JoinStatement(JoinType::kInner);
  statement.SetSelectList(
      {{"bucket", key},
       {"price", sum(price)},
       {"fee", sum(fee)},
       {"product", sum(compare(price, BinaryOperation::kMultiply, fee))},
       {"added", sum(compare(price, BinaryOperation::kAdd, fee))},
       {"subtracted", sum(compare(price, BinaryOperation::kSubtract, fee))},
       {"count", AggregateExpressionExp(AggregationType::kCount, fee)},
       {"conditional", sum(conditional)}});
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto equality = statement.Sources()[1].join_condition;
  const std::vector<Row> expected{
      Row({Value(10), Value(30.0), Value(4.0), Value(24.0), Value(28.0),
           Value(20.0), Value(4), Value(24.0)}),
      Row({Value(20), Value(12.0), Value(), Value(), Value(), Value(), Value(0),
           Value(12.0)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equality}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, DeferredDistinctFiltersGroupDomainAndJoinDomain) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 3};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  deferred.runtime_filter = {
      .group = RuntimeFilterBuilder::FromKeys({1, 3, 4, 6, 7, 9}),
      .column = 2,
      .extra = {
          {.group = RuntimeFilterBuilder::FromKeys({-5, 4, 100}), .column = 1},
          {.group = RuntimeFilterBuilder::FromKeys({1, 2, 3}), .column = 0}}};
  deferred.integer_peeks = {{3, BinaryOperation::kNotEquals, 3},
                            {3, BinaryOperation::kLessThanEquals, 9}};
  deferred.null_peeks = {{1, false}};
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(0), fact_schema_.GetColumn(1),
                   fact_schema_.GetColumn(3)});
  right.schema = Schema("d", {dimension_schema_.GetColumn(0)});
  right.rows = {Row({Value(1)}), Row({Value(2)}), Row({Value(4)})};
  const auto key = ColumnValueExp(ColumnName("f", "v"));
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.eligible = true;
  fusion.group_keys = {key};
  fusion.select_items = {key, ConstantValueExp(Value("present"))};
  fusion.select_names = {"value", "label"};
  const auto statement = JoinStatement(JoinType::kInner);
  const auto equality = statement.Sources()[1].join_condition;
  const std::vector<Row> expected{Row({Value(-5), Value("present")}),
                                  Row({Value(4), Value("present")})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equality}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, DeferredDistinctCombinesJoinAndRuntimeFilters) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 3};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  deferred.runtime_filter = {
      .group = RuntimeFilterBuilder::FromKeys({1, 3, 4, 6, 7, 9}),
      .column = 2,
      .extra = {{.group = RuntimeFilterBuilder::FromKeys({1, 2, 3, 9}),
                 .column = 0}}};
  deferred.integer_peeks = {{3, BinaryOperation::kGreaterThanEquals, 3}};
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(0), fact_schema_.GetColumn(1),
                   fact_schema_.GetColumn(3)});
  right.schema = Schema("d", {dimension_schema_.GetColumn(0)});
  right.rows = {Row({Value(1)}), Row({Value(2)}), Row({Value(3)}),
                Row({Value(4)})};
  const auto group = ColumnValueExp(ColumnName("f", "v"));
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.eligible = true;
  fusion.group_keys = {group};
  fusion.select_items = {group, ConstantValueExp(Value("eligible"))};
  fusion.select_names = {"v", "label"};
  fusion.columnar_output = true;
  const auto equality = BinaryExpressionExp(
      ColumnValueExp(ColumnName("f", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("d", "k")));
  const std::vector<Row> expected{Row({Value(-5), Value("eligible")}),
                                  Row({Value(), Value("eligible")})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equality}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_TRUE(result_opt->HasColumnarOnly());
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, DeferredPkPayloadsShareLookupAndSkipMissingKeys) {
  auto context = database_->BeginReadOnlyContext();
  const auto fact = context.GetTable("f");
  const auto lookup = context.GetTable("d");
  ASSERT_TRUE(fact.HasValue()) << fact.GetStatus();
  ASSERT_TRUE(lookup.HasValue()) << lookup.GetStatus();
  const auto lookup_store =
      GetOrBuildLSTableStore(context.txn_, *lookup.Value(), true);
  ASSERT_NE(lookup_store, nullptr);
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 4};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *fact.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  deferred.pk_lookups = {{.store = lookup_store,
                          .pk_col = 0,
                          .store_pk_col = 0,
                          .payload_col = 1,
                          .target_proj_col = 2,
                          .payload_type = ValueType::kInt64},
                         {.store = lookup_store,
                          .pk_col = 0,
                          .store_pk_col = 0,
                          .payload_col = 2,
                          .target_proj_col = 3,
                          .payload_type = ValueType::kInt64}};
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(0), fact_schema_.GetColumn(4),
                   Column(ColumnName("f", "bucket"), ValueType::kInt64),
                   Column(ColumnName("f", "weight"), ValueType::kInt64)});
  right.schema = Schema("d", {dimension_schema_.GetColumn(0)});
  right.rows = {Row({Value(1)}), Row({Value(2)}), Row({Value(3)}),
                Row({Value(9)})};
  const auto key = ColumnValueExp(ColumnName("f", "bucket"));
  const auto weight = ColumnValueExp(ColumnName("f", "weight"));
  const auto price = ColumnValueExp(ColumnName("f", "price"));
  SelectStatement statement = JoinStatement(JoinType::kInner);
  statement.SetSelectList(
      {{"bucket", key},
       {"price", AggregateExpressionExp(AggregationType::kSum, price)},
       {"weight", AggregateExpressionExp(AggregationType::kSum, weight)},
       {"known", AggregateExpressionExp(AggregationType::kCount, weight)}});
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  fusion.columnar_output = true;
  const std::vector<Row> expected{
      Row({Value(10), Value(30.0), Value(19), Value(5)}),
      Row({Value(20), Value(12.0), Value(), Value(0)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {statement.Sources()[1].join_condition},
      JoinType::kInner, nullptr, {}, &fusion, &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, DeferredDistinctPreservesPeersAcrossKeyLayouts) {
  constexpr int64_t kWide = int64_t{1} << 33;
  const Schema schema(
      "series",
      {Column("id", ValueType::kInt64), Column("value", ValueType::kInt64),
       Column("filter", ValueType::kInt64), Column("wide", ValueType::kInt64)});
  {
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    for (int64_t i = 0; i < 193; ++i) {
      const Value value = i % 5 == 0 ? Value() : Value((i % 5) - 3);
      const Value filter = i % 11 == 0 ? Value() : Value(i % 4);
      ASSERT_SUCCESS(table.Value()
                         .Insert(writer.txn_, Row({Value(i), value, filter,
                                                   Value((i % 4 - 1) * kWide)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  if (GetParam()) {
    auto compactor = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(compactor, "series"));
    ASSERT_SUCCESS(compactor.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("series");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2, 3};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  deferred.runtime_filter = {.group = RuntimeFilterBuilder::FromKeys({1, 2}),
                             .column = 2};
  relational_detail::Relation left, right;
  left.schema = schema;
  right.schema = Schema("singleton", {Column("flag", ValueType::kInt64)});
  right.rows = {Row({Value(42)})};
  const auto run = [&](const std::vector<std::string>& names) {
    relational_detail::GroupedJoinFusionSpec fusion;
    fusion.eligible = true;
    fusion.select_names = names;
    for (const auto& name : names) {
      fusion.group_keys.push_back(ColumnValueExp(name));
    }
    fusion.select_items = fusion.group_keys;
    fusion.columnar_output = true;
    return relational_detail::TryFusedGroupedJoin(context, left, right, {},
                                                  JoinType::kInner, nullptr, {},
                                                  &fusion, &deferred);
  };
  const std::vector<Row> dense_expected{Row({Value(-2)}), Row({Value(-1)}),
                                        Row({Value(0)}), Row({Value(1)}),
                                        Row({Value()})};
  const std::vector<Row> wide_expected{Row({Value(0)}), Row({Value(kWide)})};
  std::vector<Row> pair_expected;
  for (const Row& row : dense_expected) {
    for (int64_t filter : {1, 2}) {
      pair_expected.emplace_back(std::vector<Value>{row[0], Value(filter)});
    }
  }

  auto dense = run({"value"});
  auto wide = run({"wide"});
  auto pairs = run({"value", "filter"});

  for (auto [result, expected] :
       {std::pair{&dense, &dense_expected}, std::pair{&wide, &wide_expected},
        std::pair{&pairs,
                  static_cast<const std::vector<Row>*>(&pair_expected)}}) {
    ASSERT_TRUE(result->HasValue()) << result->GetStatus();
    auto& result_opt = result->Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    EXPECT_TRUE(result_opt->HasColumnarOnly());
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, *expected));
  }
}

TEST_P(StreamGroupedJoinTest, DeferredMonotonicGroupsApplyPostHaving) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {3, 4};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(3), fact_schema_.GetColumn(4)});
  right.schema = Schema("d", {dimension_schema_.GetColumn(0)});
  right.rows = {Row({Value(1)}), Row({Value(3)}), Row({Value(4)})};
  const auto key = ColumnValueExp(ColumnName("f", "id"));
  const auto sum = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("f", "price")));
  auto statement = JoinStatement(JoinType::kInner);
  statement.SetSelectList({{"id", key}, {"total", sum}});
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  fusion.post_having_active = true;
  fusion.post_having_op = BinaryOperation::kGreaterThan;
  fusion.post_having_constant_or_factor = 4.0;
  fusion.columnar_output = true;
  const std::vector<Expression> predicates{BinaryExpressionExp(
      key, BinaryOperation::kEquals, ColumnValueExp(ColumnName("d", "k")))};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, predicates, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  EXPECT_TRUE(fusion.post_having_applied);
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_EQ(result_opt->rows, (std::vector<Row>{Row({Value(3), Value(6.0)}),
                                                Row({Value(4), Value(8.0)})}));
}

INSTANTIATE_TEST_SUITE_P(Storage, StreamGroupedJoinTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& param_info) {
                           return param_info.param ? "Tlcs" : "Heap";
                         });

TEST_P(StreamGroupedJoinTest, CompositeKeysAndResidualPreserveBuildFanout) {
  constexpr int64_t kWideKey = int64_t{1} << 35;
  const auto col = [](const char* table, const char* name, ValueType type) {
    return Column(ColumnName(table, name), type);
  };
  relational_detail::Relation left, right;
  left.schema = Schema("p", {col("p", "key", ValueType::kInt64),
                             col("p", "tag", ValueType::kInt64),
                             col("p", "price", ValueType::kDouble),
                             col("p", "fee", ValueType::kDouble)});
  right.schema = Schema("b", {col("b", "key", ValueType::kInt64),
                              col("b", "tag", ValueType::kInt64),
                              col("b", "label", ValueType::kVarChar),
                              col("b", "cap", ValueType::kDouble)});
  left.rows = {Row({Value(5), Value(1), Value(4.0), Value(0.5)}),
               Row({Value(5), Value(1), Value(8.0), Value()}),
               Row({Value(5), Value(2), Value(9.0), Value(0.5)}),
               Row({Value(-6), Value(kWideKey), Value(6.0), Value(0.5)}),
               Row({Value(), Value(1), Value(1.0), Value(0.5)})};
  right.rows = {Row({Value(6), Value(1), Value("r"), Value(5.0)}),
                Row({Value(6), Value(1), Value("r"), Value(10.0)}),
                Row({Value(6), Value(2), Value("s"), Value(10.0)}),
                Row({Value(-5), Value(kWideKey), Value("r"), Value(10.0)})};
  if (GetParam()) {
    for (auto* input : {&left, &right}) {
      auto table = relational_detail::BuildColumnarTableFromRows(input->schema,
                                                                 input->rows);
      ASSERT_TRUE(table.HasValue()) << table.GetStatus();
      input->rows.clear();
      input->SetColumnarTable(table.MoveValue(), false);
    }
  }
  auto context = database_->BeginReadOnlyContext();
  const auto cell = [](const char* table, const char* name) {
    return ColumnValueExp(ColumnName(table, name));
  };
  const auto binary = [](Expression lhs, BinaryOperation op, Expression rhs) {
    return BinaryExpressionExp(std::move(lhs), op, std::move(rhs));
  };
  const auto label = cell("b", "label");
  const auto price = cell("p", "price");
  const auto fee = cell("p", "fee");
  const auto net = binary(
      price, BinaryOperation::kMultiply,
      binary(ConstantValueExp(Value(1.0)), BinaryOperation::kSubtract, fee));
  const auto sum = [](Expression arg) {
    return AggregateExpressionExp(AggregationType::kSum, std::move(arg));
  };
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  SelectStatement statement({{"label", label},
                             {"price", sum(price)},
                             {"net", sum(net)},
                             {"n", count}},
                            {"p", "b"}, nullptr);
  statement.SetGroupBy({label});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const std::vector<Expression> predicates{
      binary(binary(cell("p", "key"), BinaryOperation::kAdd,
                    ConstantValueExp(Value(1))),
             BinaryOperation::kEquals, cell("b", "key")),
      binary(cell("p", "tag"), BinaryOperation::kEquals, cell("b", "tag")),
      binary(price, BinaryOperation::kLessThan, cell("b", "cap"))};
  const std::vector<Row> expected{
      Row({Value("r"), Value(22.0), Value(7.0), Value(4)}),
      Row({Value("s"), Value(9.0), Value(4.5), Value(1)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, predicates, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, DeferredSingletonChargesScalarAfterKeyFiltering) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {1, 3, 4, 5};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(1), fact_schema_.GetColumn(3),
                   fact_schema_.GetColumn(4), fact_schema_.GetColumn(5)});
  right.schema = Schema("one", {Column("ok", ValueType::kInt64)});
  right.rows = {Row({Value(1)})};
  const auto v = ColumnValueExp(ColumnName("f", "v"));
  const auto price = ColumnValueExp(ColumnName("f", "price"));
  const auto fee = ColumnValueExp(ColumnName("f", "fee"));
  const auto binary = [](Expression a, BinaryOperation op, Expression b) {
    return BinaryExpressionExp(std::move(a), op, std::move(b));
  };
  const auto sum = [](Expression arg) {
    return AggregateExpressionExp(AggregationType::kSum, std::move(arg));
  };
  const auto discounted = binary(
      price, BinaryOperation::kMultiply,
      binary(ConstantValueExp(Value(1.0)), BinaryOperation::kSubtract, fee));
  const auto product = binary(price, BinaryOperation::kMultiply, fee);
  SelectStatement statement(
      {{"n", AggregateExpressionExp(AggregationType::kCount, nullptr)},
       {"v", sum(v)},
       {"price", sum(price)},
       {"fee", sum(fee)},
       {"product", sum(product)},
       {"net", sum(discounted)},
       {"avg_fee", AggregateExpressionExp(AggregationType::kAvg, fee)},
       {"n_fee", AggregateExpressionExp(AggregationType::kCount, fee)},
       {"n_product", AggregateExpressionExp(AggregationType::kCount, product)},
       {"zeros", sum(FunctionCallExp("coalesce",
                                     {product, ConstantValueExp(Value(0.0))}))},
       {"var", AggregateExpressionExp(AggregationType::kVarPop, v)}},
      {"f", "one"}, nullptr, {}, 1);
  RuntimeFilterBuilder ids, values;
  for (int repeat = 0; repeat < 128; ++repeat) {
    ids.Observe(std::array<int64_t, 7>{1, 2, 4, 5, 7, 8, 9});
    values.Observe(std::array<int64_t, 3>{-5, 7, 100});
  }
  const auto dense_ids = ids.Build(false, 0);
  const auto dense_values = values.Build(false, 0);
  ASSERT_TRUE(dense_ids->has_dense_bits());
  ASSERT_TRUE(dense_values->has_dense_bits());
  for (const int variant : {0, 1, 2}) {
    SCOPED_TRACE(variant);
    deferred.integer_peeks.clear();
    deferred.null_peeks.clear();
    deferred.runtime_filter = {};
    std::vector<Row> expected;
    if (variant == 0) {
      deferred.integer_peeks = {{3, BinaryOperation::kLessThan, 8}};
      deferred.runtime_filter = {
          .group = RuntimeFilterBuilder::FromKeys({1, 2, 3, 5, 7, 9}),
          .column = 1};
      expected.emplace_back(Row({Value(5), Value(113), Value(36.0), Value(4.0),
                                 Value(30.0), Value(0.0), Value(1.0), Value(4),
                                 Value(4), Value(30.0), Value(1719.1875)}));
    } else {
      deferred.integer_peeks = {{3, BinaryOperation::kNotEquals, 4},
                                {3, BinaryOperation::kGreaterThan, 1},
                                {3, BinaryOperation::kLessThanEquals, 8},
                                {3, BinaryOperation::kGreaterThanEquals, 2}};
      deferred.null_peeks = {{.column = 5, .expect_null = false}};
      deferred.runtime_filter = {
          .group = dense_ids,
          .column = 1,
          .extra = {{.group = variant == 1 ? dense_values
                                           : RuntimeFilterBuilder::FromKeys(
                                                 {-5, 7, 100}),
                     .column = 0}}};
      expected.emplace_back(Row({Value(3), Value(207), Value(34.0), Value(3.0),
                                 Value(34.0), Value(0.0), Value(1.0), Value(3),
                                 Value(3), Value(34.0), Value(1922.0)}));
    }
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, {}, JoinType::kInner, nullptr, {}, &fusion,
        &deferred);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_EQ(result_opt->rows, expected);
  }
}

TEST_P(StreamGroupedJoinTest, DeferredFanoutChargesEachBuildAndProbeGroup) {
  using Agg = AggregationType;
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 4};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(0), fact_schema_.GetColumn(1),
                   fact_schema_.GetColumn(4)});
  right.schema = Schema("b", {JoinColumn("b", "key", ValueType::kInt64),
                              JoinColumn("b", "category", ValueType::kInt64)});
  right.rows = {Row({Value(1), Value(1)}), Row({Value(1), Value(2)}),
                Row({Value(2), Value(1)}), Row({Value(3), Value(2)}),
                Row({Value(3), Value(2)})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto sum = AggregateExpressionExp(Agg::kSum, JoinCell("f", "price"));
  const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
  const auto equi = BinaryExpressionExp(
      JoinCell("f", "k"), BinaryOperation::kEquals, JoinCell("b", "key"));
  const std::array keys{JoinCell("b", "category"), JoinCell("f", "v"),
                        JoinCell("f", "price")};
  const std::array<std::vector<Row>, 3> expected{
      {{Row({Value(1), Value(30.0), Value(5)}),
        Row({Value(2), Value(36.0), Value(5)})},
       {Row({Value(4), Value(4.0), Value(2)}),
        Row({Value(7), Value(8.0), Value(2)}),
        Row({Value(), Value(36.0), Value(4)}),
        Row({Value(-5), Value(8.0), Value(1)}),
        Row({Value(2), Value(10.0), Value(1)})},
       {Row({Value(2.0), Value(4.0), Value(2)}),
        Row({Value(4.0), Value(8.0), Value(2)}),
        Row({Value(6.0), Value(12.0), Value(2)}),
        Row({Value(8.0), Value(8.0), Value(1)}),
        Row({Value(10.0), Value(10.0), Value(1)}),
        Row({Value(12.0), Value(24.0), Value(2)})}}};
  for (size_t i = 0; i < keys.size(); ++i) {
    SCOPED_TRACE(i);
    SelectStatement stmt({{"g", keys[i]}, {"sum", sum}, {"n", count}},
                         {"f", "b"}, nullptr);
    stmt.SetGroupBy({keys[i]});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(stmt);

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, {equi}, JoinType::kInner, nullptr, {}, &fusion,
        &deferred);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected[i]));
  }
}

TEST_P(StreamGroupedJoinTest, DeferredBuildCaseKeepsFalseAndNullGroups) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 4, 5};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema =
      Schema("f", {fact_schema_.GetColumn(0), fact_schema_.GetColumn(4),
                   fact_schema_.GetColumn(5)});
  right.schema = dimension_schema_;
  right.rows = {Row({Value(1), Value(10), Value(5)}),
                Row({Value(2), Value(10), Value(8)}),
                Row({Value(3), Value(20), Value()}),
                Row({Value(9), Value(30), Value(5)})};
  const auto key = ColumnValueExp(ColumnName("d", "k"));
  const auto price = ColumnValueExp(ColumnName("f", "price"));
  const auto fee = ColumnValueExp(ColumnName("f", "fee"));
  const auto condition =
      BinaryExpressionExp(ColumnValueExp(ColumnName("d", "weight")),
                          BinaryOperation::kEquals, ConstantValueExp(Value(5)));
  const auto discount = BinaryExpressionExp(ConstantValueExp(Value(1.0)),
                                            BinaryOperation::kSubtract, fee);
  const auto net =
      BinaryExpressionExp(price, BinaryOperation::kMultiply, discount);
  const auto aggregate_case = [&](AggregationType kind, Expression argument,
                                  const Value& otherwise) {
    const Expression conditional = std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{
            {condition, std::move(argument)}},
        ConstantValueExp(otherwise));
    return AggregateExpressionExp(kind, conditional);
  };
  auto statement = JoinStatement(JoinType::kInner);
  statement.SetSelectList(
      {{"k", key},
       {"price", aggregate_case(AggregationType::kSum, price, Value(0.0))},
       {"net", aggregate_case(AggregationType::kSum, net, Value())},
       {"n", aggregate_case(AggregationType::kSum, ConstantValueExp(Value(1)),
                            Value(0))},
       {"known", aggregate_case(AggregationType::kCount, fee, Value())}});
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const std::vector<Row> expected{
      Row({Value(1), Value(12.0), Value(0.0), Value(3), Value(2)}),
      Row({Value(2), Value(0.0), Value(), Value(0), Value(0)}),
      Row({Value(3), Value(0.0), Value(), Value(0), Value(0)}),
      Row({Value(9), Value(30.0), Value(0.0), Value(2), Value(2)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {statement.Sources()[1].join_condition},
      JoinType::kInner, nullptr, {}, &fusion, &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, SparseBuildBitmapRanksKeysAcrossProbeRuns) {
  constexpr int64_t kBuildRows = 20'000;
  constexpr int64_t kProbeRows = 1024;
  constexpr int64_t kKeyStep = 56;
  const Schema probe_schema(
      "p", {Column(ColumnName("p", "id"), ValueType::kInt64),
            Column(ColumnName("p", "k"), ValueType::kInt64),
            Column(ColumnName("p", "price"), ValueType::kDouble)});
  {
    auto writer = database_->BeginContext();
    auto probe = database_->CreateTable(writer, probe_schema);
    ASSERT_TRUE(probe.HasValue()) << probe.GetStatus();
    for (int64_t i = 0; i < kProbeRows; ++i) {
      ASSERT_SUCCESS(probe.Value()
                         .Insert(writer.txn_,
                                 Row({Value(i), Value((i / 2) * (kKeyStep / 2)),
                                      Value(static_cast<double>((i % 8) + 1))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  if (GetParam()) {
    auto compactor = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(compactor, "p"));
    ASSERT_SUCCESS(compactor.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("p");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  deferred.integer_peeks = {{0, BinaryOperation::kGreaterThan, 200}};
  relational_detail::Relation left, right;
  left.schema = probe_schema;
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "bucket", ValueType::kInt64)});
  right.rows.reserve(kBuildRows);
  for (int64_t i = 0; i < kBuildRows; ++i) {
    right.rows.emplace_back(
        std::vector<Value>{Value(i * kKeyStep), Value(i % 3)});
  }
  auto build =
      relational_detail::BuildColumnarTableFromRows(right.schema, right.rows);
  ASSERT_TRUE(build.HasValue()) << build.GetStatus();
  right.rows.clear();
  right.SetColumnarTable(build.MoveValue(), true);
  const auto key = ColumnValueExp(ColumnName("b", "k"));
  const auto equal = BinaryExpressionExp(ColumnValueExp(ColumnName("p", "k")),
                                         BinaryOperation::kEquals, key);
  const auto sum = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("p", "price")));
  SelectStatement statement({{"k", key}, {"total", sum}}, {"p", "b"}, nullptr);
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  fusion.columnar_output = true;
  std::vector<Row> expected{Row({Value(50 * kKeyStep), Value(2.0)})};
  for (int64_t i = 204; i < kProbeRows; i += 4) {
    expected.emplace_back(
        std::vector<Value>{Value((i / 4) * kKeyStep),
                           Value(static_cast<double>((2 * (i % 8)) + 3))});
  }

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));

  const auto bucket = JoinCell("b", "bucket");
  SelectStatement by_bucket({{"bucket", bucket}, {"total", sum}}, {"p", "b"},
                            nullptr);
  by_bucket.SetGroupBy({bucket});
  auto bucket_fusion = relational_detail::BuildGroupedJoinFusionSpec(by_bucket);
  std::array<double, 3> totals{};
  for (const auto& row : expected) {
    const auto index = static_cast<size_t>(row[0].AsInt64() / kKeyStep % 3);
    totals[index] += row[1].AsDouble();
  }
  const std::vector<Row> expected_buckets{Row({Value(0), Value(totals[0])}),
                                          Row({Value(1), Value(totals[1])}),
                                          Row({Value(2), Value(totals[2])})};

  auto buckets = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {},
      &bucket_fusion, &deferred);

  ASSERT_TRUE(buckets.HasValue()) << buckets.GetStatus();
  auto& buckets_opt = buckets.Value();
  if (!buckets_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(buckets_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(buckets_opt->rows, expected_buckets));
}

TEST_P(StreamGroupedJoinTest, DeferredLookupGroupsKeepOnlyObservedKeyPairs) {
  constexpr int64_t kDimensionSize = 730;
  constexpr int64_t kObservedPairs = 550;
  const auto col = [](const char* table, const char* name, ValueType type) {
    return Column(ColumnName(table, name), type);
  };
  const Schema fact("sales", {col("sales", "id", ValueType::kInt64),
                              col("sales", "region", ValueType::kInt64),
                              col("sales", "product", ValueType::kInt64),
                              col("sales", "amount", ValueType::kDouble),
                              col("sales", "fee", ValueType::kDouble)});
  const Schema products("products",
                        {col("products", "id", ValueType::kInt64),
                         col("products", "code", ValueType::kInt64)});
  {
    auto writer = database_->BeginContext();
    auto sales = database_->CreateTable(writer, fact);
    auto lookup = database_->CreateTable(writer, products);
    ASSERT_TRUE(sales.HasValue()) << sales.GetStatus();
    ASSERT_TRUE(lookup.HasValue()) << lookup.GetStatus();
    for (int64_t i = 0; i < kDimensionSize; ++i) {
      ASSERT_SUCCESS(lookup.Value()
                         .Insert(writer.txn_, Row({Value(i), Value(i - 400)}))
                         .GetStatus());
    }
    for (int64_t p = 0; p < kObservedPairs; ++p) {
      for (int64_t j : {0, 1}) {
        ASSERT_SUCCESS(sales.Value()
                           .Insert(writer.txn_,
                                   Row({Value((p * 2) + j), Value(p),
                                        Value((p * 3 + 1) % kDimensionSize),
                                        Value(static_cast<double>((p % 8) + j)),
                                        Value(0.5)}))
                           .GetStatus());
      }
    }
    ASSERT_SUCCESS(sales.Value()
                       .Insert(writer.txn_, Row({Value(1100), Value(7),
                                                 Value(kDimensionSize),
                                                 Value(1000.0), Value(0.5)}))
                       .GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());
  }
  if (GetParam()) {
    auto compactor = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(compactor, "sales"));
    ASSERT_SUCCESS(database_->CompactTableToTlcs(compactor, "products"));
    ASSERT_SUCCESS(compactor.PreCommit());
  }
  relational_detail::ExecutionRuntime runtime;
  runtime.shared_base_cache =
      std::make_shared<relational_detail::SharedBaseRelationCache>();
  auto context = database_->BeginReadOnlyContext();
  context.set_execution_runtime(&runtime);
  const auto sales = context.GetTable("sales");
  const auto lookup = context.GetTable("products");
  ASSERT_TRUE(sales.HasValue()) << sales.GetStatus();
  ASSERT_TRUE(lookup.HasValue()) << lookup.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {1, 2, 3, 4};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *sales.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  const auto lookup_store =
      GetOrBuildLSTableStore(context.txn_, *lookup.Value(), true);
  ASSERT_NE(lookup_store, nullptr);
  deferred.pk_lookups = {{.store = lookup_store,
                          .pk_col = 1,
                          .store_pk_col = 0,
                          .payload_col = 1,
                          .target_proj_col = 4,
                          .payload_type = ValueType::kInt64}};
  relational_detail::Relation left;
  left.schema =
      Schema("sales", {fact.GetColumn(1), fact.GetColumn(2), fact.GetColumn(3),
                       fact.GetColumn(4), products.GetColumn(1)});
  const auto region = ColumnValueExp(ColumnName("regions", "id"));
  const auto code = ColumnValueExp(ColumnName("products", "code"));
  const auto amount = ColumnValueExp(ColumnName("sales", "amount"));
  const auto fee = ColumnValueExp(ColumnName("sales", "fee"));
  const auto difference =
      BinaryExpressionExp(amount, BinaryOperation::kSubtract, fee);
  const auto half = BinaryExpressionExp(difference, BinaryOperation::kDivide,
                                        ConstantValueExp(Value(2.0)));
  const auto product =
      BinaryExpressionExp(amount, BinaryOperation::kMultiply, fee);
  const auto added = BinaryExpressionExp(amount, BinaryOperation::kAdd, fee);
  const auto adjusted = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(difference, BinaryOperation::kSubtract, fee),
          BinaryOperation::kAdd, amount),
      BinaryOperation::kDivide, ConstantValueExp(Value(2.0)));
  const auto conditional = [&](const Value& otherwise) -> Expression {
    auto equals = BinaryExpressionExp(code, BinaryOperation::kEquals,
                                      ConstantValueExp(Value(-396)));
    return std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{{equals, adjusted}},
        ConstantValueExp(otherwise));
  };
  const auto equal =
      BinaryExpressionExp(ColumnValueExp(ColumnName("sales", "region")),
                          BinaryOperation::kEquals, region);
  const auto product_id = ColumnValueExp(ColumnName("sales", "product"));
  const auto run = [&](int64_t region_count, const Expression& measure,
                       AggregationType agg = AggregationType::kSum,
                       bool group_by_product_id = false,
                       const std::vector<NamedExpression>& extra = {})
      -> StatusOr<std::optional<relational_detail::Relation>> {
    relational_detail::Relation right;
    right.schema =
        Schema("regions", {col("regions", "id", ValueType::kInt64),
                           col("regions", "active", ValueType::kInt64)});
    std::vector<Row> values;
    values.reserve(static_cast<size_t>(region_count));
    for (int64_t i = 0; i < region_count; ++i) {
      values.emplace_back(std::vector<Value>{Value(i), Value(i % 2)});
    }
    ASSIGN_OR_RETURN(
        std::shared_ptr<relational_detail::ColumnarTable>, columnar,
        relational_detail::BuildColumnarTableFromRows(right.schema, values));
    right.SetColumnarTable(std::move(columnar), true);
    const auto sum = AggregateExpressionExp(agg, measure);
    std::vector<NamedExpression> items{
        {"region", region},
        {"product", code},
        {"total", sum},
        {"currency", ConstantValueExp(Value("USD"))}};
    if (group_by_product_id) {
      items.emplace_back("product_id", product_id);
    }
    items.insert(items.end(), extra.begin(), extra.end());
    SelectStatement statement(std::move(items), {"sales", "regions"}, nullptr);
    statement.SetGroupBy(group_by_product_id
                             ? std::vector<Expression>{region, code, product_id}
                             : std::vector<Expression>{region, code});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    fusion.columnar_output = true;
    return relational_detail::TryFusedGroupedJoin(context, left, right, {equal},
                                                  JoinType::kInner, nullptr, {},
                                                  &fusion, &deferred);
  };
  const auto expected = [&](int64_t rows, double scale, double offset) {
    std::vector<Row> result;
    result.reserve(static_cast<size_t>(rows));
    for (int64_t p = 0; p < rows; ++p) {
      result.emplace_back(std::vector<Value>{
          Value(p), Value(((p * 3 + 1) % kDimensionSize) - 400),
          Value((static_cast<double>(((p % 8) * 2) + 1) * scale) + offset),
          Value("USD")});
    }
    return result;
  };
  const auto few = expected(32, 1.0, 0.0);
  const auto many = expected(kObservedPairs, 1.0, 0.0);
  const auto net = expected(kObservedPairs, 0.5, -0.5);

  const auto scaled = expected(kObservedPairs, 0.5, 0.0);
  const auto plus_fee = expected(kObservedPairs, 1.0, 1.0);
  const auto adjusted_net = expected(kObservedPairs, 1.0, -1.0);
  auto only_code = expected(32, 1.0, -1.0);
  auto only_code_or_zero = only_code;
  for (auto& row : only_code) {
    if (row[1] != Value(-396)) {
      row.values_[2] = Value();
    }
  }
  for (auto& row : only_code_or_zero) {
    if (row[1] != Value(-396)) {
      row.values_[2] = Value(0.0);
    }
  }
  auto integer_totals = few;
  for (auto& row : integer_totals) {
    row.values_[2] = Value(2 * (row[1].AsInt64() + 400));
  }
  auto dense = run(32, amount);
  auto wide = run(kDimensionSize, amount);
  auto arithmetic = run(kDimensionSize, half);

  auto multiplied = run(kDimensionSize, product);
  auto plus = run(kDimensionSize, added);
  auto complex = run(kDimensionSize, adjusted);
  auto dense_arithmetic = run(32, adjusted);
  auto dense_integer = run(32, product_id);
  auto dense_average = run(32, product, AggregationType::kAvg);
  auto dense_conditional = run(32, conditional(Value()));
  auto dense_zero = run(32, conditional(Value(0.0)));
  const auto dense_adjusted_terms = expected(32, 1.0, -1.0);
  const auto dense_average_terms = expected(32, 0.25, 0.0);
  auto grouped_arithmetic =
      run(kDimensionSize, half, AggregationType::kSum, true);
  auto grouped_counts =
      run(kDimensionSize, nullptr, AggregationType::kCount, true);
  auto expected_arithmetic = net;
  auto expected_counts = net;
  for (auto& row : expected_arithmetic) {
    row.values_.emplace_back(row[1].AsInt64() + 400);
  }
  for (auto& row : expected_counts) {
    row.values_.emplace_back(row[1].AsInt64() + 400);
    row.values_[2] = Value(2);
  }

  for (auto [result, rows] : {std::pair{&dense, &few},
                              std::pair{&wide, &many},
                              std::pair{&arithmetic, &net},
                              {&multiplied, &scaled},
                              {&plus, &plus_fee},
                              {&complex, &adjusted_net},
                              {&dense_arithmetic, &dense_adjusted_terms},
                              {&dense_integer, &integer_totals},
                              {&dense_average, &dense_average_terms},
                              {&dense_conditional, &only_code},
                              {&dense_zero, &only_code_or_zero},
                              {&grouped_arithmetic, &expected_arithmetic},
                              {&grouped_counts, &expected_counts}}) {
    ASSERT_TRUE(result->HasValue()) << result->GetStatus();
    auto& result_opt = result->Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, *rows));
  }

  using Agg = AggregationType;
  const auto sum = [](const Expression& expression) {
    return AggregateExpressionExp(Agg::kSum, expression);
  };
  const auto enabled =
      BinaryExpressionExp(JoinCell("regions", "active"),
                          BinaryOperation::kEquals, ConstantValueExp(Value(1)));
  const auto choose = [&](const Expression& expression) -> Expression {
    return std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{{enabled, expression}},
        ConstantValueExp(Value(0.0)));
  };
  const auto zero =
      FunctionCallExp("coalesce", {product, ConstantValueExp(Value(0.0))});
  const auto fee_counts = AggregateExpressionExp(Agg::kCount, product);
  const std::vector<NamedExpression> measures{
      {"products", sum(product)},
      {"zero", sum(zero)},
      {"integer_total", sum(product_id)},
      {"n_fees", fee_counts},
      {"variance", AggregateExpressionExp(Agg::kVarPop, amount)},
      {"integer_variance", AggregateExpressionExp(Agg::kVarPop, product_id)},
      {"active_amount", sum(choose(amount))},
      {"active_adjusted", sum(choose(half))},
      {"code_amount", sum(conditional(Value()))}};
  auto mixed_expected = few;
  auto active_amounts = few;
  auto active_adjusted = expected(32, 0.5, -0.5);
  for (size_t r = 0; r < mixed_expected.size(); ++r) {
    auto& row = mixed_expected[r];
    const double subtotal = row[2].AsDouble();
    const bool active = row[0].AsInt64() % 2 != 0;
    const double adjusted_amount = active ? (subtotal - 1.0) * 0.5 : 0.0;
    active_amounts[r].values_[2] = Value(active ? subtotal : 0.0);
    active_adjusted[r].values_[2] = Value(adjusted_amount);
    row.values_.insert(
        row.values_.end(),
        {Value(subtotal * 0.5), Value(subtotal * 0.5),
         Value(2 * (row[1].AsInt64() + 400)), Value(2), Value(0.25), Value(0.0),
         Value(active ? subtotal : 0.0), Value(adjusted_amount),
         row[1] == Value(-396) ? Value(subtotal - 1.0) : Value()});
  }
  auto half_charges = expected(32, 0.5, 0.0);

  auto mixed = run(32, amount, Agg::kSum, false, measures);
  auto zero_charges = run(32, zero);
  auto active = run(32, choose(amount));
  auto adjusted_active = run(32, choose(half));

  for (auto [result, rows] : {std::pair{&mixed, &mixed_expected},
                              {&zero_charges, &half_charges},
                              {&active, &active_amounts},
                              {&adjusted_active, &active_adjusted}}) {
    ASSERT_TRUE(result->HasValue()) << result->GetStatus();
    auto& result_opt = result->Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, *rows));
  }

  const auto distance = BinaryExpressionExp(
      product_id, BinaryOperation::kSubtract, JoinCell("sales", "region"));
  std::vector<Expression> buckets;
  for (int64_t bucket = 0; bucket < 5; ++bucket) {
    Expression bound;
    if (bucket < 4) {
      bound = BinaryExpressionExp(distance, BinaryOperation::kLessThanEquals,
                                  ConstantValueExp(Value((bucket + 1) * 30)));
    }
    if (bucket > 0) {
      const auto lower =
          BinaryExpressionExp(distance, BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(bucket * 30)));
      bound = bound ? BinaryExpressionExp(lower, BinaryOperation::kAnd, bound)
                    : lower;
    }
    buckets.push_back(std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{
            {bound, ConstantValueExp(Value(1))}},
        ConstantValueExp(Value(0))));
  }
  std::vector<NamedExpression> histogram;
  for (size_t b = 1; b < buckets.size(); ++b) {
    histogram.emplace_back("bucket" + std::to_string(b), sum(buckets[b]));
  }
  auto expected_histogram = expected(96, 1.0, 0.0);
  for (auto& row : expected_histogram) {
    const int64_t delta = row[1].AsInt64() + 400 - row[0].AsInt64();
    const int64_t bucket = std::clamp<int64_t>((delta - 1) / 30, 0, 4);
    row.values_[2] = Value(bucket == 0 ? 2 : 0);
    for (int64_t b = 1; b < 5; ++b) {
      row.values_.emplace_back(bucket == b ? 2 : 0);
    }
  }

  auto histogram_result = run(96, buckets[0], Agg::kSum, false, histogram);

  ASSERT_TRUE(histogram_result.HasValue()) << histogram_result.GetStatus();
  auto& histogram_result_opt = histogram_result.Value();
  if (!histogram_result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(histogram_result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(histogram_result_opt->rows,
                                          expected_histogram));
}

TEST(FusedGroupedJoinTest, LargeColumnarJoinKeepsMatchedGroupsAcrossWorkers) {
  constexpr int64_t kChunkRows = 4096;
  constexpr int64_t kChunks = 512;
  constexpr int64_t kJoinSpan = 1024;
  constexpr int64_t kBuildRows = 800;
  const auto col = [](const char* table, const char* name, ValueType type) {
    return Column(ColumnName(table, name), type);
  };
  relational_detail::Relation left, right;
  left.schema = Schema(
      "p",
      {col("p", "j", ValueType::kInt64), col("p", "a", ValueType::kInt64),
       col("p", "b", ValueType::kInt64), col("p", "price", ValueType::kDouble),
       col("p", "qty", ValueType::kInt64)});
  right.schema = Schema("d", {col("d", "j", ValueType::kInt64)});
  auto columnar = std::make_shared<relational_detail::ColumnarTable>();
  for (int64_t index = 0; index < kChunks; ++index) {
    relational_detail::ColumnarChunk chunk;
    chunk.InitFromSchema(left.schema, kChunkRows);
    chunk.rows = kChunkRows;
    chunk.columns[1].ints.assign(kChunkRows, (index % 4) - 2);
    for (int64_t i = 0; i < kChunkRows; ++i) {
      chunk.columns[0].ints.push_back(i % kJoinSpan);
      chunk.columns[2].ints.push_back(i % 4);
      chunk.columns[3].doubles.push_back(static_cast<double>((i % 4) + 1));
      chunk.columns[4].ints.push_back((i / 4) % 2 == 0 ? -2 : 6);
    }
    columnar->AppendChunk(std::move(chunk));
  }
  left.SetColumnarTable(std::move(columnar), true);
  for (int64_t i = 0; i < kBuildRows; ++i) {
    right.rows.emplace_back(std::vector<Value>{Value(i)});
  }
  auto database = Database::Create("grouped-radix-" + RandomString());
  ASSERT_TRUE(database.HasValue()) << database.GetStatus();
  auto context = database.Value()->BeginReadOnlyContext();
  const auto a = ColumnValueExp(ColumnName("p", "a"));
  const auto b = ColumnValueExp(ColumnName("p", "b"));
  const auto price = ColumnValueExp(ColumnName("p", "price"));
  const auto sum = AggregateExpressionExp(AggregationType::kSum, price);
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto equality = BinaryExpressionExp(
      ColumnValueExp(ColumnName("p", "j")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("d", "j")));
  SelectStatement statement({{"a", a}, {"b", b}, {"total", sum}, {"n", count}},
                            {"p", "d"}, nullptr);
  statement.SetGroupBy({a, b});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto qty = JoinCell("p", "qty");
  const auto sum_qty = AggregateExpressionExp(AggregationType::kSum, qty);
  const auto avg_qty = AggregateExpressionExp(AggregationType::kAvg, qty);
  const auto var_qty = AggregateExpressionExp(AggregationType::kVarPop, qty);
  SelectStatement stats({{"a", a},
                         {"b", b},
                         {"total", sum_qty},
                         {"average", avg_qty},
                         {"variance", var_qty},
                         {"n", count}},
                        {"p", "d"}, nullptr);
  stats.SetGroupBy({a, b});
  auto stats_fusion = relational_detail::BuildGroupedJoinFusionSpec(stats);
  stats_fusion.columnar_output = true;
  fusion.columnar_output = true;
  std::atomic<size_t> active{0};
  ScopedQueryParallelismBudget workers(&active, 2);
  std::vector<Row> expected, expected_stats;
  constexpr int64_t kCount =
      (kChunks / 4) * (kChunkRows / kJoinSpan) * (kBuildRows / 4);
  for (int64_t key = -2; key < 2; ++key) {
    for (int64_t bucket = 0; bucket < 4; ++bucket) {
      expected.emplace_back(std::vector<Value>{
          Value(key), Value(bucket),
          Value(static_cast<double>(kCount * (bucket + 1))), Value(kCount)});
      expected_stats.emplace_back(
          std::vector<Value>{Value(key), Value(bucket), Value(kCount * 2),
                             Value(2.0), Value(16.0), Value(kCount)});
    }
  }

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equality}, JoinType::kInner, nullptr, {}, &fusion);

  auto stats_result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equality}, JoinType::kInner, nullptr, {},
      &stats_fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  ASSERT_TRUE(stats_result.HasValue()) << stats_result.GetStatus();
  auto& stats_result_opt = stats_result.Value();
  if (!stats_result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(stats_result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(
      std::ranges::is_permutation(stats_result_opt->rows, expected_stats));
}

TEST(FusedGroupedJoinTest, DeferredRadixGroupsRespectSelectionAndNulls) {
  constexpr uint32_t block_rows = 4096;
  constexpr uint32_t blocks = 489;
  constexpr uint32_t rows = block_rows * blocks;
  const Schema probe("p", {JoinColumn("p", "k", ValueType::kInt64),
                           JoinColumn("p", "a", ValueType::kInt64),
                           JoinColumn("p", "b", ValueType::kInt64),
                           JoinColumn("p", "amount", ValueType::kDouble),
                           JoinColumn("p", "seq", ValueType::kInt64)});
  std::array<std::vector<int64_t>, 5> cells;
  std::array<std::vector<uint8_t>, 4> nulls;
  for (uint32_t r = 0; r < block_rows; ++r) {
    cells[0].push_back(r % 128);
    cells[1].push_back(r % 2);
    cells[2].push_back(r % 3);
    cells[3].push_back(std::bit_cast<int64_t>(static_cast<double>(r % 7)));
    nulls[0].push_back(static_cast<uint8_t>(r % 101 == 0));
    nulls[1].push_back(static_cast<uint8_t>(r % 113 == 0));
    nulls[2].push_back(static_cast<uint8_t>(r % 127 == 0));
    nulls[3].push_back(static_cast<uint8_t>(r % 5 == 0));
  }
  for (uint32_t r = 0; r < rows; ++r) {
    cells[4].push_back(r);
  }
  auto store = std::make_shared<LSTableStore>();
  store->total_rows = rows;
  store->column_has_null = {1, 1, 1, 1, 0};
  store->column_is_monotonic = {0, 0, 0, 0, 1};
  store->blocks.resize(blocks);
  for (uint32_t b = 0; b < blocks; ++b) {
    auto& block = store->blocks[b];
    block.row_count = block_rows;
    block.has_any_null = true;
    block.identity_slots = true;
    block.columns.resize(cells.size());
    for (size_t c = 0; c < cells.size(); ++c) {
      auto& column = block.columns[c];
      column.type = probe.GetColumn(c).Type();
      if (c < nulls.size()) {
        column.int_cells = cells[c];
        column.has_null = true;
        column.nulls_view = nulls[c];
      } else {
        column.int_cells = std::span<const int64_t>(cells[c]).subspan(
            static_cast<size_t>(b) * block_rows, block_rows);
      }
      if (column.type == ValueType::kInt64) {
        const auto [min, max] = std::ranges::minmax_element(column.int_cells);
        column.has_min_max = true;
        column.min_int = *min;
        column.max_int = *max;
      }
    }
  }
  relational_detail::DeferredLSTableProbe deferred;
  deferred.store = store;
  deferred.projection = {0, 1, 2, 3, 4};
  relational_detail::Relation left, right;
  left.schema = probe;
  right.schema = Schema("d", {JoinColumn("d", "k", ValueType::kInt64)});
  for (int64_t k = 0; k < 96; ++k) {
    if (k != 7) {
      right.rows.emplace_back(std::vector<Value>{Value(k)});
    }
  }
  const auto a = JoinCell("p", "a");
  const auto b = JoinCell("p", "b");
  const auto amount = JoinCell("p", "amount");
  const auto multiply =
      BinaryExpressionExp(amount, BinaryOperation::kMultiply, a);
  const auto coalesce =
      FunctionCallExp("coalesce", {multiply, ConstantValueExp(Value(0.0))});
  const auto adjusted = BinaryExpressionExp(
      BinaryExpressionExp(amount, BinaryOperation::kAdd,
                          ConstantValueExp(Value(1.0))),
      BinaryOperation::kDivide, ConstantValueExp(Value(2.0)));
  const auto equal = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("d", "k"));
  auto database = Database::Create("deferred-radix-" + RandomString());
  ASSERT_TRUE(database.HasValue()) << database.GetStatus();
  auto context = database.Value()->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  RuntimeFilterBuilder sparse, range, selected;
  constexpr uint32_t first = (block_rows * 147) + 121;
  constexpr uint32_t last = first + (block_rows * 3) + 19;
  for (uint32_t i = first; i <= last; ++i) {
    range.Observe(i);
    if (i % 499 < 61) {
      selected.Observe(i);
    }
  }
  for (int n = 0; n < 64; ++n) {
    for (int64_t k = 0; k < 96; ++k) {
      if (k % 3 != 0) {
        sparse.Observe(k);
      }
    }
  }
  const auto sparse_group = sparse.Build(false, 0);
  const auto range_group = range.Build(false, 0);
  const auto selected_group = selected.Build(false, 0);
  ASSERT_TRUE(sparse_group->has_dense_bits());
  ASSERT_TRUE(range_group->has_dense_bits());
  ASSERT_TRUE(selected_group->has_dense_bits());
  for (const int variant : {0, 1, 2, 3, 4, 5, 6, 7, 8}) {
    SCOPED_TRACE(variant);
    const bool count = variant >= 7;
    const auto argument = variant == 5   ? adjusted
                          : variant == 6 ? coalesce
                          : variant == 8 ? multiply
                                         : amount;
    const auto measure = AggregateExpressionExp(
        count ? AggregationType::kCount : AggregationType::kSum, argument);
    SelectStatement statement({{"a", a}, {"b", b}, {"total", measure}},
                              {"p", "d"}, nullptr);
    statement.SetGroupBy({a, b});
    deferred.runtime_filter = {};
    deferred.integer_peeks.clear();
    deferred.null_peeks.clear();
    const bool sparse_filter = variant == 1 || variant == 3;
    const bool extra_filter = variant == 3;
    if (sparse_filter) {
      deferred.runtime_filter = {.group = sparse_group, .column = 0};
    }
    if (variant == 2) {
      deferred.runtime_filter = {.group = range_group, .column = 4};
    }
    if (variant == 4) {
      deferred.runtime_filter = {.group = selected_group, .column = 4};
    }
    if (extra_filter) {
      deferred.runtime_filter.extra = {
          {.group = RuntimeFilterBuilder::FromKeys({0, 2}), .column = 2}};
      deferred.integer_peeks = {{4, BinaryOperation::kLessThan, last}};
      deferred.null_peeks = {{.column = 3, .expect_null = false}};
    }
    struct Group {
      bool seen{false};
      std::optional<double> sum;
      int64_t count{0};
    };
    std::array<std::array<Group, 4>, 3> reference{};
    for (uint32_t i = 0; i < rows; ++i) {
      const uint32_t r = i % block_rows;
      const int64_t key = cells[0][r];
      if ((nulls[0][r] != 0U) || key == 7 || key >= 96 ||
          (sparse_filter && key % 3 == 0) ||
          (variant == 2 && (i < first || i > last)) ||
          (variant == 4 && (i < first || i > last || i % 499 >= 61)) ||
          (extra_filter && ((nulls[2][r] != 0U) || cells[2][r] == 1 ||
                            (nulls[3][r] != 0U) || i >= last))) {
        continue;
      }
      auto& group = reference[(nulls[1][r] != 0U) ? 2 : cells[1][r]]
                             [(nulls[2][r] != 0U) ? 3 : cells[2][r]];
      group.seen = true;
      const bool present = nulls[3][r] == 0U;
      const auto value = std::bit_cast<double>(cells[3][r]);
      if (count) {
        if (present && (variant != 8 || (nulls[1][r] == 0U))) {
          ++group.count;
        }
      } else if (variant == 6) {
        group.sum = group.sum.value_or(0) +
                    (present && (nulls[1][r] == 0U)
                         ? value * static_cast<double>(cells[1][r])
                         : 0.0);
      } else if (present) {
        group.sum =
            group.sum.value_or(0) + (variant == 5 ? (value + 1.0) / 2 : value);
      }
    }
    std::vector<Row> expected;
    for (int64_t i = 0; i < 3; ++i) {
      for (int64_t j = 0; j < 4; ++j) {
        const auto& group = reference[i][j];
        if (group.seen) {
          expected.emplace_back(std::vector<Value>{
              i == 2 ? Value() : Value(i), j == 3 ? Value() : Value(j),
              count       ? Value(group.count)
              : group.sum ? Value(*group.sum)
                          : Value()});
        }
      }
    }
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion,
        &deferred);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

TEST_P(StreamGroupedJoinTest, SplitJoinDisjunctionKeepsTrueOrNullPairs) {
  using Op = BinaryOperation;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "keep", ValueType::kInt64),
                             JoinColumn("p", "amount", ValueType::kDouble)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "keep", ValueType::kInt64)});
  left.rows = {Row({Value(1), Value(1), Value(2.0)}),
               Row({Value(1), Value(0), Value(4.0)}),
               Row({Value(1), Value(), Value(8.0)}),
               Row({Value(2), Value(), Value(16.0)}),
               Row({Value(3), Value(1), Value(32.0)})};
  right.rows = {Row({Value(1), Value(1)}), Row({Value(1), Value(0)}),
                Row({Value(1), Value()}), Row({Value(2), Value(0)})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto key = JoinCell("p", "k");
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, JoinCell("p", "amount"));
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto one = ConstantValueExp(Value(1));
  const auto residual = BinaryExpressionExp(
      BinaryExpressionExp(JoinCell("p", "keep"), Op::kEquals, one), Op::kOr,
      BinaryExpressionExp(JoinCell("b", "keep"), Op::kEquals, one));
  SelectStatement statement({{"k", key}, {"s", sum}, {"n", count}}, {"p", "b"},
                            nullptr);
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const std::vector<Expression> predicates{
      BinaryExpressionExp(key, Op::kEquals, JoinCell("b", "k")), residual};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, predicates, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_EQ(result_opt->rows,
            (std::vector<Row>{Row({Value(1), Value(18.0), Value(5)})}));
}

TEST_P(StreamGroupedJoinTest, GroupOnlyJoinDeduplicatesBuildRowsAfterResidual) {
  using Op = BinaryOperation;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "floor", ValueType::kInt64)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "point", ValueType::kInt64)});
  left.rows = {Row({Value(1), Value(3)}), Row({Value(2), Value(12)}),
               Row({Value(3), Value(1)}), Row({Value(), Value(1)})};
  for (int i = 0; i < 256; ++i) {
    right.rows.emplace_back(std::vector<Value>{Value(1), Value(2)});
    right.rows.emplace_back(std::vector<Value>{Value(1), Value(5)});
    right.rows.emplace_back(std::vector<Value>{Value(2), Value(12)});
    right.rows.emplace_back(std::vector<Value>{Value(2), Value()});
  }
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto key = JoinCell("p", "k");
  const auto point = JoinCell("b", "point");
  SelectStatement statement({{"k", key}, {"point", point}}, {"p", "b"},
                            nullptr);
  statement.SetGroupBy({key, point});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const std::vector<Expression> predicates{
      BinaryExpressionExp(key, Op::kEquals, JoinCell("b", "k")),
      BinaryExpressionExp(JoinCell("p", "floor"), Op::kLessThan, point)};
  const std::vector<Row> expected{
      Row({Value(1), Value(5)}), Row({Value(2), Value()}),
      Row({Value(3), Value()}), Row({Value(), Value()})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, predicates, JoinType::kLeft, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, DeferredRangeHistogramCountsEachBoundaryOnce) {
  using Op = BinaryOperation;
  const Schema schema("shipment",
                      {JoinColumn("shipment", "k", ValueType::kInt64),
                       JoinColumn("shipment", "arrived", ValueType::kInt64),
                       JoinColumn("shipment", "sent", ValueType::kInt64)});
  {
    auto writer = database_->BeginContext();
    auto fact = database_->CreateTable(writer, schema);
    ASSERT_TRUE(fact.HasValue()) << fact.GetStatus();
    for (const int64_t delay : {-1, 30, 31, 60, 61, 90, 91, 120, 121}) {
      ASSERT_SUCCESS(fact.Value()
                         .Insert(writer.txn_, Row({Value(1), Value(200 + delay),
                                                   Value(200)}))
                         .GetStatus());
    }
    for (const auto& row : {Row({Value(1), Value(), Value(200)}),
                            Row({Value(1), Value(200), Value()}),
                            Row({Value(2), Value(321), Value(200)}),
                            Row({Value(8), Value(321), Value(200)})}) {
      ASSERT_SUCCESS(fact.Value().Insert(writer.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  if (GetParam()) {
    auto writer = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(writer, schema.Name()));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  const auto fact = context.GetTable(schema.Name());
  ASSERT_TRUE(fact.HasValue()) << fact.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *fact.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema = schema;
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64)});
  right.rows = {Row({Value(1)}), Row({Value(2)}), Row({Value(3)})};
  const auto key = JoinCell("b", "k");
  const auto delay =
      BinaryExpressionExp(JoinCell("shipment", "arrived"), Op::kSubtract,
                          JoinCell("shipment", "sent"));
  const auto bound = [&](Op op, int64_t value) {
    return BinaryExpressionExp(delay, op, ConstantValueExp(Value(value)));
  };
  std::vector<NamedExpression> select{{"k", key}};
  for (int64_t bucket = 0; bucket < 5; ++bucket) {
    Expression condition;
    if (bucket == 0) {
      condition = bound(Op::kLessThanEquals, 30);
    } else if (bucket == 4) {
      condition = bound(Op::kGreaterThan, 120);
    } else {
      condition =
          BinaryExpressionExp(bound(Op::kGreaterThan, 30 * bucket), Op::kAnd,
                              bound(Op::kLessThanEquals, 30 * (bucket + 1)));
    }
    const Expression indicator = std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{
            {condition, ConstantValueExp(Value(1))}},
        ConstantValueExp(Value(0)));
    select.emplace_back(
        "bucket_" + std::to_string(bucket),
        AggregateExpressionExp(AggregationType::kSum, indicator));
  }
  SelectStatement statement(std::move(select), {"shipment", "b"}, nullptr);
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto equal =
      BinaryExpressionExp(JoinCell("shipment", "k"), Op::kEquals, key);
  const std::vector<Row> expected{
      Row({Value(1), Value(2), Value(2), Value(2), Value(2), Value(1)}),
      Row({Value(2), Value(0), Value(0), Value(0), Value(0), Value(1)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, IndexedSumTopNCarriesTiedGroupsAndBuildPayloads) {
  constexpr int64_t build_rows = 262144;
  constexpr int64_t fact_rows = 16384;
  constexpr int64_t run_rows = 16;
  constexpr int64_t matches_per_run = run_rows * 3 / 4;
  const Schema fact_schema(
      "runs", {JoinColumn("runs", "k", ValueType::kInt64),
               JoinColumn("runs", "keep", ValueType::kInt64),
               JoinColumn("runs", "price", ValueType::kDouble),
               JoinColumn("runs", "discount", ValueType::kDouble)});
  {
    auto writer = database_->BeginContext();
    auto fact = database_->CreateTable(writer, fact_schema);
    ASSERT_TRUE(fact.HasValue()) << fact.GetStatus();
    for (int64_t i = 0; i < fact_rows; ++i) {
      const int64_t key = i / run_rows;
      const double price = key == 0 ? 9999.0 : static_cast<double>(key % 13);
      ASSERT_SUCCESS(
          fact.Value()
              .Insert(writer.txn_,
                      Row({Value(key), Value(key != 0 && i % 4 != 0 ? 1 : 0),
                           Value(price), Value(0.25)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  if (GetParam()) {
    auto writer = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(writer, fact_schema.Name()));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  const auto fact = context.GetTable(fact_schema.Name());
  ASSERT_TRUE(fact.HasValue()) << fact.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2, 3};
  deferred.integer_peeks = {{1, BinaryOperation::kGreaterThan, 0}};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *fact.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema = fact_schema;
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "class", ValueType::kInt64)});
  auto columnar = std::make_shared<relational_detail::ColumnarTable>();
  for (int64_t base = 0; base < build_rows; base += 2048) {
    relational_detail::ColumnarChunk chunk;
    chunk.InitFromSchema(right.schema, 2048);
    chunk.rows = 2048;
    for (int64_t row = base; row < base + 2048; ++row) {
      chunk.columns[0].ints.push_back(row < fact_rows / run_rows ? row
                                                                 : row * 8);
      chunk.columns[1].ints.push_back(row % 3);
    }
    columnar->AppendChunk(std::move(chunk));
  }
  right.SetColumnarTable(std::move(columnar), true);
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto lk = JoinCell("runs", "k");
  const auto rk = JoinCell("b", "k");
  const auto klass = JoinCell("b", "class");
  const auto amount = JoinCell("runs", "price");
  const auto discount = JoinCell("runs", "discount");
  const auto product =
      BinaryExpressionExp(amount, BinaryOperation::kMultiply, discount);
  const auto discounted = BinaryExpressionExp(
      amount, BinaryOperation::kMultiply,
      BinaryExpressionExp(ConstantValueExp(Value(1.0)),
                          BinaryOperation::kSubtract, discount));
  const auto equal = BinaryExpressionExp(lk, BinaryOperation::kEquals, rk);
  const std::array measures{amount, product, discounted};
  for (size_t mode = 0; mode < measures.size(); ++mode) {
    SCOPED_TRACE(mode);
    const auto sum =
        AggregateExpressionExp(AggregationType::kSum, measures[mode]);
    SelectStatement statement({{"k", lk}, {"class", klass}, {"total", sum}},
                              {"runs", "b"}, nullptr);
    statement.SetGroupBy({lk, rk, klass});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    fusion.topn_limit = 2;
    fusion.output_order = {{sum, false, false}, {lk, true, false}};
    const std::array<double, 3> scale{1.0, 0.25, 0.75};
    const double total = 12.0 * matches_per_run * scale[mode];
    const std::vector<Row> expected{Row({Value(12), Value(0), Value(total)}),
                                    Row({Value(25), Value(1), Value(total)})};

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion,
        &deferred);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    auto& rows = result_opt->rows;
    std::ranges::sort(rows, [](const Row& a, const Row& b) {
      return a[2].AsDouble() == b[2].AsDouble()
                 ? a[0].AsInt64() < b[0].AsInt64()
                 : a[2].AsDouble() > b[2].AsDouble();
    });
    ASSERT_GE(rows.size(), expected.size());
    EXPECT_TRUE(std::equal(expected.begin(), expected.end(), rows.begin()));
  }
  relational_detail::Relation row_build;
  row_build.schema = right.schema;
  if (GetParam()) {
    row_build.rows.reserve(build_rows);
    for (int64_t i = 0; i < build_rows; ++i) {
      row_build.rows.emplace_back(std::vector<Value>{
          Value(i < fact_rows / run_rows ? i : i * 8), Value(i % 3)});
    }
  }
  const ScopedQueryParallelismBudget one_worker(&active, 1);
  for (size_t mode = 0; mode < measures.size(); ++mode) {
    SCOPED_TRACE(mode);
    const auto sum =
        AggregateExpressionExp(AggregationType::kSum, measures[mode]);
    SelectStatement statement({{"class", klass}, {"total", sum}}, {"runs", "b"},
                              nullptr);
    statement.SetGroupBy({klass});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    deferred.integer_peeks =
        mode == 0
            ? std::vector<IntegerPeekCompare>{{1, BinaryOperation::kNotEquals,
                                               0}}
            : std::vector<IntegerPeekCompare>{
                  {1, BinaryOperation::kGreaterThan, 0}};
    deferred.runtime_filter = {
        .group = RuntimeFilterBuilder::FromKeys({4, 6, 7}), .column = 0};
    if (mode == 0) {
      deferred.runtime_filter.extra = {
          {.group = RuntimeFilterBuilder::FromKeys({1}), .column = 1}};
    }
    const std::array<double, 3> scale{1.0, 0.25, 0.75};
    const std::vector<Row> expected{
        Row({Value(0), Value(6.0 * matches_per_run * scale[mode])}),
        Row({Value(1), Value(11.0 * matches_per_run * scale[mode])})};
    const auto& build = GetParam() && mode == 0 ? row_build : right;

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, build, {equal}, JoinType::kInner, nullptr, {}, &fusion,
        &deferred);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

TEST_P(StreamGroupedJoinTest,
       PackedCompositeJoinGroupsProfitByDateAndBuildKey) {
  using Op = BinaryOperation;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "seq", ValueType::kInt64),
                             JoinColumn("p", "day", ValueType::kDate),
                             JoinColumn("p", "price", ValueType::kDouble),
                             JoinColumn("p", "discount", ValueType::kDouble),
                             JoinColumn("p", "units", ValueType::kDouble)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "seq", ValueType::kInt64),
                              JoinColumn("b", "name", ValueType::kVarChar),
                              JoinColumn("b", "cost", ValueType::kDouble)});
  left.rows = {
      Row({Value(1), Value(2), Value::DateFromDays(-1), Value(20.0), Value(0.5),
           Value(2.0)}),
      Row({Value(1), Value(2), Value::DateFromDays(366), Value(16.0),
           Value(0.25), Value(2.0)}),
      Row({Value(1), Value(3), Value::DateFromDays(366), Value(8.0),
           Value(0.25), Value(1.0)}),
      Row({Value(1), Value(3), Value::DateFromDays(366), Value(), Value(0.25),
           Value(1.0)}),
      Row({Value(2), Value(3), Value(), Value(12.0), Value(0.25), Value(2.0)}),
      Row({Value(2), Value(5), Value::DateFromDays(366), Value(100.0),
           Value(0.0), Value(1.0)})};
  right.rows = {Row({Value(1), Value(2), Value("a"), Value(3.0)}),
                Row({Value(1), Value(3), Value("a"), Value(2.0)}),
                Row({Value(2), Value(3), Value("b"), Value(4.0)})};
  ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto name = JoinCell("b", "name");
  const auto year = FunctionCallExp("extract_year", {JoinCell("p", "day")});
  const auto discounted = BinaryExpressionExp(
      JoinCell("p", "price"), Op::kMultiply,
      BinaryExpressionExp(ConstantValueExp(Value(1.0)), Op::kSubtract,
                          JoinCell("p", "discount")));
  const auto expense = BinaryExpressionExp(JoinCell("b", "cost"), Op::kMultiply,
                                           JoinCell("p", "units"));
  const auto profit = BinaryExpressionExp(discounted, Op::kSubtract, expense);
  const auto sum = AggregateExpressionExp(AggregationType::kSum, profit);
  SelectStatement statement({{"name", name}, {"year", year}, {"profit", sum}},
                            {"p", "b"}, nullptr);
  statement.SetGroupBy({name, year});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  fusion.columnar_output = true;
  const std::vector<Expression> predicates{
      BinaryExpressionExp(JoinCell("p", "k"), Op::kEquals, JoinCell("b", "k")),
      BinaryExpressionExp(JoinCell("p", "seq"), Op::kEquals,
                          JoinCell("b", "seq"))};
  const std::vector<Row> expected{Row({Value("a"), Value(1969), Value(4.0)}),
                                  Row({Value("a"), Value(1971), Value(10.0)}),
                                  Row({Value("b"), Value(), Value(1.0)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, predicates, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, FullColumnarJoinCountsNullExtendedRows) {
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "label", ValueType::kVarChar)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "label", ValueType::kVarChar)});
  left.rows = {Row({Value(1), Value("matched on left")}),
               Row({Value(2), Value("left only")}),
               Row({Value(), Value("left null key")})};
  right.rows = {Row({Value(1), Value("matched on right")}),
                Row({Value(1), Value("matched on right")}),
                Row({Value(3), Value("right only")}),
                Row({Value(), Value("right null key")})};
  ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto sum_missing = [](const char* alias) {
    const Expression missing = std::make_shared<UnaryExpression>(
        JoinCell(alias, "label"), UnaryOperation::kIsNull);
    const Expression indicator = std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{
            {missing, ConstantValueExp(Value(1))}},
        ConstantValueExp(Value(0)));
    return AggregateExpressionExp(AggregationType::kSum, indicator);
  };
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  SelectStatement statement({{"l_missing", sum_missing("p")},
                             {"r_missing", sum_missing("b")},
                             {"n", count}},
                            {"p", "b"}, nullptr);
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto eq = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));
  const std::vector<Row> expected{Row({Value(2), Value(2), Value(6)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {eq}, JoinType::kFull, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, ParallelPackedGroupKeysMergeNullableExtrema) {
  constexpr int64_t group_count = 19000;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "g", ValueType::kInt64),
                             JoinColumn("p", "part", ValueType::kInt64),
                             JoinColumn("p", "value", ValueType::kVarChar)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64)});
  for (int64_t key = 1; key >= 0; --key) {
    for (int64_t g = 0; g < group_count; ++g) {
      const Value label =
          g % 5 == 0 ? Value() : Value(key == 0 ? "alpha" : "omega");
      left.rows.emplace_back(
          std::vector<Value>{Value(key), Value(g), Value(g % 3), label});
    }
  }
  right.rows = {Row({Value(0)}), Row({Value(1)})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto key = JoinCell("p", "g");
  const auto part = JoinCell("p", "part");
  const auto label = JoinCell("p", "value");
  const auto minimum = AggregateExpressionExp(AggregationType::kMin, label);
  const auto maximum = AggregateExpressionExp(AggregationType::kMax, label);
  const auto count = AggregateExpressionExp(AggregationType::kCount, label);
  SelectStatement statement({{"g", key},
                             {"part", part},
                             {"lo", minimum},
                             {"hi", maximum},
                             {"n", count}},
                            {"p", "b"}, nullptr);
  statement.SetGroupBy({key, part});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto equal = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));
  std::vector<Row> expected;
  for (int64_t g = 0; g < group_count; ++g) {
    const bool missing = g % 5 == 0;
    expected.emplace_back(std::vector<Value>{
        Value(g), Value(g % 3), missing ? Value() : Value("alpha"),
        missing ? Value() : Value("omega"), Value(missing ? 0 : 2)});
  }

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  auto& rows = result_opt->rows;
  std::ranges::sort(rows, {}, [](const Row& row) { return row[0].AsInt64(); });
  EXPECT_EQ(rows, expected);
}

TEST_P(StreamGroupedJoinTest, CompositeFanoutBalancesBothKeysAcrossWorkers) {
  using Op = BinaryOperation;
  constexpr int64_t repeats = 1024;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "seq", ValueType::kInt64),
                             JoinColumn("p", "v", ValueType::kDouble)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "seq", ValueType::kInt64)});
  for (int64_t i = 0; i < repeats; ++i) {
    left.rows.emplace_back(std::vector<Value>{Value(1), Value(1), Value(2.0)});
    left.rows.emplace_back(std::vector<Value>{Value(1), Value(2), Value(3.0)});
    left.rows.emplace_back(std::vector<Value>{Value(1), Value(3), Value(4.0)});
    left.rows.emplace_back(std::vector<Value>{Value(1), Value(), Value(5.0)});
  }
  for (int64_t i = 0; i < 512; ++i) {
    right.rows.emplace_back(std::vector<Value>{Value(1), Value(1)});
  }
  right.rows.emplace_back(std::vector<Value>{Value(1), Value(2)});
  right.rows.emplace_back(std::vector<Value>{Value(1), Value()});
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto key = JoinCell("p", "seq");
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, JoinCell("p", "v"));
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  SelectStatement statement({{"seq", key}, {"s", sum}, {"n", count}},
                            {"p", "b"}, nullptr);
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const std::vector<Expression> predicates{
      BinaryExpressionExp(JoinCell("p", "k"), Op::kEquals, JoinCell("b", "k")),
      BinaryExpressionExp(key, Op::kEquals, JoinCell("b", "seq"))};
  const std::vector<Row> expected{
      Row({Value(1), Value(static_cast<double>(1024 * repeats)),
           Value(512 * repeats)}),
      Row({Value(2), Value(static_cast<double>(3 * repeats)), Value(repeats)}),
      Row({Value(3), Value(static_cast<double>(4 * repeats)), Value(repeats)}),
      Row({Value(), Value(static_cast<double>(5 * repeats)), Value(repeats)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, predicates, JoinType::kLeft, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, GenericGroupedMeasuresUseCaseAndDateSemantics) {
  using Op = BinaryOperation;
  using Agg = AggregationType;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "day", ValueType::kDate),
                             JoinColumn("p", "amount", ValueType::kDouble),
                             JoinColumn("p", "rate", ValueType::kDouble),
                             JoinColumn("p", "label", ValueType::kVarChar),
                             JoinColumn("p", "qty", ValueType::kInt64)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "fee", ValueType::kDouble)});
  left.rows = {
      Row({Value(1), Value::DateFromDays(-1), Value(8.0), Value(0.5),
           Value("active"), Value(3)}),
      Row({Value(1), Value::DateFromDays(32), Value(4.0), Value(0.25),
           Value("archived"), Value(2)}),
      Row({Value(1), Value(), Value(4.0), Value(), Value("active"), Value()}),
      Row({Value(2), Value::DateFromDays(0), Value(8.0), Value(0.5), Value(),
           Value(5)})};
  right.rows = {Row({Value(1), Value(2.0)}), Row({Value(2), Value(4.0)})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto k = JoinCell("p", "k");
  const auto label = JoinCell("p", "label");
  const auto day = JoinCell("p", "day");
  const auto qty = JoinCell("p", "qty");
  const auto amount = JoinCell("p", "amount");
  const auto rate = JoinCell("p", "rate");
  const auto fee = JoinCell("b", "fee");
  const auto product = BinaryExpressionExp(amount, Op::kMultiply, rate);
  const auto normalized =
      FunctionCallExp("coalesce", {product, ConstantValueExp(Value(0.0))});
  const auto refunded = BinaryExpressionExp(
      amount, Op::kMultiply,
      BinaryExpressionExp(ConstantValueExp(Value(1.0)), Op::kSubtract, rate));
  const auto expense = BinaryExpressionExp(fee, Op::kMultiply, amount);
  const auto profit = BinaryExpressionExp(refunded, Op::kSubtract, expense);
  const auto is_label = [&](const char* name) {
    return BinaryExpressionExp(label, Op::kEquals,
                               ConstantValueExp(Value(name)));
  };
  const auto active = is_label("active");
  const auto known = BinaryExpressionExp(active, Op::kOr, is_label("archived"));
  const auto is_live =
      BinaryExpressionExp(label, Op::kLike, ConstantValueExp(Value("act%")));
  const auto choose = [](Expression cond, Expression yes,
                         const Value& no) -> Expression {
    return std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{{cond, yes}},
        ConstantValueExp(no));
  };
  const auto agg = [](Agg type, const Expression& value) {
    return AggregateExpressionExp(type, value);
  };
  const auto date_aggregates = [&](const char* name) {
    return agg(Agg::kSum, FunctionCallExp(name, {day}));
  };
  SelectStatement statement(
      {{"k", k},
       {"label", agg(Agg::kMin, label)},
       {"n", agg(Agg::kCount, nullptr)},
       {"year", date_aggregates("extract_year")},
       {"month", date_aggregates("extract_month")},
       {"day", date_aggregates("extract_day")},
       {"prod", agg(Agg::kSum, product)},
       {"coalesced", agg(Agg::kAvg, normalized)},
       {"refunded", agg(Agg::kSum, refunded)},
       {"profit", agg(Agg::kSum, profit)},
       {"flags",
        agg(Agg::kSum, choose(known, ConstantValueExp(Value(1)), Value(0)))},
       {"active_qty", agg(Agg::kSum, choose(active, qty, Value(0)))},
       {"live_revenue", agg(Agg::kSum, choose(is_live, refunded, Value()))}},
      {"p", "b"}, nullptr);
  statement.SetGroupBy({k});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto eq = BinaryExpressionExp(k, Op::kEquals, JoinCell("b", "k"));
  const std::vector<Row> expected{
      Row({Value(1), Value("active"), Value(3), Value(3939), Value(14),
           Value(33), Value(5.0), Value(5.0 / 3.0), Value(7.0), Value(-17.0),
           Value(3), Value(3), Value(4.0)}),
      Row({Value(2), Value(), Value(1), Value(1970), Value(1), Value(1),
           Value(4.0), Value(4.0), Value(4.0), Value(-28.0), Value(0), Value(0),
           Value()})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {eq}, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, DeferredBuildCaseCachesRangeAndTextConditions) {
  using Op = BinaryOperation;
  using Agg = AggregationType;
  const Schema schema("events",
                      {JoinColumn("events", "k", ValueType::kInt64),
                       JoinColumn("events", "amount", ValueType::kDouble),
                       JoinColumn("events", "discount", ValueType::kDouble)});
  {
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    for (int i = 0; i < 256; ++i) {
      for (const auto& row : {Row({Value(1), Value(8.0), Value(0.5)}),
                              Row({Value(2), Value(4.0), Value(0.25)}),
                              Row({Value(3), Value(2.0), Value()}),
                              Row({Value(4), Value(), Value(0.5)})}) {
        ASSERT_SUCCESS(table.Value().Insert(writer.txn_, row).GetStatus());
      }
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  if (GetParam()) {
    auto writer = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(writer, schema.Name()));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(schema.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema = schema;
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "weight", ValueType::kInt64),
                              JoinColumn("b", "offset", ValueType::kInt64),
                              JoinColumn("b", "label", ValueType::kVarChar)});
  right.rows = {Row({Value(1), Value(7), Value(3), Value("active")}),
                Row({Value(2), Value(7), Value(7), Value("archived")}),
                Row({Value(3), Value(), Value(3), Value()}),
                Row({Value(4), Value(2), Value(0), Value("active-new")})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto k = JoinCell("b", "k");
  const auto amount = JoinCell("events", "amount");
  const auto discount = JoinCell("events", "discount");
  const auto adjusted = BinaryExpressionExp(amount, Op::kSubtract, discount);
  const auto adjusted_weight = BinaryExpressionExp(
      JoinCell("b", "weight"), Op::kSubtract, JoinCell("b", "offset"));
  const auto gt0 = BinaryExpressionExp(adjusted_weight, Op::kGreaterThan,
                                       ConstantValueExp(Value(0)));
  const auto le4 = BinaryExpressionExp(adjusted_weight, Op::kLessThanEquals,
                                       ConstantValueExp(Value(4)));
  const auto in_range = BinaryExpressionExp(gt0, Op::kAnd, le4);
  const auto label = JoinCell("b", "label");
  const auto prefix =
      BinaryExpressionExp(label, Op::kLike, ConstantValueExp(Value("act%")));
  const auto active = BinaryExpressionExp(label, Op::kEquals,
                                          ConstantValueExp(Value("active")));
  const auto archived = BinaryExpressionExp(
      label, Op::kEquals, ConstantValueExp(Value("archived")));
  const auto recognized = BinaryExpressionExp(active, Op::kOr, archived);
  const auto tally = [](Agg type, const Expression& cond, Expression value,
                        const Value& other) {
    const Expression branch = std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{{cond, value}},
        ConstantValueExp(other));
    return AggregateExpressionExp(type, branch);
  };
  const auto one = ConstantValueExp(Value(1));
  SelectStatement statement(
      {{"k", k},
       {"in_range", tally(Agg::kSum, in_range, one, Value(0))},
       {"known", tally(Agg::kCount, recognized, amount, Value())},
       {"active", tally(Agg::kSum, prefix, amount, Value())},
       {"avg_net", tally(Agg::kAvg, in_range, adjusted, Value(0.0))}},
      {"events", "b"}, nullptr);
  statement.SetGroupBy({k});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto equality =
      BinaryExpressionExp(JoinCell("events", "k"), Op::kEquals, k);
  const std::vector<Row> expected{
      Row({Value(1), Value(256), Value(256), Value(2048.0), Value(7.5)}),
      Row({Value(2), Value(0), Value(256), Value(), Value(0.0)}),
      Row({Value(3), Value(0), Value(0), Value(), Value(0.0)}),
      Row({Value(4), Value(256), Value(0), Value(), Value()})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equality}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, BuildOnlyResidualPreservesUnmatchedLeftGroups) {
  using Op = BinaryOperation;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "score", ValueType::kInt64),
                              JoinColumn("b", "label", ValueType::kVarChar)});
  left.rows = {Row({Value(1)}), Row({Value(2)}), Row({Value(3)}),
               Row({Value()})};
  right.rows = {Row({Value(1), Value(5), Value("visible")}),
                Row({Value(1), Value(), Value("visible")}),
                Row({Value(1), Value(6), Value("hidden")}),
                Row({Value(2), Value(10), Value("hidden")}),
                Row({Value(), Value(8), Value("visible")})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto group = JoinCell("p", "k");
  const auto score = JoinCell("b", "score");
  const auto count = AggregateExpressionExp(AggregationType::kCount, score);
  const auto all = AggregateExpressionExp(AggregationType::kCount, nullptr);
  SelectStatement statement({{"k", group}, {"scored", count}, {"n", all}},
                            {"p", "b"}, nullptr);
  statement.SetGroupBy({group});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const std::vector<Expression> predicates{
      BinaryExpressionExp(group, Op::kEquals, JoinCell("b", "k")),
      BinaryExpressionExp(score, Op::kGreaterThan, ConstantValueExp(Value(3))),
      BinaryExpressionExp(JoinCell("b", "label"), Op::kEquals,
                          ConstantValueExp(Value("visible")))};
  const std::vector<Row> expected{
      Row({Value(1), Value(1), Value(1)}), Row({Value(2), Value(0), Value(1)}),
      Row({Value(3), Value(0), Value(1)}), Row({Value(), Value(0), Value(1)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, predicates, JoinType::kLeft, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest,
       DeferredOrderedGroupsAndPackedCountsShareWorkerBoundaries) {
  using Op = BinaryOperation;
  constexpr int64_t fact_rows = 32768;
  constexpr int64_t per_group = 1000;
  constexpr int64_t shuffled_period = 8192;
  const Schema schema(
      "ordered_fact",
      {JoinColumn("ordered_fact", "g", ValueType::kInt64),
       JoinColumn("ordered_fact", "k", ValueType::kInt64),
       JoinColumn("ordered_fact", "price", ValueType::kDouble),
       JoinColumn("ordered_fact", "qty", ValueType::kInt64),
       JoinColumn("ordered_fact", "shuffled", ValueType::kInt64)});
  {
    auto writer = database_->BeginContext();
    auto fact = database_->CreateTable(writer, schema);
    ASSERT_TRUE(fact.HasValue()) << fact.GetStatus();
    for (int64_t i = 0; i < fact_rows; ++i) {
      ASSERT_SUCCESS(
          fact.Value()
              .Insert(writer.txn_,
                      Row({Value((i / per_group) - 8), Value(i % 4), Value(3.0),
                           Value(2), Value(i % shuffled_period)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  if (GetParam()) {
    auto writer = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(writer, schema.Name()));
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto context = database_->BeginReadOnlyContext();
  const auto fact = context.GetTable(schema.Name());
  ASSERT_TRUE(fact.HasValue()) << fact.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2, 3, 4};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *fact.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema = schema;
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "tag", ValueType::kVarChar)});
  right.rows = {Row({Value(0), Value("even-0")}),
                Row({Value(2), Value("even-2")})};
  ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto label = JoinCell("b", "tag");
  const auto equal = BinaryExpressionExp(JoinCell("ordered_fact", "k"),
                                         Op::kEquals, JoinCell("b", "k"));
  const auto product =
      BinaryExpressionExp(JoinCell("ordered_fact", "price"), Op::kMultiply,
                          JoinCell("ordered_fact", "qty"));
  const auto sum = AggregateExpressionExp(AggregationType::kSum, product);
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  enum class Query { kOrderedSum, kGroupedCount, kShuffledCount };
  for (const Query query :
       {Query::kOrderedSum, Query::kGroupedCount, Query::kShuffledCount}) {
    SCOPED_TRACE(static_cast<int>(query));
    const bool count_by_label = query != Query::kOrderedSum;
    const bool shuffled = query == Query::kShuffledCount;
    const auto group = JoinCell("ordered_fact", shuffled ? "shuffled" : "g");
    std::vector<NamedExpression> select{{"g", group}};
    std::vector<Expression> groups{group};
    if (count_by_label) {
      select.emplace_back("tag", label);
      groups.push_back(label);
    }
    select.emplace_back("total", count_by_label ? count : sum);
    SelectStatement statement(std::move(select), {"ordered_fact", "b"},
                              nullptr);
    statement.SetGroupBy(std::move(groups));
    if (count_by_label) {
      statement.SetHaving(
          BinaryExpressionExp(count, Op::kGreaterThan,
                              ConstantValueExp(Value(shuffled ? 3 : 200))));
    }
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    fusion.columnar_output = true;
    if (!count_by_label) {
      fusion.post_having_active = true;
      fusion.post_having_op = Op::kGreaterThan;
      fusion.post_having_constant_or_factor = 2500.0;
    }
    std::vector<Row> expected;
    if (shuffled) {
      for (int64_t g = 0; g < shuffled_period; g += 2) {
        expected.emplace_back(std::vector<Value>{
            Value(g), Value(g % 4 == 0 ? "even-0" : "even-2"), Value(4)});
      }
    }
    for (int64_t g = -8; !shuffled && g < (fact_rows / per_group) - 8; ++g) {
      if (count_by_label) {
        expected.emplace_back(
            std::vector<Value>{Value(g), Value("even-0"), Value(250)});
        expected.emplace_back(
            std::vector<Value>{Value(g), Value("even-2"), Value(250)});
      } else {
        expected.emplace_back(std::vector<Value>{Value(g), Value(3000.0)});
      }
    }

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion,
        &deferred);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    EXPECT_TRUE(fusion.post_having_applied);
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    auto& rows = result_opt->rows;
    if (shuffled) {
      std::ranges::sort(rows, {},
                        [](const Row& row) { return row[0].AsInt64(); });
      EXPECT_EQ(rows, expected);
    } else {
      EXPECT_TRUE(std::ranges::is_permutation(rows, expected));
    }
  }
}

TEST_P(StreamGroupedJoinTest, ThreeColumnJoinChecksDenseLeadingKeyAndSuffix) {
  using Op = BinaryOperation;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "day", ValueType::kDate),
                             JoinColumn("p", "seq", ValueType::kInt64),
                             JoinColumn("p", "value", ValueType::kInt64)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "day", ValueType::kDate),
                              JoinColumn("b", "seq", ValueType::kInt64)});
  const Value day = Value::DateFromDays(-5);
  const Value next = Value::DateFromDays(-4);
  left.rows = {Row({Value(-1), day, Value(1), Value(2)}),
               Row({Value(-1), next, Value(1), Value(8)}),
               Row({Value(-1), day, Value(2), Value(4)}),
               Row({Value(-1), Value(), Value(1), Value(64)}),
               Row({Value(0), next, Value(2), Value(16)}),
               Row({Value(1), next, Value(2), Value(32)})};
  ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
  const auto k = JoinCell("p", "k");
  const auto day_key = JoinCell("p", "day");
  const auto seq = JoinCell("p", "seq");
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, JoinCell("p", "value"));
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  SelectStatement statement({{"k", k}, {"s", sum}, {"n", count}}, {"p", "b"},
                            nullptr);
  statement.SetGroupBy({k});
  const std::vector<Expression> predicates{
      BinaryExpressionExp(k, Op::kEquals, JoinCell("b", "k")),
      BinaryExpressionExp(day_key, Op::kEquals, JoinCell("b", "day")),
      BinaryExpressionExp(seq, Op::kEquals, JoinCell("b", "seq"))};
  for (const bool duplicate_leading : {false, true}) {
    SCOPED_TRACE(duplicate_leading);
    right.rows = {Row({Value(-1), day, Value(1)}),
                  Row({Value(0), next, Value(2)}),
                  Row({Value(1), Value(), Value(2)})};
    if (duplicate_leading) {
      right.rows.emplace_back(std::vector<Value>{Value(-1), day, Value(2)});
    }
    if (GetParam()) {
      ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
    }
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    const std::vector<Row> expected{
        Row({Value(-1), Value(duplicate_leading ? 6 : 2),
             Value(duplicate_leading ? 2 : 1)}),
        Row({Value(0), Value(16), Value(1)})};

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, predicates, JoinType::kInner, nullptr, {},
        &fusion);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

TEST_P(StreamGroupedJoinTest, ParallelGroupsMergeDistinctAndStatisticStates) {
  using Agg = AggregationType;
  constexpr int64_t fact_rows = 32768;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "a", ValueType::kInt64),
                             JoinColumn("p", "b", ValueType::kInt64),
                             JoinColumn("p", "qty", ValueType::kInt64)});
  right.schema = Schema("d", {JoinColumn("d", "k", ValueType::kInt64)});
  for (int64_t i = 0; i < fact_rows; ++i) {
    const int64_t segment = i / (fact_rows / 4);
    const int64_t a = i % 2;
    const Value qty = a == 0 && segment == 0 ? Value() : Value(segment - 1);
    left.rows.emplace_back(
        std::vector<Value>{Value(1), Value(a), Value(4), qty});
  }
  right.rows = {Row({Value(1)}), Row({Value(2)})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto a = JoinCell("p", "a");
  const auto b = JoinCell("p", "b");
  const auto qty = JoinCell("p", "qty");
  const auto count = AggregateExpressionExp(Agg::kCount, qty, true);
  const auto variance = AggregateExpressionExp(Agg::kVarPop, qty);
  const auto sum = AggregateExpressionExp(Agg::kSum, qty);
  SelectStatement statement({{"a", a},
                             {"b", b},
                             {"distinct_qty", count},
                             {"variance", variance},
                             {"sum", sum}},
                            {"p", "d"}, nullptr);
  statement.SetGroupBy({a, b});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto equal = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("d", "k"));

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  auto& rows = result_opt->rows;
  std::ranges::sort(rows, {}, [](const Row& row) { return row[0].AsInt64(); });
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(0));
  EXPECT_EQ(rows[0][1], Value(4));
  EXPECT_EQ(rows[0][2], Value(3));
  EXPECT_DOUBLE_EQ(rows[0][3].AsDouble(), 2.0 / 3.0);
  EXPECT_EQ(rows[0][4], Value(12288));
  EXPECT_EQ(rows[1],
            Row({Value(1), Value(4), Value(4), Value(1.25), Value(8192)}));
}

TEST(FusedGroupedJoinTest, TextKeyFanoutKeepsIndependentBucketsAcrossWorkers) {
  using Op = BinaryOperation;
  auto database = Database::Create("grouped-text-fanout-" + RandomString());
  ASSERT_TRUE(database.HasValue()) << database.GetStatus();
  auto context = database.Value()->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "tag", ValueType::kVarChar),
                             JoinColumn("p", "class", ValueType::kInt64)});
  right.schema = Schema("b", {JoinColumn("b", "tag", ValueType::kVarChar),
                              JoinColumn("b", "v", ValueType::kInt64)});
  for (int i = 0; i < 1024; ++i) {
    left.rows.emplace_back(std::vector<Value>{Value("shared"), Value(10)});
    left.rows.emplace_back(std::vector<Value>{Value("single"), Value(20)});
    left.rows.emplace_back(std::vector<Value>{Value("missing"), Value(20)});
    left.rows.emplace_back(std::vector<Value>{Value(), Value(30)});
  }
  for (int i = 0; i < 256; ++i) {
    right.rows.emplace_back(std::vector<Value>{Value("shared"), Value(3)});
  }
  right.rows.emplace_back(std::vector<Value>{Value("single"), Value(7)});
  right.rows.emplace_back(std::vector<Value>{Value(), Value(9)});
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto key = JoinCell("p", "class");
  const auto value = JoinCell("b", "v");
  const auto count = AggregateExpressionExp(AggregationType::kCount, value);
  const auto total = AggregateExpressionExp(AggregationType::kSum, value);
  SelectStatement statement({{"class", key}, {"n", count}, {"total", total}},
                            {"p", "b"}, nullptr);
  statement.SetGroupBy({key});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto equal = BinaryExpressionExp(JoinCell("p", "tag"), Op::kEquals,
                                         JoinCell("b", "tag"));
  const std::vector<Row> expected{
      Row({Value(10), Value(262144), Value(786432)}),
      Row({Value(20), Value(1024), Value(7168)}),
      Row({Value(30), Value(0), Value()})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kLeft, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, EmptyScalarJoinFinishesGenericAggregates) {
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "label", ValueType::kVarChar)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64)});
  left.rows = {Row({Value(1), Value("unmatched")}),
               Row({Value(), Value("null key")})};
  right.rows = {Row({Value(2)}), Row({Value()})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto label = JoinCell("p", "label");
  const auto min = AggregateExpressionExp(AggregationType::kMin, label);
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  SelectStatement statement({{"label", min}, {"n", count}}, {"p", "b"},
                            nullptr);
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const auto equal = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_EQ(result_opt->rows, (std::vector<Row>{Row({Value(), Value(0)})}));
}

TEST_P(StreamGroupedJoinTest, BuildGroupsPreserveConditionalDistinctAndStats) {
  using Agg = AggregationType;
  using Op = BinaryOperation;
  constexpr int64_t groups = 8192;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "qty", ValueType::kInt64),
                             JoinColumn("p", "price", ValueType::kDouble)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "eligible", ValueType::kInt64)});
  for (int64_t k = 0; k < groups; ++k) {
    right.rows.emplace_back(std::vector<Value>{Value(k), Value(k % 2)});
  }
  const std::array quantities{Value(-1), Value(3), Value(), Value(2)};
  const std::array prices{Value(2.0), Value(4.0), Value(), Value(6.0)};
  for (size_t repeat = 0; repeat < quantities.size(); ++repeat) {
    for (int64_t k = 0; k < groups; ++k) {
      left.rows.emplace_back(
          std::vector<Value>{Value(k), k < 2 ? Value() : quantities[repeat],
                             k < 2 ? Value() : prices[repeat]});
    }
  }
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto key = JoinCell("b", "k");
  const auto qty = JoinCell("p", "qty");
  const auto price = JoinCell("p", "price");
  const auto keep = BinaryExpressionExp(JoinCell("b", "eligible"), Op::kEquals,
                                        ConstantValueExp(Value(1)));
  const auto conditional = [&](const Value& other) -> Expression {
    return std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{{keep, qty}},
        ConstantValueExp(other));
  };
  const auto distinct =
      AggregateExpressionExp(Agg::kCount, conditional(Value()), true);
  const auto total = AggregateExpressionExp(Agg::kSum, conditional(Value(0)));
  const auto variance = AggregateExpressionExp(Agg::kVarPop, qty);
  const auto stddev = AggregateExpressionExp(Agg::kStddevPop, price);
  SelectStatement count_query({{"k", key}, {"n", distinct}}, {"p", "b"},
                              nullptr);
  SelectStatement stat_query(
      {{"k", key}, {"s", total}, {"variance", variance}, {"stddev", stddev}},
      {"p", "b"}, nullptr);
  count_query.SetGroupBy({key});
  stat_query.SetGroupBy({key});
  auto count_fusion =
      relational_detail::BuildGroupedJoinFusionSpec(count_query);
  auto stat_fusion = relational_detail::BuildGroupedJoinFusionSpec(stat_query);
  const auto equal = BinaryExpressionExp(JoinCell("p", "k"), Op::kEquals, key);

  auto counts = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {},
      &count_fusion);
  auto stats = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {},
      &stat_fusion);

  ASSERT_TRUE(counts.HasValue()) << counts.GetStatus();
  auto& counts_opt = counts.Value();
  if (!counts_opt.has_value()) {
    FAIL();
  }
  ASSERT_TRUE(stats.HasValue()) << stats.GetStatus();
  auto& stats_opt = stats.Value();
  if (!stats_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(counts_opt->EnsureRowsMaterialized());
  ASSERT_SUCCESS(stats_opt->EnsureRowsMaterialized());
  const auto key_of = [](const Row& row) { return row[0].AsInt64(); };
  auto& count_rows = counts_opt->rows;
  auto& stat_rows = stats_opt->rows;
  std::ranges::sort(count_rows, {}, key_of);
  std::ranges::sort(stat_rows, {}, key_of);
  ASSERT_EQ(count_rows.size(), static_cast<size_t>(groups));
  ASSERT_EQ(stat_rows.size(), static_cast<size_t>(groups));
  for (size_t k = 0; k < count_rows.size(); ++k) {
    SCOPED_TRACE(k);
    const bool eligible = k % 2 != 0;
    EXPECT_EQ(count_rows[k], Row({Value(static_cast<int64_t>(k)),
                                  Value(k >= 2 && eligible ? 3 : 0)}));
    EXPECT_EQ(stat_rows[k][0], Value(static_cast<int64_t>(k)));
    EXPECT_EQ(stat_rows[k][1], k == 1 ? Value() : Value(eligible ? 4 : 0));
    if (k < 2) {
      EXPECT_TRUE(stat_rows[k][2].IsNull());
      EXPECT_TRUE(stat_rows[k][3].IsNull());
    } else {
      EXPECT_DOUBLE_EQ(stat_rows[k][2].AsDouble(), 26.0 / 9.0);
      EXPECT_DOUBLE_EQ(stat_rows[k][3].AsDouble(), std::sqrt(8.0 / 3.0));
    }
  }
}

TEST_P(StreamGroupedJoinTest,
       StreamRollupCountDistributionKeepsZeroAndColumnOrder) {
  auto context = database_->BeginReadOnlyContext();
  const auto key = JoinCell("d", "k");
  const auto known =
      AggregateExpressionExp(AggregationType::kCount, JoinCell("f", "v"));
  const auto inputs = InputSchemas(JoinType::kLeft);
  for (const bool count_first : {false, true}) {
    SCOPED_TRACE(count_first);
    auto statement = JoinStatement(JoinType::kLeft);
    statement.SetGroupBy({key});
    statement.SetSelectList({{"k", key}, {"n", known}});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    fusion.rollup_count_distribution = true;
    fusion.rollup_count_col_first = count_first;
    fusion.rollup_select_names =
        count_first ? std::vector<std::string>{"n", "customers"}
                    : std::vector<std::string>{"customers", "n"};
    const std::vector<Row> expected =
        count_first ? std::vector<Row>{Row({Value(0), Value(2)}),
                                       Row({Value(2), Value(2)})}
                    : std::vector<Row>{Row({Value(2), Value(0)}),
                                       Row({Value(2), Value(2)})};

    auto result = relational_detail::TryStreamGroupedBaseJoin(
        context, statement, nullptr, {}, {{0}, {0, 1}}, inputs, &fusion);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    if (GetParam()) {
      EXPECT_TRUE(fusion.rollup_distribution_applied);
    }
    const std::vector<Row> unrolled{
        Row({Value(1), Value(2)}), Row({Value(2), Value(2)}),
        Row({Value(3), Value(0)}), Row({Value(4), Value(0)})};
    EXPECT_TRUE(std::ranges::is_permutation(
        result_opt->rows,
        fusion.rollup_distribution_applied ? expected : unrolled));
  }
}

class StreamJoinDataTest : public StreamGroupedJoinTest {
 protected:
  void LoadPair(const Schema& probe, const Schema& build,
                const std::vector<Row>& fact, const std::vector<Row>& dim) {
    {
      auto writer = database_->BeginContext();
      auto fact_table = database_->CreateTable(writer, probe);
      auto dim_table = database_->CreateTable(writer, build);
      ASSERT_TRUE(fact_table.HasValue()) << fact_table.GetStatus();
      ASSERT_TRUE(dim_table.HasValue()) << dim_table.GetStatus();
      for (const auto& row : fact) {
        ASSERT_SUCCESS(fact_table.Value().Insert(writer.txn_, row).GetStatus());
      }
      for (const auto& row : dim) {
        ASSERT_SUCCESS(dim_table.Value().Insert(writer.txn_, row).GetStatus());
      }
      ASSERT_SUCCESS(writer.PreCommit());
    }
    if (GetParam()) {
      auto writer = database_->BeginContext();
      ASSERT_SUCCESS(database_->CompactTableToTlcs(writer, probe.Name()));
      ASSERT_SUCCESS(database_->CompactTableToTlcs(writer, build.Name()));
      ASSERT_SUCCESS(writer.PreCommit());
    }
  }
};

TEST_P(StreamJoinDataTest,
       StreamSparseAndDenseSelectionVectorsMatchExactCounts) {
  using Op = BinaryOperation;
  constexpr int64_t input_rows = 2048;
  const Schema probe("p", {JoinColumn("p", "k", ValueType::kInt64),
                           JoinColumn("p", "seq", ValueType::kInt64),
                           JoinColumn("p", "kind", ValueType::kInt64)});
  const Schema build("b", {JoinColumn("b", "k", ValueType::kInt64),
                           JoinColumn("b", "day", ValueType::kDate)});
  const std::vector<Row> dimension{Row({Value(-1), Value::DateFromDays(-4)}),
                                   Row({Value(2), Value::DateFromDays(6)}),
                                   Row({Value(4), Value()})};
  std::vector<Row> facts;
  facts.reserve(static_cast<size_t>(input_rows));
  for (int64_t i = 0; i < input_rows; ++i) {
    facts.emplace_back(
        std::vector<Value>{Value((i % 8) - 2), Value(i), Value(1)});
  }
  ASSERT_NO_FATAL_FAILURE(LoadPair(probe, build, facts, dimension));
  auto context = database_->BeginReadOnlyContext();
  std::vector<relational_detail::Relation> inputs(2);
  inputs[0].schema = probe;
  inputs[1].schema = build;
  const auto group = JoinCell("b", "day");
  const auto equal =
      BinaryExpressionExp(JoinCell("p", "k"), Op::kEquals, JoinCell("b", "k"));
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  struct FilterCase {
    const char* column;
    Op op;
    int64_t limit;
    int64_t end;
  };
  const std::array cases{
      FilterCase{
          .column = "kind", .op = Op::kEquals, .limit = 1, .end = input_rows},
      FilterCase{.column = "kind",
                 .op = Op::kNotEquals,
                 .limit = 2,
                 .end = input_rows},
      FilterCase{.column = "seq", .op = Op::kLessThan, .limit = 16, .end = 16},
      FilterCase{
          .column = "seq", .op = Op::kLessThanEquals, .limit = 511, .end = 512},
      FilterCase{.column = "seq",
                 .op = Op::kGreaterThan,
                 .limit = -1,
                 .end = input_rows},
      FilterCase{.column = "seq",
                 .op = Op::kGreaterThanEquals,
                 .limit = 0,
                 .end = input_rows}};
  for (const auto& filter : cases) {
    SCOPED_TRACE(static_cast<int>(filter.op));
    SelectStatement statement({{"day", group}, {"n", count}}, {}, nullptr);
    statement.SetSources(
        {SelectSource("p", "p"),
         SelectSource("b", "b", nullptr, JoinType::kInner, equal)});
    statement.SetGroupBy({group});
    statement.SetWhereClause(
        BinaryExpressionExp(JoinCell("p", filter.column), filter.op,
                            ConstantValueExp(Value(filter.limit))));
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    std::vector<Row> expected;
    expected.reserve(dimension.size());
    for (const auto& row : dimension) {
      expected.emplace_back(std::vector<Value>{row[1], Value(filter.end / 8)});
    }

    auto result = relational_detail::TryStreamGroupedBaseJoin(
        context, statement, nullptr, {}, {{0, 1, 2}, {0, 1}}, inputs, &fusion);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    EXPECT_TRUE(fusion.fired);
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

TEST_P(StreamJoinDataTest, StreamNonnegativeSumUsesScalarAndGroupedFolds) {
  using Op = BinaryOperation;
  const Schema probe("p", {JoinColumn("p", "k", ValueType::kInt64),
                           JoinColumn("p", "v", ValueType::kInt64)});
  const Schema build("b", {JoinColumn("b", "k", ValueType::kInt64),
                           JoinColumn("b", "weight", ValueType::kInt64)});
  const std::vector<Row> dimension{Row({Value(-1), Value(5)}),
                                   Row({Value(2), Value(-1)}),
                                   Row({Value(4), Value(5)})};
  std::vector<Row> facts;
  constexpr int64_t repeats = 256;
  for (int64_t i = 0; i < repeats; ++i) {
    for (int64_t k = -2; k <= 5; ++k) {
      facts.emplace_back(std::vector<Value>{Value(k), Value(k + 2)});
    }
  }
  ASSERT_NO_FATAL_FAILURE(LoadPair(probe, build, facts, dimension));
  auto context = database_->BeginReadOnlyContext();
  std::vector<relational_detail::Relation> inputs(2);
  inputs[0].schema = probe;
  inputs[1].schema = build;
  const auto group = JoinCell("b", "weight");
  const auto equal =
      BinaryExpressionExp(JoinCell("p", "k"), Op::kEquals, JoinCell("b", "k"));
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, JoinCell("p", "v"));
  for (const bool grouped : {false, true}) {
    SCOPED_TRACE(grouped);
    SelectStatement statement(
        grouped ? std::vector<NamedExpression>{{"weight", group}, {"s", sum}}
                : std::vector<NamedExpression>{{"n", count}, {"s", sum}},
        {}, nullptr);
    statement.SetSources(
        {SelectSource("p", "p"),
         SelectSource("b", "b", nullptr, JoinType::kInner, equal)});
    if (grouped) {
      statement.SetGroupBy({group});
    }
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    const std::vector<Row> expected =
        grouped
            ? std::vector<Row>{Row({Value(-1), Value(4 * repeats)}),
                               Row({Value(5), Value(7 * repeats)})}
            : std::vector<Row>{Row({Value(3 * repeats), Value(11 * repeats)})};

    auto result = relational_detail::TryStreamGroupedBaseJoin(
        context, statement, nullptr, {}, {{0, 1}, {0, 1}}, inputs, &fusion);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

TEST_P(StreamJoinDataTest, StreamSparseBuildPreservesSignedPrefixOverflow) {
  using Op = BinaryOperation;
  constexpr int64_t big = int64_t{1} << 32;
  const Schema probe("p", {JoinColumn("p", "k", ValueType::kInt64),
                           JoinColumn("p", "v", ValueType::kInt64)});
  const Schema build("b", {JoinColumn("b", "k", ValueType::kInt64),
                           JoinColumn("b", "g", ValueType::kInt64)});
  const std::vector<Row> dimension{Row({Value(big), Value(1)}),
                                   Row({Value(-big), Value(1)})};
  const std::vector<Row> facts{
      Row({Value(big), Value(INT64_MAX)}), Row({Value(-big), Value(1)}),
      Row({Value(-big), Value(-1)}), Row({Value(3), Value(2)}),
      Row({Value(), Value(2)})};
  ASSERT_NO_FATAL_FAILURE(LoadPair(probe, build, facts, dimension));
  auto context = database_->BeginReadOnlyContext();
  std::vector<relational_detail::Relation> inputs(2);
  inputs[0].schema = probe;
  inputs[1].schema = build;
  const auto group = JoinCell("b", "g");
  const auto equal =
      BinaryExpressionExp(JoinCell("p", "k"), Op::kEquals, JoinCell("b", "k"));
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, JoinCell("p", "v"));
  SelectStatement statement({{"g", group}, {"s", sum}}, {}, nullptr);
  statement.SetSources(
      {SelectSource("p", "p"),
       SelectSource("b", "b", nullptr, JoinType::kInner, equal)});
  statement.SetGroupBy({group});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);

  auto result = relational_detail::TryStreamGroupedBaseJoin(
      context, statement, nullptr, {}, {{0, 1}, {0, 1}}, inputs, &fusion);

  EXPECT_EQ(result.GetStatus(), StatusCode::kIsInfinity);
}

TEST_P(StreamJoinDataTest, DeferredDistinctEmitsPackedAndWideKeysThroughSink) {
  constexpr int64_t domain = 18000;
  constexpr int64_t wide = int64_t{1} << 34;
  const Schema probe("p", {JoinColumn("p", "k", ValueType::kInt64),
                           JoinColumn("p", "day", ValueType::kDate),
                           JoinColumn("p", "g", ValueType::kInt64),
                           JoinColumn("p", "batch", ValueType::kInt64)});
  const Schema build("b", {JoinColumn("b", "k", ValueType::kInt64)});
  const std::vector<Row> dimension{Row({Value(1)}), Row({Value(2)})};
  std::vector<Row> facts;
  std::vector<Row> expected;
  for (int64_t g = 0; g < domain; ++g) {
    const Value day = g % 17 == 0 ? Value() : Value::DateFromDays(g - 8000);
    const Value tag = g % 19 == 0 ? Value(wide + g) : Value(g);
    for (int64_t repeat = 0; repeat < 2; ++repeat) {
      const Value key = g % 13 == 0 ? Value() : Value((g % 3) + 1);
      facts.emplace_back(std::vector<Value>{key, day, tag, Value(g % 4)});
    }
    if (g % 13 != 0 && g % 3 != 2 && g % 4 != 1) {
      expected.emplace_back(std::vector<Value>{day, tag, Value("kept")});
    }
  }
  ASSERT_NO_FATAL_FAILURE(LoadPair(probe, build, facts, dimension));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(probe.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2, 3};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  RuntimeFilterBuilder filter;
  for (size_t i = 0; i < 32; ++i) {
    for (const int64_t batch : {0, 2, 3}) {
      filter.Observe(batch);
    }
  }
  const auto batches = filter.Build();
  ASSERT_TRUE(batches->has_dense_bits());
  deferred.runtime_filter = {.group = batches, .column = 3};
  relational_detail::Relation left, right;
  left.schema = probe;
  right.schema = build;
  right.rows = dimension;
  const auto day = JoinCell("p", "day");
  const auto group = JoinCell("p", "g");
  const auto equal = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.eligible = true;
  fusion.group_keys = {day, group};
  fusion.select_items = {day, group, ConstantValueExp(Value("kept"))};
  fusion.select_names = {"day", "g", "label"};
  fusion.columnar_output = true;
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  std::vector<Row> received;
  Schema received_schema;
  relational_detail::GroupedOutputSink sink;
  sink.begin = [&](const Schema& schema, size_t size,
                   size_t) -> StatusOr<bool> {
    received_schema = schema;
    received.resize(size);
    return true;
  };
  sink.push = [&](size_t, size_t first, std::span<const Value> batch) {
    constexpr size_t width = 3;
    if (batch.size() % width != 0 || first > received.size() ||
        batch.size() / width > received.size() - first) {
      return Status::kInvalidArgument;
    }
    for (size_t i = 0; i < batch.size() / width; ++i) {
      const auto values = batch.subspan(i * width, width);
      received[first + i] =
          Row(std::vector<Value>(values.begin(), values.end()));
    }
    return Status::kSuccess;
  };
  fusion.output_sink = &sink;

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_TRUE(sink.used);
  ASSERT_EQ(received_schema.ColumnCount(), 3U);
  EXPECT_EQ(received_schema.GetColumn(0).Type(), ValueType::kDate);
  EXPECT_EQ(received_schema.GetColumn(2).Type(), ValueType::kVarChar);
  ASSERT_EQ(received.size(), expected.size());
  ASSERT_TRUE(std::ranges::all_of(received, [](const Row& row) {
    return row.values_.size() == 3 && row[1].type == ValueType::kInt64;
  }));
  const auto by_tag = [](const Row& row) { return row[1].AsInt64(); };
  std::ranges::sort(received, {}, by_tag);
  std::ranges::sort(expected, {}, by_tag);
  EXPECT_EQ(received, expected);
}

TEST_P(StreamJoinDataTest,
       DeferredDistinctBitmapCombinesDenseAndNullableInputs) {
  constexpr int64_t groups = 40000;
  constexpr int64_t selected_start = 1000;
  const Schema probe("p", {JoinColumn("p", "k", ValueType::kInt64),
                           JoinColumn("p", "day", ValueType::kDate),
                           JoinColumn("p", "region", ValueType::kInt64),
                           JoinColumn("p", "marker", ValueType::kInt64),
                           JoinColumn("p", "seq", ValueType::kInt64)});
  const Schema build("b", {JoinColumn("b", "k", ValueType::kInt64)});
  const std::vector<Row> dimension{Row({Value(1)}), Row({Value(2)})};
  std::vector<Row> facts;
  std::vector<int64_t> dates;
  for (int64_t i = 0; i < groups; ++i) {
    const int64_t day = i - 20000;
    facts.emplace_back(std::vector<Value>{
        Value((i % 4) + 1), Value::DateFromDays(static_cast<int32_t>(day)),
        Value(i % 5), i % 3 == 0 ? Value() : Value(1), Value(i)});
    if (i >= selected_start && i % 4 < 2 && (i % 5 == 0 || i % 5 == 3) &&
        i % 3 == 0) {
      dates.push_back(day);
    }
  }
  ASSERT_NO_FATAL_FAILURE(LoadPair(probe, build, facts, dimension));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(probe.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2, 3, 4};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  std::vector<int64_t> group_filter;
  std::vector<Row> expected;
  for (int64_t day = -20000; day < 20000; ++day) {
    if (day % 7 != 0) {
      group_filter.push_back(day);
    }
  }
  for (const int64_t day : dates) {
    if (day % 7 != 0) {
      expected.emplace_back(std::vector<Value>{
          Value::DateFromDays(static_cast<int32_t>(day)), Value(7)});
    }
  }
  deferred.runtime_filter = {
      .group = RuntimeFilterBuilder::FromKeys(group_filter),
      .column = 1,
      .type = ValueType::kDate,
      .extra = {
          {.group = RuntimeFilterBuilder::FromKeys({0, 3}), .column = 2}}};
  deferred.integer_peeks = {
      {4, BinaryOperation::kGreaterThanEquals, selected_start}};
  deferred.null_peeks = {{3, true}};
  relational_detail::Relation left, right;
  left.schema = probe;
  right.schema = build;
  right.rows = dimension;
  const auto day = JoinCell("p", "day");
  const auto equal = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.eligible = true;
  fusion.group_keys = {day};
  fusion.select_items = {day, ConstantValueExp(Value(7))};
  fusion.select_names = {"day", "label"};
  fusion.columnar_output = true;
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  auto& rows = result_opt->rows;
  std::ranges::sort(rows, {}, [](const Row& row) { return row[0].DateDays(); });
  EXPECT_EQ(rows, expected);
}

TEST_P(StreamJoinDataTest,
       SingletonDistinctUsesBitmapWithNullableKeysAndFilters) {
  constexpr int64_t size = 1031;
  const Schema probe("p",
                     {JoinColumn("p", "g", ValueType::kInt64),
                      JoinColumn("p", "nullable_g", ValueType::kInt64),
                      JoinColumn("p", "filter", ValueType::kInt64),
                      JoinColumn("p", "nullable_filter", ValueType::kInt64)});
  const Schema build("b", {JoinColumn("b", "k", ValueType::kInt64)});
  std::vector<Row> facts;
  facts.reserve(static_cast<size_t>(size));
  for (int64_t i = 0; i < size; ++i) {
    facts.emplace_back(std::vector<Value>{
        Value(i - 500), i % 17 == 0 ? Value() : Value(i - 500), Value(i % 13),
        i % 7 == 0 ? Value() : Value(i % 13)});
  }
  ASSERT_NO_FATAL_FAILURE(LoadPair(probe, build, facts, {Row({Value(1)})}));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(probe.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2, 3};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema = probe;
  right.rows.emplace_back();
  for (const bool nullable_key : {false, true}) {
    for (const bool nullable_filter : {false, true}) {
      for (const bool narrow : {false, true}) {
        for (const bool bounded : {false, true}) {
          SCOPED_TRACE(::testing::Message()
                       << nullable_key << nullable_filter << narrow << bounded);
          const int64_t high = narrow ? 2 : 12;
          RuntimeFilterBuilder filter;
          for (size_t i = 0; i < 32; ++i) {
            for (int64_t v = 0; v <= high; ++v) {
              filter.Observe(v);
            }
          }
          const auto keep = filter.Build();
          ASSERT_TRUE(keep->has_dense_bits());
          deferred.runtime_filter = {
              .group = keep, .column = nullable_filter ? slot_t{3} : slot_t{2}};
          if (bounded) {
            std::vector<int64_t> bounds;
            for (int64_t v = -400; v <= 400; ++v) {
              bounds.push_back(v);
            }
            deferred.runtime_filter.extra = {
                {.group = RuntimeFilterBuilder::FromKeys(bounds),
                 .column = nullable_key ? slot_t{1} : slot_t{0}}};
          }
          const auto key = JoinCell("p", nullable_key ? "nullable_g" : "g");
          relational_detail::GroupedJoinFusionSpec fusion;
          fusion.eligible = true;
          fusion.group_keys = {key};
          fusion.select_items = {key};
          fusion.select_names = {"value"};
          bool any_null = false;
          std::vector<Row> expected;
          for (int64_t i = 0; i < size; ++i) {
            if ((nullable_filter && i % 7 == 0) || i % 13 > high) {
              continue;
            }
            if (nullable_key && i % 17 == 0) {
              any_null |= !bounded;
              continue;
            }
            if (!bounded || (i >= 100 && i <= 900)) {
              expected.emplace_back(std::vector<Value>{Value(i - 500)});
            }
          }
          if (any_null) {
            expected.insert(expected.begin(), Row({Value()}));
          }

          using Op = BinaryOperation;
          const std::array peeks{
              IntegerPeekCompare{
                  .column = 2, .op = Op::kNotEquals, .constant = -1},
              IntegerPeekCompare{
                  .column = 2, .op = Op::kLessThan, .constant = 13},
              IntegerPeekCompare{
                  .column = 2, .op = Op::kLessThanEquals, .constant = 12},
              IntegerPeekCompare{
                  .column = 2, .op = Op::kGreaterThan, .constant = -1},
              IntegerPeekCompare{
                  .column = 2, .op = Op::kGreaterThanEquals, .constant = 0}};
          if (bounded && (nullable_key || nullable_filter)) {
            const size_t idx = (nullable_key ? 3U : 0U) +
                               (nullable_filter ? (narrow ? 2U : 1U) : 0U);
            deferred.integer_peeks = {peeks[idx - 1]};
          } else {
            deferred.integer_peeks.clear();
          }
          relational_detail::GroupedOutputSink sink;
          std::vector<Row> received;
          if (!bounded && !narrow) {
            sink.begin = [&](const Schema& schema, size_t count,
                             size_t workers) -> StatusOr<bool> {
              if (schema.ColumnCount() != 1 || workers != 1) {
                return Status::kInvalidArgument;
              }
              received.reserve(count);
              return true;
            };
            sink.push = [&](size_t worker, size_t first,
                            std::span<const Value> values) {
              if (worker != 0 || first != received.size()) {
                return Status::kInvalidArgument;
              }
              for (const auto& value : values) {
                received.emplace_back(Row({value}));
              }
              return Status::kSuccess;
            };
            fusion.output_sink = &sink;
          }

          auto result = relational_detail::TryFusedGroupedJoin(
              context, left, right, {}, JoinType::kInner, nullptr, {}, &fusion,
              &deferred);

          ASSERT_TRUE(result.HasValue()) << result.GetStatus();
          auto& result_opt = result.Value();
          if (!result_opt.has_value()) {
            FAIL();
          }
          if (fusion.output_sink != nullptr) {
            EXPECT_TRUE(sink.used);
            EXPECT_TRUE(std::ranges::is_permutation(received, expected));
          } else {
            EXPECT_EQ(result_opt->rows, expected);
          }
        }
      }
    }
  }
}

TEST_P(StreamGroupedJoinTest, DistinctPairsPreserveNullsWithSparseBuildKeys) {
  constexpr int64_t high = int64_t{1} << 40;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "g", ValueType::kInt64),
                             JoinColumn("p", "day", ValueType::kDate)});
  left.rows = {Row({Value(high), Value(-2), Value::DateFromDays(5)}),
               Row({Value(high), Value(-2), Value::DateFromDays(5)}),
               Row({Value(-high), Value(2), Value()}),
               Row({Value(-high), Value(), Value()}),
               Row({Value(), Value(3), Value::DateFromDays(3)}),
               Row({Value(42), Value(4), Value::DateFromDays(1)})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
  }
  const auto group = JoinCell("p", "g");
  const auto day = JoinCell("p", "day");
  const auto equal = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));
  const std::vector<Row> expected{Row({Value(-2), Value::DateFromDays(5)}),
                                  Row({Value(2), Value()}),
                                  Row({Value(), Value()})};
  for (const bool duplicate : {false, true}) {
    SCOPED_TRACE(duplicate);
    relational_detail::Relation right;
    right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64)});
    right.rows = {Row({Value(high)}), Row({Value(-high)})};
    if (duplicate) {
      right.rows.push_back(right.rows.back());
    }
    relational_detail::GroupedJoinFusionSpec fusion;
    fusion.eligible = true;
    fusion.group_keys = {group, day};
    fusion.select_items = {group, day};
    fusion.select_names = {"g", "day"};

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

TEST_P(StreamGroupedJoinTest,
       StreamWriteContextSeesOwnRowsWithoutChangingSnapshot) {
  using Op = BinaryOperation;
  const auto key = JoinCell("d", "bucket");
  const auto value = JoinCell("f", "v");
  const auto sum = AggregateExpressionExp(AggregationType::kSum, value);
  const auto shifted =
      BinaryExpressionExp(sum, Op::kAdd, ConstantValueExp(Value(10)));
  const auto cnt = AggregateExpressionExp(AggregationType::kCount, nullptr);
  auto statement = JoinStatement(JoinType::kInner);
  statement.SetSelectList({{"bucket", key}, {"s", shifted}, {"n", cnt}});
  statement.SetGroupBy({key});
  auto old = database_->BeginReadOnlyContext();
  auto writer = database_->BeginContext();
  auto table = writer.GetTable("f");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  ASSERT_SUCCESS(
      table.Value()
          ->Insert(writer.txn_, Row({Value(1), Value(9), Value("private"),
                                     Value(10), Value(0.0), Value(0.0)}))
          .GetStatus());
  const auto inputs = InputSchemas(JoinType::kInner);
  auto old_fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  auto writer_fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
  const std::vector<Row> committed{Row({Value(10), Value(18), Value(5)}),
                                   Row({Value(20), Value(), Value(1)})};
  const std::vector<Row> with_own{Row({Value(10), Value(27), Value(6)}),
                                  Row({Value(20), Value(), Value(1)})};

  auto before = relational_detail::TryStreamGroupedBaseJoin(
      old, statement, nullptr, {}, {{0, 1}, {0, 1}}, inputs, &old_fusion);
  auto during = relational_detail::TryStreamGroupedBaseJoin(
      writer, statement, nullptr, {}, {{0, 1}, {0, 1}}, inputs, &writer_fusion);

  ASSERT_TRUE(before.HasValue()) << before.GetStatus();
  ASSERT_TRUE(during.HasValue()) << during.GetStatus();
  auto& before_opt = before.Value();
  if (!before_opt.has_value()) {
    FAIL();
  }
  auto& during_opt = during.Value();
  if (!during_opt.has_value()) {
    FAIL();
  }
  EXPECT_TRUE(std::ranges::is_permutation(before_opt->rows, committed));
  EXPECT_TRUE(std::ranges::is_permutation(during_opt->rows, with_own));
  EXPECT_EQ(writer.Abort(), Status::kSuccess);
}

TEST_P(StreamJoinDataTest, DistinctBitmapIntersectsSortedJoinAndFilterRanges) {
  constexpr int64_t size = 16384;
  constexpr int64_t first_build_key = 4096;
  constexpr int64_t last_build_key = 15000;
  const Schema probe("p", {JoinColumn("p", "k", ValueType::kInt64),
                           JoinColumn("p", "g", ValueType::kInt64),
                           JoinColumn("p", "seq", ValueType::kInt64),
                           JoinColumn("p", "extra", ValueType::kInt64)});
  const Schema build("b", {JoinColumn("b", "k", ValueType::kInt64)});
  std::vector<Row> facts;
  std::vector<Row> dimension;
  for (int64_t i = 0; i < size; ++i) {
    facts.emplace_back(
        std::vector<Value>{Value(i), i % 7 == 0 ? Value() : Value(i), Value(i),
                           i % 13 == 0 ? Value() : Value(i)});
    if (i >= first_build_key && i <= last_build_key) {
      dimension.emplace_back(std::vector<Value>{Value(i)});
    }
  }
  ASSERT_NO_FATAL_FAILURE(LoadPair(probe, build, facts, dimension));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(probe.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2, 3};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  RuntimeFilterBuilder keep;
  RuntimeFilterBuilder sparse, extra, reject_all;
  for (int64_t i = 4102; i <= 12287; ++i) {
    keep.Observe(i);
    if (i % 3 != 0) {
      sparse.Observe(i);
    }
    if (i >= 5500 && i % 5 != 0) {
      extra.Observe(i);
    }
  }
  const auto contiguous_filter = keep.Build();
  const auto sparse_filter = sparse.Build();
  const auto extra_filter = extra.Build(false, 0);
  ASSERT_TRUE(contiguous_filter->has_dense_bits());
  ASSERT_TRUE(sparse_filter->has_dense_bits());
  ASSERT_TRUE(extra_filter->has_dense_bits());
  relational_detail::Relation left, right;
  left.schema = probe;
  right.schema = build;
  right.rows = dimension;
  const auto group = JoinCell("p", "g");
  relational_detail::Relation joined;
  joined.schema = left.schema + right.schema;
  auto program = BytecodeCompiler::CompileRowCached(group, joined.schema);
  ASSERT_TRUE(program.has_value());
  const std::vector<BytecodeProgram> programs{*program};
  const std::vector<ProgramShape> shapes{
      ClassifyProgram(*program, group, &joined.schema)};
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.eligible = true;
  fusion.group_keys = {group};
  fusion.select_items = {group, ConstantValueExp(Value("accepted"))};
  fusion.select_names = {"g", "label"};
  std::vector<Row> received;
  relational_detail::GroupedOutputSink sink;
  sink.begin = [&](const Schema& schema, size_t count,
                   size_t) -> StatusOr<bool> {
    if (schema.ColumnCount() != 2) {
      return Status::kInvalidArgument;
    }
    received.resize(count);
    return true;
  };
  sink.push = [&](size_t, size_t first, std::span<const Value> values) {
    const size_t count = values.size() / 2;
    if (values.size() % 2 != 0 || first > received.size() ||
        count > received.size() - first) {
      return Status::kInvalidArgument;
    }
    for (size_t i = 0; i < count; ++i) {
      received[first + i] = Row({values[2 * i], values[(2 * i) + 1]});
    }
    return Status::kSuccess;
  };
  fusion.output_sink = &sink;

  for (const int variant : {0, 1, 2, 3}) {
    SCOPED_TRACE(variant);
    const bool hole = variant == 1;
    const bool filtered = variant == 2;
    const bool empty = variant == 3;
    const int64_t bias = hole ? 900 : 0;
    deferred.runtime_filter = {.group = empty      ? reject_all.Build(true)
                                        : filtered ? sparse_filter
                                                   : contiguous_filter,
                               .column = 2};
    if (filtered) {
      deferred.runtime_filter.extra = {{.group = extra_filter, .column = 3}};
      deferred.null_peeks = {{.column = 1, .expect_null = false}};
      deferred.integer_peeks = {
          {.column = 2, .op = BinaryOperation::kNotEquals, .constant = 5601},
          {.column = 2, .op = BinaryOperation::kLessThan, .constant = 11000}};
    } else {
      deferred.null_peeks.clear();
      deferred.integer_peeks.clear();
    }
    right.rows.clear();
    std::vector<uint32_t> dense(last_build_key - first_build_key + 1,
                                relational_detail::kInvalidRightIdx);
    for (const Row& row : dimension) {
      const int64_t key = row[0].value.int_value;
      if (hole && key % 4 == 1) {
        continue;
      }
      dense[key - first_build_key] = static_cast<uint32_t>(right.rows.size());
      right.rows.push_back(row);
    }
    std::vector<Row> expected;
    if (!filtered && !empty) {
      expected.emplace_back(Row({Value(), Value("accepted")}));
    }
    for (int64_t i = 4102; !empty && i <= 12287; ++i) {
      if (hole && (i + bias) % 4 == 1) {
        continue;
      }
      if (filtered && (i % 3 == 0 || i < 5500 || i % 5 == 0 || i % 13 == 0 ||
                       i == 5601 || i >= 11000)) {
        continue;
      }
      if (i % 7 != 0) {
        expected.emplace_back(std::vector<Value>{Value(i), Value("accepted")});
      }
    }
    joined.schema = left.schema + right.schema;
    received.clear();
    sink.used = false;

    auto outcome = relational_detail::TryDistinctLSTableProbe({
        .context = context,
        .left = left,
        .right = right,
        .fusion = &fusion,
        .result = joined,
        .int_buckets = {},
        .equality_keys = {{.left = 0, .right = 0}},
        .residual_programs = {},
        .deferred_left_probe = &deferred,
        .key_programs = programs,
        .key_shapes = shapes,
        .left_width = left.schema.ColumnCount(),
        .def_overwritten_by_pk = {0, 0, 0, 0},
        .left_columns = {0},
        .left_key_offsets = {bias},
        .join_begin = std::chrono::steady_clock::now(),
        .dense_int_idxs = dense,
        .dense_int_min = first_build_key,
        .unique_int_table = {},
        .worker_count = 2,
        .use_dense_int_rows = true,
        .integer_key = true,
        .def_local_preds_ok = true,
    });

    ASSERT_TRUE(outcome.HasValue()) << outcome.GetStatus();
    ASSERT_TRUE(outcome.Value().handled);
    ASSERT_TRUE(outcome.Value().result.has_value());
    EXPECT_TRUE(sink.used);
    EXPECT_TRUE(std::ranges::is_permutation(received, expected));
  }
}

TEST_P(StreamJoinDataTest, GroupMeasuresKeepNullsAndBuildConditions) {
  using Agg = AggregationType;
  using Op = BinaryOperation;
  using relational_detail::AggregateAccumulator;
  const Schema probe("p", {JoinColumn("p", "k", ValueType::kInt64),
                           JoinColumn("p", "period", ValueType::kInt64),
                           JoinColumn("p", "quantity", ValueType::kInt64),
                           JoinColumn("p", "price", ValueType::kDouble),
                           JoinColumn("p", "discount", ValueType::kDouble),
                           JoinColumn("p", "fee", ValueType::kDouble),
                           JoinColumn("p", "tax", ValueType::kDouble)});
  const Schema build("b", {JoinColumn("b", "k", ValueType::kInt64),
                           JoinColumn("b", "class", ValueType::kInt64),
                           JoinColumn("b", "rate", ValueType::kDouble)});
  const std::vector<Row> dimension{Row({Value(0), Value(1), Value(0.25)}),
                                   Row({Value(1), Value(0), Value(0.5)}),
                                   Row({Value(2), Value(), Value()}),
                                   Row({Value(3), Value(1), Value(2.0)})};
  std::vector<Row> facts;
  facts.reserve(8192);
  for (int64_t i = 0; i < 8192; ++i) {
    facts.emplace_back(std::vector<Value>{
        i % 19 == 0 ? Value() : Value(i % 5), Value((i / 5 % 4) - 2),
        i % 7 == 0 ? Value() : Value((i % 9) - 4),
        i % 3 == 0 ? Value() : Value(static_cast<double>(i % 8) * 2.0),
        i % 11 == 0 ? Value() : Value(0.25), Value(1.0),
        i % 17 == 0 ? Value() : Value(2.0)});
  }
  ASSERT_NO_FATAL_FAILURE(LoadPair(probe, build, facts, dimension));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(probe.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1, 2, 3, 4, 5, 6};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true,
                                          &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  relational_detail::Relation left, right;
  left.schema = probe;
  right.schema = build;
  right.rows = dimension;
  relational_detail::Relation row_input, columnar_input;
  row_input.schema = columnar_input.schema = probe;
  row_input.rows = columnar_input.rows = facts;
  ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&columnar_input));
  const Schema joined_schema = probe + build;
  const auto period = JoinCell("p", "period");
  const auto qty = JoinCell("p", "quantity");
  const auto price = JoinCell("p", "price");
  const auto disc = JoinCell("p", "discount");
  const auto fee = JoinCell("p", "fee");
  const auto tax = JoinCell("p", "tax");
  const auto kind = JoinCell("b", "class");
  const auto product = BinaryExpressionExp(price, Op::kMultiply, disc);
  const auto minus_fee = BinaryExpressionExp(price, Op::kSubtract, fee);
  const auto plus_tax = BinaryExpressionExp(price, Op::kAdd, tax);
  const auto net = BinaryExpressionExp(
      price, Op::kMultiply,
      BinaryExpressionExp(ConstantValueExp(Value(1.0)), Op::kSubtract, disc));
  const auto half = [](const Expression& value) {
    return BinaryExpressionExp(value, Op::kDivide,
                               ConstantValueExp(Value(2.0)));
  };
  const auto adjusted = half(BinaryExpressionExp(
      BinaryExpressionExp(minus_fee, Op::kSubtract, tax), Op::kAdd, disc));
  const auto first_factor = BinaryExpressionExp(price, Op::kAdd, qty);
  const auto second_factor =
      BinaryExpressionExp(BinaryExpressionExp(fee, Op::kSubtract, tax),
                          Op::kAdd, ConstantValueExp(Value(2.0)));
  const auto converted = BinaryExpressionExp(
      BinaryExpressionExp(first_factor, Op::kMultiply, second_factor),
      Op::kDivide, JoinCell("b", "rate"));
  const auto condition =
      BinaryExpressionExp(kind, Op::kEquals, ConstantValueExp(Value(1)));
  const auto choose = [&](const Expression& value,
                          const Value& other) -> Expression {
    return std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{{condition, value}},
        ConstantValueExp(other));
  };
  const auto case_count =
      AggregateExpressionExp(Agg::kCount, choose(price, Value()));
  const auto case_sum = AggregateExpressionExp(Agg::kSum, choose(net, Value()));
  const auto case_avg =
      AggregateExpressionExp(Agg::kAvg, choose(half(minus_fee), Value(0.0)));
  const auto sum = [](const Expression& value) {
    return AggregateExpressionExp(Agg::kSum, value);
  };
  const std::vector<NamedExpression> numeric{
      {"n", AggregateExpressionExp(Agg::kCount, nullptr)},
      {"qty", sum(qty)},
      {"np", AggregateExpressionExp(Agg::kCount, price)},
      {"npair", AggregateExpressionExp(Agg::kCount, product)},
      {"price", sum(price)},
      {"discounts", sum(product)},
      {"net", sum(net)},
      {"zeros", sum(FunctionCallExp("coalesce",
                                    {product, ConstantValueExp(Value(0.0))}))},
      {"var", AggregateExpressionExp(Agg::kVarPop, qty)},
      {"var_price", AggregateExpressionExp(Agg::kVarPop, price)},
      {"cases", case_count},
      {"case_sum", case_sum},
      {"case_price", sum(choose(price, Value(0.0)))},
      {"flag", sum(choose(ConstantValueExp(Value(1)), Value(0)))}};
  const std::vector<NamedExpression> arithmetic{
      {"minus", sum(minus_fee)},      {"plus", sum(plus_tax)},
      {"half", sum(half(minus_fee))}, {"net", sum(net)},
      {"case_avg", case_avg},         {"adjusted", sum(adjusted)},
      {"converted", sum(converted)}};
  const std::vector<NamedExpression> counts_only{
      {"n", AggregateExpressionExp(Agg::kCount, nullptr)}};
  const auto equal =
      BinaryExpressionExp(JoinCell("p", "k"), Op::kEquals, JoinCell("b", "k"));
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  enum class Grouping { kProbe, kBoth, kBuild };
  for (const Grouping grouping :
       {Grouping::kProbe, Grouping::kBoth, Grouping::kBuild}) {
    const bool by_period = grouping != Grouping::kBuild;
    const bool by_class = grouping != Grouping::kProbe;
    for (const auto* measures : {&numeric, &arithmetic, &counts_only}) {
      SCOPED_TRACE(static_cast<int>(grouping));
      SCOPED_TRACE(measures->size());
      std::vector<Expression> keys;
      std::vector<NamedExpression> select;
      if (by_period) {
        keys.push_back(period);
        select.emplace_back("period", period);
      }
      if (by_class) {
        keys.push_back(kind);
        select.emplace_back("class", kind);
      }
      select.insert(select.end(), measures->begin(), measures->end());
      SelectStatement stmt(select, {"p", "b"}, nullptr);
      stmt.SetGroupBy(keys);
      const size_t groups = by_period ? (by_class ? 12 : 4) : 3;
      const auto group_id = [&](size_t period_idx, size_t class_idx) {
        return by_period
                   ? (by_class ? (period_idx * 3) + class_idx : period_idx)
                   : class_idx;
      };
      std::vector<std::vector<AggregateAccumulator>> reference(groups);
      for (auto& group : reference) {
        for (const auto& measure : *measures) {
          group.emplace_back(&measure.expression->AsAggregateExpression());
        }
      }
      for (const auto& row : facts) {
        if (row[0].IsNull() || row[0].AsInt64() >= 4) {
          continue;
        }
        const auto& dim = dimension[row[0].AsInt64()];
        const Row joined = row + dim;
        const auto period_idx = static_cast<size_t>(row[1].AsInt64() + 2);
        const size_t class_idx =
            dim[1].IsNull() ? 2 : static_cast<size_t>(dim[1].AsInt64());
        auto& group = reference[group_id(period_idx, class_idx)];
        for (size_t m = 0; m < measures->size(); ++m) {
          const auto& child =
              (*measures)[m].expression->AsAggregateExpression().Child();
          auto value = child ? child->TryEvaluate(joined, joined_schema)
                             : StatusOr<Value>(Value(1));
          ASSERT_TRUE(value.HasValue()) << value.GetStatus();
          ASSERT_SUCCESS(group[m].Add(value.Value()));
        }
      }

      std::vector<std::vector<Value>> expected(groups);
      for (size_t g = 0; g < groups; ++g) {
        for (auto& accumulator : reference[g]) {
          auto value = accumulator.TryFinish();
          ASSERT_TRUE(value.HasValue()) << value.GetStatus();
          expected[g].push_back(value.MoveValue());
        }
      }
      for (const auto* source : {&left, &row_input, &columnar_input}) {
        SCOPED_TRACE(source == &left        ? "deferred"
                     : source == &row_input ? "row"
                                            : "columnar");
        auto fusion = relational_detail::BuildGroupedJoinFusionSpec(stmt);

        auto result = relational_detail::TryFusedGroupedJoin(
            context, *source, right, {equal}, JoinType::kInner, nullptr, {},
            &fusion, source == &left ? &deferred : nullptr);

        ASSERT_TRUE(result.HasValue()) << result.GetStatus();
        auto& result_opt = result.Value();
        if (!result_opt.has_value()) {
          FAIL();
        }
        ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
        const auto& output = result_opt->rows;
        ASSERT_EQ(output.size(), groups);
        std::vector<bool> seen(groups);
        for (const auto& row : output) {
          const size_t period_idx =
              by_period ? static_cast<size_t>(row[0].AsInt64() + 2) : 0;
          ASSERT_LT(period_idx, 4);
          const size_t class_slot = by_period ? 1 : 0;
          const size_t class_idx =
              !by_class || row[class_slot].IsNull()
                  ? 2
                  : static_cast<size_t>(row[class_slot].AsInt64());
          ASSERT_LT(class_idx, 3);
          const size_t id = group_id(period_idx, class_idx);
          EXPECT_FALSE(seen[id]);
          seen[id] = true;
          for (size_t m = 0; m < measures->size(); ++m) {
            SCOPED_TRACE((*measures)[m].name);
            const auto& value = expected[id][m];
            const auto& actual = row[m + keys.size()];
            if (actual.type == ValueType::kDouble &&
                value.type == ValueType::kDouble) {
              EXPECT_DOUBLE_EQ(actual.AsDouble(), value.AsDouble());
            } else {
              EXPECT_EQ(actual, value);
            }
          }
        }
      }
    }
  }

  const auto zero =
      BinaryExpressionExp(fee, Op::kSubtract, ConstantValueExp(Value(1.0)));
  const auto small =
      ConstantValueExp(Value(std::numeric_limits<double>::min()));
  for (const auto& divisor : {zero, small}) {
    const auto quotient = sum(BinaryExpressionExp(price, Op::kDivide, divisor));
    SelectStatement stmt({{"period", period}, {"quotient", quotient}},
                         {"p", "b"}, nullptr);
    stmt.SetGroupBy({period});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(stmt);

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion,
        &deferred);

    ASSERT_FALSE(result.HasValue());
    EXPECT_EQ(result.GetStatus().GetCode(), StatusCode::kIsInfinity);
  }
}

TEST_P(StreamJoinDataTest, DeferredSparseLookupsRetainNullablePayloads) {
  using Agg = AggregationType;
  constexpr int64_t step = 8192;
  constexpr int64_t count = 1024;
  const Schema probe("p", {JoinColumn("p", "join_key", ValueType::kInt64),
                           JoinColumn("p", "lookup", ValueType::kInt64)});
  const Schema lookup("codes",
                      {JoinColumn("codes", "key", ValueType::kInt64),
                       JoinColumn("codes", "label", ValueType::kVarChar),
                       JoinColumn("codes", "cost", ValueType::kDouble)});
  const std::vector<Value> ids{
      Value(0),           Value(step),        Value(2 * step),
      Value(2 * step),    Value(16 * step),   Value((17 * step) + 1),
      Value(48 * step),   Value(1000 * step), Value(1010 * step),
      Value(1000 * step), Value(3 * step),    Value(),
      Value(-1),          Value(count * step)};
  std::vector<Row> facts;
  facts.reserve(ids.size());
  for (const auto& id : ids) {
    facts.emplace_back(Row({Value(1), id}));
  }
  std::vector<Row> codes;
  codes.reserve(static_cast<size_t>(count));
  for (int64_t i = 0; i < count; ++i) {
    codes.emplace_back(std::vector<Value>{
        Value(i * step), i % 3 == 0 ? Value() : Value(i % 3 == 1 ? "a" : "b"),
        i % 4 == 0 ? Value() : Value(static_cast<double>(i))});
  }
  ASSERT_NO_FATAL_FAILURE(LoadPair(probe, lookup, facts, codes));
  auto context = database_->BeginReadOnlyContext();
  const auto left_table = context.GetTable(probe.Name());
  const auto lookup_table = context.GetTable(lookup.Name());
  ASSERT_TRUE(left_table.HasValue()) << left_table.GetStatus();
  ASSERT_TRUE(lookup_table.HasValue()) << lookup_table.GetStatus();
  const auto lookup_store =
      GetOrBuildLSTableStore(context.txn_, *lookup_table.Value(), true);
  ASSERT_NE(lookup_store, nullptr);
  relational_detail::DeferredLSTableProbe deferred;
  deferred.projection = {0, 1};
  deferred.store = GetOrBuildLSTableStore(context.txn_, *left_table.Value(),
                                          true, &deferred.projection);
  ASSERT_NE(deferred.store, nullptr);
  deferred.pk_lookups = {{.store = lookup_store,
                          .pk_col = 1,
                          .store_pk_col = 0,
                          .payload_col = 1,
                          .target_proj_col = 2,
                          .payload_type = ValueType::kVarChar},
                         {.store = lookup_store,
                          .pk_col = 1,
                          .store_pk_col = 0,
                          .payload_col = 2,
                          .target_proj_col = 3,
                          .payload_type = ValueType::kDouble}};
  relational_detail::Relation left, right;
  left.schema = Schema("p", {probe.GetColumn(0), probe.GetColumn(1),
                             lookup.GetColumn(1), lookup.GetColumn(2)});
  right.schema = Schema("d", {JoinColumn("d", "key", ValueType::kInt64)});
  right.rows = {Row({Value(1)}), Row({Value(2)})};
  const auto label = JoinCell("codes", "label");
  const auto sum = AggregateExpressionExp(Agg::kSum, JoinCell("codes", "cost"));
  const auto tally = AggregateExpressionExp(Agg::kCount, nullptr);
  SelectStatement stmt({{"label", label}, {"sum", sum}, {"count", tally}},
                       {"p", "d"}, nullptr);
  stmt.SetGroupBy({label});
  const auto equal =
      BinaryExpressionExp(JoinCell("p", "join_key"), BinaryOperation::kEquals,
                          JoinCell("d", "key"));
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(stmt);
  const std::vector<Row> expected{Row({Value(), Value(3.0), Value(3)}),
                                  Row({Value("a"), Value(1.0), Value(4)}),
                                  Row({Value("b"), Value(1014.0), Value(3)})};

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {equal}, JoinType::kInner, nullptr, {}, &fusion,
      &deferred);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
}

TEST_P(StreamGroupedJoinTest, ProbeLayoutsPreserveLeftJoinMultiplicity) {
  using Agg = AggregationType;
  using Op = BinaryOperation;
  enum class Keys { kDense, kSparse, kFanout, kText };
  struct Totals {
    int64_t rows{0};
    int64_t matches{0};
    int64_t sum{0};
  };
  auto context = database_->BeginReadOnlyContext();
  for (const Keys keys :
       {Keys::kDense, Keys::kSparse, Keys::kFanout, Keys::kText}) {
    SCOPED_TRACE(static_cast<int>(keys));
    const bool text = keys == Keys::kText;
    const auto to_key = [&](int64_t n) {
      if (text) {
        return Value("key-" + std::to_string(n));
      }
      return Value(n * (keys == Keys::kSparse ? int64_t{1} << 34 : 1));
    };
    const auto type = text ? ValueType::kVarChar : ValueType::kInt64;
    relational_detail::Relation left, right;
    left.schema = Schema("p", {JoinColumn("p", "key", type),
                               JoinColumn("p", "g", ValueType::kInt64),
                               JoinColumn("p", "v", ValueType::kInt64)});
    right.schema = Schema("b", {JoinColumn("b", "key", type),
                                JoinColumn("b", "limit", ValueType::kInt64)});
    const std::array facts{Row({to_key(0), Value(0), Value(1)}),
                           Row({to_key(0), Value(0), Value(3)}),
                           Row({to_key(1), Value(1), Value(1)}),
                           Row({to_key(2), Value(), Value(2)}),
                           Row({to_key(3), Value(), Value(2)}),
                           Row({Value(), Value(1), Value(4)})};
    right.rows = {Row({to_key(0), Value(2)}), Row({to_key(2), Value(1)})};
    if (keys == Keys::kFanout || text) {
      right.rows.emplace_back(Row({to_key(0), Value(5)}));
    }
    const auto build = right.rows;
    left.rows.assign(facts.begin(), facts.end());
    if (GetParam()) {
      ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
      ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
    }
    const auto key = JoinCell("p", "g");
    const auto value = JoinCell("p", "v");
    const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
    const auto count_build =
        AggregateExpressionExp(Agg::kCount, JoinCell("b", "key"));
    const auto sum = AggregateExpressionExp(Agg::kSum, value);
    const auto equal = BinaryExpressionExp(JoinCell("p", "key"), Op::kEquals,
                                           JoinCell("b", "key"));
    const auto residual =
        BinaryExpressionExp(value, Op::kLessThan, JoinCell("b", "limit"));
    for (const int variant : {0, 1, 2, 3, 4, 5}) {
      SCOPED_TRACE(variant);
      const bool anti_join = variant >= 4;
      const bool count_matches = variant == 2 || variant == 3;
      std::vector<NamedExpression> select{{"g", key}, {"n", count}};
      if (variant != 0) {
        select.emplace_back("s", sum);
      }
      if (count_matches) {
        select.emplace_back("matches", count_build);
      }
      SelectStatement stmt(std::move(select), {"p", "b"}, nullptr);
      stmt.SetGroupBy({key});
      auto fusion = relational_detail::BuildGroupedJoinFusionSpec(stmt);
      fusion.anti_unmatched_only = anti_join;
      const bool check_limit = variant == 3 || variant == 5;
      const std::vector<Expression> join =
          check_limit ? std::vector<Expression>{equal, residual}
                      : std::vector<Expression>{equal};
      std::array<Totals, 3> totals{};
      for (const auto& fact : facts) {
        int64_t matches = 0;
        for (const auto& dim : build) {
          if (!fact[0].IsNull() && fact[0] == dim[0] &&
              (!check_limit || fact[2].AsInt64() < dim[1].AsInt64())) {
            ++matches;
          }
        }
        if (anti_join && matches != 0) {
          continue;
        }
        const int64_t copies = std::max<int64_t>(1, matches);
        auto& group = totals[fact[1].IsNull() ? 2 : fact[1].AsInt64()];
        group.rows += copies;
        group.matches += matches;
        group.sum += copies * fact[2].AsInt64();
      }
      std::vector<Row> expected;
      for (int64_t i = 0; i < 3; ++i) {
        if (totals[i].rows == 0) {
          continue;
        }
        std::vector<Value> row{i == 2 ? Value() : Value(i),
                               Value(totals[i].rows)};
        if (variant != 0) {
          row.emplace_back(totals[i].sum);
        }
        if (count_matches) {
          row.emplace_back(totals[i].matches);
        }
        expected.emplace_back(std::move(row));
      }

      auto result = relational_detail::TryFusedGroupedJoin(
          context, left, right, join, JoinType::kLeft, nullptr, {}, &fusion);

      ASSERT_TRUE(result.HasValue()) << result.GetStatus();
      auto& result_opt = result.Value();
      if (!result_opt.has_value()) {
        FAIL();
      }
      ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
      EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
    }
  }
}

TEST(FusedGroupedJoinTest, DenseStringGroupsKeepNullKeysAndConditionalSums) {
  using relational_detail::ChunkGatherIndex;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarTable;
  using relational_detail::Relation;
  constexpr int64_t kCopies = 1300;
  Relation left;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "tag", ValueType::kVarChar),
                             JoinColumn("p", "region", ValueType::kVarChar),
                             JoinColumn("p", "amount", ValueType::kInt64),
                             JoinColumn("p", "flag", ValueType::kInt64)});
  const std::vector<Row> batch{
      Row({Value(1), Value("A"), Value("east"), Value(2), Value(1)}),
      Row({Value(1), Value(), Value("east"), Value(5), Value()}),
      Row({Value(2), Value("A"), Value("west"), Value(7), Value(0)}),
      Row({Value(2), Value(""), Value(), Value(), Value(2)}),
      Row({Value(3), Value("A"), Value("west"), Value(-2), Value(3)}),
      Row({Value(0), Value("A"), Value("east"), Value(100), Value(2)}),
      Row({Value(), Value("A"), Value("east"), Value(100), Value(2)})};
  for (int64_t i = 0; i < kCopies; ++i) {
    left.rows.insert(left.rows.end(), batch.begin(), batch.end());
  }
  Relation right;
  right.schema = Schema("d", {JoinColumn("d", "k", ValueType::kInt64),
                              JoinColumn("d", "color", ValueType::kVarChar),
                              JoinColumn("d", "flag", ValueType::kInt64)});
  right.rows = {Row({Value(1), Value("red"), Value(1)}),
                Row({Value(2), Value(), Value(3)}),
                Row({Value(3), Value("red"), Value()})};
  ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
  ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  auto lookup = std::make_shared<ColumnarTable>();
  ColumnarChunk lookup_chunk;
  lookup_chunk.InitFromSchema(left.schema);
  for (const auto& row : batch) {
    lookup_chunk.AppendRow(row);
  }
  lookup->AppendChunk(std::move(lookup_chunk));
  auto gathered = std::make_shared<ColumnarTable>();
  size_t row_offset = 0;
  for (auto chunk : left.columnar->chunks) {
    auto index = std::make_shared<ChunkGatherIndex>();
    index->source_table = lookup;
    for (size_t r = 0; r < chunk.rows; ++r) {
      index->src_chunks.push_back(0);
      index->src_rows.push_back(
          static_cast<uint32_t>((row_offset + r) % batch.size()));
    }
    for (const size_t slot : {1U, 2U}) {
      chunk.columns[slot].SetGathered(index, slot, ValueType::kVarChar, false,
                                      false, true, true);
    }
    row_offset += chunk.rows;
    gathered->AppendChunk(std::move(chunk));
  }
  Relation gathered_left;
  gathered_left.schema = left.schema;
  gathered_left.SetColumnarTable(std::move(gathered), true);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, database,
                        Database::Create("fused-varchar-" + RandomString()));
  auto reader = database->BeginReadOnlyContext();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget parallelism(&active, 4);
  const auto join = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("d", "k"));
  const auto amount = JoinCell("p", "amount");
  const auto sum = [](Expression arg) {
    return AggregateExpressionExp(AggregationType::kSum, std::move(arg));
  };
  const auto conditional = [&](Expression cond, const Value& otherwise) {
    return sum(std::make_shared<CaseExpression>(
        std::vector<std::pair<Expression, Expression>>{
            {std::move(cond), amount}},
        ConstantValueExp(otherwise)));
  };
  const auto right_sum = conditional(
      BinaryExpressionExp(JoinCell("d", "flag"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(2))),
      Value());
  const auto left_sum =
      conditional(BinaryExpressionExp(JoinCell("p", "flag"),
                                      BinaryOperation::kGreaterThanEquals,
                                      ConstantValueExp(Value(1))),
                  Value(0));
  const auto tag = JoinCell("p", "tag");

  for (const bool right_key : {false, true}) {
    SCOPED_TRACE(right_key);
    const auto other =
        right_key ? JoinCell("d", "color") : JoinCell("p", "region");
    SelectStatement statement;
    statement.SetSources(
        {SelectSource("p", "p"),
         SelectSource("d", "d", nullptr, JoinType::kInner, join)});
    statement.SetSelectList({{"tag", tag},
                             {"other", other},
                             {"total", sum(amount)},
                             {"right_sum", right_sum},
                             {"left_sum", left_sum}});
    statement.SetGroupBy({tag, other});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    fusion.columnar_output = true;
    const std::vector<Row> expected{
        Row({Value("A"), Value(right_key ? "red" : "east"),
             Value(right_key ? 0 : 2 * kCopies), Value(2 * kCopies),
             Value(right_key ? 0 : 2 * kCopies)}),
        Row({Value(), Value(right_key ? "red" : "east"), Value(5 * kCopies),
             Value(5 * kCopies), Value(0)}),
        Row({Value("A"), right_key ? Value() : Value("west"),
             Value((right_key ? 7 : 5) * kCopies), Value(),
             Value(right_key ? 0 : -2 * kCopies)}),
        Row({Value(""), Value(), Value(), Value(), Value()})};

    for (const Relation* probe : {&left, &gathered_left}) {
      SCOPED_TRACE(probe == &gathered_left);

      ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, result,
                            relational_detail::TryFusedGroupedJoin(
                                reader, *probe, right, {join}, JoinType::kInner,
                                nullptr, {}, &fusion));

      if (!result.has_value()) {
        FAIL();
      }
      ASSERT_TRUE(result->HasColumnarOnly());
      ASSERT_SUCCESS(result->EnsureRowsMaterialized());
      EXPECT_TRUE(std::ranges::is_permutation(result->rows, expected));
    }
  }
}

TEST(FusedGroupedJoinTest, CompactRadixMergesWorkerValuesAndRetainsNullGroups) {
  using namespace relational_detail;
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, database,
      Database::Create("fused-compact-radix-" + RandomString()));
  auto reader = database->BeginReadOnlyContext();
  Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "day", ValueType::kDate),
                             JoinColumn("p", "v", ValueType::kDouble)});
  FusedGroupKeyLayout layout;
  layout.packed_2x32_unpack_only = true;
  layout.packed_2x32_slot0 = 0;
  layout.packed_2x32_slot1 = 1;
  constexpr size_t kWorkers = 2;
  std::vector<FusedWorkerLocal> workers(kWorkers);
  std::array<LeftNumericAgg, kRawAggregateCapacity> numeric{};
  numeric[0].col0 = 2;
  numeric[0].op = 1;
  std::shared_ptr<QueryMemoryCharge> charge;
  const std::shared_ptr<const ColumnarTable> no_columnar_right;
  const RightColLocator no_locator;
  const std::vector<EqualityKey> equality_keys;
  const std::vector<PreparedDeferredPkLookup> lookups;
  const std::vector<PreparedDeferredPkGroup> groups;
  std::array<int8_t, 16> lookup_slots{};
  lookup_slots.fill(-1);
  const auto pack = [](int32_t key, int32_t day) {
    return (static_cast<uint64_t>(static_cast<uint32_t>(key)) << 32U) |
           static_cast<uint32_t>(day);
  };

  for (const bool use_jit : {false, true}) {
    const ScopedEnvVar toggle("TINYLAMB_DISABLE_JIT_RADIX_AGG",
                              use_jit ? nullptr : "1");
    for (const auto type : {AggregationType::kSum, AggregationType::kAvg}) {
      SCOPED_TRACE(testing::Message()
                   << use_jit << ':' << static_cast<int>(type));
      const bool avg = type == AggregationType::kAvg;
      Relation result;
      result.schema = left.schema;
      FusedRawAggregates raw;
      raw.raw_sum_fusion = true;
      raw.slot_agg_kinds[0] =
          avg ? RawAggKind::kAvgDouble : RawAggKind::kSumDouble;
      raw.slot_raises_inf[0] = !avg;
      const auto aggregate = AggregateExpressionExp(type, JoinCell("p", "v"));
      GroupedJoinFusionSpec fusion;
      fusion.columnar_output = true;
      fusion.aggregates = {&aggregate->AsAggregateExpression()};
      fusion.select_items = {JoinCell("p", "k"), JoinCell("p", "day"),
                             aggregate};
      fusion.select_names = {"k", "day", "total"};
      std::vector<std::array<RadixSoABucket, kRadixParts>> partitions(kWorkers);
      const auto append = [&](size_t worker, size_t part, uint64_t key,
                              double value, bool valid) {
        auto& bucket = partitions[worker][part];
        bucket.keys.push_back(key);
        bucket.dvals.push_back(value);
        bucket.valids.push_back(valid ? 1 : 0);
      };
      std::vector<Row> expected;
      for (int32_t day = -60; day < 60; ++day) {
        append(0, 0, pack(-3, day), 1.0, true);
        expected.push_back(Row({Value(-3), Value::DateFromDays(day),
                                Value(day == 0 ? (avg ? 2.0 : 4.0) : 1.0)}));
      }
      append(1, 0, pack(-3, 0), 3.0, true);
      append(0, 1, pack(4, 6), 42.0, false);
      append(1, 1, pack(4, 6), 7.0, false);
      expected.push_back(Row({Value(4), Value::DateFromDays(6), Value()}));
      const CompactRadixGroups compact{
          .raw_aggregates = raw,
          .layout = layout,
          .context = reader,
          .left = left,
          .right_arg = right,
          .fusion = &fusion,
          .right_col_owner = no_columnar_right,
          .right_locator = no_locator,
          .right = right,
          .join_begin = std::chrono::steady_clock::now(),
          .result = result,
          .equality_keys = equality_keys,
          .left_width = left.schema.ColumnCount(),
          .prepared_pk_lookups = lookups,
          .def_pk_groups = groups,
          .def_col_to_pk_lookup = lookup_slots,
          .workers = kWorkers,
          .locals = workers,
          .agg_count = 1,
          .left_numeric = numeric,
          .bounded_radix_charge = charge,
          .worker_radix_buckets = partitions};

      ASSIGN_OR_ASSERT_FAIL(bool, emitted, compact.TryEmit());

      ASSERT_TRUE(emitted);
      ASSERT_TRUE(result.HasColumnarOnly());
      ASSERT_SUCCESS(result.EnsureRowsMaterialized());
      EXPECT_TRUE(std::ranges::is_permutation(result.rows, expected));
    }
  }
}

TEST(FusedGroupedJoinTest, CompactRadixGathersRightRepresentatives) {
  using namespace relational_detail;
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, database,
      Database::Create("fused-compact-right-" + RandomString()));
  auto reader = database->BeginReadOnlyContext();
  Relation left, right, result;
  const auto left_id = JoinColumn("l", "id", ValueType::kInt64);
  const auto measure = JoinColumn("l", "measure", ValueType::kDouble);
  const auto right_id = JoinColumn("r", "id", ValueType::kInt64);
  const auto right_tag = JoinColumn("r", "tag", ValueType::kVarChar);
  const auto missing = JoinColumn("r", "missing", ValueType::kDate);
  left.schema = Schema("l", {left_id, measure});
  right.schema = Schema("r", {right_id, right_tag, missing});
  result.schema = Schema("", {left_id, measure, right_id, right_tag, missing});
  right.rows = {Row({Value(20), Value("east"), Value()}),
                Row({Value(30), Value(), Value()}),
                Row({Value(40), Value("west"), Value()})};
  ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  const auto& right_owner = right.columnar;
  RightColLocator locator;
  locator.Init(right_owner.get());
  const std::array<uint32_t, 3> representatives{2, 0, 1};
  FusedGroupKeyLayout layout;
  layout.use_split_key_gid = true;
  layout.split_key_unpack_only = true;
  layout.split_uses_right_subgid = true;
  layout.split_right_subgid_count = representatives.size();
  layout.split_right_shift = 2;
  layout.split_right_rep_ptr = representatives.data();
  layout.split_right_rep_count = representatives.size();
  layout.right_row_count = right_owner->total_rows;
  FusedRawAggregates raw;
  raw.raw_sum_fusion = true;
  raw.slot_agg_kinds[0] = RawAggKind::kSumDouble;
  raw.slot_raises_inf[0] = true;
  std::array<LeftNumericAgg, kRawAggregateCapacity> numeric{};
  numeric[0].col0 = 1;
  numeric[0].op = 1;
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, JoinCell("l", "measure"));
  GroupedJoinFusionSpec fusion;
  fusion.columnar_output = true;
  fusion.aggregates = {&sum->AsAggregateExpression()};
  fusion.select_items = {JoinCell("l", "id"), JoinCell("r", "tag"),
                         JoinCell("r", "missing"), ConstantValueExp(Value(8)),
                         sum};
  fusion.select_names = {"id", "tag", "missing", "constant", "total"};
  const std::vector<EqualityKey> equality_keys{
      EqualityKey{.left = 0, .right = 0}};
  const std::vector<PreparedDeferredPkLookup> lookups;
  const std::vector<PreparedDeferredPkGroup> groups;
  std::array<int8_t, 16> lookup_slots{};
  lookup_slots.fill(-1);
  std::shared_ptr<QueryMemoryCharge> charge;
  std::vector<FusedWorkerLocal> workers(2);
  std::vector<std::array<RadixSoABucket, kRadixParts>> buckets(2);
  buckets[0][0].keys = {0, 4, 8};
  buckets[0][0].dvals = {1.5, 2.0, 7.0};
  buckets[0][0].valids = {1, 1, 0};
  buckets[1][0].keys = {0, 4, 8};
  buckets[1][0].dvals = {0.5, 3.0, 1.0};
  buckets[1][0].valids = {1, 1, 0};
  const std::vector<Row> expected{
      Row({Value(40), Value("west"), Value(), Value(8), Value(2.0)}),
      Row({Value(20), Value("east"), Value(), Value(8), Value(5.0)}),
      Row({Value(30), Value(), Value(), Value(8), Value()})};
  const CompactRadixGroups compact{
      .raw_aggregates = raw,
      .layout = layout,
      .context = reader,
      .left = left,
      .right_arg = right,
      .fusion = &fusion,
      .right_col_only = true,
      .right_col_owner = right_owner,
      .right_locator = locator,
      .right = right,
      .join_begin = std::chrono::steady_clock::now(),
      .result = result,
      .equality_keys = equality_keys,
      .left_width = left.schema.ColumnCount(),
      .prepared_pk_lookups = lookups,
      .def_pk_groups = groups,
      .def_col_to_pk_lookup = lookup_slots,
      .workers = workers.size(),
      .locals = workers,
      .agg_count = 1,
      .left_numeric = numeric,
      .bounded_radix_charge = charge,
      .worker_radix_buckets = buckets};

  ASSIGN_OR_ASSERT_FAIL(bool, emitted, compact.TryEmit());
  right.columnar.reset();

  ASSERT_TRUE(emitted);
  ASSERT_TRUE(result.HasColumnarOnly());
  ASSERT_SUCCESS(result.EnsureRowsMaterialized());
  EXPECT_TRUE(std::ranges::is_permutation(result.rows, expected));
}

TEST_P(StreamGroupedJoinTest, PackedGroupsKeepGatheredKeysAndUnmatchedRows) {
  using Agg = AggregationType;
  using relational_detail::ChunkGatherIndex;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarTable;
  constexpr int64_t repeats = 2048;
  relational_detail::Relation left, right;
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "tag", ValueType::kVarChar),
                             JoinColumn("p", "day", ValueType::kDate),
                             JoinColumn("p", "x", ValueType::kDouble),
                             JoinColumn("p", "qty", ValueType::kInt64)});
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "site", ValueType::kVarChar)});
  right.rows = {Row({Value(0), Value("east")}), Row({Value(2), Value("west")})};
  const Value north("north");
  const Value south("south");
  const Value earlier = Value::DateFromDays(-2);
  const Value later = Value::DateFromDays(0);
  const std::array sample{Row({Value(0), north, earlier, Value(2.0), Value(2)}),
                          Row({Value(1), north, earlier, Value(4.0), Value(3)}),
                          Row({Value(2), south, later, Value(), Value(-1)}),
                          Row({Value(3), south, later, Value(8.0), Value(4)}),
                          Row({Value(), Value(), Value(), Value(1.0), Value()}),
                          Row({Value(0), north, earlier, Value(), Value(1)})};
  if (GetParam()) {
    auto keys = std::make_shared<ColumnarTable>();
    ColumnarChunk dictionary;
    dictionary.InitFromSchema(left.schema);
    for (const auto& row : sample) {
      dictionary.AppendRow(row);
    }
    keys->AppendChunk(std::move(dictionary));
    auto table = std::make_shared<ColumnarTable>();
    for (int64_t block = 0; block < 4; ++block) {
      auto index = std::make_shared<ChunkGatherIndex>();
      index->source_table = keys;
      index->has_null = true;
      ColumnarChunk chunk;
      chunk.InitFromSchema(left.schema);
      for (int64_t r = 0; r < repeats / 4; ++r) {
        for (uint32_t i = 0; i < sample.size(); ++i) {
          chunk.AppendRow(sample[i]);
          index->src_chunks.push_back(0);
          index->src_rows.push_back(i == 4 ? ChunkGatherIndex::kNullRow : i);
        }
      }
      chunk.columns[1].SetGathered(index, 1, ValueType::kVarChar, false, false,
                                   true, true);
      chunk.columns[2].SetGathered(index, 2, ValueType::kDate, false, false,
                                   true, true);
      table->AppendChunk(std::move(chunk));
    }
    left.SetColumnarTable(std::move(table), true);
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  } else {
    for (int64_t r = 0; r < repeats; ++r) {
      left.rows.insert(left.rows.end(), sample.begin(), sample.end());
    }
  }
  const auto tag = JoinCell("p", "tag");
  const auto day = JoinCell("p", "day");
  const auto site = JoinCell("b", "site");
  const auto x = JoinCell("p", "x");
  const auto total = AggregateExpressionExp(Agg::kSum, x);
  const auto units = AggregateExpressionExp(Agg::kSum, JoinCell("p", "qty"));
  const auto known = AggregateExpressionExp(Agg::kCount, x);
  const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
  const auto equal = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));
  auto context = database_->BeginReadOnlyContext();
  for (const bool outer : {false, true}) {
    SCOPED_TRACE(outer);
    std::vector<NamedExpression> items{{"tag", tag}, {"day", day}};
    if (!outer) {
      items.emplace_back("site", site);
    }
    items.insert(
        items.end(),
        {{"s", total}, {"units", units}, {"n", count}, {"known", known}});
    SelectStatement stmt(std::move(items), {"p", "b"}, nullptr);
    stmt.SetGroupBy(outer ? std::vector<Expression>{tag, day}
                          : std::vector<Expression>{tag, day, site});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(stmt);
    const auto n = Value(repeats);
    const auto n2 = Value(2 * repeats);
    const auto n3 = Value(3 * repeats);
    const auto scale = [](double per_repeat) {
      return Value(per_repeat * repeats);
    };
    const std::vector<Row> expected =
        outer
            ? std::vector<Row>{Row({north, earlier, scale(6),
                                    Value(6 * repeats), n3, n2}),
                               Row({south, later, scale(8), n3, n2, n}),
                               Row({Value(), Value(), scale(1), Value(), n, n})}
            : std::vector<Row>{
                  Row({north, earlier, Value("east"), scale(2), n3, n2, n}),
                  Row({south, later, Value("west"), Value(), Value(-repeats), n,
                       Value(0)})};

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, {equal},
        outer ? JoinType::kLeft : JoinType::kInner, nullptr, {}, &fusion);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

TEST_P(StreamGroupedJoinTest, SpilledGroupedProbeKeepsAllJoinKeyComponents) {
  using Op = BinaryOperation;
  auto context = database_->BeginReadOnlyContext();
  const auto k = JoinCell("p", "k");
  const auto part = JoinCell("p", "part");
  const auto day = JoinCell("p", "day");
  const auto amount = JoinCell("p", "amount");
  const auto sum = AggregateExpressionExp(AggregationType::kSum, amount);
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  for (const size_t parts : {1U, 2U, 3U}) {
    SCOPED_TRACE(parts);
    const ValueType kt = GetParam() ? ValueType::kVarChar : ValueType::kInt64;
    const auto key_value = [&](int64_t i) {
      return GetParam() ? Value(std::to_string(i)) : Value(i);
    };
    relational_detail::Relation left, right;
    left.schema = Schema("p", {JoinColumn("p", "k", kt),
                               JoinColumn("p", "part", ValueType::kInt64),
                               JoinColumn("p", "day", ValueType::kDate),
                               JoinColumn("p", "amount", ValueType::kInt64)});
    right.schema = Schema("b", {JoinColumn("b", "k", kt),
                                JoinColumn("b", "part", ValueType::kInt64),
                                JoinColumn("b", "day", ValueType::kDate)});
    left.EnsureSpill();
    left.AddRow(
        Row({key_value(-1), Value(1), Value::DateFromDays(-5), Value(4)}));
    left.AddRow(
        Row({key_value(-1), Value(1), Value::DateFromDays(-4), Value(9)}));
    left.AddRow(
        Row({key_value(-1), Value(2), Value::DateFromDays(-5), Value(7)}));
    left.AddRow(
        Row({key_value(5), Value(2), Value::DateFromDays(-5), Value(15)}));
    left.AddRow(Row({Value(), Value(1), Value::DateFromDays(-5), Value(3)}));
    ASSERT_SUCCESS(left.FinishSpill());
    ASSERT_TRUE(left.HasSpill());
    right.rows = {Row({key_value(-1), Value(1), Value::DateFromDays(-5)}),
                  Row({key_value(-1), Value(1), Value::DateFromDays(-5)}),
                  Row({key_value(-1), Value(), Value::DateFromDays(-5)})};
    const auto right_key = JoinCell("b", "part");
    SelectStatement statement(
        {{"part", right_key}, {"total", sum}, {"n", count}}, {"p", "b"},
        nullptr);
    statement.SetGroupBy({right_key});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(statement);
    std::vector<Expression> clauses{
        BinaryExpressionExp(k, Op::kEquals, JoinCell("b", "k"))};
    if (parts >= 2) {
      clauses.push_back(BinaryExpressionExp(part, Op::kEquals, right_key));
    }
    if (parts == 3) {
      clauses.push_back(
          BinaryExpressionExp(day, Op::kEquals, JoinCell("b", "day")));
    }
    const std::array<int64_t, 3> matched{20, 13, 4};
    const int64_t matched_rows = 4 - static_cast<int64_t>(parts);
    const int64_t total = 38;
    const int64_t null_sum = total - matched[parts - 1] + (parts == 1 ? 20 : 0);
    const int64_t null_count = 5 - matched_rows + (parts == 1 ? 3 : 0);
    const std::vector<Row> expected{
        Row({Value(1), Value(2 * matched[parts - 1]), Value(2 * matched_rows)}),
        Row({Value(), Value(null_sum), Value(null_count)})};

    auto result = relational_detail::TryFusedGroupedJoin(
        context, left, right, clauses, JoinType::kLeft, nullptr, {}, &fusion);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

INSTANTIATE_TEST_SUITE_P(StreamStorage, StreamJoinDataTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& test) {
                           return test.param ? "Tlcs" : "Heap";
                         });

TEST(FusedGroupedJoinTest, ProbeCountsSkipNullAndMissingJoinKeys) {
  using namespace relational_detail;
  const Schema probe("p", {JoinColumn("p", "k", ValueType::kInt64),
                           JoinColumn("p", "g", ValueType::kInt64)});
  const std::vector<Row> facts{
      Row({Value(1), Value()}),  Row({Value(1), Value()}),
      Row({Value(2), Value(1)}), Row({Value(3), Value(1)}),
      Row({Value(5), Value()}),  Row({Value(-10), Value(1)}),
      Row({Value(4), Value(1)}), Row({Value(3), Value(1)}),
      Row({Value(), Value()})};
  Relation right;
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "g", ValueType::kInt64)});
  right.rows = {Row({Value(1), Value(10)}), Row({Value(3), Value(20)}),
                Row({Value(4), Value(10)})};
  const std::vector<uint32_t> dense{0, kInvalidRightIdx, 1, 2};
  const std::vector<uint32_t> gids{0, 1, 0};
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const FusedRawAggregates raw{.count_star_only = true,
                               .raw_count_fusion = true,
                               .skip_accumulator_states = true};
  const FusedGroupKeyLayout layout{};
  const RightColLocator locator{};
  const Relation* right_ptr = &right;
  const bool right_columnar = false;
  const Value null;
  const FusedRightCellReader reader{.right_locator = locator,
                                    .right_ptr = right_ptr,
                                    .right_col_only = right_columnar,
                                    .kNullCell = null};
  const std::array<int64_t, 9> cells{1, 1, 2, 3, 5, -10, 4, 3, 0};
  const std::array<uint8_t, 9> nulls{0, 0, 0, 0, 0, 0, 0, 0, 1};
  const std::array<int64_t, 9> group_values{0, 0, 1, 1, 0, 1, 1, 1, 0};
  const std::array<uint8_t, 9> group_nulls{1, 1, 0, 0, 1, 0, 0, 0, 1};
  auto store = std::make_shared<LSTableStore>();
  store->total_rows = facts.size();
  store->blocks.resize(1);
  auto& block = store->blocks.front();
  block.row_count = facts.size();
  block.identity_slots = true;
  block.has_any_null = true;
  block.columns.resize(2);
  block.columns[0].type = ValueType::kInt64;
  block.columns[0].int_cells = cells;
  block.columns[0].has_null = true;
  block.columns[0].nulls_view = nulls;
  block.columns[1].type = ValueType::kInt64;
  block.columns[1].int_cells = group_values;
  block.columns[1].has_null = true;
  block.columns[1].nulls_view = group_nulls;
  DeferredLSTableProbe deferred;
  deferred.store = store;
  deferred.projection = {0, 1};
  const std::vector<BulkCountValue> primary_keys{
      {1, 1, 0}, {}, {1, 1, 1}, {1, 1, 2}};
  std::optional<FlatIntKeyMap<BulkCountValue>> sparse;
  sparse.emplace();
  for (size_t k = 0; k < primary_keys.size(); ++k) {
    if (primary_keys[k].r_idx != kInvalidRightIdx) {
      bool inserted = false;
      *sparse->TryEmplace(static_cast<int64_t>(k + 1), &inserted) =
          primary_keys[k];
    }
  }
  for (const int storage : {0, 1, 2}) {
    SCOPED_TRACE(storage);
    Relation left;
    left.schema = probe;
    std::vector<ColProbeMorsel> morsels;
    if (storage == 0) {
      left.rows = facts;
    } else if (storage == 1) {
      auto table = std::make_shared<ColumnarTable>();
      ColumnarChunk values;
      values.InitFromSchema(probe);
      for (size_t r = 0; r + 1 < facts.size(); ++r) {
        values.AppendRow(facts[r]);
      }
      table->AppendChunk(std::move(values));
      ColumnarChunk missing;
      missing.InitFromSchema(probe);
      missing.rows = 1;
      missing.columns[0].SetConstantNull(ValueType::kInt64, false, false, 1);
      missing.columns[1].SetConstantNull(ValueType::kInt64, false, false, 1);
      table->AppendChunk(std::move(missing));
      left.SetColumnarTable(std::move(table), true);
      morsels = {{0, 0, 4}, {0, 4, 8}, {1, 0, 1}};
    }
    enum class Counts { kPrivate, kShared, kBulk };
    for (const Counts counts :
         {Counts::kPrivate, Counts::kShared, Counts::kBulk}) {
      SCOPED_TRACE(static_cast<int>(counts));
      const bool shared = counts == Counts::kShared;
      const bool bulk = counts == Counts::kBulk;
      const auto key = JoinCell(bulk ? "p" : "b", "g");
      SelectStatement statement({{"g", key}, {"n", count}}, {"p", "b"},
                                nullptr);
      statement.SetGroupBy({key});
      auto fusion = BuildGroupedJoinFusionSpec(statement);
      std::vector<DirectGidWorker> workers(shared ? 1 : 2);
      for (auto& worker : workers) {
        worker.counts.resize(2);
        worker.matched.resize(2);
      }
      std::vector<std::array<RadixSoABucket, kRadixParts>> radix_buckets;
      const FusedGroupProbe task{
          .layout = layout,
          .raw_aggregates = raw,
          .source = {.left = left,
                     .fusion = &fusion,
                     .deferred_left_probe = storage == 2 ? &deferred : nullptr,
                     .right_ptr = &right,
                     .left_width = probe.ColumnCount(),
                     .residual_programs = {},
                     .key_shapes = {},
                     .left_columns = {0},
                     .left_key_offsets = {0},
                     .total_left = facts.size(),
                     .aggregate_shapes = {},
                     .read_right_cell = reader,
                     .def_base_types = {ValueType::kInt64, ValueType::kInt64},
                     .def_overwritten_by_pk = {0, 0},
                     .prepared_pk_lookups = {},
                     .def_pk_groups = {},
                     .def_col_to_pk_lookup = {},
                     .workers = 2,
                     .probe_chunk_rows = 4,
                     .chunk_count = 3,
                     .col_morsels = morsels,
                     .int_group_slot = 1,
                     .all_direct_group_keys = true,
                     .integer_key = true,
                     .int_group_key = true,
                     .int_group_type = ValueType::kInt64,
                     .bulk_raw_count = bulk},
          .keys = {.int_buckets = {},
                   .composite_buckets = {},
                   .dense_composite_keys = {},
                   .dense_composite_rows = {},
                   .key_buckets = {},
                   .bulk_counts = sparse,
                   .dense_bulk_counts = primary_keys,
                   .dense_bulk_min = 1,
                   .key_cache = {},
                   .key_cache_charge = {},
                   .dense_int_idxs = dense,
                   .ranked_int_bits = {},
                   .ranked_int_prefix = {},
                   .ranked_int_rows = {},
                   .dense_int_min = 1,
                   .unique_int_table = {},
                   .fanout_key_bounds = {},
                   .right_row_gid = gids,
                   .use_dense_bulk = bulk && storage == 0,
                   .use_dense_int_rows = !bulk,
                   .use_preassigned_build_groups = !bulk},
          .direct = {.agg_count = 1,
                     .direct_gid_workers = workers,
                     .ordered_sum_charge = {},
                     .use_direct_gid_agg = !bulk,
                     .use_shared_direct_gid = shared},
          .deferred = {.left_numeric = {},
                       .compiled_double_arith = {},
                       .disjoint_bucket5_slots = {},
                       .dense_pk_group_indices = {},
                       .worker_radix_buckets = radix_buckets,
                       .flat_run_index = {},
                       .flat_run_bounds = {}},
          .callbacks = {.record_compact_split = {},
                        .process_pair = {},
                        .unmatched_left = {},
                        .accumulate_preassigned_pair =
                            [](size_t, Row&, const Row&, uint32_t) {
                              return Status::kCorrupt;
                            }}};
      std::array<FusedWorkerLocal, 2> locals;
      Row scratch;

      const auto first = task.Run(0, locals[0], scratch);
      const auto second = task.Run(1, locals[1], scratch);

      ASSERT_SUCCESS(first);
      ASSERT_SUCCESS(second);
      EXPECT_EQ(locals[0].comparisons + locals[1].comparisons, 5U);
      if (bulk) {
        int64_t present = 0;
        int64_t missing = 0;
        for (const auto& local : locals) {
          if (const auto* group = local.int_offsets.Find(1)) {
            present += local.groups[*group].raw_count;
          }
          const auto found = local.offsets.find(Row({Value()}));
          if (found != local.offsets.end()) {
            missing += local.groups[found->second].raw_count;
          }
        }
        EXPECT_EQ(present, 3);
        EXPECT_EQ(missing, 2);
        continue;
      }
      for (size_t group = 0; group < 2; ++group) {
        int64_t actual = 0;
        bool matched = false;
        for (const auto& worker : workers) {
          actual += worker.counts[group];
          matched |= worker.matched[group] != 0;
        }
        EXPECT_EQ(actual, group == 0 ? 3 : 2);
        EXPECT_TRUE(matched);
      }
    }
  }
}

TEST(FusedGroupedJoinTest, AddJoinKeyBiasHandlesSignedExtremesWithoutOverflow) {
  const int64_t min_val = std::numeric_limits<int64_t>::min();
  const int64_t max_val = std::numeric_limits<int64_t>::max();

  EXPECT_EQ(AddJoinKeyBias(min_val, min_val), 0);
  EXPECT_EQ(AddJoinKeyBias(max_val, min_val), -1);
  EXPECT_EQ(AddJoinKeyBias(max_val, 1), min_val);
  EXPECT_EQ(AddJoinKeyBias(min_val, -1), max_val);
  EXPECT_EQ(AddJoinKeyBias(max_val, max_val), -2);
  EXPECT_EQ(AddJoinKeyBias(42, -10), 32);
}

TEST(FusedGroupedJoinTest, CompositeIntJoinKeyValidationAndEncoding) {
  const Schema left("l", {
                             Column(ColumnName("k1"), ValueType::kInt64),
                             Column(ColumnName("k2"), ValueType::kInt64),
                             Column(ColumnName("s"), ValueType::kVarChar),
                         });
  const Schema right("r", {
                              Column(ColumnName("k1"), ValueType::kInt64),
                              Column(ColumnName("k2"), ValueType::kInt64),
                              Column(ColumnName("s"), ValueType::kVarChar),
                          });

  EXPECT_TRUE(CompositeIntJoinKey(left, {0, 1}, right, {0, 1}));
  // String column is not eligible for CompositeIntJoinKey.
  EXPECT_FALSE(CompositeIntJoinKey(left, {0, 2}, right, {0, 2}));
  // Mismatched column counts or >4 columns rejected.
  EXPECT_FALSE(CompositeIntJoinKey(left, {0}, right, {0, 1}));
  EXPECT_FALSE(
      CompositeIntJoinKey(left, {0, 1, 0, 1, 0}, right, {0, 1, 0, 1, 0}));

  const Row r1({Value(100), Value(200), Value("x")});
  const Row r2({Value(100), Value(200), Value("y")});
  const Row r3({Value(100), Value(201), Value("x")});
  const std::vector<int64_t> offsets = {-50, -100};

  const CompositeIntKey key1 = EncodeCompositeIntKey(r1, {0, 1}, &offsets);
  const CompositeIntKey key2 = EncodeCompositeIntKey(r2, {0, 1}, &offsets);
  const CompositeIntKey key3 = EncodeCompositeIntKey(r3, {0, 1}, &offsets);
  EXPECT_EQ(key1.count, 2U);
  EXPECT_EQ(key1.parts[0], 50);
  EXPECT_EQ(key1.parts[1], 100);
  EXPECT_EQ(key1, key2);
  EXPECT_NE(key1, key3);

  CompositeIntKeyHash hasher;
  EXPECT_EQ(hasher(key1), hasher(key2));
}

TEST(FusedGroupedJoinTest, FlatJoinBucketsChainsDuplicatesAndCollisions) {
  FlatJoinBuckets<int64_t> buckets;
  buckets.PrefetchBucket(10);  // Safe on empty buckets
  buckets.reserve(16);

  const Row row_a({Value(1), Value("a1")});
  const Row row_b({Value(1), Value("a2")});
  const Row row_c({Value(2), Value("b1")});

  EXPECT_TRUE(buckets.emplace(10, &row_a));  // First occurrence returns true
  // Duplicate key returns false but is still chained (see equal_range below).
  EXPECT_FALSE(buckets.emplace(10, &row_b));
  EXPECT_TRUE(buckets.emplace(20, &row_c));

  buckets.PrefetchBucket(10);
  auto [it10, end10] = buckets.equal_range(10);
  std::vector<const Row*> matches10;
  for (; it10 != end10; ++it10) {
    matches10.push_back(it10->second);
  }
  ASSERT_EQ(matches10.size(), 2U);
  EXPECT_EQ(matches10[0], &row_b);
  EXPECT_EQ(matches10[1], &row_a);

  auto [it99, end99] = buckets.equal_range(99);
  EXPECT_EQ(it99, end99);
}

TEST(FusedGroupedJoinTest, ClassifyProgramAndEvaluateProgramValueShapes) {
  const Schema schema("s", {
                               Column(ColumnName("c0"), ValueType::kDouble),
                               Column(ColumnName("c1"), ValueType::kDouble),
                               Column(ColumnName("c2"), ValueType::kDouble),
                               Column(ColumnName("c3"), ValueType::kDouble),
                           });
  const Row row({Value(100.0), Value(0.1), Value(25.0), Value(2.0)});

  // 1. Direct column load: c0
  const Expression direct_expr = ColumnValueExp(ColumnName("c0"));
  auto direct_prog = BytecodeCompiler::Compile(direct_expr, schema);
  if (!direct_prog.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  const ProgramShape direct_shape =
      ClassifyProgram(*direct_prog, direct_expr, &schema);
  EXPECT_EQ(direct_shape.direct_column, 0);
  EXPECT_TRUE(direct_shape.HasPairDirect());
  auto direct_val = EvaluateProgramValue(*direct_prog, direct_shape, row);
  if (!direct_val.HasValue()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_DOUBLE_EQ(direct_val.Value().value.double_value, 100.0);

  // 2. Two-column multiply: c0 * c1
  const Expression mul_expr = BinaryExpressionExp(
      ColumnValueExp(ColumnName("c0")), BinaryOperation::kMultiply,
      ColumnValueExp(ColumnName("c1")));
  auto mul_prog = BytecodeCompiler::Compile(mul_expr, schema);
  if (!mul_prog.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  const ProgramShape mul_shape = ClassifyProgram(*mul_prog, mul_expr, &schema);
  EXPECT_EQ(mul_shape.mul_col0, 0);
  EXPECT_EQ(mul_shape.mul_col1, 1);
  auto mul_val = EvaluateProgramValue(*mul_prog, mul_shape, row);
  if (!mul_val.HasValue()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_DOUBLE_EQ(mul_val.Value().value.double_value, 10.0);

  // 3. Mul-one-minus: c0 * (1.0 - c1)
  const Expression one_minus = BinaryExpressionExp(
      ConstantValueExp(Value(1.0)), BinaryOperation::kSubtract,
      ColumnValueExp(ColumnName("c1")));
  const Expression disc_expr = BinaryExpressionExp(
      ColumnValueExp(ColumnName("c0")), BinaryOperation::kMultiply, one_minus);
  auto disc_prog = BytecodeCompiler::Compile(disc_expr, schema);
  if (!disc_prog.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  const ProgramShape disc_shape =
      ClassifyProgram(*disc_prog, disc_expr, &schema);
  EXPECT_EQ(disc_shape.mul_one_minus_col0, 0);
  EXPECT_EQ(disc_shape.mul_one_minus_col1, 1);
  auto disc_val = EvaluateProgramValue(*disc_prog, disc_shape, row);
  if (!disc_val.HasValue()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_DOUBLE_EQ(disc_val.Value().value.double_value, 90.0);

  // 4. Profit expression: c0 * (1.0 - c1) - c2 * c3
  const Expression cost_expr = BinaryExpressionExp(
      ColumnValueExp(ColumnName("c2")), BinaryOperation::kMultiply,
      ColumnValueExp(ColumnName("c3")));
  const Expression profit_expr =
      BinaryExpressionExp(disc_expr, BinaryOperation::kSubtract, cost_expr);
  auto profit_prog = BytecodeCompiler::Compile(profit_expr, schema);
  if (!profit_prog.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  const ProgramShape profit_shape =
      ClassifyProgram(*profit_prog, profit_expr, &schema);
  EXPECT_EQ(profit_shape.profit_col0, 0);
  EXPECT_EQ(profit_shape.profit_col1, 1);
  EXPECT_EQ(profit_shape.profit_col2, 2);
  EXPECT_EQ(profit_shape.profit_col3, 3);
  auto profit_val = EvaluateProgramValue(*profit_prog, profit_shape, row);
  if (!profit_val.HasValue()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_DOUBLE_EQ(profit_val.Value().value.double_value, 40.0);

  std::vector<slot_t> touched;
  CollectLoadCells(*profit_prog, &touched);
  EXPECT_EQ(touched.size(), 4U);
}

TEST_P(StreamGroupedJoinTest, AnyValuePreservesTypesNullsAndMixedAggs) {
  auto context = database_->BeginReadOnlyContext();
  auto make_uint_col = [](const char* tbl, const char* name) {
    Column col = JoinColumn(tbl, name, ValueType::kInt64);
    col.SetUnsigned(true);
    return col;
  };
  relational_detail::Relation left(context.execution_runtime());
  left.schema = Schema(
      "p", {JoinColumn("p", "k", ValueType::kInt64),
            JoinColumn("p", "i", ValueType::kInt64), make_uint_col("p", "u"),
            JoinColumn("p", "d", ValueType::kDouble),
            JoinColumn("p", "dt", ValueType::kDate),
            JoinColumn("p", "n", ValueType::kNumeric),
            JoinColumn("p", "s", ValueType::kVarChar)});
  relational_detail::Relation right(context.execution_runtime());
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "qty", ValueType::kInt64)});
  const Numeric128 n1 = Numeric128::FromInt64(12345, 2);
  const Numeric128 n2 = Numeric128::FromInt64(999, 2);
  const uint64_t umax = std::numeric_limits<uint64_t>::max();
  left.rows = {
      Row({Value(1), Value(), Value(), Value(), Value(), Value(), Value()}),
      Row({Value(1), Value(42),
           Value(static_cast<int64_t>(umax)).WithUnsigned(), Value(3.5),
           Value::DateFromDays(19000), Value::Numeric(n1), Value("alpha")}),
      Row({Value(1), Value(99), Value(1).WithUnsigned(), Value(7.5),
           Value::DateFromDays(19001), Value::Numeric(n2), Value("beta")}),
      Row({Value(2), Value(), Value(), Value(), Value(), Value(), Value()}),
      Row({Value(2), Value(), Value(), Value(), Value(), Value(), Value()}),
  };
  right.rows = {Row({Value(1), Value(5)}), Row({Value(2), Value(10)})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto key = JoinCell("b", "k");
  const auto a_i =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("p", "i"));
  const auto a_u =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("p", "u"));
  const auto a_d =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("p", "d"));
  const auto a_dt =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("p", "dt"));
  const auto a_n =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("p", "n"));
  const auto a_s =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("p", "s"));
  const auto sum_qty =
      AggregateExpressionExp(AggregationType::kSum, JoinCell("b", "qty"));
  const auto cnt_all = AggregateExpressionExp(AggregationType::kCount, nullptr);
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.group_keys = {key};
  fusion.aggregates = {
      &a_i->AsAggregateExpression(),     &a_u->AsAggregateExpression(),
      &a_d->AsAggregateExpression(),     &a_dt->AsAggregateExpression(),
      &a_n->AsAggregateExpression(),     &a_s->AsAggregateExpression(),
      &sum_qty->AsAggregateExpression(), &cnt_all->AsAggregateExpression(),
  };
  fusion.count_star = {false, false, false, false, false, false, false, true};
  fusion.select_items = {key, a_i, a_u, a_d, a_dt, a_n, a_s, sum_qty, cnt_all};
  fusion.select_names = {"k", "ai", "au", "ad", "adt", "an", "as", "sq", "cnt"};
  fusion.eligible = true;
  const auto eq = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {eq}, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  ASSERT_TRUE(result.Value().has_value());
  ASSERT_SUCCESS(result.Value()->EnsureRowsMaterialized());
  const std::vector<Row> expected{
      Row({Value(1), Value(42),
           Value(static_cast<int64_t>(umax)).WithUnsigned(), Value(3.5),
           Value::DateFromDays(19000), Value::Numeric(n1), Value("alpha"),
           Value(15), Value(3)}),
      Row({Value(2), Value(), Value(), Value(), Value(), Value(), Value(),
           Value(20), Value(2)}),
  };
  EXPECT_TRUE(std::ranges::is_permutation(result.Value()->rows, expected));
  for (const Row& row : result.Value()->rows) {
    if (row[0] == Value(1)) {
      EXPECT_TRUE(row[2].IsUnsigned());
    }
  }
}

TEST_P(StreamGroupedJoinTest, AnyValueHandlesLeftJoinUnmatchedAndEmptyGroups) {
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left(context.execution_runtime());
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "g", ValueType::kInt64),
                             JoinColumn("p", "lv", ValueType::kVarChar)});
  relational_detail::Relation right(context.execution_runtime());
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "rv", ValueType::kVarChar)});
  left.rows = {
      Row({Value(1), Value(1), Value("left1")}),
      Row({Value(99), Value(2), Value("left2_unmatched")}),
      Row({Value(2), Value(2), Value("left2_matched")}),
  };
  right.rows = {Row({Value(2), Value("right2")})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto eq = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));
  const auto key = JoinCell("p", "g");
  const auto any_left =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("p", "lv"));
  const auto any_right =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("b", "rv"));
  const auto fallback_expr = FunctionCallExp(
      "coalesce", {JoinCell("b", "rv"), ConstantValueExp(Value("fallback"))});
  const auto any_coalesce =
      AggregateExpressionExp(AggregationType::kAnyValue, fallback_expr);
  relational_detail::GroupedJoinFusionSpec left_fusion;
  left_fusion.group_keys = {key};
  left_fusion.aggregates = {&any_left->AsAggregateExpression(),
                            &any_right->AsAggregateExpression(),
                            &any_coalesce->AsAggregateExpression()};
  left_fusion.count_star = {false, false, false};
  left_fusion.select_items = {key, any_left, any_right, any_coalesce};
  left_fusion.select_names = {"g", "al", "ar", "ac"};
  left_fusion.eligible = true;

  auto left_res = relational_detail::TryFusedGroupedJoin(
      context, left, right, {eq}, JoinType::kLeft, nullptr, {}, &left_fusion);

  ASSERT_TRUE(left_res.HasValue()) << left_res.GetStatus();
  ASSERT_TRUE(left_res.Value().has_value());
  ASSERT_SUCCESS(left_res.Value()->EnsureRowsMaterialized());
  const std::vector<Row> expected_left{
      Row({Value(1), Value("left1"), Value(), Value("fallback")}),
      Row({Value(2), Value("left2_unmatched"), Value("right2"),
           Value("fallback")}),
  };
  EXPECT_TRUE(
      std::ranges::is_permutation(left_res.Value()->rows, expected_left));

  relational_detail::Relation no_match_right(context.execution_runtime());
  no_match_right.schema = right.schema;
  no_match_right.rows = {Row({Value(777), Value("none")})};
  const auto cnt_all = AggregateExpressionExp(AggregationType::kCount, nullptr);
  relational_detail::GroupedJoinFusionSpec global_fusion;
  global_fusion.aggregates = {&any_right->AsAggregateExpression(),
                              &cnt_all->AsAggregateExpression()};
  global_fusion.count_star = {false, true};
  global_fusion.select_items = {any_right, cnt_all};
  global_fusion.select_names = {"ar", "cnt"};
  global_fusion.eligible = true;

  auto global_res = relational_detail::TryFusedGroupedJoin(
      context, left, no_match_right, {eq}, JoinType::kInner, nullptr, {},
      &global_fusion);

  ASSERT_TRUE(global_res.HasValue()) << global_res.GetStatus();
  ASSERT_TRUE(global_res.Value().has_value());
  ASSERT_SUCCESS(global_res.Value()->EnsureRowsMaterialized());
  EXPECT_EQ(global_res.Value()->rows,
            (std::vector<Row>{Row({Value(), Value(0)})}));
}

TEST(FusedGroupedJoinTest, AnyValueEvaluatesChildErrorsAfterPopulated) {
  auto db = Database::Create("any-value-err-" + RandomString());
  ASSERT_TRUE(db.HasValue()) << db.GetStatus();
  const ScopeExit cleanup([&] { db.Value()->DeleteAll(); });
  auto context = db.Value()->BeginReadOnlyContext();
  relational_detail::Relation left(context.execution_runtime());
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "g", ValueType::kInt64),
                             JoinColumn("p", "denom", ValueType::kInt64)});
  relational_detail::Relation right(context.execution_runtime());
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64)});
  left.rows = {Row({Value(1), Value(1), Value(2)}),
               Row({Value(1), Value(1), Value(0)})};
  right.rows = {Row({Value(1)})};
  const auto div_expr =
      BinaryExpressionExp(ConstantValueExp(Value(10)), BinaryOperation::kDivide,
                          JoinCell("p", "denom"));
  const auto any_div =
      AggregateExpressionExp(AggregationType::kAnyValue, div_expr);
  const auto key = JoinCell("p", "g");
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.group_keys = {key};
  fusion.aggregates = {&any_div->AsAggregateExpression()};
  fusion.count_star = {false};
  fusion.select_items = {key, any_div};
  fusion.select_names = {"g", "av"};
  fusion.eligible = true;
  const auto eq = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {eq}, JoinType::kInner, nullptr, {}, &fusion);

  EXPECT_FALSE(result.HasValue());
  EXPECT_EQ(result.GetStatus(), Status::kIsInfinity);
}

TEST_P(StreamGroupedJoinTest,
       AnyValueParallelWorkerMergePreservesFirstNonNull) {
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left(context.execution_runtime());
  left.schema = Schema("p", {JoinColumn("p", "k", ValueType::kInt64),
                             JoinColumn("p", "iv", ValueType::kInt64),
                             JoinColumn("p", "sv", ValueType::kVarChar)});
  relational_detail::Relation right(context.execution_runtime());
  right.schema = Schema("b", {JoinColumn("b", "k", ValueType::kInt64),
                              JoinColumn("b", "grp", ValueType::kInt64)});
  right.rows = {Row({Value(10), Value(10)}), Row({Value(20), Value(20)}),
                Row({Value(30), Value(30)})};
  constexpr size_t kRows = 17000;
  left.rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    if (i == 100) {
      left.rows.emplace_back(
          std::vector<Value>{Value(20), Value(111), Value("w0")});
    } else if (i == 9000) {
      left.rows.emplace_back(
          std::vector<Value>{Value(10), Value(777), Value("from_worker1")});
    } else if (i == 9001) {
      left.rows.emplace_back(
          std::vector<Value>{Value(20), Value(222), Value("w1")});
    } else {
      const int64_t k = (i % 3 == 0) ? 10 : ((i % 3 == 1) ? 20 : 30);
      left.rows.emplace_back(std::vector<Value>{Value(k), Value(), Value()});
    }
  }
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto key = JoinCell("b", "grp");
  const auto any_i =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("p", "iv"));
  const auto any_s =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("p", "sv"));
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.group_keys = {key};
  fusion.aggregates = {&any_i->AsAggregateExpression(),
                       &any_s->AsAggregateExpression()};
  fusion.count_star = {false, false};
  fusion.select_items = {key, any_i, any_s};
  fusion.select_names = {"grp", "iv", "sv"};
  fusion.eligible = true;
  const auto eq = BinaryExpressionExp(
      JoinCell("p", "k"), BinaryOperation::kEquals, JoinCell("b", "k"));

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {eq}, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  ASSERT_TRUE(result.Value().has_value());
  ASSERT_SUCCESS(result.Value()->EnsureRowsMaterialized());
  const std::vector<Row> expected{
      Row({Value(10), Value(777), Value("from_worker1")}),
      Row({Value(20), Value(111), Value("w0")}),
      Row({Value(30), Value(), Value()}),
  };
  EXPECT_TRUE(std::ranges::is_permutation(result.Value()->rows, expected));
}

TEST(FusedGroupedJoinTest, AnyValueNullSignatureFullAggregate) {
  auto db = Database::Create("any-value-full-" + RandomString());
  ASSERT_TRUE(db.HasValue()) << db.GetStatus();
  const ScopeExit cleanup([&] { db.Value()->DeleteAll(); });
  auto context = db.Value()->BeginReadOnlyContext();
  relational_detail::Relation left(context.execution_runtime());
  left.schema = Schema("l", {JoinColumn("l", "k", ValueType::kInt64)});
  relational_detail::Relation right(context.execution_runtime());
  right.schema = Schema("r", {JoinColumn("r", "k", ValueType::kInt64)});
  left.rows = {Row({Value(1)}), Row({Value(2)})};
  right.rows = {Row({Value(2)}), Row({Value(3)})};
  const auto r_is_null =
      UnaryExpressionExp(JoinCell("r", "k"), UnaryOperation::kIsNull);
  const auto l_is_null =
      UnaryExpressionExp(JoinCell("l", "k"), UnaryOperation::kIsNull);
  const auto both_null =
      BinaryExpressionExp(l_is_null, BinaryOperation::kAnd, r_is_null);
  const auto case_unmatched_left = CaseExpressionExp(
      {{r_is_null, ConstantValueExp(Value(7))}}, ConstantValueExp(Value()));
  const auto case_both_null = CaseExpressionExp(
      {{both_null, ConstantValueExp(Value(9))}}, ConstantValueExp(Value()));
  const auto any_left_unmatched =
      AggregateExpressionExp(AggregationType::kAnyValue, case_unmatched_left);
  const auto any_bool =
      AggregateExpressionExp(AggregationType::kAnyValue, r_is_null);
  const auto any_none =
      AggregateExpressionExp(AggregationType::kAnyValue, case_both_null);
  relational_detail::GroupedJoinFusionSpec fusion;
  fusion.aggregates = {&any_left_unmatched->AsAggregateExpression(),
                       &any_bool->AsAggregateExpression(),
                       &any_none->AsAggregateExpression()};
  fusion.count_star = {false, false, false};
  fusion.select_items = {any_left_unmatched, any_bool, any_none};
  fusion.select_names = {"a_left", "a_bool", "a_none"};
  fusion.eligible = true;
  const auto eq = BinaryExpressionExp(
      JoinCell("l", "k"), BinaryOperation::kEquals, JoinCell("r", "k"));

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {eq}, JoinType::kFull, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  ASSERT_TRUE(result.Value().has_value());
  ASSERT_SUCCESS(result.Value()->EnsureRowsMaterialized());
  ASSERT_EQ(result.Value()->rows.size(), 1U);
  EXPECT_EQ(result.Value()->rows[0][0], Value(7));
  EXPECT_FALSE(result.Value()->rows[0][1].IsNull());
  EXPECT_TRUE(result.Value()->rows[0][2].IsNull());
  if (auto* runtime = context.execution_runtime()) {
    EXPECT_EQ(runtime->grouped_join_fusions, 1U);
  }
}

TEST(FusedGroupedJoinTest, BuildGroupedJoinFusionSpecAcceptsAnyValue) {
  const auto key = JoinCell("p", "k");
  const auto any_val =
      AggregateExpressionExp(AggregationType::kAnyValue, JoinCell("b", "v"));
  SelectStatement ok_stmt({{"k", key}, {"any_v", any_val}}, {"p", "b"},
                          nullptr);
  ok_stmt.SetGroupBy({key});

  const auto ok_fusion = relational_detail::BuildGroupedJoinFusionSpec(ok_stmt);

  EXPECT_TRUE(ok_fusion.eligible);

  const auto distinct_any = AggregateExpressionExp(AggregationType::kAnyValue,
                                                   JoinCell("b", "v"), true);
  SelectStatement distinct_stmt({{"k", key}, {"any_v", distinct_any}},
                                {"p", "b"}, nullptr);
  distinct_stmt.SetGroupBy({key});

  const auto distinct_fusion =
      relational_detail::BuildGroupedJoinFusionSpec(distinct_stmt);

  EXPECT_FALSE(distinct_fusion.eligible);
}

TEST_P(StreamGroupedJoinTest,
       CaseDoubleArithEvaluatesQ4ExpressionAndMixedColumns) {
  using Op = BinaryOperation;
  using Agg = AggregationType;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation left(context.execution_runtime());
  left.schema =
      Schema("ss", {JoinColumn("ss", "d_key", ValueType::kInt64),
                    JoinColumn("ss", "grp", ValueType::kVarChar),
                    JoinColumn("ss", "ext_list", ValueType::kDouble),
                    JoinColumn("ss", "ext_wholesale", ValueType::kDouble),
                    JoinColumn("ss", "ext_discount", ValueType::kDouble),
                    JoinColumn("ss", "ext_sales", ValueType::kDouble),
                    JoinColumn("ss", "int_adj", ValueType::kInt64)});
  relational_detail::Relation right(context.execution_runtime());
  right.schema = Schema("d", {JoinColumn("d", "d_key", ValueType::kInt64),
                              JoinColumn("d", "d_year", ValueType::kInt64)});
  left.rows = {
      Row({Value(1), Value("g1"), Value(20.0), Value(4.0), Value(2.0),
           Value(10.0), Value(3)}),
      Row({Value(1), Value("g1"), Value(10.0), Value(2.0), Value(), Value(6.0),
           Value(5)}),
      Row({Value(2), Value("g1"), Value(100.0), Value(10.0), Value(5.0),
           Value(25.0), Value(7)}),
      Row({Value(3), Value("g1"), Value(50.0), Value(5.0), Value(5.0),
           Value(20.0), Value(9)}),
      Row({Value(1), Value("g2"), Value(14.0), Value(3.0), Value(1.0),
           Value(6.0), Value(4)}),
      Row({Value(2), Value("g2"), Value(8.0), Value(1.0), Value(1.0),
           Value(4.0), Value(2)}),
      Row({Value(2), Value("g3"), Value(9.0), Value(1.0), Value(1.0),
           Value(3.0), Value(6)}),
      Row({Value(1), Value("g4"), Value(), Value(1.0), Value(1.0), Value(3.0),
           Value(6)}),
  };
  right.rows = {Row({Value(1), Value(2001)}), Row({Value(2), Value(2002)}),
                Row({Value(3), Value()})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&left));
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const Schema joined_schema = left.schema + right.schema;
  const auto grp = JoinCell("ss", "grp");
  const auto d_year = JoinCell("d", "d_year");
  const auto ext_list = JoinCell("ss", "ext_list");
  const auto ext_wholesale = JoinCell("ss", "ext_wholesale");
  const auto ext_discount = JoinCell("ss", "ext_discount");
  const auto ext_sales = JoinCell("ss", "ext_sales");
  const auto int_adj = JoinCell("ss", "int_adj");
  const auto year_2001 =
      BinaryExpressionExp(d_year, Op::kEquals, ConstantValueExp(Value(2001)));
  const auto q4_then = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(
              BinaryExpressionExp(ext_list, Op::kSubtract, ext_wholesale),
              Op::kSubtract, ext_discount),
          Op::kAdd, ext_sales),
      Op::kDivide, ConstantValueExp(Value(2)));
  const auto mixed_then = BinaryExpressionExp(
      BinaryExpressionExp(
          std::make_shared<CastExpression>(int_adj, "DOUBLE"), Op::kAdd,
          UnaryExpressionExp(ext_discount, UnaryOperation::kMinus)),
      Op::kDivide, ConstantValueExp(Value(2.0)));
  const auto int_div_then =
      BinaryExpressionExp(int_adj, Op::kDivide, ConstantValueExp(Value(2)));
  const auto q4_case_null = CaseExpressionExp({{year_2001, q4_then}}, nullptr);
  const auto q4_case_zero =
      CaseExpressionExp({{year_2001, q4_then}}, ConstantValueExp(Value(0.0)));
  const auto q4_case_izero =
      CaseExpressionExp({{year_2001, q4_then}}, ConstantValueExp(Value(0)));
  const auto mixed_case = CaseExpressionExp({{year_2001, mixed_then}}, nullptr);
  const auto int_div_case =
      CaseExpressionExp({{year_2001, int_div_then}}, nullptr);

  auto compiled_q4 = BytecodeCompiler::Compile(q4_case_null, joined_schema);
  ASSERT_TRUE(compiled_q4.has_value());
  EXPECT_EQ(
      ClassifyProgram(*compiled_q4, q4_case_null, &joined_schema).case_val,
      ProgramShape::CaseValKind::kDoubleArith);
  auto compiled_mixed = BytecodeCompiler::Compile(mixed_case, joined_schema);
  ASSERT_TRUE(compiled_mixed.has_value());
  EXPECT_EQ(
      ClassifyProgram(*compiled_mixed, mixed_case, &joined_schema).case_val,
      ProgramShape::CaseValKind::kDoubleArith);
  auto compiled_idiv = BytecodeCompiler::Compile(int_div_case, joined_schema);
  ASSERT_TRUE(compiled_idiv.has_value());
  EXPECT_EQ(
      ClassifyProgram(*compiled_idiv, int_div_case, &joined_schema).case_val,
      ProgramShape::CaseValKind::kDoubleArith);

  SelectStatement stmt(
      {{"grp", grp},
       {"sum_null", AggregateExpressionExp(Agg::kSum, q4_case_null)},
       {"sum_zero", AggregateExpressionExp(Agg::kSum, q4_case_zero)},
       {"sum_izero", AggregateExpressionExp(Agg::kSum, q4_case_izero)},
       {"cnt_null", AggregateExpressionExp(Agg::kCount, q4_case_null)},
       {"cnt_zero", AggregateExpressionExp(Agg::kCount, q4_case_zero)},
       {"sum_mixed", AggregateExpressionExp(Agg::kSum, mixed_case)},
       {"avg_idiv", AggregateExpressionExp(Agg::kAvg, int_div_case)}},
      {"ss", "d"}, nullptr);
  stmt.SetGroupBy({grp});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(stmt);
  ASSERT_TRUE(fusion.eligible);
  const auto eq = BinaryExpressionExp(JoinCell("ss", "d_key"), Op::kEquals,
                                      JoinCell("d", "d_key"));

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {eq}, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  ASSERT_TRUE(result.Value().has_value());
  ASSERT_SUCCESS(result.Value()->EnsureRowsMaterialized());
  if (auto* runtime = context.execution_runtime()) {
    EXPECT_EQ(runtime->grouped_join_fusions, 1U);
  }
  const std::vector<Row> expected{
      Row({Value("g1"), Value(12.0), Value(12.0), Value(12.0), Value(1),
           Value(3), Value(0.5), Value(2.0)}),
      Row({Value("g2"), Value(8.0), Value(8.0), Value(8.0), Value(1), Value(2),
           Value(1.5), Value(2.0)}),
      Row({Value("g3"), Value(), Value(0.0), Value(0.0), Value(0), Value(1),
           Value(), Value()}),
      Row({Value("g4"), Value(), Value(), Value(), Value(0), Value(0),
           Value(2.5), Value(3.0)}),
  };
  EXPECT_TRUE(std::ranges::is_permutation(result.Value()->rows, expected));
}

TEST_P(StreamGroupedJoinTest,
       CaseDoubleArithDivisionByZeroAndShortCircuitSemantics) {
  using Op = BinaryOperation;
  using Agg = AggregationType;
  auto context = database_->BeginReadOnlyContext();
  relational_detail::Relation right(context.execution_runtime());
  right.schema = Schema("d", {JoinColumn("d", "k", ValueType::kInt64),
                              JoinColumn("d", "d_year", ValueType::kInt64)});
  right.rows = {Row({Value(1), Value(2001)}), Row({Value(2), Value(2002)}),
                Row({Value(3), Value()})};
  if (GetParam()) {
    ASSERT_NO_FATAL_FAILURE(MakeJoinInputColumnar(&right));
  }
  const auto run_case = [&](std::vector<Row> left_rows, const Expression& arith)
      -> StatusOr<std::optional<relational_detail::Relation>> {
    relational_detail::Relation left(context.execution_runtime());
    left.schema = Schema("ss", {JoinColumn("ss", "k", ValueType::kInt64),
                                JoinColumn("ss", "grp", ValueType::kVarChar),
                                JoinColumn("ss", "num", ValueType::kDouble),
                                JoinColumn("ss", "den", ValueType::kDouble)});
    left.rows = std::move(left_rows);
    if (GetParam()) {
      MakeJoinInputColumnar(&left);
    }
    const auto year_2001 = BinaryExpressionExp(
        JoinCell("d", "d_year"), Op::kEquals, ConstantValueExp(Value(2001)));
    const auto case_expr = CaseExpressionExp({{year_2001, arith}}, nullptr);
    const auto grp = JoinCell("ss", "grp");
    SelectStatement stmt(
        {{"grp", grp}, {"val", AggregateExpressionExp(Agg::kSum, case_expr)}},
        {"ss", "d"}, nullptr);
    stmt.SetGroupBy({grp});
    auto fusion = relational_detail::BuildGroupedJoinFusionSpec(stmt);
    EXPECT_TRUE(fusion.eligible);
    const auto eq = BinaryExpressionExp(JoinCell("ss", "k"), Op::kEquals,
                                        JoinCell("d", "k"));
    return relational_detail::TryFusedGroupedJoin(
        context, left, right, {eq}, JoinType::kInner, nullptr, {}, &fusion);
  };
  const auto div_expr = BinaryExpressionExp(JoinCell("ss", "num"), Op::kDivide,
                                            JoinCell("ss", "den"));

  auto ok_res =
      run_case({Row({Value(2), Value("ok"), Value(5.0), Value(0.0)}),
                Row({Value(3), Value("ok"), Value(5.0), Value(-0.0)}),
                Row({Value(1), Value("ok"), Value(), Value(0.0)}),
                Row({Value(1), Value("ok"), Value(10.0), Value(2.0)})},
               div_expr);

  ASSERT_TRUE(ok_res.HasValue()) << ok_res.GetStatus();
  ASSERT_TRUE(ok_res.Value().has_value());
  ASSERT_SUCCESS(ok_res.Value()->EnsureRowsMaterialized());
  EXPECT_EQ(ok_res.Value()->rows,
            (std::vector<Row>{Row({Value("ok"), Value(5.0)})}));

  auto pos_zero_err = run_case(
      {Row({Value(1), Value("div0"), Value(10.0), Value(0.0)})}, div_expr);
  ASSERT_FALSE(pos_zero_err.HasValue());
  EXPECT_EQ(pos_zero_err.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_NE(pos_zero_err.GetStatus().GetMessage().find("division by zero"),
            std::string_view::npos);

  auto neg_zero_err = run_case(
      {Row({Value(1), Value("neg0"), Value(10.0), Value(-0.0)})}, div_expr);
  ASSERT_FALSE(neg_zero_err.HasValue());
  EXPECT_EQ(neg_zero_err.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_NE(neg_zero_err.GetStatus().GetMessage().find("division by zero"),
            std::string_view::npos);

  const auto overflow_expr = BinaryExpressionExp(
      JoinCell("ss", "num"), Op::kMultiply, ConstantValueExp(Value(2.0)));
  auto ovf_err = run_case(
      {Row({Value(1), Value("ovf"), Value(1e308), Value(1.0)})}, overflow_expr);
  ASSERT_FALSE(ovf_err.HasValue());
  EXPECT_EQ(ovf_err.GetStatus().GetCode(), StatusCode::kIsInfinity);
}

TEST(FusedGroupedJoinTest, CaseDoubleArithRejectsUnsignedIntColumnsSafely) {
  auto db = Database::Create("case-arith-uint-" + RandomString());
  ASSERT_TRUE(db.HasValue()) << db.GetStatus();
  const ScopeExit cleanup([&] { db.Value()->DeleteAll(); });
  auto context = db.Value()->BeginReadOnlyContext();
  Column uint_col = JoinColumn("ss", "u", ValueType::kInt64);
  uint_col.SetUnsigned(true);
  relational_detail::Relation left(context.execution_runtime());
  left.schema = Schema("ss", {JoinColumn("ss", "k", ValueType::kInt64),
                              JoinColumn("ss", "grp", ValueType::kVarChar),
                              std::move(uint_col)});
  relational_detail::Relation right(context.execution_runtime());
  right.schema = Schema("d", {JoinColumn("d", "k", ValueType::kInt64),
                              JoinColumn("d", "d_year", ValueType::kInt64)});
  const uint64_t umax = std::numeric_limits<uint64_t>::max();
  left.rows = {
      Row({Value(1), Value("g"),
           Value(static_cast<int64_t>(umax)).WithUnsigned()}),
      Row({Value(2), Value("g"), Value(int64_t{7}).WithUnsigned()}),
  };
  right.rows = {Row({Value(1), Value(2001)}), Row({Value(2), Value(2002)})};
  const auto year_2001 =
      BinaryExpressionExp(JoinCell("d", "d_year"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2001)));
  const auto then_expr = BinaryExpressionExp(
      std::make_shared<CastExpression>(JoinCell("ss", "u"), "DOUBLE"),
      BinaryOperation::kAdd, ConstantValueExp(Value(1.0)));
  const auto case_expr = CaseExpressionExp({{year_2001, then_expr}}, nullptr);
  const Schema joined = left.schema + right.schema;
  auto compiled = BytecodeCompiler::Compile(case_expr, joined);
  ASSERT_TRUE(compiled.has_value());
  EXPECT_NE(ClassifyProgram(*compiled, case_expr, &joined).case_val,
            ProgramShape::CaseValKind::kDoubleArith);
  const auto grp = JoinCell("ss", "grp");
  SelectStatement stmt(
      {{"grp", grp},
       {"sum_u", AggregateExpressionExp(AggregationType::kSum, case_expr)}},
      {"ss", "d"}, nullptr);
  stmt.SetGroupBy({grp});
  auto fusion = relational_detail::BuildGroupedJoinFusionSpec(stmt);
  ASSERT_TRUE(fusion.eligible);
  const auto eq = BinaryExpressionExp(
      JoinCell("ss", "k"), BinaryOperation::kEquals, JoinCell("d", "k"));

  auto result = relational_detail::TryFusedGroupedJoin(
      context, left, right, {eq}, JoinType::kInner, nullptr, {}, &fusion);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  ASSERT_TRUE(result.Value().has_value());
  ASSERT_SUCCESS(result.Value()->EnsureRowsMaterialized());
  ASSERT_EQ(result.Value()->rows.size(), 1U);
  EXPECT_EQ(result.Value()->rows[0][0], Value("g"));
  EXPECT_GT(result.Value()->rows[0][1].AsDouble(), 0.0);
  EXPECT_DOUBLE_EQ(result.Value()->rows[0][1].AsDouble(),
                   static_cast<double>(umax) + 1.0);
}

}  // namespace
}  // namespace tinylamb
