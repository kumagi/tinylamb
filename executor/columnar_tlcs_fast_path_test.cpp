/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/columnar_tlcs_fast_path.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <format>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/columnar_tlcs_scan_executor.hpp"
#include "executor/detail/columnar_tlcs_internal.hpp"
#include "executor/detail/partitioned_aggregate_internal.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/typed_stream_aggregate.hpp"
#include "executor/detail/typed_stream_aggregate_partitioned.hpp"
#include "executor/executor_base.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/pax_jit.hpp"
#include "page/row_page.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/lstable_bridge.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/gc_wakeup.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

using relational_detail::ColAggKind;
using relational_detail::ColAggSpec;
using relational_detail::ColGroupKeySpec;
using relational_detail::ColKeyKind;
using relational_detail::ColumnarOrderBinding;
using relational_detail::ColumnarPredicateSet;
using relational_detail::OutputSlotBinding;
using relational_detail::PartitionedColumnarAggRequest;
using relational_detail::Relation;
using relational_detail::TryRunPartitionedColumnarTlcsAggregate;

StatusOr<std::optional<Relation>> RunTlcsFold(
    TransactionContext& context, const SelectStatement& statement, Table& table,
    const Schema& schema,
    const std::vector<const AggregateExpression*>& aggregates,
    const std::vector<Expression>& predicates = {},
    const Expression& having = {},
    relational_detail::ExecutionRuntime* runtime = nullptr,
    const std::string& cache_key = {}) {
  std::vector<slot_t> projection(schema.ColumnCount());
  std::iota(projection.begin(), projection.end(), slot_t{0});
  return relational_detail::TryRunColumnarTlcsAggregate(
      context, statement, having, table, projection, schema, schema, nullptr,
      aggregates, predicates, nullptr, runtime, !cache_key.empty(), cache_key,
      std::chrono::steady_clock::now());
}

class TlcsRowsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto database = Database::Create("tlcs-fold-" + RandomString());
    ASSERT_TRUE(database.HasValue()) << database.GetStatus();
    database_ = database.MoveValue();
  }

  void TearDown() override {
    if (database_) {
      database_->DeleteAll();
    }
  }

  void Load(const Schema& schema, std::span<const Row> rows) {
    {
      auto writer = database_->BeginContext();
      auto table = database_->CreateTable(writer, schema);
      ASSERT_TRUE(table.HasValue()) << table.GetStatus();
      for (const auto& row : rows) {
        ASSERT_SUCCESS(table.Value().Insert(writer.txn_, row).GetStatus());
      }
      ASSERT_SUCCESS(writer.PreCommit());
    }
    auto compactor = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(compactor, schema.Name(),
                                                 /*write_checkpoint=*/false,
                                                 /*refresh_statistics=*/false));
    ASSERT_SUCCESS(compactor.PreCommit());
  }

  std::unique_ptr<Database> database_;
};

class TlcsBlockAggregateTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    auto database = Database::Create("tlcs-block-aggregate-" + RandomString());
    ASSERT_TRUE(database.HasValue()) << database.GetStatus();
    database_ = database.MoveValue();
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema_);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    for (int64_t i = 0; i < 1024; ++i) {
      const int64_t code = i % 4;
      const Row row({Value(i), Value(code >= 2 ? "west" : "east"),
                     Value(code % 2 == 0 ? "retail" : "wholesale"),
                     Value(code % 2), Value(8.0 + static_cast<double>(code)),
                     Value(0.5), Value(0.25)});
      ASSERT_SUCCESS(table.Value().Insert(writer.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
    auto compactor = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(compactor, "sales"));
    ASSERT_SUCCESS(compactor.PreCommit());
  }

  void TearDown() override {
    if (database_) {
      database_->DeleteAll();
    }
  }

  const Schema schema_{
      "sales",
      {Column("id", ValueType::kInt64), Column("region", ValueType::kVarChar),
       Column("channel", ValueType::kVarChar),
       Column("keep", ValueType::kInt64), Column("price", ValueType::kDouble),
       Column("discount", ValueType::kDouble),
       Column("tax", ValueType::kDouble)}};
  std::unique_ptr<Database> database_;
};

TEST_P(TlcsBlockAggregateTest, TwoDictionaryKeysShareArithmeticMeasures) {
  const auto region = ColumnValueExp("region");
  const auto channel = ColumnValueExp("channel");
  const auto discount = BinaryExpressionExp(ConstantValueExp(Value(1.0)),
                                            BinaryOperation::kSubtract,
                                            ColumnValueExp("discount"));
  const auto net = BinaryExpressionExp(ColumnValueExp("price"),
                                       BinaryOperation::kMultiply, discount);
  const auto tax =
      BinaryExpressionExp(ConstantValueExp(Value(1.0)), BinaryOperation::kAdd,
                          ColumnValueExp("tax"));
  const auto gross = BinaryExpressionExp(net, BinaryOperation::kMultiply, tax);
  const auto sum_net = AggregateExpressionExp(AggregationType::kSum, net);
  const auto sum_gross = AggregateExpressionExp(AggregationType::kSum, gross);
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  SelectStatement statement({{"region", region},
                             {"channel", channel},
                             {"net", sum_net},
                             {"gross", sum_gross},
                             {"n", count}},
                            {"sales"}, nullptr);
  statement.SetGroupBy({region, channel});
  statement.SetOrderBy(
      {{region, true, std::nullopt}, {channel, true, std::nullopt}});
  const std::vector<const AggregateExpression*> aggregates{
      &sum_net->AsAggregateExpression(), &sum_gross->AsAggregateExpression(),
      &count->AsAggregateExpression()};
  std::vector<Expression> predicates;
  if (GetParam()) {
    predicates.push_back(BinaryExpressionExp(ColumnValueExp("keep"),
                                             BinaryOperation::kEquals,
                                             ConstantValueExp(Value(1))));
  }
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("sales");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const std::vector<Row> all_groups{
      Row({Value("east"), Value("retail"), Value(1024.0), Value(1280.0),
           Value(256)}),
      Row({Value("east"), Value("wholesale"), Value(1152.0), Value(1440.0),
           Value(256)}),
      Row({Value("west"), Value("retail"), Value(1280.0), Value(1600.0),
           Value(256)}),
      Row({Value("west"), Value("wholesale"), Value(1408.0), Value(1760.0),
           Value(256)})};
  const auto expected =
      GetParam() ? std::vector<Row>{all_groups[1], all_groups[3]} : all_groups;

  auto result = relational_detail::TryRunColumnarTlcsAggregate(
      context, statement, nullptr, *table.Value(), {0, 1, 2, 3, 4, 5, 6},
      schema_, schema_, nullptr, aggregates, predicates, nullptr, nullptr,
      false, "", std::chrono::steady_clock::now());

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_EQ(result_opt->rows, expected);
}

TEST_P(TlcsBlockAggregateTest, DenseIntegerGroupsFoldSingleArithmeticMeasure) {
  const auto key = ColumnValueExp("keep");
  const auto price = ColumnValueExp("price");
  const auto discount = ColumnValueExp("discount");
  const auto tax = ColumnValueExp("tax");
  const auto mul = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kMultiply,
                               std::move(b));
  };
  const auto one = ConstantValueExp(Value(1.0));
  const auto net = mul(
      price, BinaryExpressionExp(one, BinaryOperation::kSubtract, discount));
  const auto gross =
      mul(net, BinaryExpressionExp(one, BinaryOperation::kAdd, tax));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("sales");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto selected =
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(512)));
  const std::vector<Expression> predicates =
      GetParam() ? std::vector<Expression>{selected}
                 : std::vector<Expression>{};
  struct Case {
    Expression aggregate;
    Value even;
    Value odd;
  };
  const int64_t scale = GetParam() ? 128 : 256;
  const auto sum_case = [scale](Expression argument, double even, double odd) {
    return Case{.aggregate = AggregateExpressionExp(AggregationType::kSum,
                                                    std::move(argument)),
                .even = Value(even * static_cast<double>(scale)),
                .odd = Value(odd * static_cast<double>(scale))};
  };
  const std::vector<Case> cases{
      sum_case(price, 18, 20),
      sum_case(mul(price, tax), 4.5, 5),
      sum_case(net, 9, 10),
      sum_case(gross, 11.25, 12.5),
      {AggregateExpressionExp(AggregationType::kCount, nullptr),
       Value(2 * scale), Value(2 * scale)},
      {AggregateExpressionExp(AggregationType::kCount, price), Value(2 * scale),
       Value(2 * scale)}};
  std::vector<StatusOr<std::optional<Relation>>> results;

  for (const auto& test : cases) {
    SelectStatement statement({{"k", key}, {"value", test.aggregate}},
                              {"sales"}, nullptr);
    statement.SetGroupBy({key});
    results.push_back(relational_detail::TryRunColumnarTlcsAggregate(
        context, statement, nullptr, *table.Value(), {0, 1, 2, 3, 4, 5, 6},
        schema_, schema_, nullptr, {&test.aggregate->AsAggregateExpression()},
        predicates, nullptr, nullptr, false, "",
        std::chrono::steady_clock::now()));
  }

  for (size_t i = 0; i < cases.size(); ++i) {
    SCOPED_TRACE(i);
    auto& result = results[i];
    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    const std::vector<Row> expected{Row({Value(0), cases[i].even}),
                                    Row({Value(1), cases[i].odd})};
    EXPECT_TRUE(std::ranges::is_permutation(result_opt->rows, expected));
  }
}

TEST_P(TlcsBlockAggregateTest, PackedIntegerKeysKeepLimitPlusOffsetCandidates) {
  const auto id = ColumnValueExp("id");
  const auto keep = ColumnValueExp("keep");
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("price"));
  SelectStatement statement(
      {{"id", id}, {"keep", keep}, {"n", count}, {"total", sum}}, {"sales"},
      nullptr);
  statement.SetGroupBy({id, keep});
  statement.SetOrderBy({{id, false, std::nullopt}});
  statement.SetLimit(3);
  statement.SetOffset(1);
  const auto last = BinaryExpressionExp(id, BinaryOperation::kLessThan,
                                        ConstantValueExp(Value(20)));
  std::vector<Expression> predicates;
  if (GetParam()) {
    predicates.push_back(last);
  }
  const int64_t max_id = GetParam() ? 19 : 1023;
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("sales");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const std::vector<const AggregateExpression*> aggregates{
      &count->AsAggregateExpression(), &sum->AsAggregateExpression()};
  auto count_only = statement;
  count_only.SetSelectList({{"id", id}, {"keep", keep}, {"n", count}});
  std::vector<Row> expected;
  std::vector<Row> expected_counts;
  for (int64_t i = max_id; i >= max_id - 3; --i) {
    expected.emplace_back(
        std::vector<Value>{Value(i), Value(i % 2), Value(1),
                           Value(8.0 + static_cast<double>(i % 4))});
    expected_counts.emplace_back(
        std::vector<Value>{Value(i), Value(i % 2), Value(1)});
  }

  auto result = relational_detail::TryRunColumnarTlcsAggregate(
      context, statement, nullptr, *table.Value(), {0, 1, 2, 3, 4, 5, 6},
      schema_, schema_, nullptr, aggregates, predicates, nullptr, nullptr,
      false, "", std::chrono::steady_clock::now());
  auto counts = relational_detail::TryRunColumnarTlcsAggregate(
      context, count_only, nullptr, *table.Value(), {0, 1, 2, 3, 4, 5, 6},
      schema_, schema_, nullptr, {&count->AsAggregateExpression()}, predicates,
      nullptr, nullptr, false, "", std::chrono::steady_clock::now());

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_EQ(result_opt->rows, expected);
  ASSERT_TRUE(counts.HasValue()) << counts.GetStatus();
  auto& counts_opt = counts.Value();
  if (!counts_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(counts_opt->EnsureRowsMaterialized());
  EXPECT_EQ(counts_opt->rows, expected_counts);
}

TEST_P(TlcsBlockAggregateTest, ScalarAndDictionaryMeasuresShareNonNullInputs) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("sales");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  using Op = BinaryOperation;
  using Agg = AggregationType;
  const auto region = ColumnValueExp("region");
  const auto price = ColumnValueExp("price");
  const auto discount = ColumnValueExp("discount");
  const auto tax = ColumnValueExp("tax");
  const auto one = ConstantValueExp(Value(1.0));
  const auto mul = [](const Expression& a, const Expression& b) {
    return BinaryExpressionExp(a, Op::kMultiply, b);
  };
  const auto net =
      mul(price, BinaryExpressionExp(one, Op::kSubtract, discount));
  const auto other_net =
      mul(price, BinaryExpressionExp(ConstantValueExp(Value(2.0)),
                                     Op::kSubtract, discount));
  const auto gross = mul(other_net, BinaryExpressionExp(one, Op::kAdd, tax));
  const std::vector<NamedExpression> metrics{
      {"rows", AggregateExpressionExp(Agg::kCount, nullptr)},
      {"prices", AggregateExpressionExp(Agg::kCount, price)},
      {"price_sum", AggregateExpressionExp(Agg::kSum, price)},
      {"price_avg", AggregateExpressionExp(Agg::kAvg, price)},
      {"product", AggregateExpressionExp(Agg::kSum, mul(price, tax))},
      {"net", AggregateExpressionExp(Agg::kSum, net)},
      {"gross_avg", AggregateExpressionExp(Agg::kAvg, gross)}};
  std::vector<const AggregateExpression*> aggregates;
  aggregates.reserve(metrics.size());
  for (const auto& item : metrics) {
    aggregates.push_back(&item.expression->AsAggregateExpression());
  }
  const auto keep = BinaryExpressionExp(ColumnValueExp("keep"), Op::kEquals,
                                        ConstantValueExp(Value(1)));
  const std::vector<Expression> predicates =
      GetParam() ? std::vector<Expression>{keep} : std::vector<Expression>{};
  const int64_t per_region = GetParam() ? 256 : 512;
  const auto metric_values = [](int64_t n, double mean) {
    const double total = mean * static_cast<double>(n);
    return std::vector<Value>{Value(n),
                              Value(n),
                              Value(total),
                              Value(mean),
                              Value(total * 0.25),
                              Value(total * 0.5),
                              Value(mean * 1.875)};
  };
  for (const bool grouped : {false, true}) {
    SCOPED_TRACE(grouped);
    auto select = metrics;
    if (grouped) {
      select.insert(select.begin(), {"region", region});
    }
    SelectStatement statement(std::move(select), {"sales"}, nullptr);
    std::vector<Row> expected;
    if (grouped) {
      statement.SetGroupBy({region});
      statement.SetOrderBy({{region, true, std::nullopt}});
      const std::array labels{"east", "west"};
      for (size_t i = 0; i < labels.size(); ++i) {
        const double mean =
            (GetParam() ? 9.0 : 8.5) + static_cast<double>(i * 2);
        auto values = metric_values(per_region, mean);
        values.insert(values.begin(), Value(labels[i]));
        expected.emplace_back(std::move(values));
      }
    } else {
      expected.emplace_back(
          metric_values(per_region * 2, GetParam() ? 10.0 : 9.5));
    }

    auto result = RunTlcsFold(context, statement, *table.Value(), schema_,
                              aggregates, predicates);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_EQ(result_opt->rows, expected);
  }
}

TEST_F(TlcsRowsTest, ScalarMetadataFoldsConstantsDatesAndWideIntegers) {
  const Schema schema(
      "scalar_metadata",
      {Column("fixed", ValueType::kInt64), Column("n", ValueType::kInt64),
       Column("wide", ValueType::kInt64), Column("missing", ValueType::kInt64),
       Column("day", ValueType::kDate)});
  constexpr int64_t kRows = 64;
  constexpr int64_t wide = int64_t{1} << 54;
  std::vector<Row> rows;
  double wide_sum = 0.0;
  for (int64_t i = 0; i < kRows; ++i) {
    const int64_t value = wide + ((i % 3) * 4);
    rows.emplace_back(
        std::vector<Value>{Value(-7), Value(i - 31), Value(value), Value(),
                           Value::DateFromDays(static_cast<int32_t>(i - 10))});
    wide_sum += static_cast<double>(value);
  }
  ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(schema.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  using Agg = AggregationType;
  const auto agg = [](Agg type, const char* column) {
    return AggregateExpressionExp(type, ColumnValueExp(column));
  };
  const std::vector<NamedExpression> select{
      {"n", AggregateExpressionExp(Agg::kCount, nullptr)},
      {"fixed_count", agg(Agg::kCount, "fixed")},
      {"fixed_sum", agg(Agg::kSum, "fixed")},
      {"fixed_avg", agg(Agg::kAvg, "fixed")},
      {"fixed_min", agg(Agg::kMin, "fixed")},
      {"fixed_max", agg(Agg::kMax, "fixed")},
      {"varying_count", agg(Agg::kCount, "n")},
      {"varying_sum", agg(Agg::kSum, "n")},
      {"varying_avg", agg(Agg::kAvg, "n")},
      {"wide_avg", agg(Agg::kAvg, "wide")},
      {"missing_count", agg(Agg::kCount, "missing")},
      {"missing_sum", agg(Agg::kSum, "missing")},
      {"first", agg(Agg::kMin, "day")},
      {"last", agg(Agg::kMax, "day")}};
  std::vector<const AggregateExpression*> aggregates;
  aggregates.reserve(select.size());
  for (const auto& item : select) {
    aggregates.push_back(&item.expression->AsAggregateExpression());
  }
  for (const int64_t threshold : {int64_t{0}, kRows}) {
    SCOPED_TRACE(threshold);
    SelectStatement statement(select, {"scalar_metadata"}, nullptr);
    const auto having = BinaryExpressionExp(select.front().expression,
                                            BinaryOperation::kGreaterThan,
                                            ConstantValueExp(Value(threshold)));
    statement.SetHaving(having);
    std::vector<Row> expected;
    if (threshold == 0) {
      expected.emplace_back(std::vector<Value>{
          Value(kRows), Value(kRows), Value(-7 * kRows), Value(-7.0), Value(-7),
          Value(-7), Value(kRows), Value(32), Value(0.5),
          Value(wide_sum / static_cast<double>(kRows)), Value(0), Value(),
          Value::DateFromDays(-10), Value::DateFromDays(53)});
    }
    relational_detail::ExecutionRuntime runtime;

    auto result = RunTlcsFold(context, statement, *table.Value(), schema,
                              aggregates, {}, having, &runtime, "scalar");

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_EQ(result_opt->rows, expected);
    ASSERT_TRUE(runtime.base_relations.contains("scalar"));
    EXPECT_EQ(runtime.base_relations.at("scalar")->schema, schema);
  }
}

class SparseTlcsGroupsTest : public TlcsRowsTest {
 protected:
  void SetUp() override {
    ASSERT_NO_FATAL_FAILURE(TlcsRowsTest::SetUp());
    const std::array names{"", "alpha", "東京", "omega"};
    for (int64_t i = 0; i < 960; ++i) {
      const int64_t slot = i % 10;
      const int64_t cycle = i / 10;
      const Value key =
          slot < 4
              ? Value(-500000)
              : (slot < 7 ? Value(17) : (slot < 9 ? Value(9000000) : Value()));
      rows_.emplace_back(std::vector<Value>{
          key, Value(i),
          cycle % 7 == 0 ? Value() : Value(names[cycle % names.size()]),
          Value(static_cast<double>(slot + (cycle % 3)) * 0.5)});
    }
    ASSERT_NO_FATAL_FAILURE(Load(schema_, rows_));
  }

  const Schema schema_{
      "sparse_groups",
      {Column("k", ValueType::kInt64), Column("id", ValueType::kInt64),
       Column("tag", ValueType::kVarChar),
       Column("amount", ValueType::kDouble)}};
  std::vector<Row> rows_;
};

TEST_F(TlcsRowsTest, LazyScanDiscardsPartialOutputOnReservationFailure) {
  const ScopedEnvVar no_mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "0");
  const Schema schema("streamed", {Column("id", ValueType::kInt64)});
  constexpr int64_t kRows = 2 * int64_t{RowPage::kMaxColumnarRows};
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (int64_t i = 0; i < kRows; ++i) {
    rows.emplace_back(std::vector<Value>{Value(i * 7 % 8191)});
  }
  ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(schema.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  table.Value()->SetLSTableStore(nullptr);
  (void)table.Value()->EvictIdleColumnarHeadroom(size_t{1} << 40);
  const auto store =
      GetOrBuildLSTableStore(context.txn_, *table.Value(), true, nullptr, true);
  ASSERT_NE(store, nullptr);
  ASSERT_TRUE(store->is_block_lazy);
  auto& budget = ProcessMemoryBudget::Global();
  const auto previous = budget.ColumnarPoolLimit();
  const ScopeExit restore([&] {
    budget.SetTestMemoryFailCountdown(0);
    budget.SetColumnarPoolLimitForTest(previous);
  });
  budget.SetColumnarPoolLimitForTest(budget.ColumnarUsed() + 64);
  relational_detail::Relation result;
  Status error = Status::kSuccess;
  const auto scan = [&] {
    return relational_detail::TryParallelTableScan(
        context, *table.Value(), nullptr, nullptr, ValueType::kNull,
        std::nullopt, false, nullptr, schema, nullptr, {}, &result, &error,
        nullptr, true);
  };
  budget.SetTestMemoryFailCountdown(2);

  const bool handled = scan();

  ASSERT_SUCCESS(error);
  EXPECT_FALSE(handled);
  EXPECT_EQ(result.TotalRows(), 0U);
  ASSERT_TRUE(scan());
  ASSERT_SUCCESS(error);
  ASSERT_SUCCESS(result.EnsureRowsMaterialized());
  EXPECT_EQ(result.rows, rows);
}

TEST_F(TlcsRowsTest, CountHavingRechecksColdAndCachedCaptureBuckets) {
  const Schema schema("links", {Column("url", ValueType::kVarChar)});
  // Eight blocks enable the capture kernel. The count threshold can admit
  // more than 1024 groups, but only two actually pass it.
  constexpr int total = (7 * RowPage::kMaxColumnarRows) + 1;
  std::vector<Row> rows;
  rows.reserve(total);
  for (int i = 0; i < total; ++i) {
    std::string url = i < 101   ? "https://www.a/test"
                      : i < 221 ? "https://b/test"
                      : i < 321 ? "https://c/test"
                                : std::format("https://host{}/test", i);
    rows.emplace_back(std::vector<Value>{Value(std::move(url))});
  }
  ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(schema.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto url = ColumnValueExp("url");
  const auto key = FunctionCallExp(
      "regexp_replace",
      {url, ConstantValueExp(Value(R"(^https?://(?:www\.)?([^/]+)/[\s\S]*$)")),
       ConstantValueExp(Value(R"(\1)"))});
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto having = BinaryExpressionExp(count, BinaryOperation::kGreaterThan,
                                          ConstantValueExp(Value(100)));
  SelectStatement statement({{"host", key}, {"n", count}}, {"links"}, nullptr);
  statement.SetGroupBy({key});
  statement.SetHaving(having);
  const auto skip_b =
      BinaryExpressionExp(url, BinaryOperation::kNotEquals,
                          ConstantValueExp(Value("https://b/test")));
  auto& budget = ProcessMemoryBudget::Global();
  const bool previous = budget.AlwaysSpillEnabled();
  const ScopeExit restore([&] { budget.SetTestAlwaysSpill(previous); });
  budget.SetTestAlwaysSpill(true);

  for (int pass = 0; pass < 3; ++pass) {
    std::vector<Expression> predicates;
    if (pass == 0) {
      predicates.push_back(skip_b);
    }
    auto result =
        RunTlcsFold(context, statement, *table.Value(), schema,
                    {&count->AsAggregateExpression()}, predicates, having);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& relation = result.Value();
    if (!relation.has_value()) {
      FAIL() << "TLCS grouping did not produce a result";
    }
    ASSERT_SUCCESS(relation->EnsureRowsMaterialized());
    std::vector<Row> expected{Row({Value("a"), Value(101)})};
    if (pass != 0) {
      expected.emplace_back(std::vector<Value>{Value("b"), Value(120)});
    }
    EXPECT_TRUE(std::ranges::is_permutation(relation->rows, expected));
  }
}

TEST_F(SparseTlcsGroupsTest, ForcedSpillRetainsColumnarGrouping) {
  auto context = database_->BeginContext();
  const auto table = context.GetTable(schema_.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto key = ColumnValueExp("k");
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto having = BinaryExpressionExp(count, BinaryOperation::kGreaterThan,
                                          ConstantValueExp(Value(192)));
  SelectStatement statement({{"k", key}, {"n", count}}, {"sparse_groups"},
                            nullptr);
  statement.SetGroupBy({key});
  statement.SetHaving(having);
  auto& budget = ProcessMemoryBudget::Global();
  const bool previous = budget.AlwaysSpillEnabled();
  const ScopeExit restore([&] { budget.SetTestAlwaysSpill(previous); });
  budget.SetTestAlwaysSpill(true);

  auto result = RunTlcsFold(context, statement, *table.Value(), schema_,
                            {&count->AsAggregateExpression()}, {}, having);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& relation = result.Value();
  if (!relation.has_value()) {
    FAIL() << "TLCS grouping did not produce a result";
  }
  ASSERT_SUCCESS(relation->EnsureRowsMaterialized());
  const std::vector<Row> expected{Row({Value(-500000), Value(384)}),
                                  Row({Value(17), Value(288)})};
  EXPECT_TRUE(std::ranges::is_permutation(relation->rows, expected));
}

TEST_F(SparseTlcsGroupsTest, CountTopNOrdersNullsKeysAndCounts) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(schema_.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto key = ColumnValueExp("k");
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto literal = ConstantValueExp(Value("fixed"));
  const std::vector<const AggregateExpression*> aggregates{
      &count->AsAggregateExpression()};
  const std::array rows{Row({Value(-500000), Value(384), Value("fixed")}),
                        Row({Value(17), Value(288), Value("fixed")}),
                        Row({Value(9000000), Value(192), Value("fixed")}),
                        Row({Value(), Value(96), Value("fixed")})};
  struct OrderCase {
    Expression order;
    bool ascending;
    bool nulls_first;
    std::array<size_t, 3> indices;
  };
  const std::array cases{OrderCase{.order = key,
                                   .ascending = true,
                                   .nulls_first = true,
                                   .indices = {3, 0, 1}},
                         OrderCase{.order = key,
                                   .ascending = false,
                                   .nulls_first = false,
                                   .indices = {2, 1, 0}},
                         OrderCase{.order = count,
                                   .ascending = false,
                                   .nulls_first = false,
                                   .indices = {0, 1, 2}},
                         OrderCase{.order = count,
                                   .ascending = true,
                                   .nulls_first = true,
                                   .indices = {3, 2, 1}}};
  for (const auto& test : cases) {
    SCOPED_TRACE(test.order->ToString());
    SCOPED_TRACE(test.ascending);
    SelectStatement statement({{"k", key}, {"n", count}, {"label", literal}},
                              {"sparse_groups"}, nullptr);
    statement.SetGroupBy({key});
    statement.SetOrderBy({{test.order, test.ascending, test.nulls_first}});
    statement.SetLimit(2);
    statement.SetOffset(1);
    const std::vector<Row> expected{
        rows[test.indices[0]], rows[test.indices[1]], rows[test.indices[2]]};

    auto result =
        RunTlcsFold(context, statement, *table.Value(), schema_, aggregates);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_EQ(result_opt->rows, expected);
  }
}

TEST_F(SparseTlcsGroupsTest, AverageByteLengthExcludesNullsInEachGroup) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(schema_.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto key = ColumnValueExp("k");
  const auto avg = AggregateExpressionExp(
      AggregationType::kAvg,
      FunctionCallExp("byte_length", {ColumnValueExp("tag")}));
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const std::vector<const AggregateExpression*> aggregates{
      &avg->AsAggregateExpression(), &count->AsAggregateExpression()};
  SelectStatement statement({{"k", key}, {"bytes", avg}, {"n", count}},
                            {"sparse_groups"}, nullptr);
  statement.SetGroupBy({key});
  statement.SetOrderBy({{key, true, false}});
  std::vector<Row> expected;
  for (const Value& group :
       {Value(-500000), Value(17), Value(9000000), Value()}) {
    int64_t total = 0;
    int64_t present = 0;
    size_t bytes = 0;
    for (const auto& row : rows_) {
      if (row[0] == group) {
        ++total;
        if (!row[2].IsNull()) {
          ++present;
          bytes += row[2].AsStringView().size();
        }
      }
    }
    expected.emplace_back(std::vector<Value>{
        group, Value(static_cast<double>(bytes) / static_cast<double>(present)),
        Value(total)});
  }

  auto result =
      RunTlcsFold(context, statement, *table.Value(), schema_, aggregates);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& result_opt = result.Value();
  if (!result_opt.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
  EXPECT_EQ(result_opt->rows, expected);
}

TEST_F(TlcsRowsTest, ByteLengthRunsStopAtFilteredRowsAndGroupChanges) {
  const Schema schema("length_runs", {Column("k", ValueType::kInt64),
                                      Column("s", ValueType::kVarChar),
                                      Column("keep", ValueType::kInt64)});
  std::vector<Row> rows;
  std::array<int64_t, 2> bytes{};
  std::array<int64_t, 2> counts{};
  for (int i = 0; i < 8192; ++i) {
    const int group = (i / 300) % 2;
    const bool keep = i % 17 != 0;
    const std::string text =
        keep ? "url" + std::to_string(i) : "excluded long url";
    rows.emplace_back(std::vector<Value>{
        Value(group * 1000000), Value(std::string(text)), Value(keep ? 1 : 0)});
    if (keep) {
      bytes[group] += static_cast<int64_t>(text.size());
      ++counts[group];
    }
  }
  Load(schema, rows);
  auto context = database_->BeginReadOnlyContext();
  auto table = context.GetTable(schema.Name());
  ASSERT_TRUE(table.HasValue());
  const auto k = ColumnValueExp("k");
  const auto avg = AggregateExpressionExp(
      AggregationType::kAvg,
      FunctionCallExp("byte_length", {ColumnValueExp("s")}));
  const auto n = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto pred =
      BinaryExpressionExp(ColumnValueExp("keep"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  SelectStatement stmt({{"k", k}, {"bytes", avg}, {"n", n}}, {"length_runs"},
                       pred);
  stmt.SetGroupBy({k});
  stmt.SetOrderBy({{k, true, false}});

  auto result = RunTlcsFold(
      context, stmt, *table.Value(), schema,
      {&avg->AsAggregateExpression(), &n->AsAggregateExpression()}, {pred});

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto& relation = result.Value();
  if (!relation.has_value()) {
    FAIL() << "The TLCS aggregate fell back";
  }
  ASSERT_SUCCESS(relation->EnsureRowsMaterialized());
  ASSERT_EQ(relation->rows.size(), 2U);
  for (int i = 0; i < 2; ++i) {
    EXPECT_EQ(relation->rows[i], Row({Value(i * 1000000),
                                      Value(static_cast<double>(bytes[i]) /
                                            static_cast<double>(counts[i])),
                                      Value(counts[i])}));
  }
}

TEST_F(TlcsRowsTest, PackedDateAndSignedKeyGroupsKeepDistinctPairs) {
  constexpr int64_t total_rows = RowPage::kMaxColumnarRows + 64;
  const Schema schema("date_keys", {Column("day", ValueType::kDate),
                                    Column("k", ValueType::kInt64),
                                    Column("weight", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(total_rows);
  const std::array days{Value::DateFromDays(-100), Value::DateFromDays(41),
                        Value::DateFromDays(-100), Value::DateFromDays(10000)};
  const std::array keys{Value(-17), Value(-17), Value(9), Value(9000000)};
  const std::array<int64_t, 4> weights{4, 3, 2, 1};
  std::array<int64_t, 4> counts{};
  for (int64_t i = 0; i < total_rows; ++i) {
    const int64_t slot = i % 10;
    const size_t group = slot < 4 ? 0 : (slot < 7 ? 1 : (slot < 9 ? 2 : 3));
    const bool keep = i % 7 != 0;
    rows.emplace_back(std::vector<Value>{days[group], keys[group],
                                         Value(keep ? weights[group] : -1)});
    counts[group] += keep ? 1 : 0;
  }
  ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(schema.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  const auto date = ColumnValueExp("day");
  const auto key = ColumnValueExp("k");
  const auto weight = ColumnValueExp("weight");
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto sum = AggregateExpressionExp(AggregationType::kSum, weight);
  const auto keep = BinaryExpressionExp(weight, BinaryOperation::kGreaterThan,
                                        ConstantValueExp(Value(0)));
  struct OrderCase {
    Expression order;
    bool ascending;
    bool with_sum;
    std::vector<size_t> groups;
  };
  const std::array cases{
      OrderCase{
          .order = date, .ascending = false, .with_sum = false, .groups = {3}},
      OrderCase{.order = key,
                .ascending = false,
                .with_sum = false,
                .groups = {3, 2}},
      OrderCase{.order = count,
                .ascending = false,
                .with_sum = false,
                .groups = {0, 1, 2, 3}},
      OrderCase{
          .order = sum, .ascending = true, .with_sum = true, .groups = {3, 2}},
      OrderCase{.order = key,
                .ascending = false,
                .with_sum = true,
                .groups = {3, 2}}};
  for (const auto& test : cases) {
    SCOPED_TRACE(test.order->ToString());
    SCOPED_TRACE(test.with_sum);
    std::vector<NamedExpression> select{
        {"day", date}, {"k", key}, {"n", count}};
    std::vector<const AggregateExpression*> aggregates{
        &count->AsAggregateExpression()};
    if (test.with_sum) {
      select.emplace_back("sum", sum);
      aggregates.push_back(&sum->AsAggregateExpression());
    }
    SelectStatement statement(std::move(select), {"date_keys"}, nullptr);
    statement.SetGroupBy({date, key});
    statement.SetOrderBy({{test.order, test.ascending, false}});
    statement.SetLimit(test.groups.size());
    std::vector<Row> expected;
    for (const size_t g : test.groups) {
      std::vector<Value> cells{days[g], keys[g], Value(counts[g])};
      if (test.with_sum) {
        cells.emplace_back(counts[g] * weights[g]);
      }
      expected.emplace_back(std::move(cells));
    }
    relational_detail::ExecutionRuntime runtime;

    auto result = RunTlcsFold(context, statement, *table.Value(), schema,
                              aggregates, {keep}, {}, &runtime, "pairs");

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_EQ(result_opt->rows, expected);
    EXPECT_GT(runtime.scan_rows, 0U);
    ASSERT_TRUE(runtime.base_relations.contains("pairs"));
    EXPECT_EQ(runtime.base_relations.at("pairs")->schema, schema);
  }
}

TEST_F(TlcsRowsTest, TimestampGroupsKeepNullsAndFoldSecondsIntoMinutes) {
  constexpr int64_t row_count = 768;
  const auto timestamp = ColumnValueExp("ts");
  const auto trunc = FunctionCallExp(
      "timestamp_trunc", {timestamp, ConstantValueExp(Value("minute"))});
  const auto extract = FunctionCallExp("extract_minute", {timestamp});
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("weight"));
  for (const int64_t seconds : {2, 60}) {
    SCOPED_TRACE(seconds);
    const std::string table_name = seconds == 2 ? "narrow_ts" : "wide_ts";
    const Schema schema(table_name, {Column("ts", ValueType::kVarChar),
                                     Column("weight", ValueType::kInt64)});
    std::array<int64_t, 7> counts{};
    std::array<int64_t, 7> sums{};
    std::vector<Row> rows;
    rows.reserve(row_count);
    for (int64_t i = 0; i < row_count; ++i) {
      const bool is_null = i % 13 == 0;
      const int64_t group = is_null ? 6 : i % 6;
      const int64_t weight = (i % 7) - 3;
      const Value value = is_null
                              ? Value()
                              : Value(std::format("2024-01-02 12:{}:{:02}+00",
                                                  30 + group, i / 6 % seconds));
      rows.emplace_back(std::vector<Value>{value, Value(weight)});
      ++counts[group];
      sums[group] += weight;
    }
    ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
    auto context = database_->BeginReadOnlyContext();
    const auto table = context.GetTable(schema.Name());
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    const auto tlcs = table.Value()->GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    EXPECT_EQ(tlcs->DictionaryKind(0) == TlcsDictKind::kCompleteNarrow,
              seconds == 2);
    for (const auto& key : {trunc, extract}) {
      SCOPED_TRACE(key->ToString());
      for (const bool with_sum : {false, true}) {
        SCOPED_TRACE(with_sum);
        std::vector<NamedExpression> select{{"minute", key}, {"n", count}};
        std::vector<const AggregateExpression*> aggregates{
            &count->AsAggregateExpression()};
        if (with_sum) {
          select.emplace_back("total", sum);
          aggregates.push_back(&sum->AsAggregateExpression());
        }
        SelectStatement statement(std::move(select), {table_name}, nullptr);
        statement.SetGroupBy({key});
        statement.SetOrderBy({{key, false, true}});
        statement.SetLimit(4);
        statement.SetOffset(1);
        std::vector<Row> expected;
        for (const int64_t g : {6, 5, 4, 3, 2}) {
          Value key_value;
          if (g != 6) {
            key_value =
                key == trunc
                    ? Value(std::format("2024-01-02 12:{}:00+00", 30 + g))
                    : Value(30 + g);
          }
          std::vector<Value> values{std::move(key_value), Value(counts[g])};
          if (with_sum) {
            values.emplace_back(sums[g]);
          }
          expected.emplace_back(std::move(values));
        }

        auto result =
            RunTlcsFold(context, statement, *table.Value(), schema, aggregates);

        ASSERT_TRUE(result.HasValue()) << result.GetStatus();
        auto& result_opt = result.Value();
        if (!result_opt.has_value()) {
          FAIL();
        }
        ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
        EXPECT_EQ(result_opt->rows, expected);
      }
    }
  }
}

TEST_F(SparseTlcsGroupsTest,
       DeferredVarcharMetricsRespectHavingAndSelectedRows) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(schema_.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  using Agg = AggregationType;
  using Op = BinaryOperation;
  const auto key = ColumnValueExp("k");
  const auto tag = ColumnValueExp("tag");
  const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
  const auto sum_amount =
      AggregateExpressionExp(Agg::kSum, ColumnValueExp("amount"));
  const auto length = FunctionCallExp("byte_length", {tag});
  const std::vector<NamedExpression> select{
      {"k", key},
      {"n", count},
      {"amount", sum_amount},
      {"lo", AggregateExpressionExp(Agg::kMin, tag)},
      {"hi", AggregateExpressionExp(Agg::kMax, tag)},
      {"length_total", AggregateExpressionExp(Agg::kSum, length)},
      {"length_avg", AggregateExpressionExp(Agg::kAvg, length)},
      {"names", AggregateExpressionExp(Agg::kCount, tag, true)}};
  std::vector<const AggregateExpression*> aggregates;
  for (size_t i = 1; i < select.size(); ++i) {
    aggregates.push_back(&select[i].expression->AsAggregateExpression());
  }
  const auto upper = BinaryExpressionExp(ColumnValueExp("id"), Op::kLessThan,
                                         ConstantValueExp(Value(812)));
  struct ExpectedGroup {
    Value key;
    int64_t count{0};
    double amount{0};
    int64_t bytes{0};
    int64_t non_null_names{0};
  };
  std::array groups{
      ExpectedGroup{.key = Value(-500000)}, ExpectedGroup{.key = Value(17)},
      ExpectedGroup{.key = Value(9000000)}, ExpectedGroup{.key = Value()}};
  for (size_t i = 0; i < 812; ++i) {
    const auto& row = rows_[i];
    auto& group = *std::ranges::find(groups, row[0], &ExpectedGroup::key);
    ++group.count;
    group.amount += row[3].AsDouble();
    if (!row[2].IsNull()) {
      group.bytes += static_cast<int64_t>(row[2].AsStringView().size());
      ++group.non_null_names;
    }
  }
  const std::array orderings{count, sum_amount};
  for (size_t test = 0; test < orderings.size(); ++test) {
    SCOPED_TRACE(test);
    const auto& order = orderings[test];
    const auto having = BinaryExpressionExp(count, Op::kGreaterThanEquals,
                                            ConstantValueExp(Value(80)));
    SelectStatement statement(select, {"sparse_groups"}, nullptr);
    statement.SetGroupBy({key});
    statement.SetHaving(having);
    statement.SetOrderBy({{order, false, std::nullopt}});
    statement.SetLimit(2);
    auto winners = groups;
    std::ranges::sort(
        winners, [&](const ExpectedGroup& a, const ExpectedGroup& b) {
          return test == 0 ? a.count > b.count : a.amount > b.amount;
        });
    std::vector<Row> expected;
    for (size_t i = 0; i < 2; ++i) {
      const auto& g = winners[i];
      expected.emplace_back(
          std::vector<Value>{g.key, Value(g.count), Value(g.amount), Value(""),
                             Value("東京"), Value(g.bytes),
                             Value(static_cast<double>(g.bytes) /
                                   static_cast<double>(g.non_null_names)),
                             Value(4)});
    }

    auto result = RunTlcsFold(context, statement, *table.Value(), schema_,
                              aggregates, {upper}, having);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_EQ(result_opt->rows, expected);
  }
}

TEST_F(TlcsRowsTest, BlockMonotonicTopNCombinesRunsAcrossBlockBoundaries) {
  constexpr int64_t block_rows = RowPage::kMaxColumnarRows;
  constexpr int64_t total_rows = (3 * block_rows) + 128;
  const Schema schema("ordered_runs", {Column("k", ValueType::kInt64),
                                       Column("weight", ValueType::kInt64)});
  constexpr int64_t group_count = ((total_rows + 16) / 41) + 1;
  struct Group {
    int64_t count{0};
    int64_t total{0};
  };
  std::vector<Group> groups(group_count);
  std::vector<Row> rows;
  rows.reserve(total_rows);
  for (int64_t i = 0; i < total_rows; ++i) {
    const int64_t block = i / block_rows;
    const int64_t offset = i % block_rows;
    const int64_t block_len =
        std::min(block_rows, total_rows - (block * block_rows));
    const int64_t id = (block * block_rows) +
                       (block % 2 == 0 ? offset : block_len - 1 - offset);
    const int64_t key = (id + 17) / 41;
    const int64_t weight = (id % 7) + (key % 11) - 2;
    rows.emplace_back(std::vector<Value>{Value(key), Value(weight)});
    ++groups[key].count;
    groups[key].total += weight;
  }
  ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable(schema.Name());
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto tlcs = table.Value()->GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_GE(tlcs->BlockCount(), 4U);
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  using Agg = AggregationType;
  using Op = BinaryOperation;
  const auto key = ColumnValueExp("k");
  const auto count = AggregateExpressionExp(Agg::kCount, nullptr);
  const auto sum = AggregateExpressionExp(Agg::kSum, ColumnValueExp("weight"));
  const std::vector<const AggregateExpression*> aggregates{
      &count->AsAggregateExpression(), &sum->AsAggregateExpression()};
  for (const bool bounded : {false, true}) {
    SCOPED_TRACE(bounded);
    const auto having = BinaryExpressionExp(count, Op::kGreaterThanEquals,
                                            ConstantValueExp(Value(40)));
    SelectStatement statement({{"k", key}, {"n", count}, {"total", sum}},
                              {"ordered_runs"}, nullptr);
    statement.SetGroupBy({key});
    statement.SetHaving(having);
    statement.SetOrderBy(
        {{sum, false, std::nullopt}, {key, true, std::nullopt}});
    if (bounded) {
      statement.SetLimit(7);
      statement.SetOffset(2);
    }
    std::vector<int64_t> ordered;
    for (int64_t k = 0; k < group_count; ++k) {
      if (groups[k].count >= 40) {
        ordered.push_back(k);
      }
    }
    std::ranges::sort(ordered, [&](int64_t a, int64_t b) {
      return groups[a].total == groups[b].total
                 ? a < b
                 : groups[a].total > groups[b].total;
    });
    if (bounded) {
      ordered.resize(9);
    }
    std::vector<Row> expected;
    expected.reserve(ordered.size());
    for (const int64_t k : ordered) {
      expected.emplace_back(std::vector<Value>{Value(k), Value(groups[k].count),
                                               Value(groups[k].total)});
    }

    auto result = RunTlcsFold(context, statement, *table.Value(), schema,
                              aggregates, {}, having);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    auto& result_opt = result.Value();
    if (!result_opt.has_value()) {
      FAIL();
    }
    ASSERT_SUCCESS(result_opt->EnsureRowsMaterialized());
    EXPECT_EQ(result_opt->rows, expected);
  }
}

INSTANTIATE_TEST_SUITE_P(Selection, TlcsBlockAggregateTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& param_info) {
                           return param_info.param ? "Sparse" : "All";
                         });

struct BudgetResetGuard {
  size_t prev_limit{ProcessMemoryBudget::kDefaultLimitBytes};
  size_t prev_storage{size_t{4} << 30};
  size_t prev_columnar{size_t{2} << 30};
  BudgetResetGuard()
      : prev_limit(ProcessMemoryBudget::Global().Limit()),
        prev_storage(ProcessMemoryBudget::Global().StoragePoolLimit()),
        prev_columnar(ProcessMemoryBudget::Global().ColumnarPoolLimit()) {}
  BudgetResetGuard(const BudgetResetGuard&) = delete;
  BudgetResetGuard& operator=(const BudgetResetGuard&) = delete;
  BudgetResetGuard(BudgetResetGuard&&) = delete;
  BudgetResetGuard& operator=(BudgetResetGuard&&) = delete;
  ~BudgetResetGuard() {
    auto& budget = ProcessMemoryBudget::Global();
    budget.ResetTestKnobs();
    budget.ResetForTest(prev_limit, prev_storage, prev_columnar, true);
  }
};

std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    ADD_FAILURE() << "Prepare failed: " << engine->LastError()
                  << "\nSQL: " << sql;
    return {};
  }
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(std::move(row));
    row = Row();
  }
  EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess) << sql;
  return rows;
}

TEST_F(TlcsRowsTest, SqlLikeRunsOnCompressedFsstWithNullableStrings) {
  const ScopedEnvVar paged("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
  const ScopedEnvVar scheme("TINYLAMB_FORCE_SCHEME", "FSST");
  std::vector<Row> rows;
  for (int i = 0; i < 4096; ++i) {
    auto text = std::string("catalog/") + std::to_string(i) +
                (((i % 2) != 0) ? "/red" : "/blue");
    rows.emplace_back(Row({i % 4 == 0 ? Value() : Value(std::move(text))}));
  }
  Load(Schema("items", {Column("name", ValueType::kVarChar)}), rows);
  auto ctx = database_->BeginReadOnlyContext();
  SqlEngine engine(*database_);
  const std::string sql =
      "SELECT COUNT(*) FROM items WHERE name LIKE '%catalog%blue%'";

  const auto result = RunSql(&engine, &ctx, sql);
  const auto explain = RunSql(&engine, &ctx, "EXPLAIN ANALYZE " + sql);

  EXPECT_EQ(result, std::vector<Row>{Row({Value(1024)})});
  EXPECT_EQ(RunSql(&engine, &ctx,
                   "SELECT COUNT(*) FROM items WHERE name LIKE '%red'"),
            std::vector<Row>{Row({Value(2048)})});
  EXPECT_EQ(RunSql(&engine, &ctx,
                   "SELECT COUNT(*) FROM items WHERE name LIKE 'catalog%'"),
            std::vector<Row>{Row({Value(3072)})});
  if (PaxCompressedJit::IsAvailable()) {
    std::ostringstream profile;
    for (const Row& line : explain) {
      profile << line;
    }
    EXPECT_NE(profile.str().find("dictionary_aggregations=1"),
              std::string::npos)
        << profile.str();
  }
}

TEST(ColumnarTlcsFastPathTest, HavingComparisonErrorPropagates) {
  const std::vector<ColAggSpec> specs{{.kind = ColAggKind::kMinVarChar}};
  const std::vector<relational_detail::PositionalHaving> having{{
      .agg_index = 0,
      .op = BinaryOperation::kGreaterThan,
      .constant = Value(123),
      .has_constant = true,
  }};
  relational_detail::RuntimeAggState state;
  state.str_ptr = "abc";
  state.str_len = 3;
  state.has_value = true;
  std::vector<Value> scratch(1);
  const auto result = relational_detail::EvalPositionalHavingOnStates(
      having, specs, &state, &scratch);
  EXPECT_FALSE(result.HasValue());
}

TEST(ColumnarTlcsFastPathTest, JitLiteralSelectionPreservesRowBoundaries) {
  const auto kernel = JitLiteralSearch::Compile("abc");
  if (!kernel) {
    GTEST_SKIP() << "literal JIT unavailable";
  }
  ColumnarPredicateSet preds;
  preds.compares.push_back({
      .left = 0,
      .op = BinaryOperation::kLike,
      .constant_payload = true,
      .string_payload = true,
      .string_constant = "abc",
      .string_match =
          relational_detail::TypedFilterCompare::StringMatchKind::kContains,
  });
  preds.contains_prechecks.push_back(
      {.full_col = 0, .needle = "abc", .kernel = kernel});
  TlcsFile::DecodedColumnChunk chunk;
  chunk.type = ValueType::kVarChar;
  chunk.has_null = true;
  const std::vector<std::string> input = {
      "ab", "", "cxyz", "abcabc", "", "abc", "aBc", "xabc", "ab", "c",
  };
  chunk.row_count = static_cast<uint32_t>(input.size());
  chunk.nulls.resize(input.size(), 0);
  chunk.nulls[5] = 1;
  for (const auto& value : input) {
    chunk.varchar_bytes.insert(chunk.varchar_bytes.end(), value.begin(),
                               value.end());
    chunk.varchar_ends.push_back(
        static_cast<uint32_t>(chunk.varchar_bytes.size()));
  }
  const std::vector<const TlcsFile::DecodedColumnChunk*> columns{&chunk};
  std::vector<uint32_t> expected;
  expected.reserve(chunk.row_count);
  for (uint32_t row = 0; row < chunk.row_count; ++row) {
    if (relational_detail::RowMatchesColPtrs(preds, columns, row)) {
      expected.push_back(row);
    }
  }
  EXPECT_EQ(expected, (std::vector<uint32_t>{3, 7}));
  std::vector<uint32_t> rows;
  ASSERT_TRUE(relational_detail::TryJitContainsRows(
      preds, columns, chunk.row_count, false, &rows));
  EXPECT_EQ(rows, expected);
  rows = {0, 3, 5, 8, 9};
  ASSERT_TRUE(relational_detail::TryJitContainsRows(
      preds, columns, chunk.row_count, true, &rows));
  EXPECT_EQ(rows, (std::vector<uint32_t>{3}));

  TlcsFile::DecodedColumnChunk integers;
  integers.int_cells.resize(input.size(), 0);
  integers.int_cells[7] = 1;
  preds.compares.push_back({
      .left = 1,
      .op = BinaryOperation::kEquals,
      .constant_payload = true,
      .int_constant = 1,
  });
  ASSERT_TRUE(relational_detail::TryJitContainsRows(
      preds, {&chunk, &integers}, chunk.row_count, false, &rows));
  EXPECT_EQ(rows, (std::vector<uint32_t>{7}));
  preds.compares.pop_back();

  chunk.varchar_ends[3] = chunk.varchar_ends.back();
  EXPECT_FALSE(relational_detail::TryJitContainsRows(
      preds, columns, chunk.row_count, false, &rows));

  chunk.has_null = false;
  chunk.row_count = 100;
  chunk.varchar_ends.clear();
  chunk.varchar_bytes.clear();
  for (uint32_t row = 0; row < chunk.row_count; ++row) {
    chunk.varchar_bytes.insert(chunk.varchar_bytes.end(), {'a', 'b', 'c'});
    chunk.varchar_ends.push_back(3 * (row + 1));
  }
  rows = {3, 7};
  // ClickstreamLayout.Execution.ConcatSearch: dense hits (> 64) are now
  // resolved directly in a single concatenated-stream pass without bailout.
  EXPECT_TRUE(relational_detail::TryJitContainsRows(
      preds, columns, chunk.row_count, true, &rows));
  EXPECT_EQ(rows, (std::vector<uint32_t>{3, 7}));
}

ColGroupKeySpec MakeKeySpec(ColKeyKind kind, slot_t col, std::string expr_str,
                            int64_t delta = 0) {
  ColGroupKeySpec spec;
  spec.kind = kind;
  spec.full_col = col;
  spec.const_int = delta;
  spec.original_expr_str = std::move(expr_str);
  return spec;
}

ColAggSpec MakeAggSpec(const AggregateExpression* expr, ColAggKind kind,
                       slot_t col) {
  ColAggSpec spec;
  spec.expr = expr;
  spec.kind = kind;
  spec.full_col = col;
  return spec;
}

OutputSlotBinding MakeSlotBinding(OutputSlotBinding::Kind kind, size_t index) {
  OutputSlotBinding b;
  b.kind = kind;
  b.index = index;
  return b;
}

void RunKeyFiberLimitTest(
    Database& database,
    const std::function<void(const Schema&, std::span<const Row>)>& load,
    bool nullable) {
  constexpr int64_t kBlockRows = RowPage::kMaxColumnarRows;
  constexpr int64_t kTailRows = 64;
  constexpr int64_t kBlock0Repeats = 9;
  const Schema schema("fibers", {Column("k", ValueType::kInt64),
                                 Column("tag", ValueType::kVarChar),
                                 Column("weight", ValueType::kDouble)});
  const auto key = ColumnValueExp("k");
  const auto tag = ColumnValueExp("tag");
  const auto count = AggregateExpressionExp(AggregationType::kCount, nullptr);
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("weight"));
  SelectStatement stmt;
  stmt.SetSelectList({{"k", key}, {"tag", tag}, {"n", count}, {"total", sum}});
  stmt.SetGroupBy({key, tag});
  stmt.SetOffset(2);
  stmt.SetLimit(5);
  const std::vector<ColGroupKeySpec> keys{
      MakeKeySpec(ColKeyKind::kColInt64, 0, "k"),
      MakeKeySpec(ColKeyKind::kColVarChar, 1, "tag")};
  const std::vector<ColAggSpec> aggs{
      MakeAggSpec(&count->AsAggregateExpression(), ColAggKind::kCountStar, 0),
      MakeAggSpec(&sum->AsAggregateExpression(), ColAggKind::kSumDouble, 2)};
  const std::vector<OutputSlotBinding> emits{
      MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
      MakeSlotBinding(OutputSlotBinding::Kind::kKey, 1),
      MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0),
      MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 1)};
  const auto keep = BinaryExpressionExp(ColumnValueExp("weight"),
                                        BinaryOperation::kGreaterThan,
                                        ConstantValueExp(Value(0.0)));
  const std::array<slot_t, 3> slots{0, 1, 2};
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget parallelism(&active, 3);
  const Schema input(
      nullable ? "fibers_null" : "fibers_not_null",
      {schema.GetColumn(0), schema.GetColumn(1), schema.GetColumn(2)});
  std::vector<Row> rows;
  rows.reserve(kBlockRows + kTailRows);
  for (int64_t r = 0; r < kBlockRows; ++r) {
    const int64_t k = r % 32;
    rows.push_back(Row({nullable && k == 0 ? Value() : Value(k),
                        r % 3 == 0 ? Value() : Value("x"),
                        r % 7 == 0 ? Value(-1.0) : Value(1.5)}));
  }
  for (int64_t r = 0; r < kTailRows; ++r) {
    const int64_t k = 100 + (r % 16);
    rows.push_back(Row({Value(k), r % 3 == 0 ? Value() : Value("x"),
                        r % 7 == 0 ? Value(-1.0) : Value(1.5)}));
  }
  ASSERT_NO_FATAL_FAILURE(load(input, rows));
  auto reader = database.BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        reader.GetTable(input.Name()));
  const auto tlcs = table->GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_EQ(tlcs->BlockCount(), 2U);
  ColumnarPredicateSet preds;
  ASSERT_TRUE(relational_detail::CompilePredicatesFromExpressions(
      {keep}, {}, *tlcs, schema, slots, schema, &preds));
  const std::vector<uint32_t> blocks{0, 0, 0, 0, 0, 0, 0, 0, 1, 0};
  const PartitionedColumnarAggRequest req{
      .stmt = stmt,
      .tlcs = tlcs,
      .qualified_schema = schema,
      .table_schema = schema,
      .preds = preds,
      .candidate_blocks = blocks,
      .key_specs = keys,
      .agg_specs = aggs,
      .positional_having = {},
      .emit_bindings = emits,
      .order_bindings = {},
      .fold_cache_key = "",
      .scan_begin = std::chrono::steady_clock::now()};
  ASSIGN_OR_ASSERT_FAIL(
      relational_detail::KeyProjectionMap, projection,
      relational_detail::BuildKeyProjectionMap(*tlcs, blocks, keys));

  ASSIGN_OR_ASSERT_FAIL(
      std::optional<Relation>, result,
      relational_detail::partitioned_detail::
          TryRunKeyFiberUnorderedLimitAggregate(req, projection));

  if (!result.has_value()) {
    FAIL();
  }
  ASSERT_SUCCESS(result->EnsureRowsMaterialized());
  ASSERT_EQ(result->rows.size(), stmt.Offset() + stmt.Limit());
  const auto block0 = std::span<const Row>(rows).first(kBlockRows);
  for (size_t i = 0; i < result->rows.size(); ++i) {
    const auto& row = result->rows[i];
    EXPECT_TRUE(row[0].IsNull() ? nullable : row[0].AsInt64() < 32);
    const int64_t matching =
        kBlock0Repeats *
        static_cast<int64_t>(std::ranges::count_if(block0, [&](const Row& src) {
          return row[0] == src[0] && row[1] == src[1] &&
                 src[2].AsDouble() > 0.0;
        }));
    EXPECT_EQ(row[2], Value(matching));
    EXPECT_EQ(row[3], Value(static_cast<double>(matching) * 1.5));
    for (size_t j = 0; j < i; ++j) {
      EXPECT_TRUE(row[0] != result->rows[j][0] || row[1] != result->rows[j][1]);
    }
  }
}

TEST_F(TlcsRowsTest, KeyFiberLimitCountsMatchesAcrossAllCandidateBlocks) {
  RunKeyFiberLimitTest(
      *database_,
      [this](const Schema& s, std::span<const Row> r) { Load(s, r); },
      /*nullable=*/false);
}

TEST_F(TlcsRowsTest,
       KeyFiberLimitCountsMatchesAcrossAllCandidateBlocksNullable) {
  RunKeyFiberLimitTest(
      *database_,
      [this](const Schema& s, std::span<const Row> r) { Load(s, r); },
      /*nullable=*/true);
}

TEST(ColumnarTlcsFastPathTest, UnboundedFilteredScanStreams) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  const std::string prefix = "tlcs_stream_filter_" + RandomString();
  auto db = Database::Create(prefix).MoveValue();
  {
    auto ctx = db->BeginContext();
    Schema schema("events", {Column("id", ValueType::kInt64)});
    ASSERT_TRUE(db->CreateTable(ctx, schema).HasValue());
    Table table = db->GetTable(ctx, "events").MoveValue();
    for (int64_t i = 0; i < 5000; ++i) {
      ASSERT_TRUE(table.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "events"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    auto prepared = engine.Prepare(ctx, "SELECT id FROM events WHERE id > 0");
    ASSERT_TRUE(prepared.HasValue()) << engine.LastError();
    std::ostringstream plan;
    prepared.Value()->Dump(plan, 0);
    EXPECT_EQ(plan.str().find("ColumnarTlcsScan"), std::string::npos);
    size_t count = 0;
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      ++count;
    }
    EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess);
    EXPECT_EQ(count, 4999U);
  }
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, ScalarSumInt64OverflowRaisesCanonicalError) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  const ScopedEnvVar legacy_guard("TINYLAMB_EXEC_ENGINE", "legacy");
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_fp_sumovf_" + RandomString();
  Schema schema("events", {Column("id", ValueType::kInt64),
                           Column("pad", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 40000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "events").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      // Non-uniform so the scalar SUM takes the per-row checked path. Row 1
      // pushes the running total past INT64_MAX.
      const int64_t id =
          i == 0 ? std::numeric_limits<int64_t>::max() : (i == 1 ? 1 : i);
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(id), Value(i % 7)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "events"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    StatusOr<Executor> prepared =
        engine.Prepare(ctx, "SELECT SUM(id) FROM events");
    ASSERT_TRUE(prepared.HasValue()) << engine.LastError();
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
    }
    EXPECT_EQ(prepared.Value()->GetStatus(), Status::kIsInfinity);
  }
  db->DeleteAll();
}

// P603: a TLCS kSumDouble accumulator that overflowed to infinity on finite
// inputs must raise at finish, matching the canonical accumulator and the
// INT64 overflow test above, while a group that genuinely contains an
// infinite input propagates inf without raising.  The old FinishAggState
// arm returned the overflowed inf as a value.
TEST(ColumnarTlcsFastPathTest, SumDoubleOverflowRaisesButInfInputPropagates) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  // The columnar TLCS aggregate fast path is driven by the legacy
  // relational executor; pipeline lowering bypasses
  // TryRunColumnarTlcsAggregate.
  // ScopedEnvVar restores a pre-existing TINYLAMB_EXEC_ENGINE instead of
  // unconditionally unsetting it, so running under `=legacy` stays legacy
  // for later tests in the same process.
  const ScopedEnvVar legacy_guard("TINYLAMB_EXEC_ENGINE", "legacy");
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_fp_sumdbl_" + RandomString();
  Schema schema("events", {Column("g", ValueType::kInt64),
                           Column("x", ValueType::kDouble),
                           Column("pad", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const double kHuge = 1e308;
  const double kInf = std::numeric_limits<double>::infinity();
  constexpr int64_t kRows = 1200;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "events").MoveValue();
    // g=1: finite inputs whose sum leaves the double range -> raise.
    // g=2: an actual infinity input -> inf propagates, no raise.
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t g = i < kRows / 2 ? 1 : 2;
      const double x = g == 1 ? kHuge : (i == kRows / 2 ? kInf : 5.0);
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(g), Value(x), Value(i % 7)}))
                      .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "events"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    StatusOr<Executor> prepared =
        engine.Prepare(ctx, "SELECT g, SUM(x) FROM events GROUP BY g");
    ASSERT_TRUE(prepared.HasValue()) << engine.LastError();
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
    }
    EXPECT_EQ(prepared.Value()->GetStatus(), Status::kIsInfinity);
  }
  {
    // The infinity-input group alone must still answer inf cleanly.
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    const std::vector<Row> rows = RunSql(
        &engine, &ctx, "SELECT g, SUM(x) FROM events WHERE g = 2 GROUP BY g");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_TRUE(std::isinf(rows[0][1].value.double_value));
  }
  db->DeleteAll();
}

// P625: the L1 pre-aggregator's "not worth it" self-disable used to be an
// exact probe-count comparison that only the miss arm evaluated; a worker
// whose 8192nd probe happened to be a hit kept a ~1.6%-hit L1 forever.  The
// disable path is result-neutral either way, so the pin locks the results
// for a stream built so the threshold-crossing probe IS a hit — the exact
// distribution where old-vs-new self-disable behavior diverges internally.
TEST(ColumnarTlcsFastPathTest, L1SelfDisableHitAtThresholdKeepsResultsExact) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  const ScopedEnvVar legacy_guard("TINYLAMB_EXEC_ENGINE", "legacy");
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_fp_l1sd_" + RandomString();
  Schema schema("hits", {Column("k", ValueType::kInt64),
                         Column("pad", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 12000;
  std::unordered_map<int64_t, int64_t> expected;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "hits").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      // Every 64th row repeats a key seen 448 rows earlier: ~1.6% hit rate
      // (< the 1/16 disable ratio) with the 4096th and 8192nd probes
      // themselves hits.
      const int64_t k = (i % 64 == 63 && i >= 448) ? i - 448 : i;
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(k), Value(i % 7)})).HasValue());
      ++expected[k];
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "hits"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    const std::vector<Row> rows =
        RunSql(&engine, &ctx, "SELECT k, COUNT(*) FROM hits GROUP BY k");
    ASSERT_EQ(rows.size(), expected.size());
    int64_t seen = 0;
    for (const Row& row : rows) {
      const int64_t key = row[0].value.int_value;
      auto it = expected.find(key);
      ASSERT_NE(it, expected.end()) << key;
      EXPECT_EQ(row[1].value.int_value, it->second) << key;
      ++seen;
    }
    EXPECT_EQ(seen, static_cast<int64_t>(expected.size()));
  }
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, TopNVarCharCutoffParameterSlotAndScalarAggs) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_fp_topn_" + RandomString();
  Schema schema(
      "events",
      {Column("id", ValueType::kInt64), Column("uid", ValueType::kInt64),
       Column("v", ValueType::kVarChar), Column("ts", ValueType::kVarChar),
       Column("bucket", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 34000;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "events").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      Value v =
          (i % 100 == 0)
              ? Value()
              : Value((i < 32768 ? "a_" : "z_") + std::to_string(100000 + i));
      Value ts =
          (i % 50 == 0)
              ? Value()
              : Value("2013-07-14 12:" + std::string((i % 60) < 10 ? "0" : "") +
                      std::to_string(i % 60) + ":05");
      Value bucket = i % 50 == 0 ? Value() : Value((i % 293) - 150);
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 37), std::move(v),
                                    std::move(ts), std::move(bucket)}))
              .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "events"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);

    // TopN over VarChar column spanning 2 blocks + OFFSET (prunes lower
    // block).
    const auto topn_vc = RunSql(
        &engine, &ctx,
        "SELECT id, v FROM events WHERE v IS NOT NULL ORDER BY v DESC LIMIT 4 "
        "OFFSET 2");
    ASSERT_EQ(topn_vc.size(), 4U);
    EXPECT_EQ(topn_vc[0][0].AsInt64(), 33997);
    EXPECT_EQ(topn_vc[3][0].AsInt64(), 33994);

    // Fused scalar COUNT(DISTINCT uid), SUM(id), COUNT(*).
    const auto scalar =
        RunSql(&engine, &ctx,
               "SELECT COUNT(DISTINCT uid), SUM(id), COUNT(*) FROM events");
    ASSERT_EQ(scalar.size(), 1U);
    EXPECT_EQ(scalar[0][0].AsInt64(), 37);
    EXPECT_EQ(scalar[0][1].AsInt64(), (kRows - 1) * kRows / 2);
    EXPECT_EQ(scalar[0][2].AsInt64(), kRows);

    const auto extrema = RunSql(
        &engine, &ctx, "SELECT MIN(id), MAX(id), COUNT(uid) FROM events");
    ASSERT_EQ(extrema.size(), 1U);
    EXPECT_EQ(extrema[0][0].AsInt64(), 0);
    EXPECT_EQ(extrema[0][1].AsInt64(), kRows - 1);
    EXPECT_EQ(extrema[0][2].AsInt64(), kRows);

    const auto exact_counts =
        RunSql(&engine, &ctx,
               "SELECT uid, COUNT(*) FROM events WHERE uid <> 0 GROUP BY uid "
               "ORDER BY uid LIMIT 3 OFFSET 1");
    ASSERT_EQ(exact_counts.size(), 3U);
    for (size_t i = 0; i < exact_counts.size(); ++i) {
      const int64_t key = static_cast<int64_t>(i) + 2;
      EXPECT_EQ(exact_counts[i][0].AsInt64(), key);
      EXPECT_EQ(exact_counts[i][1].AsInt64(), ((kRows - 1 - key) / 37) + 1);
    }
    const auto null_group = RunSql(
        &engine, &ctx,
        "SELECT bucket, MIN(v), COUNT(*) AS c FROM events GROUP BY bucket "
        "ORDER BY c DESC LIMIT 1");
    ASSERT_EQ(null_group.size(), 1U);
    EXPECT_TRUE(null_group[0][0].IsNull());
    EXPECT_EQ(null_group[0][1].AsStringView(), "a_100050");
    EXPECT_EQ(null_group[0][2].AsInt64(), kRows / 50);

    // ParameterSlot correlated EXISTS filter inside subquery.
    const auto param = RunSql(
        &engine, &ctx,
        "SELECT COUNT(*) FROM events e WHERE e.uid = 5 AND EXISTS ("
        "SELECT 1 FROM events e2 WHERE e2.id = e.id AND e2.uid = 5 LIMIT 1)");
    ASSERT_EQ(param.size(), 1U);
    EXPECT_GT(param[0][0].AsInt64(), 0);

    // Delta group keys (kColInt64Delta): uid, uid - 1.
    const auto delta = RunSql(&engine, &ctx,
                              "SELECT uid, uid - 1, COUNT(*) AS c FROM events "
                              "GROUP BY uid, uid - 1 ORDER BY uid ASC LIMIT 3");
    ASSERT_EQ(delta.size(), 3U);
    EXPECT_EQ(delta[0][0].AsInt64(), 0);
    EXPECT_EQ(delta[0][1].AsInt64(), -1);
    EXPECT_EQ(delta[1][0].AsInt64(), 1);
    EXPECT_EQ(delta[1][1].AsInt64(), 0);
  }

  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, ParameterSlotInsideArrayStillFolds) {
  // A bound ParameterSlot nested inside an ARRAY literal must be unwrapped
  // before compilation: downstream constant folding refuses any expression
  // that still ContainsParameterSlot, so a slot left inside the array would
  // reject the whole TLCS fast-path predicate.
  Schema scan_schema("t", {Column("x", ValueType::kVarChar)});
  Expression slot = std::make_shared<ParameterSlot>(0, Value("a"));
  Expression array = ArrayExpressionExp(
      {std::move(slot), ConstantValueExp(Value("b"))}, "STRING");
  Expression element = FunctionCallExp(
      "array_to_string", {std::move(array), ConstantValueExp(Value(","))});
  Expression predicate = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kEquals, std::move(element));

  TlcsFile tlcs;
  ColumnarPredicateSet set;
  ASSERT_TRUE(relational_detail::CompilePredicatesFromExpressions(
      {predicate}, {}, tlcs, scan_schema, {}, scan_schema, &set,
      /*allow_parameter_slots=*/true));
  ASSERT_EQ(set.compares.size(), 1U);
  EXPECT_EQ(set.compares[0].string_constant, "a,b");
}

TEST_F(TlcsRowsTest, NumericColumnComparisonPrunesOnlyImpossibleBlocks) {
  using Op = BinaryOperation;
  const Schema schema(
      "pairs", {Column("id", ValueType::kInt64), Column("i", ValueType::kInt64),
                Column("j", ValueType::kInt64), Column("x", ValueType::kDouble),
                Column("y", ValueType::kDouble)});
  const std::vector<Row> data{
      Row({Value(1), Value(2), Value(3), Value(2.5), Value(3.5)}),
      Row({Value(2), Value(2), Value(3), Value(2.5), Value(3.5)}),
      Row({Value(3), Value(2), Value(3), Value(2.5), Value(3.5)})};
  ASSERT_NO_FATAL_FAILURE(Load(schema, data));
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "pairs"));
  auto tlcs = relational_detail::ResolveCleanBackingTlcs(table, reader);
  ASSERT_NE(tlcs, nullptr);
  const std::array<slot_t, 5> slots{0, 1, 2, 3, 4};
  TlcsFile::DecodedBlock decoded;
  ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, slots, schema, &decoded));
  ASSERT_EQ(decoded.row_count, data.size());
  std::vector<const TlcsFile::DecodedColumnChunk*> columns;
  columns.reserve(decoded.columns.size());
  for (const auto& column : decoded.columns) {
    columns.push_back(&column);
  }
  const std::array comparisons{Op::kEquals,      Op::kNotEquals,
                               Op::kLessThan,    Op::kLessThanEquals,
                               Op::kGreaterThan, Op::kGreaterThanEquals};
  const std::array expected_by_order{
      std::array{false, true, true, true, false, false},
      std::array{true, false, false, true, false, true},
      std::array{false, true, false, false, true, true},
  };

  for (const auto& [a, b] : {std::pair{"i", "j"}, std::pair{"x", "y"}}) {
    const std::array operands{std::pair{a, b}, std::pair{a, a},
                              std::pair{b, a}};
    for (size_t order = 0; order < operands.size(); ++order) {
      const auto& [lhs, rhs] = operands[order];
      for (size_t cmp = 0; cmp < comparisons.size(); ++cmp) {
        SCOPED_TRACE(testing::Message() << lhs << ' ' << cmp << ' ' << rhs);
        const auto predicate = BinaryExpressionExp(
            ColumnValueExp(lhs), comparisons[cmp], ColumnValueExp(rhs));
        ColumnarPredicateSet predicates;
        ASSERT_TRUE(relational_detail::CompilePredicatesFromExpressions(
            {predicate}, {}, *tlcs, schema, {}, schema, &predicates));
        ASSERT_EQ(predicates.compares.size(), 1U);
        ASSERT_FALSE(predicates.compares.front().constant_payload);

        auto blocks =
            relational_detail::SelectCandidateBlocks(*tlcs, predicates);
        const bool takes_all =
            relational_detail::BlockSatisfiesAllColumnarPredicates(predicates,
                                                                   columns);
        std::vector<bool> row_matches;
        row_matches.reserve(decoded.row_count);
        for (uint32_t row = 0; row < decoded.row_count; ++row) {
          row_matches.push_back(
              relational_detail::RowMatchesColPtrs(predicates, columns, row));
        }

        const bool expected = expected_by_order[order][cmp];
        ASSERT_TRUE(blocks.HasValue()) << blocks.GetStatus();
        EXPECT_EQ(blocks.Value(), expected ? std::vector<uint32_t>{0}
                                           : std::vector<uint32_t>{});
        EXPECT_EQ(takes_all, expected);
        EXPECT_EQ(row_matches, std::vector<bool>(data.size(), expected));
      }
    }
  }
}

TEST(ColumnarTlcsFastPathTest, InListsApplyExactMembershipAndRejectNullRows) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("x", ValueType::kDouble),
            Column("s", ValueType::kVarChar)});
  const TlcsFile tlcs;
  TlcsFile::DecodedColumnChunk ints;
  ints.type = ValueType::kInt64;
  ints.has_null = true;
  ints.row_count = 3;
  ints.nulls = {0, 0, 1};
  ints.int_cells = {3, 4, 3};
  TlcsFile::DecodedColumnChunk doubles;
  doubles.type = ValueType::kDouble;
  doubles.has_null = true;
  doubles.row_count = 3;
  doubles.nulls = {0, 0, 1};
  doubles.int_cells = {std::bit_cast<int64_t>(1.5), std::bit_cast<int64_t>(2.5),
                       std::bit_cast<int64_t>(1.5)};
  TlcsFile::DecodedColumnChunk strings;
  strings.type = ValueType::kVarChar;
  strings.has_null = true;
  strings.row_count = 3;
  strings.nulls = {0, 0, 1};
  strings.varchar_bytes = {'a', 'b', 'a'};
  strings.varchar_ends = {1, 2, 3};
  const std::vector<const TlcsFile::DecodedColumnChunk*> columns{
      &ints, &doubles, &strings};
  const std::array memberships{
      InExpressionExp(ColumnValueExp("i"), {ConstantValueExp(Value(3)),
                                            ConstantValueExp(Value(-7))}),
      InExpressionExp(ColumnValueExp("x"), {ConstantValueExp(Value(1.5)),
                                            ConstantValueExp(Value(7.5))}),
      InExpressionExp(ColumnValueExp("s"), {ConstantValueExp(Value("a")),
                                            ConstantValueExp(Value("z"))}),
  };

  for (const auto& membership : memberships) {
    SCOPED_TRACE(membership->ToString());
    ColumnarPredicateSet predicates;
    ASSERT_TRUE(relational_detail::CompilePredicatesFromExpressions(
        {membership}, {}, tlcs, schema, {}, schema, &predicates));
    ASSERT_EQ(predicates.inlists.size(), 1U);

    const bool present =
        relational_detail::RowMatchesColPtrs(predicates, columns, 0);
    const bool absent =
        relational_detail::RowMatchesColPtrs(predicates, columns, 1);
    const bool null =
        relational_detail::RowMatchesColPtrs(predicates, columns, 2);
    const bool takes_all =
        relational_detail::BlockSatisfiesAllColumnarPredicates(predicates,
                                                               columns);

    EXPECT_TRUE(present);
    EXPECT_FALSE(absent);
    EXPECT_FALSE(null);
    EXPECT_FALSE(takes_all);
  }

  const auto with_null =
      InExpressionExp(ColumnValueExp("i"),
                      {ConstantValueExp(Value(3)), ConstantValueExp(Value())});
  ColumnarPredicateSet predicates;

  const bool compiled = relational_detail::CompilePredicatesFromExpressions(
      {with_null}, {}, tlcs, schema, {}, schema, &predicates);

  EXPECT_FALSE(compiled);
}

TEST_F(TlcsRowsTest, ArithmeticPredicatesKeepExactBoundsAndNullRejection) {
  using Op = BinaryOperation;
  const Schema schema(
      "numbers",
      {Column("n", ValueType::kInt64), Column("m", ValueType::kInt64),
       Column("x", ValueType::kDouble), Column("y", ValueType::kDouble)});
  const std::vector<Row> rows{Row({Value(3), Value(1), Value(3.0), Value(1.0)}),
                              Row({Value(5), Value(2), Value(5.0), Value(2.0)}),
                              Row({Value(8), Value(3), Value(8.0), Value(3.0)}),
                              Row({Value(), Value(2), Value(), Value(2.0)})};
  ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "numbers"));
  auto tlcs = relational_detail::ResolveCleanBackingTlcs(table, reader);
  ASSERT_NE(tlcs, nullptr);
  TlcsFile::DecodedBlock decoded;
  const std::array<slot_t, 4> slots{0, 1, 2, 3};
  ASSERT_SUCCESS(tlcs->DecodeBlockColumns(0, slots, schema, &decoded));
  ASSERT_EQ(decoded.row_count, rows.size());
  std::vector<const TlcsFile::DecodedColumnChunk*> columns;
  columns.reserve(decoded.columns.size());
  for (const auto& column : decoded.columns) {
    columns.push_back(&column);
  }
  const auto n = ColumnValueExp("n");
  const auto m = ColumnValueExp("m");
  const auto x = ColumnValueExp("x");
  const auto y = ColumnValueExp("y");
  const auto literal = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto quotient = FunctionCallExp("div", {n, literal(3)});
  const auto distance = FunctionCallExp(
      "abs", {BinaryExpressionExp(literal(5), Op::kSubtract, n)});
  std::vector<Expression> predicates{
      BinaryExpressionExp(distance, Op::kLessThan, literal(3)),
      BinaryExpressionExp(literal(3), Op::kGreaterThanEquals, distance),
      BinaryExpressionExp(quotient, Op::kEquals, literal(-1)),
      BinaryExpressionExp(quotient, Op::kGreaterThanEquals, literal(0)),
      BinaryExpressionExp(quotient, Op::kLessThan, literal(0)),
      BinaryExpressionExp(quotient, Op::kGreaterThan,
                          literal(std::numeric_limits<int64_t>::max())),
      BinaryExpressionExp(FunctionCallExp("div", {n, m}),
                          Op::kGreaterThanEquals, literal(2))};
  const std::array compares{Op::kEquals, Op::kLessThan, Op::kLessThanEquals,
                            Op::kGreaterThan, Op::kGreaterThanEquals};
  for (const auto op : compares) {
    predicates.push_back(BinaryExpressionExp(quotient, op, literal(1)));
    predicates.push_back(BinaryExpressionExp(
        quotient, op, literal(std::numeric_limits<int64_t>::max())));
  }
  for (const auto op : {Op::kAdd, Op::kSubtract, Op::kMultiply}) {
    predicates.push_back(BinaryExpressionExp(BinaryExpressionExp(n, op, m),
                                             Op::kGreaterThan, literal(6)));
    const auto expression = BinaryExpressionExp(x, op, y);
    predicates.push_back(BinaryExpressionExp(ConstantValueExp(Value(6.0)),
                                             Op::kLessThan, expression));
    predicates.push_back(BinaryExpressionExp(expression, Op::kLessThanEquals,
                                             ConstantValueExp(Value(100.0))));
  }
  for (const char* name : {"least", "greatest"}) {
    predicates.push_back(BinaryExpressionExp(FunctionCallExp(name, {x, y}),
                                             Op::kNotEquals,
                                             ConstantValueExp(Value(3.0))));
    predicates.push_back(BinaryExpressionExp(FunctionCallExp(name, {n, m}),
                                             Op::kLessThanEquals, literal(3)));
  }

  for (const auto& predicate : predicates) {
    SCOPED_TRACE(predicate->ToString());
    ColumnarPredicateSet compiled;
    ASSERT_TRUE(relational_detail::CompilePredicatesFromExpressions(
        {predicate}, {}, *tlcs, schema, {}, schema, &compiled));
    std::vector<bool> expected;
    for (const auto& row : rows) {
      ASSIGN_OR_ASSERT_FAIL(Value, match, predicate->TryEvaluate(row, schema));
      expected.push_back(match.Truthy());
    }

    const auto candidates =
        relational_detail::SelectCandidateBlocks(*tlcs, compiled);
    const bool takes_all =
        relational_detail::BlockSatisfiesAllColumnarPredicates(compiled,
                                                               columns);
    std::vector<bool> actual;
    actual.reserve(decoded.row_count);
    for (uint32_t i = 0; i < decoded.row_count; ++i) {
      actual.push_back(
          relational_detail::RowMatchesColPtrs(compiled, columns, i));
    }

    ASSERT_TRUE(candidates.HasValue()) << candidates.GetStatus();
    if (std::ranges::any_of(expected, [](bool matched) { return matched; })) {
      EXPECT_EQ(candidates.Value(), (std::vector<uint32_t>{0}));
    }
    EXPECT_FALSE(takes_all);
    EXPECT_EQ(actual, expected);
  }
}

TEST_F(TlcsRowsTest, DirectScanAppliesOffsetAndLimitedBatchesAfterFiltering) {
  const Schema schema("records", {Column("id", ValueType::kInt64),
                                  Column("k", ValueType::kInt64),
                                  Column("label", ValueType::kVarChar),
                                  Column("score", ValueType::kDouble)});
  std::vector<Row> rows;
  rows.reserve(48);
  for (int64_t i = 0; i < 48; ++i) {
    rows.push_back(Row({Value(i), Value(i % 4), Value("r" + std::to_string(i)),
                        i % 2 == 0 ? Value(static_cast<double>(i)) : Value()}));
  }
  ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "records"));
  const auto scan =
      std::make_shared<FullScanPlan>(table, TableStatistics(schema));
  const auto k = ColumnValueExp("k");
  const std::array predicates{
      BinaryExpressionExp(k, BinaryOperation::kEquals,
                          ConstantValueExp(Value(2))),
      InExpressionExp(
          k, {ConstantValueExp(Value(2)), ConstantValueExp(Value(99))}),
  };
  const std::vector<Row> expected{rows[10], rows[14], rows[18], rows[22]};
  for (const auto& predicate : predicates) {
    SCOPED_TRACE(predicate->ToString());
    const auto filtered =
        std::make_shared<SelectionPlan>(scan, predicate, scan->GetStats());
    const auto limited = std::make_shared<LimitPlan>(filtered, 4, 2);
    ASSIGN_OR_ASSERT_FAIL(Executor, direct,
                          TryCreateDirectColumnarScanOrTopNExecutor(
                              limited, reader, false, {}, {}, {}, {}, true, 4,
                              2, false, 4, 4, false));
    ASSERT_NE(direct, nullptr);
    std::vector<Row> actual;
    DataChunk batch;

    while (direct->NextBatch(&batch, 1) != 0) {
      ASSERT_EQ(batch.Size(), 1U);
      actual.push_back(batch.RowAt(0));
    }

    EXPECT_EQ(direct->GetStatus(), Status::kSuccess);
    EXPECT_EQ(actual, expected);
  }
}

TEST_F(TlcsRowsTest, DirectTopNUsesRenamedSortKeysAndNullOrdering) {
  const Schema schema("ranked", {Column("id", ValueType::kInt64),
                                 Column("score", ValueType::kDouble)});
  const std::vector<Row> rows{
      Row({Value(1), Value(4.0)}), Row({Value(2), Value(3.0)}),
      Row({Value(3), Value()}), Row({Value(4), Value(4.0)}),
      Row({Value(5), Value(2.0)})};
  ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "ranked"));
  const auto scan =
      std::make_shared<FullScanPlan>(table, TableStatistics(schema));
  const auto alias = std::make_shared<RelationRenamePlan>(scan, "a", "ranked");
  const auto score = ColumnValueExp(ColumnName("a", "score"));
  const auto id = ColumnValueExp(ColumnName("a", "id"));
  const auto sorted = std::make_shared<SortPlan>(
      alias, std::vector<SortKey>{{score, false, true}, {id, false, false}});
  const auto limited = std::make_shared<LimitPlan>(sorted, 3, 1);
  const std::vector<Row> expected{rows[3], rows[0], rows[1]};
  std::vector<Row> actual;
  DataChunk batch;

  ASSIGN_OR_ASSERT_FAIL(Executor, direct,
                        TryCreateDirectColumnarScanOrTopNExecutor(
                            limited, reader, false, {score, id}, {false, false},
                            {true, false}, {}, true, 3, 1, false, 2, 2, false));
  ASSERT_NE(direct, nullptr);
  while (direct->NextBatch(&batch, 2) != 0) {
    for (size_t i = 0; i < batch.Size(); ++i) {
      actual.push_back(batch.RowAt(i));
    }
  }

  EXPECT_EQ(direct->GetStatus(), Status::kSuccess);
  EXPECT_EQ(actual, expected);
}

TEST_F(TlcsRowsTest, DirectScanRetainsDerivedComparisonFromSelection) {
  const Schema schema("pairs", {Column("id", ValueType::kInt64),
                                Column("x", ValueType::kDouble),
                                Column("y", ValueType::kDouble)});
  const std::vector<Row> rows{Row({Value(1), Value(1.0), Value(2.0)}),
                              Row({Value(1), Value(2.0), Value(3.0)}),
                              Row({Value(1), Value(), Value(10.0)}),
                              Row({Value(1), Value(5.0), Value(6.0)})};
  ASSERT_NO_FATAL_FAILURE(Load(schema, rows));
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "pairs"));
  const auto scan =
      std::make_shared<FullScanPlan>(table, TableStatistics(schema));
  const auto sum = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd, ColumnValueExp("y"));
  const auto derived = BinaryExpressionExp(sum, BinaryOperation::kGreaterThan,
                                           ConstantValueExp(Value(4.0)));
  const auto equals =
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  const auto both = BinaryExpressionExp(equals, BinaryOperation::kAnd, derived);
  const std::vector<Row> expected{rows[1], rows[3]};
  for (const auto& predicate : {derived, both}) {
    SCOPED_TRACE(predicate->ToString());
    const auto filtered =
        std::make_shared<SelectionPlan>(scan, predicate, scan->GetStats());
    const auto limited = std::make_shared<LimitPlan>(filtered, 2, 0);
    ASSIGN_OR_ASSERT_FAIL(Executor, direct,
                          TryCreateDirectColumnarScanOrTopNExecutor(
                              limited, reader, false, {}, {}, {}, {}, true, 2,
                              0, false, 3, 3, false));
    ASSERT_NE(direct, nullptr);
    std::vector<Row> actual;
    Row row;

    while (direct->Next(&row)) {
      actual.push_back(row);
    }

    EXPECT_EQ(direct->GetStatus(), Status::kSuccess);
    EXPECT_EQ(actual, expected);
  }
}

TEST_F(TlcsRowsTest, PreparedDirectScanFallsBackAndSeesTransactionWrites) {
  const Schema schema("items", {Column("k", ValueType::kInt64)});
  const std::vector<Row> committed{Row({Value(2)}), Row({Value(6)})};
  ASSERT_NO_FATAL_FAILURE(Load(schema, committed));
  auto writer = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(writer, "items"));
  const auto source =
      std::make_shared<FullScanPlan>(table, TableStatistics(schema));
  const auto k = ColumnValueExp("k");
  const auto top = std::make_shared<TopNPlan>(
      source,
      std::vector<TopNKey>{
          {.expression = k, .ascending = true, .nulls_first = false}},
      2, 0);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, scan,
      TryCreateDirectColumnarScanOrTopNExecutor(
          std::make_shared<LimitPlan>(source, 3, 0), writer, false, {}, {}, {},
          {}, true, 3, 0, false, 1, 1, false));
  ASSIGN_OR_ASSERT_FAIL(
      Executor, sorted,
      TryCreateDirectColumnarScanOrTopNExecutor(
          top, writer, false, {k}, {true}, {false},
          {{.expression = k, .ascending = true, .nulls_first = false}}, true, 2,
          0, false, 1, 1, false));
  ASSERT_NE(scan, nullptr);
  ASSERT_NE(sorted, nullptr);
  const Row inserted({Value(1)});
  ASSERT_SUCCESS(table.Insert(writer.txn_, inserted).GetStatus());
  std::vector<Row> scan_rows;
  std::vector<Row> sorted_rows;
  DataChunk batch;

  while (scan->NextBatch(&batch, 1) != 0) {
    scan_rows.push_back(batch.RowAt(0));
  }
  while (sorted->NextBatch(&batch, 1) != 0) {
    sorted_rows.push_back(batch.RowAt(0));
  }

  EXPECT_EQ(scan->GetStatus(), Status::kSuccess);
  EXPECT_EQ(sorted->GetStatus(), Status::kSuccess);
  EXPECT_EQ(scan_rows,
            (std::vector<Row>{committed[0], committed[1], inserted}));
  EXPECT_EQ(sorted_rows, (std::vector<Row>{inserted, committed[0]}));
}

TEST(ColumnarTlcsFastPathTest, MixedGroupTableRespectsQueryMemoryBudget) {
  using namespace relational_detail;
  BudgetResetGuard budget_guard;
  const auto& budget = QueryMemoryBudget::Global();
  const size_t baseline = budget.Used();
  ProcessMemoryBudget::Global().ResetForTest(static_cast<size_t>(24 * 1024));
  const std::vector<ColGroupKeySpec> keys{
      MakeKeySpec(ColKeyKind::kColInt64, 0, "a"),
      MakeKeySpec(ColKeyKind::kColInt64, 1, "b")};
  const std::vector<ColAggSpec> aggs{
      MakeAggSpec(nullptr, ColAggKind::kCountStar, 0)};
  {
    QueryMemoryCharge charge;
    WorkerGroupTable table(&keys, &aggs, &charge);
    ASSERT_EQ(table.Reserve(64), Status::kSuccess);
    const size_t slot_bytes = charge.Bytes();
    for (int64_t i = 0; i < 64; ++i) {
      const std::array<RuntimeKeyCell, 2> key{
          {{.int_val = i}, {.int_val = i + 1}}};
      const uint64_t hash = GroupKeySliceHasher::HashTyped(key.data(), keys);
      auto group = table.FindOrInsert(key.data(), hash);
      if (!group.HasValue()) {
        EXPECT_EQ(group.GetStatus(), StatusCode::kMemoryLimitExceeded);
        EXPECT_EQ(table.NumGroups(), static_cast<size_t>(i));
        break;
      }
      table.AggsAt(group.Value())[0].count = i + 1;
    }
    EXPECT_GT(table.NumGroups(), 0U);
    EXPECT_LT(table.NumGroups(), 64U);
    EXPECT_GT(charge.Bytes(), slot_bytes);
    const std::array<RuntimeKeyCell, 2> first{{{.int_val = 0}, {.int_val = 1}}};
    auto group = table.FindOrInsert(
        first.data(), GroupKeySliceHasher::HashTyped(first.data(), keys));
    ASSERT_TRUE(group.HasValue());
    EXPECT_EQ(table.AggsAt(group.Value())[0].count, 1);
  }
  EXPECT_EQ(budget.Used(), baseline);
}

TEST(ColumnarTlcsFastPathTest, GroupMergeRejectsIncompleteAggregateState) {
  using namespace relational_detail;
  const std::vector<ColGroupKeySpec> keys{
      MakeKeySpec(ColKeyKind::kColInt64, 0, "a")};
  const std::vector<ColAggSpec> aggs{
      MakeAggSpec(nullptr, ColAggKind::kCountStar, 0),
      MakeAggSpec(nullptr, ColAggKind::kCountCol, 0)};
  WorkerGroupTable table(&keys, &aggs, nullptr);
  const RuntimeKeyCell key{.int_val = 1};
  RuntimeAggState count;
  count.count = 1;
  count.has_value = true;

  EXPECT_EQ(table.MergeFromGroup(&key, 0, {&count, 1}),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(table.NumGroups(), 0U);
}

TEST(ColumnarTlcsFastPathTest, DistinctAggregateMemoryFollowsMovedState) {
  using namespace relational_detail;
  BudgetResetGuard budget_guard;
  auto& process = ProcessMemoryBudget::Global();
  const auto& budget = QueryMemoryBudget::Global();
  const size_t baseline = budget.Used();
  process.ResetForTest(512);
  {
    PagedStringArena arena;
    RuntimeAggState worker;
    RuntimeAggState merged;
    TlcsFile::DecodedColumnChunk ints;
    ints.type = ValueType::kInt64;
    ints.int_cells.resize(64);
    const auto spec = MakeAggSpec(nullptr, ColAggKind::kCountDistinctInt64, 0);
    const std::vector<const TlcsFile::DecodedColumnChunk*> columns{&ints};
    ASSERT_EQ(FoldRowIntoAggState(spec, columns, 0, worker, arena),
              Status::kSuccess);
    const size_t used = budget.Used();
    EXPECT_GT(used, baseline);
    ASSERT_EQ(MergeAggState(spec, merged, worker, arena), Status::kSuccess);
    EXPECT_EQ(budget.Used(), used);
    ASSERT_EQ(FoldRowIntoAggState(spec, columns, 0, merged, arena),
              Status::kSuccess);
    EXPECT_EQ(budget.Used(), used);
    Status status = Status::kSuccess;
    for (uint32_t i = 1; i < ints.int_cells.size() && status.ok(); ++i) {
      ints.int_cells[i] = i;
      status = FoldRowIntoAggState(spec, columns, i, merged, arena);
    }
    EXPECT_EQ(status, StatusCode::kMemoryLimitExceeded);
  }
  EXPECT_EQ(budget.Used(), baseline);

  process.ResetForTest(static_cast<size_t>(4 * 1024 * 1024));
  {
    QueryMemoryCharge arena_charge;
    PagedStringArena arena(&arena_charge);
    RuntimeAggState worker;
    RuntimeAggState merged;
    TlcsFile::DecodedColumnChunk strings;
    strings.type = ValueType::kVarChar;
    strings.varchar_bytes = {'a'};
    strings.varchar_ends = {1};
    const auto spec =
        MakeAggSpec(nullptr, ColAggKind::kCountDistinctVarChar, 0);
    const std::vector<const TlcsFile::DecodedColumnChunk*> columns{&strings};
    ASSERT_EQ(FoldRowIntoAggState(spec, columns, 0, worker, arena),
              Status::kSuccess);
    const size_t used = budget.Used();
    EXPECT_GT(used, baseline + arena_charge.Bytes());
    ASSERT_EQ(MergeAggState(spec, merged, worker, arena), Status::kSuccess);
    ASSERT_EQ(FoldRowIntoAggState(spec, columns, 0, merged, arena),
              Status::kSuccess);
    EXPECT_EQ(budget.Used(), used);
  }
  EXPECT_EQ(budget.Used(), baseline);
}

TEST(ColumnarTlcsFastPathTest, DistinctMergeOwnsStringsInDestinationArena) {
  using namespace relational_detail;
  const auto spec = MakeAggSpec(nullptr, ColAggKind::kCountDistinctVarChar, 0);
  TlcsFile::DecodedColumnChunk strings;
  strings.type = ValueType::kVarChar;
  strings.varchar_bytes = {'a'};
  strings.varchar_ends = {1};
  const std::vector<const TlcsFile::DecodedColumnChunk*> columns{&strings};
  PagedStringArena source, dest;
  RuntimeAggState worker, merged;
  ASSERT_EQ(FoldRowIntoAggState(spec, columns, 0, worker, source),
            Status::kSuccess);
  const auto* ptr = worker.distinct_strs->values.begin()->data();

  ASSERT_EQ(MergeAggState(spec, merged, worker, dest), Status::kSuccess);

  ASSERT_EQ(merged.distinct_strs->values.size(), 1U);
  EXPECT_NE(merged.distinct_strs->values.begin()->data(), ptr);
  EXPECT_EQ(*merged.distinct_strs->values.begin(), "a");
}

TEST(ColumnarTlcsFastPathTest, EmptyVarcharExtremaSurviveAWorkerMerge) {
  using namespace relational_detail;
  TlcsFile::DecodedColumnChunk strings;
  strings.type = ValueType::kVarChar;
  strings.varchar_bytes = {'x'};
  strings.varchar_ends = {0, 1};
  const std::vector<const TlcsFile::DecodedColumnChunk*> columns{&strings};
  for (ColAggKind kind : {ColAggKind::kMinVarChar, ColAggKind::kMaxVarChar}) {
    const auto spec = MakeAggSpec(nullptr, kind, 0);
    PagedStringArena worker_arena;
    RuntimeAggState worker;
    ASSERT_EQ(FoldRowIntoAggState(spec, columns, 0, worker, worker_arena),
              Status::kSuccess);
    ASSERT_TRUE(worker.has_value);
    EXPECT_NE(worker.str_ptr, nullptr);
    EXPECT_EQ(worker.str_len, 0U);
    EXPECT_EQ(worker_arena.AllocatedBytes(), 0U);
    PagedStringArena output_arena;
    RuntimeAggState merged;
    ASSERT_EQ(MergeAggState(spec, merged, worker, output_arena),
              Status::kSuccess);
    auto result = FinishAggState(spec, merged);
    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    EXPECT_EQ(result.Value(), Value(""));
  }
}

TEST(ColumnarTlcsFastPathTest, PartitionedAggStrategiesAndTightBudgetFallback) {
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_part_start_" + RandomString();
  Schema schema(
      "hits",
      {Column("ip", ValueType::kInt64), Column("uid", ValueType::kInt64),
       Column("tag", ValueType::kVarChar), Column("ts", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows = 1200;
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "hits").MoveValue();
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      // Group ip=999 has NULL uid on all rows so COUNT(DISTINCT uid) == 0.
      const int64_t ip = (i < 30) ? 999 : (10 + (i % 15));
      Value uid = (i < 30) ? Value() : Value(1000 + (i % 7));
      Value tag = Value("m_" + std::to_string(ip));
      Value ts = Value("2013-07-14 08:15:00");
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(ip), std::move(uid),
                                            std::move(tag), std::move(ts)}))
                      .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "hits"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  const std::vector<uint32_t> blocks = {0};
  const ColumnarPredicateSet empty_preds;
  const std::vector<relational_detail::PositionalHaving> empty_having;

  // 1) Path A: Pair-Sharded COUNT(DISTINCT uid) including NULL group
  // distinct=0.
  {
    SelectStatement stmt;
    const Expression count_dist = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp("uid"), true);
    const Expression count_star = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp("*"), false);
    const std::vector<ColGroupKeySpec> keys = {
        MakeKeySpec(ColKeyKind::kColVarChar, 2, "tag")};
    const std::vector<ColAggSpec> aggs = {
        MakeAggSpec(&count_dist->AsAggregateExpression(),
                    ColAggKind::kCountDistinctInt64, 1),
        MakeAggSpec(&count_star->AsAggregateExpression(),
                    ColAggKind::kCountStar, 0)};
    stmt.SetSelectList({NamedExpression("tag", ColumnValueExp("tag")),
                        NamedExpression("u", count_dist),
                        NamedExpression("c", count_star)});
    const std::vector<OutputSlotBinding> emits = {
        MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
        MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0),
        MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 1)};
    const std::vector<ColumnarOrderBinding> orders = {
        {MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0),
         SortKeyOrder(/*ascending=*/true, /*nulls_first=*/true,
                      Collation::kNone)}};

    PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = empty_preds,
        .candidate_blocks = blocks,
        .key_specs = keys,
        .agg_specs = aggs,
        .positional_having = empty_having,
        .emit_bindings = emits,
        .order_bindings = orders,
        .runtime = nullptr,
        .publish_lstable_marker = false,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now(),
        .dir_ms = 0.0,
        .any_scalar_distinct = true};
    ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, res,
                          TryRunPartitionedColumnarTlcsAggregate(req));
    if (!res.has_value()) {
      ADD_FAILURE() << "expected optional value";
      return;
    }
    ASSERT_EQ(res->rows.size(), 16U);
    EXPECT_EQ(res->rows[0][0].AsStringView(), "m_999");
    EXPECT_EQ(res->rows[0][1].AsInt64(), 0);
    EXPECT_EQ(res->rows[0][2].AsInt64(), 30);
  }

  // 2) Path B: Fixed-keys with collapsed `kColInt64Delta` (`ip, ip - 1`).
  {
    SelectStatement stmt;
    const Expression count_star = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp("*"), false);
    const std::vector<ColGroupKeySpec> keys = {
        MakeKeySpec(ColKeyKind::kColInt64, 0, "ip"),
        MakeKeySpec(ColKeyKind::kColInt64Delta, 0, "(ip - 1)", -1)};
    const std::vector<ColAggSpec> aggs = {MakeAggSpec(
        &count_star->AsAggregateExpression(), ColAggKind::kCountStar, 0)};
    stmt.SetSelectList(
        {NamedExpression("ip", ColumnValueExp("ip")),
         NamedExpression(
             "d", BinaryExpressionExp(ColumnValueExp("ip"),
                                      BinaryOperation::kSubtract,
                                      ConstantValueExp(Value(int64_t{1})))),
         NamedExpression("c", count_star)});
    stmt.SetLimit(2);
    const std::vector<OutputSlotBinding> emits = {
        MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
        MakeSlotBinding(OutputSlotBinding::Kind::kKey, 1),
        MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0)};
    const std::vector<ColumnarOrderBinding> orders = {
        {MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
         SortKeyOrder(/*ascending=*/false, /*nulls_first=*/false,
                      Collation::kNone)}};

    PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = empty_preds,
        .candidate_blocks = blocks,
        .key_specs = keys,
        .agg_specs = aggs,
        .positional_having = empty_having,
        .emit_bindings = emits,
        .order_bindings = orders,
        .runtime = nullptr,
        .publish_lstable_marker = false,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now(),
        .dir_ms = 0.0,
        .any_scalar_distinct = false};
    ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, res,
                          TryRunPartitionedColumnarTlcsAggregate(req));
    if (!res.has_value()) {
      ADD_FAILURE() << "expected optional value";
      return;
    }
    ASSERT_EQ(res->rows.size(), 2U);
    EXPECT_EQ(res->rows[0][0].AsInt64(), 999);
    EXPECT_EQ(res->rows[0][1].AsInt64(), 998);
    EXPECT_EQ(res->rows[0][2].AsInt64(), 30);
  }

  // 3) Path C + OOC tight-budget fallback returns std::nullopt without leak.
  {
    SelectStatement stmt;
    const Expression count_star = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp("*"), false);
    ColGroupKeySpec ts_key =
        MakeKeySpec(ColKeyKind::kUtcTimestampExtract, 3, "m");
    ts_key.trunc_unit = relational_detail::UtcTimestampTruncUnit::kMinute;
    const std::vector<ColGroupKeySpec> keys = {
        MakeKeySpec(ColKeyKind::kColVarChar, 2, "tag"), ts_key};
    const std::vector<ColAggSpec> aggs = {MakeAggSpec(
        &count_star->AsAggregateExpression(), ColAggKind::kCountStar, 0)};
    stmt.SetSelectList(
        {NamedExpression("tag", ColumnValueExp("tag")),
         NamedExpression(
             "m", FunctionCallExp("extract_minute", {ColumnValueExp("ts")})),
         NamedExpression("c", count_star)});
    const std::vector<OutputSlotBinding> emits = {
        MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
        MakeSlotBinding(OutputSlotBinding::Kind::kKey, 1),
        MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0)};
    const std::vector<ColumnarOrderBinding> orders;

    const size_t avail = budget.Available();
    ASSERT_GT(avail, size_t{64} << 10);
    const size_t hold = avail - 4096;
    ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kQuery, hold, false));
    const size_t before_query_used = budget.QueryUsed();

    PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = empty_preds,
        .candidate_blocks = blocks,
        .key_specs = keys,
        .agg_specs = aggs,
        .positional_having = empty_having,
        .emit_bindings = emits,
        .order_bindings = orders,
        .runtime = nullptr,
        .publish_lstable_marker = false,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now(),
        .dir_ms = 0.0,
        .any_scalar_distinct = false};
    ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, fallback,
                          TryRunPartitionedColumnarTlcsAggregate(req));
    EXPECT_FALSE(fallback.has_value());
    EXPECT_EQ(budget.QueryUsed(), before_query_used);
    budget.Release(MemoryPoolKind::kQuery, hold);
  }

  // 4) Path C under AlwaysSpill fault injection: every completed pass-1
  // slab chunk is written to a SpillStore segment and read back in pass 2,
  // and the query still completes with correct results. `COUNT(uid)`
  // disables the COUNT(*)-only L1 combiner so every row flows through the
  // shard writers.
  {
    SelectStatement stmt;
    const Expression count_star = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp("*"), false);
    const Expression count_uid = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp("uid"), false);
    ColGroupKeySpec ts_key =
        MakeKeySpec(ColKeyKind::kUtcTimestampExtract, 3, "m");
    ts_key.trunc_unit = relational_detail::UtcTimestampTruncUnit::kMinute;
    const std::vector<ColGroupKeySpec> keys = {
        MakeKeySpec(ColKeyKind::kColVarChar, 2, "tag"), ts_key};
    const std::vector<ColAggSpec> aggs = {
        MakeAggSpec(&count_star->AsAggregateExpression(),
                    ColAggKind::kCountStar, 0),
        MakeAggSpec(&count_uid->AsAggregateExpression(), ColAggKind::kCountCol,
                    1)};
    stmt.SetSelectList(
        {NamedExpression("tag", ColumnValueExp("tag")),
         NamedExpression(
             "m", FunctionCallExp("extract_minute", {ColumnValueExp("ts")})),
         NamedExpression("c", count_star), NamedExpression("uc", count_uid)});
    const std::vector<OutputSlotBinding> emits = {
        MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
        MakeSlotBinding(OutputSlotBinding::Kind::kKey, 1),
        MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0),
        MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 1)};
    const std::vector<ColumnarOrderBinding> orders;

    budget.SetTestAlwaysSpill(true);

    PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = empty_preds,
        .candidate_blocks = blocks,
        .key_specs = keys,
        .agg_specs = aggs,
        .positional_having = empty_having,
        .emit_bindings = emits,
        .order_bindings = orders,
        .runtime = nullptr,
        .publish_lstable_marker = false,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now(),
        .dir_ms = 0.0,
        .any_scalar_distinct = false};
    ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, res,
                          TryRunPartitionedColumnarTlcsAggregate(req));
    budget.SetTestAlwaysSpill(false);
    if (!res.has_value()) {
      ADD_FAILURE() << "expected optional value";
      return;
    }
    ASSERT_EQ(res->rows.size(), 16U);
    int64_t total = 0;
    int64_t total_uid = 0;
    int64_t m999 = -1;
    for (const Row& row : res->rows) {
      total += row[2].AsInt64();
      total_uid += row[3].AsInt64();
      if (row[0].AsStringView() == "m_999") {
        m999 = row[2].AsInt64();
      }
    }
    EXPECT_EQ(total, kRows);
    EXPECT_EQ(total_uid, kRows - 30);
    EXPECT_EQ(m999, 30);
  }

  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     NullableDictionaryBlocksKeepNullFiltersAndCounts) {
  const std::string prefix = "tlcs_null_dict_" + RandomString();
  Schema schema("events", {Column("id", ValueType::kInt64),
                           Column("s", ValueType::kVarChar),
                           Column("g", ValueType::kInt64)});
  auto db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "events").MoveValue();
    first_pid = table.FirstPageId();
    for (int64_t i = 0; i < 300; ++i) {
      Value text = i % 3 == 0 ? Value() : Value(i % 3 == 1 ? "a" : "b");
      const int64_t group = i % 3 == 0 ? 0 : 1;
      ASSERT_TRUE(table
                      .Insert(context.txn_,
                              Row({Value(i), std::move(text), Value(group)}))
                      .HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "events"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<TlcsFile>, tlcs,
      TlcsFile::Open(prefix + ".db.tlcs." + std::to_string(first_pid), schema));
  ASSERT_EQ(tlcs->DictKinds().at(1), TlcsDictKind::kCompleteNarrow);
  auto directory = tlcs->GetDirGroup(0);
  ASSERT_TRUE(directory.HasValue());
  ASSERT_FALSE(directory.Value()->blocks.empty());
  const auto& column = directory.Value()->blocks[0].columns[1];
  ASSERT_EQ(column.encoding, TlcsColumnEncoding::kNarrowDict);
  ASSERT_TRUE(column.has_null);
  ColumnarPredicateSet predicates;
  predicates.nulls.push_back({.column = 1, .is_null = true});
  relational_detail::FinalizePredicateMetadata(*tlcs, schema, &predicates);
  auto blocks = relational_detail::SelectCandidateBlocks(*tlcs, predicates);
  ASSERT_TRUE(blocks.HasValue());
  EXPECT_FALSE(blocks.Value().empty());
  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  EXPECT_EQ(
      RunSql(&engine, &context, "SELECT COUNT(*) FROM events WHERE s IS NULL"),
      (std::vector<Row>{Row({Value(100)})}));
  EXPECT_EQ(RunSql(&engine, &context,
                   "SELECT g, AVG(BYTE_LENGTH(s)), COUNT(*) FROM events "
                   "GROUP BY g ORDER BY g"),
            (std::vector<Row>{Row({Value(0), Value(), Value(100)}),
                              Row({Value(1), Value(1.0), Value(200)})}));
  ASSERT_EQ(context.PreCommit(), Status::kSuccess);
}

// The TLCS dictionary is file-wide. A scan restricted to one block must not
// emit groups for dictionary values that only occur in other blocks (those
// used to show up as `(key, COUNT(DISTINCT x) = 0)` "ghost" rows).
TEST(ColumnarTlcsFastPathTest, DistinctAggregateSkipsAbsentDictionaryKeys) {
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{256} << 20, size_t{64} << 20, size_t{64} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_ghost_dict_" + RandomString();
  Schema schema("events", {Column("k", ValueType::kVarChar),
                           Column("x", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  constexpr int64_t kRows =
      33000;  // > RowPage::kMaxColumnarRows (2 TLCS blocks)
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "events").MoveValue();
    first_pid = tbl.FirstPageId();
    // NOLINTNEXTLINE(modernize-avoid-c-arrays) runtime-sized buffer
    static const char* kFirst[] = {"a", "b", "c", "d"};
    // NOLINTNEXTLINE(modernize-avoid-c-arrays) runtime-sized buffer
    static const char* kSecond[] = {"e", "f", "g", "h"};
    for (int64_t i = 0; i < kRows; ++i) {
      const char* key = (i < 32768) ? kFirst[i % 4] : kSecond[i % 4];
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(key), Value(i % 10)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "events"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  ASSERT_GE(tlcs->BlockCount(), 2U);

  SelectStatement stmt;
  const Expression count_dist = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("x"), true);
  const std::vector<ColGroupKeySpec> keys = {
      MakeKeySpec(ColKeyKind::kColVarChar, 0, "k")};
  const std::vector<ColAggSpec> aggs = {
      MakeAggSpec(&count_dist->AsAggregateExpression(),
                  ColAggKind::kCountDistinctInt64, 1)};
  stmt.SetSelectList({NamedExpression("k", ColumnValueExp("k")),
                      NamedExpression("d", count_dist)});
  const std::vector<OutputSlotBinding> emits = {
      MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
      MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0)};
  const std::vector<ColumnarOrderBinding> orders = {
      {MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
       SortKeyOrder(/*ascending=*/true, /*nulls_first=*/true,
                    Collation::kNone)}};

  PartitionedColumnarAggRequest req{
      .stmt = stmt,
      .tlcs = tlcs,
      .qualified_schema = schema,
      .table_schema = schema,
      .preds = ColumnarPredicateSet{},
      .candidate_blocks = {0},  // only the first block's keys are present
      .key_specs = keys,
      .agg_specs = aggs,
      .positional_having = std::vector<relational_detail::PositionalHaving>{},
      .emit_bindings = emits,
      .order_bindings = orders,
      .runtime = nullptr,
      .publish_lstable_marker = false,
      .fold_cache_key = "",
      .scan_begin = std::chrono::steady_clock::now(),
      .dir_ms = 0.0,
      .any_scalar_distinct = true};
  ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, res,
                        TryRunPartitionedColumnarTlcsAggregate(req));
  if (!res.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  ASSERT_EQ(res->rows.size(), 4U) << "ghost dictionary groups leaked";
  for (const Row& row : res->rows) {
    const auto key = row[0].AsStringView();
    EXPECT_TRUE(key == "a" || key == "b" || key == "c" || key == "d")
        << "unexpected key: " << key;
    // i % 4 selects the key, so i % 10 takes 5 values per key over a
    // complete lcm(4, 10) = 20 cycle.
    EXPECT_EQ(row[1].AsInt64(), 5);
  }

  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, ClickBenchSixOptimizationsAndSemanticTraps) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  // Small columnar pool cap forces paged TLCS mode so multi-block pruning,
  // key-fiber subsetting, two-stage Top-N, and monotone cutoff are exercised.
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{2} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_cb6_" + RandomString();
  Schema schema(
      "hits_cb",
      {Column("uid", ValueType::kInt64), Column("ip", ValueType::kInt64),
       Column("counter_id", ValueType::kInt64),
       Column("se_id", ValueType::kInt64), Column("ae_id", ValueType::kInt64),
       Column("phrase", ValueType::kVarChar),
       Column("url", ValueType::kVarChar), Column("title", ValueType::kVarChar),
       Column("referer", ValueType::kVarChar),
       Column("event_time", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  // 5 TLCS blocks (RowPage::kMaxColumnarRows == 32768): enough for CB-6
  // monotone cutoff to skip trailing blocks; CB-2 key-fiber requires > 8
  // candidate blocks, so Q18 below checks unordered LIMIT 10 semantics without
  // crossing the key-fiber threshold (keeping test runtime under the 60s cap).
  // NOLINTNEXTLINE(bugprone-implicit-widening-of-multiplication-result)
  // operands bounded
  constexpr int64_t kRows =
      10 *    // NOLINT(bugprone-implicit-widening-of-multiplication-result)
      16384;  // NOLINT(bugprone-implicit-widening-of-multiplication-result)
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "hits_cb").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t blk = i / 16384;
      const int64_t uid = (blk * 1000) + (i % 25);
      const int64_t ip = 1000 + (i % 50);
      const int64_t cid = (i % 8 == 0) ? 62 : 10;
      // Only block 0 has se_id = 0 AND ae_id = 0; blocks 1..9 have se_id = 1
      // and NULL referer on odd rows (testing CB-5 conditional column elision +
      // `CASE WHEN false THEN NULL ELSE '' END == ''`!).
      const int64_t se_id = (blk == 0 && (i % 4 == 0)) ? 0 : 1;
      const int64_t ae_id = 0;
      // Make NULL `phrase` the #1 most frequent group so CB-3's Top-N winner
      // set includes a NULL group (`two_stage_late_agg_sql_in_null_group_bug`)!
      Value phrase_v =
          (i % 3 == 0) ? Value() : Value("kw_" + std::to_string(i % 40));
      Value url_v("https://example.org/google/p" +
                  std::to_string(999 - (i % 200)));
      Value title_v("Google Search " + std::to_string(i % 50));
      Value ref_v = (se_id == 1 && (i % 2 == 1))
                        ? Value()
                        : Value("https://www.dom" + std::to_string(i % 12) +
                                ".com/path/" + std::to_string(i % 7));
      // Strictly non-decreasing canonical 19-byte UTC timestamps across blocks:
      // 1 minute per 512 rows (~32 distinct minutes per block, 320 total).
      const int64_t total_min = i / 512;
      const int64_t hh = (total_min / 60) % 24;
      const int64_t mm = total_min % 60;
      const int64_t day = 14 + ((total_min / 60) / 24);
      // NOLINTNEXTLINE(modernize-avoid-c-arrays) runtime-sized buffer
      char ts_buf[32];
      (void)std::snprintf(
          ts_buf, sizeof(ts_buf), "2013-07-%02lld %02lld:%02lld:%02lld",
          static_cast<long long>(day), static_cast<long long>(hh),
          static_cast<long long>(mm), static_cast<long long>(i % 60));
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_,
                     Row({Value(uid), Value(ip), Value(cid), Value(se_id),
                          Value(ae_id), std::move(phrase_v), std::move(url_v),
                          std::move(title_v), std::move(ref_v),
                          Value(std::string(ts_buf))}))
              .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "hits_cb"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_fast = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    return RunSql(&eng, &ctx, sql);
  };
  auto run_ref = [&](const std::string& sql) {
    const ScopedEnvVar guard("TINYLAMB_DISABLE_COLUMNAR_TLCS_AGG", "1");
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    eng.SetForceRelationalFallback(true);
    return RunSql(&eng, &ctx, sql);
  };

  // CB-1: Q35 (`GROUP BY 1, url`) & Q36 (`GROUP BY ip, ip-1, ip-2, ip-3`).
  const std::string q35 =
      "SELECT 1, url, COUNT(*) AS c FROM hits_cb GROUP BY 1, url "
      "ORDER BY c DESC, url ASC LIMIT 5";
  EXPECT_EQ(run_fast(q35), run_ref(q35));

  const std::string q36 =
      "SELECT ip, ip - 1, ip - 2, ip - 3, COUNT(*) AS c FROM hits_cb "
      "GROUP BY ip, ip - 1, ip - 2, ip - 3 ORDER BY c DESC, ip ASC LIMIT 5";
  EXPECT_EQ(run_fast(q36), run_ref(q36));

  // CB-2: Q18 (`SELECT uid, phrase, COUNT(*) FROM hits_cb GROUP BY uid, phrase
  // LIMIT 10`) — verify exact subset membership against full-table GROUP BY!
  const auto full_q18 = run_fast(
      "SELECT uid, phrase, COUNT(*) FROM hits_cb GROUP BY uid, phrase");
  TlcsFile::ResetDecodeCallsForTest();
  const auto fast_q18 = run_fast(
      "SELECT uid, phrase, COUNT(*) FROM hits_cb GROUP BY uid, phrase "
      "LIMIT 10");
  ASSERT_EQ(fast_q18.size(), 10U);
  for (size_t i = 0; i < fast_q18.size(); ++i) {
    for (size_t j = i + 1; j < fast_q18.size(); ++j) {
      EXPECT_FALSE(fast_q18[i][0] == fast_q18[j][0] &&
                   fast_q18[i][1] == fast_q18[j][1]);
    }
    bool found_exact = false;
    for (const Row& f : full_q18) {
      if (f == fast_q18[i]) {
        found_exact = true;
        break;
      }
    }
    EXPECT_TRUE(found_exact) << "CB-2 fiber group count mismatch at row " << i;
  }

  // CB-3: Two-Stage Top-N Late Aggregate Materialization WITH a winning `NULL`
  // group (`two_stage_late_agg_sql_in_null_group_bug` regression guard!).
  // Several phrases have the same count. Rank those ties by the group key
  // so the fast and reference queries select the same four groups.
  const std::string q23 =
      "SELECT phrase, MIN(url), MIN(title), COUNT(*) AS c, "
      "COUNT(DISTINCT uid) FROM hits_cb "
      "WHERE title LIKE '%Google%' "
      "GROUP BY phrase ORDER BY c DESC, phrase ASC LIMIT 4";
  const auto fast_q23 = run_fast(q23);
  const auto ref_q23 = run_ref(q23);
  ASSERT_EQ(fast_q23.size(), 4U);
  EXPECT_TRUE(fast_q23[0][0].IsNull()) << "Top group should be NULL phrase";
  EXPECT_FALSE(fast_q23[0][1].IsNull()) << "NULL group MIN(url) must survive";
  EXPECT_EQ(fast_q23, ref_q23);

  const std::string q10 =
      "SELECT se_id, SUM(ae_id), COUNT(*) AS c, AVG(ip), COUNT(DISTINCT uid) "
      "FROM hits_cb GROUP BY se_id ORDER BY c DESC LIMIT 2";
  EXPECT_EQ(run_fast(q10), run_ref(q10));

  // CB-4: Dictionary / memoized `REGEXP_REPLACE` + late `MIN(referer)` (Q29).
  const std::string q29 =
      "SELECT REGEXP_REPLACE(referer, '^https?://(?:www\\\\.)?([^/]+)/.*$', "
      "'\\\\1') AS k, AVG(BYTE_LENGTH(referer)) AS l, COUNT(*) AS c, "
      "MIN(referer) FROM hits_cb WHERE referer IS NOT NULL AND referer <> '' "
      "GROUP BY k HAVING COUNT(*) > 10 ORDER BY l DESC, k ASC LIMIT 5";
  EXPECT_EQ(run_fast(q29), run_ref(q29));

  // CB-5: Conditional `CASE WHEN` key partition + `ELSE ''` on NULL `referer`
  // (Q40).
  const std::string q40 =
      "SELECT counter_id, se_id, ae_id, "
      "CASE WHEN (se_id = 0 AND ae_id = 0) THEN referer ELSE '' END AS src, "
      "url, COUNT(*) AS pv FROM hits_cb WHERE counter_id = 62 "
      "GROUP BY counter_id, se_id, ae_id, src, url "
      "ORDER BY pv DESC, src ASC, url ASC LIMIT 8";
  EXPECT_EQ(run_fast(q40), run_ref(q40));

  // CB-6: Monotone `TIMESTAMP_TRUNC` early cutoff (Q43) vs periodic `EXTRACT`
  // (Q19 `periodic_extract_breaks_monotone_runs_bug`).
  // First warm VarcharBlockBound cache on `hits_cb`, then reset decode counter
  // and measure `run_fast(q43)` BEFORE `run_ref(q43)`!
  const std::string q43 =
      "SELECT TIMESTAMP_TRUNC(event_time, MINUTE) AS m, COUNT(*) AS pv "
      "FROM hits_cb GROUP BY m ORDER BY m ASC LIMIT 5 OFFSET 2";
  (void)run_fast(q43);
  TlcsFile::ResetDecodeCallsForTest();
  const auto fast_q43 = run_fast(q43);
  const size_t q43_decode_calls = TlcsFile::DecodeCallsForTest();
  EXPECT_LE(q43_decode_calls, 2U)
      << "CB-6 monotone cutoff should visit only the leading block(s)";
  EXPECT_EQ(fast_q43, run_ref(q43));

  const std::string q43_limit_zero =
      "SELECT TIMESTAMP_TRUNC(event_time, MINUTE) AS m, COUNT(*) AS pv "
      "FROM hits_cb GROUP BY m ORDER BY m ASC LIMIT 0";
  const auto fast_q43_limit_zero = run_fast(q43_limit_zero);
  EXPECT_TRUE(fast_q43_limit_zero.empty());
  EXPECT_EQ(fast_q43_limit_zero, run_ref(q43_limit_zero));

  const std::string q19_extract =
      "SELECT EXTRACT(MINUTE FROM TIMESTAMP(event_time)) AS m, COUNT(*) AS pv "
      "FROM hits_cb GROUP BY m ORDER BY m ASC LIMIT 5";
  EXPECT_EQ(run_fast(q19_extract), run_ref(q19_extract));

  db->DeleteAll();

  // CB-1 Trap test (`group_by_overflow_expr_drop_bug`): `ip - 3` on a non-top
  // `INT64_MIN` group MUST still raise an overflow error (`kInvalidArgument`)
  // even under `ORDER BY c DESC LIMIT 1`!
  const std::string ovf_prefix = "tlcs_cb1_ovf_" + RandomString();
  std::unique_ptr<Database> ovf_db = Database::Create(ovf_prefix).MoveValue();
  Schema ovf_schema("t_ovf", {Column("ip", ValueType::kInt64)});
  {
    TransactionContext ctx = ovf_db->BeginContext();
    ASSERT_EQ(ovf_db->CreateTable(ctx, ovf_schema).GetStatus(),
              Status::kSuccess);
    Table tbl = ovf_db->GetTable(ctx, "t_ovf").MoveValue();
    for (int i = 0; i < 100; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(int64_t{500})})).HasValue());
    }
    ASSERT_TRUE(
        tbl.Insert(ctx.txn_, Row({Value(std::numeric_limits<int64_t>::min())}))
            .HasValue());
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = ovf_db->BeginContext();
    ASSERT_EQ(ovf_db->CompactTableToTlcs(ctx, "t_ovf"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = ovf_db->BeginReadOnlyContext();
    SqlEngine eng(*ovf_db);
    StatusOr<Executor> prep =
        eng.Prepare(ctx,
                    "SELECT ip, ip - 3, COUNT(*) AS c FROM t_ovf "
                    "GROUP BY ip, ip - 3 ORDER BY c DESC LIMIT 1");
    ASSERT_TRUE(prep.HasValue());
    Row row;
    while (prep.Value()->Next(&row, nullptr)) {
    }
    EXPECT_EQ(prep.Value()->GetStatus(), Status::kIsInfinity);
  }
  ovf_db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, BlockMonotonicRunAggAndDoubleArithExpressions) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{2} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_tpch_mono_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  Schema schema(
      "lineitem_mono",
      {Column("orderkey", ValueType::kInt64),
       Column("suppkey", ValueType::kInt64),
       Column("shipdate", ValueType::kInt64), Column("qty", ValueType::kDouble),
       Column("price", ValueType::kDouble), Column("disc", ValueType::kDouble),
       Column("tax", ValueType::kDouble)});
  constexpr int64_t kRows =
      5 * 16384;  // NOLINT(bugprone-implicit-widening-of-multiplication-result)
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "lineitem_mono").MoveValue();
    // 3 TLCS blocks (5 * 16,384 = 81,920 rows; 32,768 rows per TLCS block),
    // exercising:
    //  - Intra-block out-of-order keys (still satisfying block_max[m-1] <=
    //    block_min[m]),
    //  - Equal keys straddling 16,384-row and 32,768-row (TLCS block)
    //    boundaries,
    //  - NULL keys scattered across blocks.
    for (int64_t r = 0; r < kRows; ++r) {
      const size_t blk = static_cast<size_t>(r) / 16384;
      const size_t off = static_cast<size_t>(r) % 16384;
      Value okey;
      if (off == 100 || off == 200) {
        okey = Value();  // NULL key across all 5 segments (all 3 TLCS blocks)!
      } else if (blk == 0 && off >= 16378) {  // NOLINT(bugprone-branch-clone)
        okey = Value(int64_t{10000});         // straddles 16,384-row boundary!
      } else if (blk == 1 && off < 6) {
        okey = Value(int64_t{10000});
      } else if (blk == 1 && off >= 16378) {  // NOLINT(bugprone-branch-clone)
        okey = Value(int64_t{20000});  // straddles TLCS block 0 -> block 1!
      } else if (blk == 2 && off < 6) {
        okey = Value(int64_t{20000});
      } else {
        const int64_t base =
            (static_cast<int64_t>(
                 blk) *  // NOLINT(readability-math-missing-parentheses)
             10000) +    // NOLINT(readability-math-missing-parentheses)
            static_cast<int64_t>((off / 4) * 2);
        const int64_t jitter = (off % 2 == 0) ? 1 : 0;
        okey = Value(std::min<int64_t>(base + jitter,
                                       static_cast<int64_t>(blk + 1) * 10000));
      }
      const int64_t skey = (r % 37) + 1;
      const int64_t sdate = 8990 + (r % 150);
      const double qty =
          (okey.IsNull() ? 90.0 : 50.0) + static_cast<double>((r * 7) % 45);
      const double price =
          100.0 +
          (static_cast<double>(
               r % 250) *  // NOLINT(readability-math-missing-parentheses)
           1.25);          // NOLINT(readability-math-missing-parentheses)
      const double disc = static_cast<double>(r % 11) * 0.01;
      const double tax = static_cast<double>(r % 9) * 0.01;
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({okey, Value(skey), Value(sdate), Value(qty),
                                    Value(price), Value(disc), Value(tax)}))
              .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "lineitem_mono"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_fast = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    return RunSql(&eng, &ctx, sql);
  };
  auto run_ref = [&](const std::string& sql) {
    const ScopedEnvVar guard("TINYLAMB_DISABLE_COLUMNAR_TLCS_AGG", "1");
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    eng.SetForceRelationalFallback(true);
    return RunSql(&eng, &ctx, sql);
  };

  // 1. Block-monotonic streaming run aggregation with HAVING + ORDER BY + LIMIT
  //    (verifies boundary-straddling keys 10000 and 20000 and NULL group!).
  const std::string q_having =
      "SELECT orderkey, ROUND(SUM(qty), 2) AS s, COUNT(*) AS c "
      "FROM lineitem_mono GROUP BY orderkey HAVING SUM(qty) > 300.0 "
      "ORDER BY s DESC, orderkey ASC";
  const auto fast_having = run_fast(q_having);
  const auto ref_having = run_ref(q_having);
  EXPECT_FALSE(fast_having.empty());
  EXPECT_EQ(fast_having, ref_having);

  // 2. Block-monotonic streaming run aggregation with bounded Top-K.
  const std::string q_topk =
      "SELECT orderkey, ROUND(SUM(qty), 2) AS s "
      "FROM lineitem_mono WHERE shipdate >= 9000 "
      "GROUP BY orderkey ORDER BY s DESC, orderkey ASC LIMIT 10";
  EXPECT_EQ(run_fast(q_topk), run_ref(q_topk));

  // 3. Grouped RPN ColDoubleArithExpr (`SUM(price * (1 - disc))`, `AVG(...)`).
  const std::string q_arith_grp =
      "SELECT suppkey, ROUND(SUM(price * (1.0 - disc)), 4) AS rev, "
      "ROUND(AVG(price * (1.0 - disc) * (1.0 + tax)), 4) AS avg_chg "
      "FROM lineitem_mono WHERE shipdate >= 9000 AND shipdate < 9100 "
      "GROUP BY suppkey ORDER BY rev DESC, suppkey ASC LIMIT 8";
  EXPECT_EQ(run_fast(q_arith_grp), run_ref(q_arith_grp));

  // 4. Scalar RPN ColDoubleArithExpr (`SUM(price * disc)`).
  const std::string q_arith_scalar =
      "SELECT ROUND(SUM(price * disc), 4) FROM lineitem_mono "
      "WHERE shipdate >= 9000 AND shipdate < 9100 AND qty < 80.0";
  EXPECT_EQ(run_fast(q_arith_scalar), run_ref(q_arith_scalar));

  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     ClickBenchRound2HeavyHittersMarkovConstAndNonEmptyTopK) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{2} << 20,
                      /*check_rss_pressure=*/false);

  // --------------------------------------------------------------------------
  // Part A: PAX `LSTableStore` CB-11 wide/multi-column dictionary marginal fold
  //   (`dict_exact_freq_filtered_count_sound`,
  //    `filtered_extremum_bound_unsound_bug`)
  // --------------------------------------------------------------------------
  const std::string pax_prefix = "tlcs_cbr2_pax_" + RandomString();
  std::unique_ptr<Database> pax_db = Database::Create(pax_prefix).MoveValue();
  Schema pax_schema(
      "hits_pax",
      {Column("adv", ValueType::kInt64), Column("res", ValueType::kInt64),
       Column("eday", ValueType::kDate), Column("url", ValueType::kVarChar)});
  {
    TransactionContext ctx = pax_db->BeginContext();
    ASSERT_EQ(pax_db->CreateTable(ctx, pax_schema).GetStatus(),
              Status::kSuccess);
    Table tbl = pax_db->GetTable(ctx, "hits_pax").MoveValue();
    // > 300 distinct `res` values so `wide_code_bytes = 2` dictionary is built,
    // plus NULLs to test exact NULL-skipping marginal `code_counts` folding!
    for (int64_t i = 0; i < 2000; ++i) {
      const int64_t adv = (i % 5 == 0) ? 0 : (1 + (i % 7));
      Value res_v = (i % 20 == 0) ? Value() : Value(1000 + (i % 400));
      Value eday_v = Value::DateFromDays(15900 + (i % 30));
      Value url_v = Value("https://site.test/p" + std::to_string(i % 50));
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(adv), std::move(res_v),
                                    std::move(eday_v), std::move(url_v)}))
              .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    // Give columnar pool headroom so PAX `LSTableStore` builds with wide dicts.
    budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{64} << 20,
                        /*check_rss_pressure=*/false);
    auto run_pax = [&](bool fallback, const std::string& sql) {
      TransactionContext ctx = pax_db->BeginReadOnlyContext();
      SqlEngine eng(*pax_db);
      eng.SetForceRelationalFallback(fallback);
      return RunSql(&eng, &ctx, sql);
    };
    // Q02: Filtered wide-dict `COUNT(*)` (`adv <> 0`).
    const std::string q02 = "SELECT COUNT(*) FROM hits_pax WHERE adv <> 0";
    EXPECT_EQ(run_pax(false, q02), run_pax(true, q02));
    // Q03: Unfiltered multi-column marginal scalar `SUM(adv), COUNT(*),
    // AVG(res)`.
    const std::string q03 =
        "SELECT SUM(adv), COUNT(*), ROUND(AVG(res), 4) FROM hits_pax";
    EXPECT_EQ(run_pax(false, q03), run_pax(true, q03));
    // Q07: Unfiltered `MIN(eday), MAX(eday)`.
    const std::string q07 = "SELECT MIN(eday), MAX(eday) FROM hits_pax";
    EXPECT_EQ(run_pax(false, q07), run_pax(true, q07));
    // Trap `filtered_extremum_bound_unsound_bug`: filtered `MIN(res), MAX(res)`
    // where `adv = 999` matches 0 rows MUST return `(NULL, NULL)`, and where
    // `adv = 0` restricts rows MUST NOT return unfiltered dictionary min/max!
    const std::string trap_filt_ext_empty =
        "SELECT MIN(res), MAX(res) FROM hits_pax WHERE adv = 999";
    const auto fe_empty = run_pax(false, trap_filt_ext_empty);
    ASSERT_EQ(fe_empty.size(), 1U);
    EXPECT_TRUE(fe_empty[0][0].IsNull());
    EXPECT_TRUE(fe_empty[0][1].IsNull());
    const std::string trap_filt_ext_sub =
        "SELECT MIN(res), MAX(res) FROM hits_pax WHERE adv = 3";
    EXPECT_EQ(run_pax(false, trap_filt_ext_sub),
              run_pax(true, trap_filt_ext_sub));
  }
  pax_db->DeleteAll();

  // --------------------------------------------------------------------------
  // Part B: Paged `.tlcs` CB-7, CB-8, CB-10, CB-12 + Semantic Traps
  // --------------------------------------------------------------------------
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{2} << 20,
                      /*check_rss_pressure=*/false);
  const std::string prefix = "tlcs_cbr2_" + RandomString();
  Schema schema("hits_r2", {Column("const_v", ValueType::kInt64),
                            Column("val", ValueType::kInt64),
                            Column("signed_v", ValueType::kInt64),
                            Column("phrase", ValueType::kVarChar),
                            Column("url", ValueType::kVarChar),
                            Column("title", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  page_id_t first_pid = 0;
  // 3 blocks (49,152 rows):
  // - Block 0: `phrase` is ALL `""` (empty string) except 2 rows `'zzz_tail'`;
  //   `const_v` = 42 in every row (`kConstInt` block!).
  // - Block 1: `phrase` mixes `""` and `'mmm_mid_' || ...`; `const_v` = 42.
  // - Block 2: `phrase` mixes `""` and `'aaa_best_01'..'aaa_best_05'`!
  //   Without CB-12 (`nonempty_min_prefix`), all 3 blocks tie at
  //   `min_prefix=""`! With CB-12 under `WHERE phrase <> '' ORDER BY phrase
  //   LIMIT 3`, Block 0 is ordered after Block 2 (`'aaa_best_01' < 'mmm_mid' <
  //   'zzz_tail'`) and pruned once Top-3 is filled from Block 2!
  constexpr int64_t kRows =
      (2 * 32768) + 1024;  // 3 blocks: [0..32767], [32768..65535], [65536..]
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "hits_r2").MoveValue();
    first_pid = tbl.FirstPageId();
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t blk = i / 32768;
      const int64_t off = i % 32768;
      const int64_t const_v = 42;  // uniform constant across blocks!
      const int64_t val = (i % 100) + 1;
      // Trap `having_sum_signed_unbounded_groups_bug`: negative values make
      // total table SUM negative while many groups still have positive SUM!
      const int64_t signed_v = (i % 2 == 0) ? 50 : -100;

      std::string phrase;
      if (blk == 0) {
        phrase = (off >= 32766) ? "zzz_tail" : "";
      } else if (blk == 1) {
        phrase = (off % 2 == 0) ? "" : ("mmm_mid_" + std::to_string(off % 20));
      } else {
        if (off < 5) {
          phrase = "aaa_best_0" + std::to_string(off + 1);
        } else {
          phrase =
              (off % 2 == 0) ? "" : ("nnn_other_" + std::to_string(off % 30));
        }
      }

      // High-cardinality `url`: 5 heavy hitters (`hh_0..hh_4`) + 3,500 rare
      // URLs so `TryRunQuotientBucketHeavyHittersTopK` has > 2,048 non-empty
      // buckets (`rest_max_bucket > 0` and `tau > rest_max_bucket`).
      std::string url;
      if (i % 4 == 0) {
        url = "https://heavy.example/hh_" + std::to_string(i % 5);
      } else {
        url = "https://rare.example/u_" + std::to_string(i % 3500);
      }
      std::string title = "PageTitle_" + std::to_string(i % 200);
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_,
                     Row({Value(const_v), Value(val), Value(signed_v),
                          Value(std::move(phrase)), Value(std::move(url)),
                          Value(std::move(title))}))
              .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "hits_r2"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_fast = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    return RunSql(&eng, &ctx, sql);
  };
  auto run_ref = [&](const std::string& sql) {
    const ScopedEnvVar guard("TINYLAMB_DISABLE_COLUMNAR_TLCS_AGG", "1");
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    eng.SetForceRelationalFallback(true);
    return RunSql(&eng, &ctx, sql);
  };

  // 1. CB-10 (`bounded_int64_sum_parallel_sound`,
  // `const_block_sum_fold_sound`):
  //    Unfiltered scalar `SUM(const_v), SUM(val), COUNT(*)` folds `kConstInt`
  //    blocks in O(1) metadata and runs bounded `SUM(val)` across workers!
  const std::string q_scalar_const =
      "SELECT SUM(const_v), SUM(val), COUNT(*) FROM hits_r2";
  const auto fast_const = run_fast(q_scalar_const);
  ASSERT_EQ(fast_const.size(), 1U);
  EXPECT_EQ(fast_const[0][0], Value(kRows * 42));
  EXPECT_EQ(fast_const, run_ref(q_scalar_const));

  // 2. CB-8 (`having_count_markov_bound_sound`,
  // `having_two_stage_late_agg_sound`):
  //    - Q29 shape: `HAVING COUNT(*) > 500` WITHOUT `LIMIT`, with deferred
  //      `MIN(title)` and `AVG(BYTE_LENGTH(url))` in `ORDER BY`!
  const std::string q29_nolimit =
      "SELECT url, AVG(BYTE_LENGTH(url)) AS l, COUNT(*) AS c, MIN(title) "
      "FROM hits_r2 GROUP BY url HAVING COUNT(*) > 500 ORDER BY l DESC, url "
      "ASC";
  const auto fast_q29 = run_fast(q29_nolimit);
  EXPECT_EQ(fast_q29.size(), 5U);
  EXPECT_EQ(fast_q29, run_ref(q29_nolimit));

  //    - Q28 shape: `HAVING COUNT(*) > 500 ORDER BY l DESC LIMIT 3` (`ORDER BY`
  //      references deferred `AVG(BYTE_LENGTH(title))`).
  const std::string q28_shape =
      "SELECT url, AVG(BYTE_LENGTH(title)) AS l, COUNT(*) AS c, MIN(phrase) "
      "FROM hits_r2 GROUP BY url HAVING COUNT(*) > 500 "
      "ORDER BY l DESC, url ASC LIMIT 3";
  EXPECT_EQ(run_fast(q28_shape), run_ref(q28_shape));

  //    - Trap `having_sum_signed_unbounded_groups_bug`: `HAVING SUM(signed_v) >
  //    10`
  //      on signed values MUST NOT apply Markov cardinality pruning!
  const std::string trap_signed_having =
      "SELECT url, SUM(signed_v) AS s, MIN(title) FROM hits_r2 "
      "GROUP BY url HAVING SUM(signed_v) > 10 ORDER BY s DESC, url ASC LIMIT 5";
  EXPECT_EQ(run_fast(trap_signed_having), run_ref(trap_signed_having));

  // 3. CB-12 (`bottom_exclusion_tightens_min_bound_sound`):
  //    Warm `VarcharBlockBound` cache, then verify `WHERE phrase <> '' ORDER BY
  //    phrase ASC LIMIT 3` visits Block 2 first (`aaa_best_01..03`) and prunes
  //    Block 0 (`zzz_tail`) and Block 1 (`mmm_mid_*`) without decoding them!
  const std::string q26_shape =
      "SELECT phrase FROM hits_r2 WHERE phrase <> '' "
      "ORDER BY phrase ASC NULLS LAST LIMIT 3";
  (void)run_fast(q26_shape);
  std::atomic<size_t> one_outstanding{1};
  uint64_t q26_decodes = 0;
  std::vector<Row> fast_q26;
  {
    ScopedQueryParallelismBudget single_worker(&one_outstanding,
                                               /*cpu_slots=*/1);
    TlcsFile::ResetDecodeCallsForTest();
    fast_q26 = run_fast(q26_shape);
    q26_decodes = TlcsFile::DecodeCallsForTest();
  }
  ASSERT_EQ(fast_q26.size(), 3U);
  EXPECT_EQ(fast_q26[0][0].AsStringView(), "aaa_best_01");
  EXPECT_EQ(fast_q26[1][0].AsStringView(), "aaa_best_02");
  EXPECT_EQ(fast_q26[2][0].AsStringView(), "aaa_best_03");
  // Exactly 2 decodes on Block 2 (1 Stage-1b scan + 1 late-materialization
  // fetch), with 0 decodes on pruned Block 0 and Block 1 (vs 4 without CB-12).
  EXPECT_EQ(q26_decodes, 2U)
      << "CB-12 nonempty_min_prefix should prune blocks 0 and 1!";

  //    - Trap `interior_exclusion_min_bound_unsound_bug`: excluding a
  //    non-bottom
  //      string (`WHERE phrase <> 'mmm_mid_0'`) MUST still include `""` rows!
  const std::string trap_interior =
      "SELECT phrase FROM hits_r2 WHERE phrase <> 'mmm_mid_0' "
      "ORDER BY phrase ASC NULLS LAST LIMIT 3";
  const auto fast_interior = run_fast(trap_interior);
  ASSERT_EQ(fast_interior.size(), 3U);
  EXPECT_EQ(fast_interior[0][0].AsStringView(), "");

  // 4. CB-7 (`quotient_bucket_topk_pruning_sound` + Trap
  //    `quotient_bucket_asc_order_pruning_bug`):
  //    Invoke `TryRunPartitionedColumnarTlcsAggregate` with 129 candidate block
  //    entries (43x `{0, 1, 2}`) to exercise the `>= 128`-block quotient
  //    heavy-hitter sketch (`> 2,048` non-empty buckets, `tau >
  //    rest_max_bucket`) and verify `ORDER BY COUNT(*) ASC` declines
  //    heavy-hitter pruning!
  const std::string tlcs_path =
      prefix + ".db.tlcs." + std::to_string(first_pid);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TlcsFile>, tlcs,
                        TlcsFile::Open(tlcs_path, schema));
  ASSERT_GE(tlcs->BlockCount(), 3U);
  std::vector<uint32_t> blocks_129;
  blocks_129.reserve(129);
  for (size_t rep = 0; rep < 43; ++rep) {
    blocks_129.push_back(0);
    blocks_129.push_back(1);
    blocks_129.push_back(2);
  }
  const Expression count_star = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("*"), false);
  const std::vector<ColGroupKeySpec> keys = {
      MakeKeySpec(ColKeyKind::kColVarChar, 4, "url")};
  const std::vector<ColAggSpec> aggs = {MakeAggSpec(
      &count_star->AsAggregateExpression(), ColAggKind::kCountStar, 0)};
  const std::vector<OutputSlotBinding> emits = {
      MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
      MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0)};

  // 4a. `ORDER BY c DESC, url ASC LIMIT 5` -> exact top-5 heavy hitters
  // (`hh_0..4`).
  {
    SelectStatement stmt;
    stmt.SetSelectList({NamedExpression("url", ColumnValueExp("url")),
                        NamedExpression("c", count_star)});
    stmt.SetLimit(5);
    const std::vector<ColumnarOrderBinding> orders_desc = {
        {MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0),
         SortKeyOrder(/*ascending=*/false, /*nulls_first=*/false,
                      Collation::kNone)},
        {MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
         SortKeyOrder(/*ascending=*/true, /*nulls_first=*/false,
                      Collation::kNone)}};
    PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = ColumnarPredicateSet{},
        .candidate_blocks = blocks_129,
        .key_specs = keys,
        .agg_specs = aggs,
        .positional_having = {},
        .emit_bindings = emits,
        .order_bindings = orders_desc,
        .runtime = nullptr,
        .publish_lstable_marker = false,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now(),
        .dir_ms = 0.0,
        .any_scalar_distinct = false};
    ScopedQueryParallelismBudget single_worker(&one_outstanding, 1);
    TlcsFile::ResetDecodeCallsForTest();
    ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, res_desc,
                          TryRunPartitionedColumnarTlcsAggregate(req));
    if (!res_desc.has_value()) {
      ADD_FAILURE() << "expected optional value";
      return;
    }
    EXPECT_EQ(TlcsFile::DecodeCallsForTest(), 8U + blocks_129.size());
    ASSERT_EQ(res_desc->rows.size(),
              5U);  // NOLINT(bugprone-unchecked-optional-access)
    for (size_t r = 0; r < 5; ++r) {
      EXPECT_TRUE(
          res_desc->rows[r][0]
              .AsStringView()
              .starts_with(  // NOLINT(bugprone-unchecked-optional-access)
                  "https://heavy.example/hh_"))
          << "Unexpected winner: "
          << res_desc->rows[r][0]
                 .AsStringView();  // NOLINT(bugprone-unchecked-optional-access)
      EXPECT_GT(res_desc->rows[r][1].AsInt64(),
                43 * 2000);  // NOLINT(bugprone-unchecked-optional-access)
    }

    // Read two projected streams on the multi-key replay path. The second
    // key is constant across all rows, so the groups and counts stay exact.
    const std::vector<ColGroupKeySpec> multi_key = {
        keys[0], MakeKeySpec(ColKeyKind::kColInt64, 0, "const_v")};
    PartitionedColumnarAggRequest compound{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = ColumnarPredicateSet{},
        .candidate_blocks = blocks_129,
        .key_specs = multi_key,
        .agg_specs = aggs,
        .positional_having = {},
        .emit_bindings = emits,
        .order_bindings = orders_desc,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now()};
    ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, res_compound,
                          TryRunPartitionedColumnarTlcsAggregate(compound));
    if (!res_compound || !res_desc) {
      ADD_FAILURE() << "expected both aggregate results";
      return;
    }
    EXPECT_EQ(res_compound->rows, res_desc->rows);
  }

  // 4b. Trap `quotient_bucket_asc_order_pruning_bug`: `ORDER BY c ASC, url ASC
  //     LIMIT 5` MUST return the rare `u_*` groups, never heavy hitters!
  {
    SelectStatement stmt;
    stmt.SetSelectList({NamedExpression("url", ColumnValueExp("url")),
                        NamedExpression("c", count_star)});
    stmt.SetLimit(5);
    const std::vector<ColumnarOrderBinding> orders_asc = {
        {MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0),
         SortKeyOrder(/*ascending=*/true, /*nulls_first=*/true,
                      Collation::kNone)},
        {MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
         SortKeyOrder(/*ascending=*/true, /*nulls_first=*/true,
                      Collation::kNone)}};
    PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = ColumnarPredicateSet{},
        .candidate_blocks = blocks_129,
        .key_specs = keys,
        .agg_specs = aggs,
        .positional_having = {},
        .emit_bindings = emits,
        .order_bindings = orders_asc,
        .runtime = nullptr,
        .publish_lstable_marker = false,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now(),
        .dir_ms = 0.0,
        .any_scalar_distinct = false};
    ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, res_asc,
                          TryRunPartitionedColumnarTlcsAggregate(req));
    if (!res_asc.has_value()) {
      ADD_FAILURE() << "expected optional value";
      return;
    }
    ASSERT_EQ(res_asc->rows.size(),
              5U);  // NOLINT(bugprone-unchecked-optional-access)
    for (size_t r = 0; r < 5; ++r) {
      EXPECT_TRUE(
          res_asc->rows[r][0]
              .AsStringView()
              .starts_with(  // NOLINT(bugprone-unchecked-optional-access)
                  "https://rare.example/u_"))
          << "ASC order pruned rare group: "
          << res_asc->rows[r][0]
                 .AsStringView();  // NOLINT(bugprone-unchecked-optional-access)
      EXPECT_LT(res_asc->rows[r][1].AsInt64(),
                43 * 50);  // NOLINT(bugprone-unchecked-optional-access)
    }
  }

  // 4c. Make the sample see only "" and "zzz_tail". Its second group
  // cannot beat the unseen mmm_mid_* groups. Replaying the original sketch
  // must produce the exact count and use the secondary order at the tie.
  {
    SelectStatement stmt;
    stmt.SetSelectList({NamedExpression("phrase", ColumnValueExp("phrase")),
                        NamedExpression("c", count_star)});
    stmt.SetLimit(1);
    stmt.SetOffset(1);
    const std::vector<ColumnarOrderBinding> order = {
        {MakeSlotBinding(OutputSlotBinding::Kind::kAgg, 0),
         SortKeyOrder(false, false, Collation::kNone)},
        {MakeSlotBinding(OutputSlotBinding::Kind::kKey, 0),
         SortKeyOrder(true, false, Collation::kNone)}};
    const std::vector<ColGroupKeySpec> phrase_key = {
        MakeKeySpec(ColKeyKind::kColVarChar, 3, "phrase")};
    std::vector<uint32_t> blocks(128, 1);
    for (size_t i = 0; i < blocks.size(); i += 16) {
      blocks[i] = 0;
    }
    PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = schema,
        .table_schema = schema,
        .preds = ColumnarPredicateSet{},
        .candidate_blocks = blocks,
        .key_specs = phrase_key,
        .agg_specs = aggs,
        .positional_having = {},
        .emit_bindings = emits,
        .order_bindings = order,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now()};
    ScopedQueryParallelismBudget single_worker(&one_outstanding, 1);
    TlcsFile::ResetDecodeCallsForTest();
    ASSIGN_OR_ASSERT_FAIL(std::optional<Relation>, result,
                          TryRunPartitionedColumnarTlcsAggregate(req));
    if (!result) {
      ADD_FAILURE() << "expected aggregate result";
      return;
    }
    // The partitioned stage hands the first OFFSET + LIMIT rows to its caller.
    ASSERT_EQ(result->rows.size(), 2U);
    EXPECT_EQ(result->rows[1][0].AsStringView(), "mmm_mid_1");
    EXPECT_EQ(result->rows[1][1].AsInt64(), 120 * 1639);
    EXPECT_EQ(TlcsFile::DecodeCallsForTest(), 8U + (2 * blocks.size()));
  }

  tlcs.reset();
  db->DeleteAll();
}

// Regression for two TPC-H-on-TLCS bugs found while moving TPC-H onto
// `--load-compact` fixtures (olap_strategy P0):
//  * Q21: the pair-sharded partitioned COUNT(DISTINCT) stored its final count
//    in `RuntimeAggState::count`, but FinishAggState read `distinct_ints`, so
//    every `HAVING COUNT(DISTINCT ...)` group compared against 0.
//  * Q13: persistent (mmap-resident) `.tlcs` stores expose columns only through
//    zero-copy views; scan and aggregate code that read the owned vectors
//    (`varchar_bytes`, `varchar_ends`, `int_cells`, `nulls`) saw empty spans
//    and crashed or mis-sized buffers.
// The same SQL must answer identically on the row store and after compaction.
TEST(ColumnarTlcsFastPathTest, TpchShapesMatchRowStoreAfterCompaction) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  // Roomy columnar pool: the store stays resident (persistent mmap views).
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{256} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_tpch_shapes_" + RandomString();
  Schema schema(
      "li",
      {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
       Column("late", ValueType::kInt64), Column("c", ValueType::kVarChar)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kLinesPerOrder = 4;
  constexpr int64_t kOrders = 12000;
  constexpr int64_t kRows = kOrders * kLinesPerOrder;  // several TLCS blocks
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "li").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t k = i / kLinesPerOrder;
      // Orders with k % 3 == 0 use a single supplier; the rest use a distinct
      // supplier per line.
      const int64_t s = (k % 3 == 0) ? (k % 7) : (k * 10) + (i % 4);
      // Late lines only on the first line of even orders.
      const int64_t late = (k % 2 == 0 && i % kLinesPerOrder == 0) ? 1 : 0;
      std::string c = (i % 5 == 0) ? "foo unusual bar packages baz"
                                   : "plain comment " + std::to_string(i);
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(k), Value(s), Value(late),
                                            Value(std::move(c))}))
                      .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  struct Case {
    std::string sql;
    int64_t expected;
  };
  constexpr int64_t kSingleSupplierOrders = (kOrders + 2) / 3;
  constexpr int64_t kUnusualRows = (kRows + 4) / 5;
  const std::vector<Case> cases = {
      // Q21 `multi` shape.
      {"SELECT COUNT(*) FROM (SELECT k FROM li GROUP BY k "
       "HAVING COUNT(DISTINCT s) > 1) m",
       kOrders - kSingleSupplierOrders},
      // Q21 `only_late` shape (filtered input, `= 1`).
      {"SELECT COUNT(*) FROM (SELECT k FROM li WHERE late = 1 GROUP BY k "
       "HAVING COUNT(DISTINCT s) = 1) m",
       (kOrders + 1) / 2},
      // The distinct count itself must survive as an output column.
      {"SELECT SUM(d) FROM (SELECT k, COUNT(DISTINCT s) AS d FROM li "
       "GROUP BY k) m",
       kSingleSupplierOrders +
           ((kOrders - kSingleSupplierOrders) * kLinesPerOrder)},
      // Q13 shape: multi-wildcard NOT LIKE over a VARCHAR column.
      {"SELECT COUNT(*) FROM li WHERE c NOT LIKE '%unusual%packages%'",
       kRows - kUnusualRows},
      {"SELECT COUNT(*) FROM (SELECT k, COUNT(*) AS n FROM li "
       "WHERE c NOT LIKE '%unusual%packages%' GROUP BY k) m",
       kOrders},
      // VARCHAR grouping and byte lengths read straight from the views.
      {"SELECT COUNT(*) FROM (SELECT c FROM li GROUP BY c) m",
       (kRows - kUnusualRows) + 1},
  };

  auto run_all = [&]() {
    std::vector<std::vector<Row>> out;
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    out.reserve(cases.size());
    for (const Case& c : cases) {
      out.push_back(RunSql(&eng, &ctx, c.sql));
    }
    return out;
  };

  const std::vector<std::vector<Row>> row_store = run_all();
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "li"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  // Twice: the second run exercises cached TLCS stores and markers.
  for (int round = 0; round < 2; ++round) {
    const std::vector<std::vector<Row>> tlcs = run_all();
    for (size_t i = 0; i < cases.size(); ++i) {
      ASSERT_EQ(row_store[i].size(), 1U) << cases[i].sql;
      ASSERT_EQ(tlcs[i].size(), 1U)
          << "round " << round << ": " << cases[i].sql;
      EXPECT_EQ(row_store[i][0][0].AsInt64(), cases[i].expected)
          << "row store: " << cases[i].sql;
      EXPECT_EQ(tlcs[i][0][0].AsInt64(), cases[i].expected)
          << "tlcs round " << round << ": " << cases[i].sql;
    }
  }

  db->DeleteAll();
}

// The block-monotonic run aggregation now also folds COUNT(DISTINCT int)
// (TPC-H Q21's `GROUP BY l_orderkey HAVING COUNT(DISTINCT l_suppkey)`).
// Groups of 1..5 rows on a key sorted across >= 4 TLCS blocks put some groups
// across block boundaries, where per-block partial sets must merge; run-to-run
// reuse of the distinct set must not leak values between groups.
TEST(ColumnarTlcsFastPathTest, MonotonicRunCountDistinctMatchesRowStore) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  // Small columnar pool: paged TLCS mode, where the run aggregation lives.
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{2} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_mono_distinct_" + RandomString();
  Schema schema("li",
                {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
                 Column("late", ValueType::kInt64)});
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  constexpr int64_t kOrders = 60000;  // ~180k rows: >= 4 TLCS blocks
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "li").MoveValue();
    for (int64_t k = 0; k < kOrders; ++k) {
      const int64_t lines = 1 + (k % 5);
      for (int64_t line = 0; line < lines; ++line) {
        // k % 3 == 0: one supplier repeated; otherwise one per line, with a
        // repeat on the last line of every 4th order.
        int64_t s = (k % 3 == 0) ? (k % 7) : (k * 10) + line;
        if (k % 4 == 1 && line == lines - 1 && line > 0) {
          s = (k * 10);
        }
        const Value late = (line == 0 && k % 2 == 0) ? Value(int64_t{1})
                           : (k % 11 == 0)           ? Value()
                                                     : Value(int64_t{0});
        ASSERT_TRUE(
            tbl.Insert(ctx.txn_, Row({Value(k), Value(s), late})).HasValue());
      }
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  const std::vector<std::string> queries = {
      "SELECT COUNT(*) FROM (SELECT k FROM li GROUP BY k "
      "HAVING COUNT(DISTINCT s) > 1) m",
      "SELECT COUNT(*) FROM (SELECT k FROM li WHERE late = 1 GROUP BY k "
      "HAVING COUNT(DISTINCT s) = 1) m",
      "SELECT SUM(d), COUNT(*) FROM (SELECT k, COUNT(DISTINCT s) AS d FROM li "
      "GROUP BY k HAVING COUNT(*) >= 1) m",
      "SELECT SUM(d * k) FROM (SELECT k, COUNT(DISTINCT s) AS d FROM li "
      "WHERE late IS NOT NULL GROUP BY k HAVING COUNT(DISTINCT s) >= 2) m",
  };
  auto run_all = [&]() {
    std::vector<std::vector<std::string>> out;
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    for (const std::string& q : queries) {
      std::vector<std::string> rows;
      for (const Row& r : RunSql(&eng, &ctx, q)) {
        rows.push_back(r.ToString());
      }
      out.push_back(std::move(rows));
    }
    return out;
  };
  const auto row_store = run_all();
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "li"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  for (int round = 0; round < 2; ++round) {
    const auto tlcs = run_all();
    for (size_t i = 0; i < queries.size(); ++i) {
      ASSERT_EQ(row_store[i].size(), 1U) << queries[i];
      EXPECT_EQ(tlcs[i], row_store[i])
          << "round " << round << ": " << queries[i];
    }
  }
  // Brute-force expectation for the first query, mirroring the generator.
  int64_t multi = 0;
  for (int64_t k = 0; k < kOrders; ++k) {
    const int64_t lines = 1 + (k % 5);
    std::vector<int64_t> seen;
    for (int64_t line = 0; line < lines; ++line) {
      int64_t s = (k % 3 == 0) ? (k % 7) : (k * 10) + line;
      if (k % 4 == 1 && line == lines - 1 && line > 0) {
        s = (k * 10);
      }
      if (std::find(seen.begin(), seen.end(), s) == seen.end()) {
        seen.push_back(s);
      }
    }
    if (seen.size() > 1) {
      ++multi;
    }
  }
  EXPECT_EQ(row_store[0][0], Row({Value(multi)}).ToString());

  db->DeleteAll();
}

// Lean proofs:
//   lean/TinylambOpt/ResearchProofs/AnalyticalOperators/FrequencyBoundsAndOrderedFetch.lean
//     (FrontCodedContains_sound, OrderedCodeMin_sound, OwnerDistinct_sound)
//   lean/TinylambOpt/ResearchProofs/AnalyticalOperators/DictionarySlicesAndExtrema.lean
//     (sound_DominatedColumn)
TEST(ColumnarTlcsFastPathTest,
     FrontCodedDictContainsAndOrderedCodeMinMatchRowStore) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  const std::string prefix = "tlcs_hits_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  Schema schema("hits", {Column("SearchPhrase", ValueType::kVarChar),
                         Column("URL", ValueType::kVarChar),
                         Column("UserID", ValueType::kInt64)});
  const std::vector<std::string> urls = {
      "http://example.com/a/1",       "http://example.com/a/2",
      "http://example.com/goo/1",     "http://example.com/google/1",
      "http://example.com/google/2",  "http://example.com/google/3",
      "http://google.com/search?q=a", "http://google.com/search?q=b",
      "http://news.org/story",        "http://z.org/goo",
      "http://z.org/google",
  };
  const std::vector<std::string> phrases = {
      "", "alpha", "beta", "gamma", "delta", "epsilon", "zeta",
  };
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "hits").MoveValue();
    for (int64_t i = 0; i < 6000; ++i) {
      Value ph = (i % 41 == 0)
                     ? Value()
                     : Value(std::string(
                           phrases[static_cast<size_t>(i % phrases.size())]));
      Value url =
          (i % 37 == 0)
              ? Value()
              : Value(std::string(urls[static_cast<size_t>(i % urls.size())]));
      Value uid = (i % 29 == 0) ? Value() : Value((i * 13) % 500);
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row(std::vector<Value>{ph, url, uid}))
                      .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  SqlEngine engine(*db);
  const std::vector<std::string> queries = {
      "SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'",
      "SELECT SearchPhrase, MIN(URL), COUNT(*) AS c "
      "FROM hits WHERE URL LIKE '%google%' AND SearchPhrase <> '' "
      "GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase ASC LIMIT 5",
      "SELECT SearchPhrase, MIN(URL), COUNT(DISTINCT UserID), COUNT(*) AS c "
      "FROM hits WHERE URL LIKE '%google%' AND SearchPhrase <> '' "
      "GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase ASC LIMIT 5",
      "SELECT MIN(UserID), MAX(UserID) FROM hits",
  };
  auto run_all = [&]() {
    std::vector<std::vector<std::string>> out;
    TransactionContext ctx = db->BeginReadOnlyContext();
    for (const std::string& sql : queries) {
      StatusOr<Executor> prep = engine.Prepare(ctx, sql);
      EXPECT_TRUE(prep.HasValue()) << sql << ": " << prep.GetStatus();
      std::vector<std::string> rows;
      Row r;
      while (prep.HasValue() && prep.Value()->Next(&r, nullptr)) {
        rows.push_back(r.ToString());
      }
      out.push_back(std::move(rows));
    }
    return out;
  };
  const auto row_store = run_all();
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "hits"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  const auto tlcs = run_all();
  for (size_t i = 0; i < queries.size(); ++i) {
    EXPECT_EQ(tlcs[i], row_store[i]) << queries[i];
  }
  db->DeleteAll();
}

// Lean proofs:
//   lean/TinylambOpt/ResearchProofs/StorageExecution/DerivedZonesA.lean
//     (Product, SaturatingLoss, Distance, BucketSum: SoundInterval, SkipRange)
//   lean/TinylambOpt/ResearchProofs/StorageExecution/BagKernelsA.lean
//     (DictionaryAliases.DistinctOutput, DictionaryAliases.FilteredMoment)
TEST(ColumnarTlcsFastPathTest,
     DerivedZonesAndBagKernelsMatchRowStoreAfterCompaction) {
  const std::string db_name = "tlcs_se_derived_bag_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext ctx = db->BeginContext();
    Schema schema(
        "metrics",
        {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
         Column("x", ValueType::kDouble), Column("y", ValueType::kDouble),
         Column("grp", ValueType::kVarChar),
         Column("tag", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, schema));
    const std::vector<std::string> tags = {"alpha", "beta", "gamma_long",
                                           "delta_very_long"};
    for (int64_t i = 0; i < 600; ++i) {
      const int64_t a = (i < 300) ? (i - 150) : (1000 + i);
      const int64_t b = (i < 300) ? ((i % 17) - 8) : (20 + (i % 11));
      const Value av = (i % 41 == 0) ? Value() : Value(a);
      const Value bv = (i % 53 == 0) ? Value() : Value(b);
      const Value xv =
          (i % 47 == 0) ? Value() : Value(static_cast<double>(a) * 0.5);
      const Value yv =
          (i % 59 == 0) ? Value() : Value(static_cast<double>(b) * 0.25);
      const Value tagv =
          (i % 29 == 0) ? Value()
                        : Value(std::string(tags[static_cast<size_t>(i) % 4]));
      Row r({av, bv, xv, yv, Value("g" + std::to_string(i % 7)), tagv});
      ASSERT_TRUE(tbl.Insert(ctx.txn_, r).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  SqlEngine engine(*db);
  const std::vector<std::string> queries = {
      // 2-column direct comparison block pruning.
      "SELECT COUNT(*), SUM(a) FROM metrics WHERE a < b",
      "SELECT COUNT(*) FROM metrics WHERE x >= y",
      // DerivedZones INT64: Product, BucketSum, SaturatingLoss, Distance.
      "SELECT COUNT(*), SUM(a) FROM metrics WHERE a * b > 30000",
      "SELECT COUNT(*), SUM(a) FROM metrics WHERE a + b < -100",
      "SELECT COUNT(*), SUM(a) FROM metrics WHERE a - b >= 1400",
      "SELECT COUNT(*), SUM(a) FROM metrics WHERE ABS(a - b) <= 10",
      // DerivedZones DOUBLE: Product, Distance.
      "SELECT COUNT(*) FROM metrics WHERE x * y > 4000.0",
      "SELECT COUNT(*) FROM metrics WHERE ABS(x - y) < 5.0",
      // BagKernels: dictionary-encoded late COUNT(DISTINCT) + BYTE_LENGTH.
      "SELECT grp, COUNT(DISTINCT tag), SUM(BYTE_LENGTH(tag)), COUNT(*) AS c "
      "FROM metrics GROUP BY grp ORDER BY c DESC, grp ASC LIMIT 4",
  };
  auto run_all = [&]() {
    std::vector<std::vector<std::string>> out;
    TransactionContext ctx = db->BeginReadOnlyContext();
    for (const std::string& sql : queries) {
      StatusOr<Executor> prep = engine.Prepare(ctx, sql);
      EXPECT_TRUE(prep.HasValue()) << sql << ": " << prep.GetStatus();
      std::vector<std::string> rows;
      Row r;
      while (prep.HasValue() && prep.Value()->Next(&r, nullptr)) {
        rows.push_back(r.ToString());
      }
      out.push_back(std::move(rows));
    }
    return out;
  };
  const auto row_store = run_all();
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "metrics"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  const auto tlcs = run_all();
  for (size_t i = 0; i < queries.size(); ++i) {
    EXPECT_EQ(tlcs[i], row_store[i]) << queries[i];
  }
  db->DeleteAll();
}

// Lean proofs:
//   lean/TinylambOpt/ResearchProofs/StorageExecution/PostingJoinsA.lean
//     (Following.OffsetCount, Following.IntegralSum,
//     Following.LeftMultiplicity)
//   lean/TinylambOpt/ResearchProofs/StorageExecution/DerivedZonesA.lean
//     (Product.DominatedTop, BucketSum.TakeAll)
//   lean/TinylambOpt/ResearchProofs/StorageExecution/OrderedFootersA.lean
//     (MonotoneBreaks.SortingCertificate)
TEST(ColumnarTlcsFastPathTest, PostingBandJoinIntegralSumAndDoubleTopKPruning) {
  const std::string db_name = "tlcs_se_posting_topk_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext ctx = db->BeginContext();
    Schema ls("lhs",
              {Column("k", ValueType::kInt64), Column("w", ValueType::kInt64),
               Column("d", ValueType::kDouble)});
    Schema rs("rhs",
              {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
               Column("p", ValueType::kDouble)});
    ASSIGN_OR_ASSERT_FAIL(Table, lt, db->CreateTable(ctx, ls));
    ASSIGN_OR_ASSERT_FAIL(Table, rt, db->CreateTable(ctx, rs));
    for (int64_t i = 0; i < 80; ++i) {
      const Value lk = (i % 13 == 0) ? Value() : Value((i * 3) - 20);
      const Value lw = (i % 11 == 0) ? Value() : Value(i * 10);
      const Value ld =
          (i % 17 == 0) ? Value() : Value(static_cast<double>(i - 40) * 1.25);
      ASSERT_TRUE(lt.Insert(ctx.txn_, Row({lk, lw, ld})).HasValue());
    }
    for (int64_t i = 0; i < 120; ++i) {
      const Value rk = (i % 19 == 0) ? Value() : Value(((i % 60) * 2) - 10);
      const Value rv = (i % 7 == 0) ? Value() : Value(i + 1);
      const Value rp =
          (i % 9 == 0) ? Value() : Value(static_cast<double>(i) * 0.5);
      ASSERT_TRUE(rt.Insert(ctx.txn_, Row({rk, rv, rp})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  SqlEngine engine(*db);
  auto run_sql = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginReadOnlyContext();
    StatusOr<Executor> prep = engine.Prepare(ctx, sql);
    EXPECT_TRUE(prep.HasValue()) << sql << ": " << prep.GetStatus();
    std::vector<std::string> rows;
    Row r;
    while (prep.HasValue() && prep.Value()->Next(&r, nullptr)) {
      rows.push_back(r.ToString());
    }
    return rows;
  };

  // Compare PostingJoins fast path (no WHERE) against general join (WHERE 1=1).
  const std::vector<std::pair<std::string, std::string>> band_pairs = {
      {"SELECT COUNT(*), COUNT(r.v), SUM(r.v), SUM(l.w), SUM(r.p) "
       "FROM lhs l JOIN rhs r ON r.k > l.k AND r.k <= l.k + 5",
       "SELECT COUNT(*), COUNT(r.v), SUM(r.v), SUM(l.w), SUM(r.p) "
       "FROM lhs l JOIN rhs r ON r.k > l.k AND r.k <= l.k + 5 WHERE 1 = 1"},
      {"SELECT COUNT(*), COUNT(r.v), SUM(r.v), COUNT(l.w), SUM(l.w) "
       "FROM lhs l LEFT JOIN rhs r ON r.k >= l.k - 2 AND r.k <= l.k + 4",
       "SELECT COUNT(*), COUNT(r.v), SUM(r.v), COUNT(l.w), SUM(l.w) "
       "FROM lhs l LEFT JOIN rhs r ON r.k >= l.k - 2 AND r.k <= l.k + 4 "
       "WHERE 1 = 1"},
      {"SELECT COUNT(*), SUM(r.v) FROM lhs l JOIN rhs r ON l.k < r.k",
       "SELECT COUNT(*), SUM(r.v) FROM lhs l JOIN rhs r ON l.k < r.k "
       "WHERE 1 = 1"},
  };
  for (const auto& [fast_sql, ref_sql] : band_pairs) {
    EXPECT_EQ(run_sql(fast_sql), run_sql(ref_sql)) << fast_sql;
  }

  // DOUBLE Top-K block pruning + DerivedZones.TakeAll parity after compaction.
  const std::vector<std::string> tlcs_queries = {
      "SELECT d, k FROM lhs ORDER BY d ASC LIMIT 5",
      "SELECT d, k FROM lhs ORDER BY d DESC LIMIT 5",
      "SELECT COUNT(*), SUM(k) FROM lhs WHERE k + w > -100000",
  };
  std::vector<std::vector<std::string>> row_store;
  row_store.reserve(tlcs_queries.size());
  for (const std::string& q : tlcs_queries) {
    row_store.push_back(run_sql(q));
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "lhs"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  for (size_t i = 0; i < tlcs_queries.size(); ++i) {
    EXPECT_EQ(run_sql(tlcs_queries[i]), row_store[i]) << tlcs_queries[i];
  }
  db->DeleteAll();
}

// Lean proofs:
//   lean/TinylambOpt/ResearchProofs/StorageExecution/PostingJoinsA.lean
//     (Annulus.TwoSlices, Annulus.OffsetCount, Annulus.IntegralSum,
//      Annulus.LeftMultiplicity)
//   lean/TinylambOpt/ResearchProofs/StorageExecution/DerivedZonesA.lean
//     (Distance.BandInverse, FloorRatio.SoundInterval, FloorRatio.SkipRange,
//      FloorRatio.TakeAll)
//   lean/TinylambOpt/ResearchProofs/StorageExecution/DerivedZonesB.lean
//     (BitwiseXor.SoundInterval, BitwiseXor.SkipRange, BitwiseXor.TakeAll)
TEST(ColumnarTlcsFastPathTest,
     AnnulusPostingJoinAndFloorDivBitXorDerivedZones) {
  const std::string db_name = "tlcs_se_annulus_xor_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext ctx = db->BeginContext();
    Schema ls("lhs",
              {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
               Column("b", ValueType::kInt64)});
    Schema rs("rhs",
              {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, lt, db->CreateTable(ctx, ls));
    ASSIGN_OR_ASSERT_FAIL(Table, rt, db->CreateTable(ctx, rs));
    for (int64_t i = 0; i < 100; ++i) {
      const Value lk = (i % 13 == 0) ? Value() : Value((i * 2) - 40);
      // Non-negative a and strictly positive b so FloorRatio & BitwiseXor fire.
      const Value la = (i % 17 == 0) ? Value() : Value(8 + (i % 4));
      const Value lb = (i % 19 == 0) ? Value() : Value(4 + (i % 4));
      ASSERT_TRUE(lt.Insert(ctx.txn_, Row({lk, la, lb})).HasValue());
    }
    for (int64_t i = 0; i < 120; ++i) {
      const Value rk = (i % 11 == 0) ? Value() : Value((i * 2) - 50);
      const Value rv = (i % 7 == 0) ? Value() : Value(i + 1);
      ASSERT_TRUE(rt.Insert(ctx.txn_, Row({rk, rv})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  SqlEngine engine(*db);
  auto run_sql = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginReadOnlyContext();
    StatusOr<Executor> prep = engine.Prepare(ctx, sql);
    EXPECT_TRUE(prep.HasValue()) << sql << ": " << prep.GetStatus();
    std::vector<std::string> rows;
    Row r;
    while (prep.HasValue() && prep.Value()->Next(&r, nullptr)) {
      rows.push_back(r.ToString());
    }
    return rows;
  };

  // Wave 9: Distance (`ABS(r.k - l.k) <= 6`) and Annulus (`> 2 AND <= 8`),
  // INNER and LEFT JOIN, compared against general join (`WHERE 1 = 1`).
  const std::vector<std::pair<std::string, std::string>> annulus_pairs = {
      {"SELECT COUNT(*), COUNT(r.v), SUM(r.v), SUM(l.a) "
       "FROM lhs l JOIN rhs r ON ABS(r.k - l.k) <= 6",
       "SELECT COUNT(*), COUNT(r.v), SUM(r.v), SUM(l.a) "
       "FROM lhs l JOIN rhs r ON ABS(r.k - l.k) <= 6 WHERE 1 = 1"},
      {"SELECT COUNT(*), COUNT(r.v), SUM(r.v), SUM(l.a) "
       "FROM lhs l JOIN rhs r ON ABS(r.k - l.k) > 2 AND ABS(r.k - l.k) <= 8",
       "SELECT COUNT(*), COUNT(r.v), SUM(r.v), SUM(l.a) "
       "FROM lhs l JOIN rhs r ON ABS(r.k - l.k) > 2 AND ABS(r.k - l.k) <= 8 "
       "WHERE 1 = 1"},
      {"SELECT COUNT(*), COUNT(r.v), SUM(r.v), COUNT(l.a), SUM(l.a) "
       "FROM lhs l LEFT JOIN rhs r "
       "ON ABS(l.k - r.k) >= 3 AND ABS(l.k - r.k) < 10",
       "SELECT COUNT(*), COUNT(r.v), SUM(r.v), COUNT(l.a), SUM(l.a) "
       "FROM lhs l LEFT JOIN rhs r "
       "ON ABS(l.k - r.k) >= 3 AND ABS(l.k - r.k) < 10 WHERE 1 = 1"},
      {"SELECT COUNT(*), SUM(r.v) FROM lhs l JOIN rhs r ON ABS(r.k - l.k) < 0",
       "SELECT COUNT(*), SUM(r.v) FROM lhs l JOIN rhs r ON ABS(r.k - l.k) < 0 "
       "WHERE 1 = 1"},
  };
  for (const auto& [fast_sql, ref_sql] : annulus_pairs) {
    EXPECT_EQ(run_sql(fast_sql), run_sql(ref_sql)) << fast_sql;
  }

  // Wave 10: FloorRatio (`DIV(a, b)`) and BitwiseXor (`a ^ b`) derived zones
  // (SoundInterval, SkipRange, TakeAll) parity after compaction.
  const std::vector<std::string> derived_queries = {
      "SELECT COUNT(*), SUM(a) FROM lhs WHERE DIV(a, b) = 2",
      "SELECT COUNT(*), SUM(a) FROM lhs WHERE DIV(a, b) > 10",
      "SELECT COUNT(*), SUM(a) FROM lhs WHERE DIV(a, b) >= 1",
      "SELECT COUNT(*), SUM(a) FROM lhs WHERE (a ^ b) >= 12",
      "SELECT COUNT(*), SUM(a) FROM lhs WHERE (a ^ b) = 12",
      "SELECT COUNT(*), SUM(a) FROM lhs WHERE (a ^ b) < 12",
      "SELECT COUNT(*), SUM(a) FROM lhs WHERE (a ^ b) > 15",
  };
  std::vector<std::vector<std::string>> row_store;
  row_store.reserve(derived_queries.size());
  for (const std::string& q : derived_queries) {
    row_store.push_back(run_sql(q));
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "lhs"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  for (size_t i = 0; i < derived_queries.size(); ++i) {
    EXPECT_EQ(run_sql(derived_queries[i]), row_store[i]) << derived_queries[i];
  }

  // Wave 13 (GrammarScans.DictionaryMask +
  // BitLayouts.RowMajor.DictionaryProbe): Row-level narrow-dictionary bitmask
  // probe for LIKE / IN / = with NULLs.
  {
    TransactionContext ctx = db->BeginContext();
    Schema ds("urls", {Column("id", ValueType::kInt64),
                       Column("url", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, ut, db->CreateTable(ctx, ds));
    const std::array<std::string, 5> pool = {
        "https://a.example/path/one", "https://b.example/search?q=1",
        "https://c.example/path/two", "https://d.example/home", ""};
    for (int64_t i = 0; i < 200; ++i) {
      const Value uv =
          (i % 17 == 0) ? Value() : Value(std::string(pool[i % pool.size()]));
      ASSERT_TRUE(ut.Insert(ctx.txn_, Row({Value(i), uv})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  const std::vector<std::string> dict_queries = {
      "SELECT COUNT(*), SUM(id) FROM urls WHERE url LIKE '%/path/%'",
      "SELECT COUNT(*), SUM(id) FROM urls WHERE url IN "
      "('https://b.example/search?q=1', 'https://d.example/home')",
      "SELECT COUNT(*), SUM(id) FROM urls WHERE url = ''",
      "SELECT COUNT(*), SUM(id) FROM urls WHERE url <> ''",
      "SELECT COUNT(*), SUM(id) FROM urls WHERE url IS NULL",
  };
  std::vector<std::vector<std::string>> dict_row_store;
  dict_row_store.reserve(dict_queries.size());
  for (const std::string& q : dict_queries) {
    dict_row_store.push_back(run_sql(q));
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "urls"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  for (size_t i = 0; i < dict_queries.size(); ++i) {
    EXPECT_EQ(run_sql(dict_queries[i]), dict_row_store[i]) << dict_queries[i];
  }
  db->DeleteAll();
}

// Lean proofs:
//   lean/TinylambOpt/ResearchProofs/LayerContracts/CalendarRanges_All.lean
//     (Month.PredicateRange, Quarter.PredicateRange, CivilYear.PredicateRange)
//   lean/TinylambOpt/ResearchProofs/LayerContracts/SeekIntervals_All.lean
//     (DistanceBand.ExactSeek)
//   lean/TinylambOpt/ResearchProofs/LayerContracts/FrameRetractions_All.lean
//     (Sum.FastRetraction, Minimum.FastRetraction, Maximum.FastRetraction)
TEST(ColumnarTlcsFastPathTest,
     LayerContractsCalendarRangesDistanceBandAndFrameRetractions) {
  const std::string db_name = "tlcs_lc_cal_win_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext ctx = db->BeginContext();
    Schema s("ev",
             {Column("id", ValueType::kInt64), Column("d", ValueType::kDate),
              Column("v", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, s));
    const int64_t base_day = Value::Date("2020-01-01").value.int_value;
    for (int64_t i = 0; i < 400; ++i) {
      const Value dv =
          (i % 23 == 0) ? Value() : Value::DateFromDays(base_day + i);
      const Value vv = (i % 19 == 0) ? Value() : Value(((i * 7) % 50) - 20);
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i), dv, vv})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  SqlEngine engine(*db);
  auto run_sql = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginReadOnlyContext();
    StatusOr<Executor> prep = engine.Prepare(ctx, sql);
    EXPECT_TRUE(prep.HasValue()) << sql << ": " << prep.GetStatus();
    std::vector<std::string> rows;
    Row r;
    while (prep.HasValue() && prep.Value()->Next(&r, nullptr)) {
      rows.push_back(r.ToString());
    }
    return rows;
  };

  // CalendarRanges + SeekIntervals.DistanceBand parity before vs after TLCS
  // compaction.
  const std::vector<std::string> tlcs_queries = {
      "SELECT COUNT(*), SUM(v) FROM ev "
      "WHERE date_trunc(d, 'MONTH') = DATE '2020-02-01'",
      "SELECT COUNT(*), SUM(v) FROM ev "
      "WHERE date_trunc(d, 'QUARTER') = DATE '2020-04-01'",
      "SELECT COUNT(*), SUM(v) FROM ev "
      "WHERE date_trunc(d, 'YEAR') = DATE '2020-01-01'",
      "SELECT COUNT(*), SUM(v) FROM ev "
      "WHERE date_trunc(d, 'MONTH') = DATE '2020-02-15'",
      "SELECT COUNT(*), SUM(id) FROM ev WHERE ABS(v - 5) <= 4",
      "SELECT COUNT(*), SUM(id) FROM ev WHERE ABS(5 - v) < 4",
      "SELECT COUNT(*), SUM(id) FROM ev WHERE ABS(v - 5) < 0",
  };
  std::vector<std::vector<std::string>> row_store;
  row_store.reserve(tlcs_queries.size());
  for (const std::string& q : tlcs_queries) {
    row_store.push_back(run_sql(q));
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "ev"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  for (size_t i = 0; i < tlcs_queries.size(); ++i) {
    EXPECT_EQ(run_sql(tlcs_queries[i]), row_store[i]) << tlcs_queries[i];
  }

  // FrameRetractions: compare sliding ROWS window (fast path) against
  // expression-wrapped argument (v + 0, general path) across SUM/AVG/COUNT/
  // MIN/MAX with NULLs and both preceding/following offsets.
  const std::vector<std::pair<std::string, std::string>> win_pairs = {
      {"SELECT id, "
       "SUM(v) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING), "
       "COUNT(v) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING), "
       "MIN(v) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING), "
       "MAX(v) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) "
       "FROM ev WHERE id < 60 ORDER BY id",
       "SELECT id, "
       "SUM(v + 0) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 "
       "FOLLOWING), "
       "COUNT(v + 0) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 "
       "FOLLOWING), "
       "MIN(v + 0) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 "
       "FOLLOWING), "
       "MAX(v + 0) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 "
       "FOLLOWING) "
       "FROM ev WHERE id < 60 ORDER BY id"},
      {"SELECT id, "
       "COUNT(*) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 5 FOLLOWING), "
       "AVG(v) OVER (ORDER BY id ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING) "
       "FROM ev WHERE id < 40 ORDER BY id",
       "SELECT id, "
       "COUNT(*) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 5 FOLLOWING), "
       "AVG(v + 0) OVER (ORDER BY id ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING) "
       "FROM ev WHERE id < 40 ORDER BY id"},
  };
  for (const auto& [fast_sql, ref_sql] : win_pairs) {
    EXPECT_EQ(run_sql(fast_sql), run_sql(ref_sql)) << fast_sql;
  }
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     DerivedZonesSeekIntervalsAndBucketPostingJoinsParity) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{2} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "tlcs_dz_seek_pj_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  Schema sc_t(
      "t",
      {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("da", ValueType::kDouble), Column("db", ValueType::kDouble)});
  Schema sc_l("jl",
              {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  Schema sc_r("jr",
              {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, sc_t).GetStatus(), Status::kSuccess);
    ASSERT_EQ(db->CreateTable(ctx, sc_l).GetStatus(), Status::kSuccess);
    ASSERT_EQ(db->CreateTable(ctx, sc_r).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "t").MoveValue();
    for (int64_t i = 0; i < 300; ++i) {
      Value a = (i % 19 == 0) ? Value() : Value(i % 100);
      Value b = (i % 23 == 0) ? Value() : Value((i * 7) % 100);
      Value da = (i % 19 == 0) ? Value() : Value(static_cast<double>(i % 100));
      Value dbv =
          (i % 23 == 0) ? Value() : Value(static_cast<double>((i * 7) % 100));
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({a, b, da, dbv})).HasValue());
    }
    Table tl = db->GetTable(ctx, "jl").MoveValue();
    for (int64_t i = 0; i < 60; ++i) {
      Value k = (i % 13 == 0) ? Value() : Value(i % 25);
      ASSERT_TRUE(tl.Insert(ctx.txn_, Row({k, Value(i + 1)})).HasValue());
    }
    Table tr = db->GetTable(ctx, "jr").MoveValue();
    for (int64_t i = 0; i < 90; ++i) {
      Value k = (i % 17 == 0) ? Value() : Value(i);
      ASSERT_TRUE(tr.Insert(ctx.txn_, Row({k, Value((i * 3) + 1)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_sql = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    return RunSql(&eng, &ctx, sql);
  };

  // Part 1: DerivedZones (CappedPair + SaturatingLoss) & SeekIntervals
  // (QuotientBand + MinClamp) parity before vs after TLCS compaction.
  const std::vector<std::string> tlcs_queries = {
      "SELECT COUNT(*), SUM(a) FROM t WHERE LEAST(a, b) > 40",
      "SELECT COUNT(*), SUM(a) FROM t WHERE GREATEST(a, b) < 35",
      "SELECT COUNT(*), SUM(a) FROM t WHERE GREATEST(a - b, 0) >= 25",
      "SELECT COUNT(*), SUM(a) FROM t WHERE GREATEST(0, a - b) = 0",
      "SELECT COUNT(*), SUM(a) FROM t WHERE LEAST(da, db) >= 45.0",
      "SELECT COUNT(*), SUM(a) FROM t WHERE GREATEST(da - db, 0.0) > 30.0",
      "SELECT COUNT(*), SUM(a) FROM t WHERE DIV(a, 10) = 5",
      "SELECT COUNT(*), SUM(a) FROM t WHERE DIV(a, 10) >= 8",
      "SELECT COUNT(*), SUM(a) FROM t WHERE DIV(a, 10) < 3",
      "SELECT COUNT(*), SUM(a) FROM t WHERE DIV(a, 10) = -1",
      "SELECT COUNT(*), SUM(a) FROM t WHERE LEAST(a, 50) = 50",
      "SELECT COUNT(*), SUM(a) FROM t WHERE LEAST(a, 50) = 20",
      "SELECT COUNT(*), SUM(a) FROM t WHERE LEAST(a, 50) = 60",
      "SELECT COUNT(*), SUM(a) FROM t WHERE LEAST(a, 50) > 40",
      "SELECT COUNT(*), SUM(a) FROM t WHERE GREATEST(a, 50) = 50",
      "SELECT COUNT(*), SUM(a) FROM t WHERE GREATEST(a, 50) = 80",
      "SELECT COUNT(*), SUM(a) FROM t WHERE GREATEST(a, 50) = 10",
      "SELECT COUNT(*), SUM(a) FROM t WHERE GREATEST(da, 50.0) <= 60.0",
  };
  std::vector<std::vector<Row>> row_store;
  row_store.reserve(tlcs_queries.size());
  for (const std::string& q : tlcs_queries) {
    row_store.push_back(run_sql(q));
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "t"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  for (size_t i = 0; i < tlcs_queries.size(); ++i) {
    EXPECT_EQ(run_sql(tlcs_queries[i]), row_store[i]) << tlcs_queries[i];
  }

  // Part 2: PostingJoins (SameBucket, ScaledFloor, Apart) parity against
  // general join path (expression-wrapped key disables posting fast path).
  const std::vector<std::pair<std::string, std::string>> join_pairs = {
      {"SELECT COUNT(*), SUM(jr.v), SUM(jl.v) "
       "FROM jl JOIN jr ON DIV(jr.k, 10) = DIV(jl.k, 10)",
       "SELECT COUNT(*), SUM(jr.v), SUM(jl.v) "
       "FROM jl JOIN jr ON DIV(jr.k + 0, 10) = DIV(jl.k + 0, 10)"},
      {"SELECT COUNT(*), COUNT(jr.v), SUM(jr.v), SUM(jl.v) "
       "FROM jl LEFT JOIN jr ON DIV(jr.k, 10) = DIV(jl.k, 10)",
       "SELECT COUNT(*), COUNT(jr.v), SUM(jr.v), SUM(jl.v) "
       "FROM jl LEFT JOIN jr ON DIV(jr.k + 0, 10) = DIV(jl.k + 0, 10)"},
      {"SELECT COUNT(*), SUM(jr.v), SUM(jl.v) "
       "FROM jl JOIN jr ON DIV(jr.k, 5) = jl.k",
       "SELECT COUNT(*), SUM(jr.v), SUM(jl.v) "
       "FROM jl JOIN jr ON DIV(jr.k + 0, 5) = jl.k + 0"},
      {"SELECT COUNT(*), COUNT(jr.v), SUM(jr.v) "
       "FROM jl LEFT JOIN jr ON jl.k = DIV(jr.k, 5)",
       "SELECT COUNT(*), COUNT(jr.v), SUM(jr.v) "
       "FROM jl LEFT JOIN jr ON jl.k + 0 = DIV(jr.k + 0, 5)"},
      {"SELECT COUNT(*), SUM(jr.v), SUM(jl.v) "
       "FROM jl JOIN jr ON ABS(jr.k - jl.k) > 20",
       "SELECT COUNT(*), SUM(jr.v), SUM(jl.v) "
       "FROM jl JOIN jr ON ABS((jr.k + 0) - jl.k) > 20"},
  };
  for (const auto& [fast_sql, ref_sql] : join_pairs) {
    EXPECT_EQ(run_sql(fast_sql), run_sql(ref_sql)) << fast_sql;
  }
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, EngineDecisionsRangeFingersParity) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{2} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "ed_rf_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  Schema sc_l("sl",
              {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  Schema sc_r("sr",
              {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, sc_l).GetStatus(), Status::kSuccess);
    ASSERT_EQ(db->CreateTable(ctx, sc_r).GetStatus(), Status::kSuccess);
    // Sorted non-decreasing left table with duplicates & NULLs to exercise
    // RangeFingers linear two-finger sweep.
    Table tl = db->GetTable(ctx, "sl").MoveValue();
    for (int64_t i = 0; i < 50; ++i) {
      Value k = (i % 12 == 0) ? Value() : Value(i / 2);
      ASSERT_TRUE(tl.Insert(ctx.txn_, Row({k, Value(i + 1)})).HasValue());
    }
    Table tr = db->GetTable(ctx, "sr").MoveValue();
    for (int64_t i = 0; i < 80; ++i) {
      Value k = (i % 15 == 0) ? Value() : Value((i * 13) % 60);
      ASSERT_TRUE(tr.Insert(ctx.txn_, Row({k, Value((i * 2) + 1)})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_sql = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    return RunSql(&eng, &ctx, sql);
  };

  // EngineDecisions.Executor.RangeFingers (monotone sorted left keys)
  const std::vector<std::pair<std::string, std::string>> join_pairs = {
      {"SELECT COUNT(*), SUM(sr.v), SUM(sl.v) "
       "FROM sl JOIN sr ON sr.k > sl.k AND sr.k <= sl.k + 10",
       "SELECT COUNT(*), SUM(sr.v), SUM(sl.v) "
       "FROM sl JOIN sr ON (sr.k + 0) > sl.k AND (sr.k + 0) <= sl.k + 10"},
      {"SELECT COUNT(*), COUNT(sr.v), SUM(sr.v), SUM(sl.v) "
       "FROM sl LEFT JOIN sr ON sr.k >= sl.k - 2 AND sr.k < sl.k + 8",
       "SELECT COUNT(*), COUNT(sr.v), SUM(sr.v), SUM(sl.v) "
       "FROM sl LEFT JOIN sr ON (sr.k + 0) >= sl.k - 2 AND (sr.k + 0) < sl.k + "
       "8"},
      {"SELECT COUNT(*), SUM(sr.v), SUM(sl.v) "
       "FROM sl JOIN sr ON DIV(sr.k, 10) = DIV(sl.k, 10)",
       "SELECT COUNT(*), SUM(sr.v), SUM(sl.v) "
       "FROM sl JOIN sr ON DIV(sr.k + 0, 10) = DIV(sl.k + 0, 10)"},
      {"SELECT COUNT(*), SUM(sr.v) "
       "FROM sl JOIN sr ON DIV(sr.k, 3) = sl.k",
       "SELECT COUNT(*), SUM(sr.v) "
       "FROM sl JOIN sr ON DIV(sr.k + 0, 3) = sl.k + 0"},
  };
  for (const auto& [fast_sql, ref_sql] : join_pairs) {
    EXPECT_EQ(run_sql(fast_sql), run_sql(ref_sql)) << fast_sql;
  }
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, ClickBenchLayoutConcatSearchDenseAndBoundary) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  BudgetResetGuard budget_guard;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{512} << 20, size_t{128} << 20, size_t{2} << 20,
                      /*check_rss_pressure=*/false);

  const std::string prefix = "cb_concat_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  Schema sc("urls", {Column("id", ValueType::kInt64),
                     Column("u", ValueType::kVarChar)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, sc).GetStatus(), Status::kSuccess);
    Table tbl = db->GetTable(ctx, "urls").MoveValue();
    // 400 distinct strings (> 255 to avoid narrow dictionary encoding),
    // > 120 matches for 'google' (exceeding the legacy 64-hit cap), plus
    // cross-row boundary pairs ("...goo" followed by "gle..."), empty strings,
    // repeated occurrences, and NULLs.
    for (int64_t i = 0; i < 400; ++i) {
      Value u;
      if (i % 29 == 0) {
        u = Value();  // NULL
      } else if (i % 23 == 0) {
        u = Value("");
      } else if (i % 3 == 0) {
        u = Value("https://www.google.com/search?q=google_" +
                  std::to_string(i));
      } else if (i % 5 == 1) {
        u = Value("prefix_" + std::to_string(i) + "_goo");
      } else if (i % 5 == 2) {
        u = Value("gle_suffix_" + std::to_string(i));
      } else {
        u = Value("https://example.org/page/" + std::to_string(i));
      }
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i), u})).HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  auto run_sql = [&](const std::string& sql) {
    TransactionContext ctx = db->BeginReadOnlyContext();
    SqlEngine eng(*db);
    return RunSql(&eng, &ctx, sql);
  };

  const std::vector<std::string> queries = {
      "SELECT COUNT(*), SUM(id) FROM urls WHERE u LIKE '%google%'",
      "SELECT COUNT(*), SUM(id) FROM urls WHERE u LIKE '%google%' AND id >= 50",
      "SELECT COUNT(*), SUM(id) FROM urls WHERE u LIKE '%zz%'",
      "SELECT COUNT(*), SUM(id) FROM urls WHERE u LIKE '%e%'",
  };
  std::vector<std::vector<Row>> row_store;
  row_store.reserve(queries.size());
  for (const std::string& q : queries) {
    row_store.push_back(run_sql(q));
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "urls"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  for (size_t i = 0; i < queries.size(); ++i) {
    EXPECT_EQ(run_sql(queries[i]), row_store[i]) << queries[i];
  }
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, PredicateSetIncludesPrechecksAndMasks) {
  ColumnarPredicateSet set;
  EXPECT_TRUE(set.Empty());

  set.contains_prechecks.emplace_back();
  EXPECT_FALSE(set.Empty());
  set.contains_prechecks.clear();
  set.dict_masks.emplace_back();
  EXPECT_FALSE(set.Empty());
}

TEST(ColumnarTlcsFastPathTest, ExtremeInt64SpanCountDistinctDoesNotWrap) {
  const std::string prefix = "tlcs_extreme_span_" + RandomString();
  const int64_t kMin = std::numeric_limits<int64_t>::min();
  const int64_t kMax = std::numeric_limits<int64_t>::max();
  Schema schema("extreme_span", {Column("k_small", ValueType::kInt64),
                                 Column("k_wide", ValueType::kInt64),
                                 Column("tag", ValueType::kVarChar),
                                 Column("d", ValueType::kInt64)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "extreme_span").MoveValue();
    const std::vector<Row> rows = {
        Row({Value(int64_t{1}), Value(kMin), Value("a"), Value(kMin)}),
        Row({Value(int64_t{1}), Value(kMin), Value("a"), Value(kMax)}),
        Row({Value(int64_t{1}), Value(kMin), Value("a"), Value(int64_t{0})}),
        Row({Value(int64_t{2}), Value(kMax), Value("b"), Value(kMin)}),
        Row({Value(int64_t{2}), Value(kMax), Value("b"), Value(kMax)}),
        Row({Value(int64_t{2}), Value(kMax), Value(""), Value(int64_t{7})}),
    };
    for (const Row& row : rows) {
      ASSERT_TRUE(table.Insert(context.txn_, row).HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "extreme_span"),
              Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto q04 =
      RunSql(&engine, &context, "SELECT COUNT(DISTINCT d) FROM extreme_span");
  const auto q08_d = RunSql(&engine, &context,
                            "SELECT k_small, COUNT(DISTINCT d) FROM "
                            "extreme_span GROUP BY k_small ORDER BY k_small");
  const auto q08_k = RunSql(&engine, &context,
                            "SELECT k_wide, COUNT(DISTINCT d) FROM "
                            "extreme_span GROUP BY k_wide ORDER BY k_wide");
  const auto q10 = RunSql(&engine, &context,
                          "SELECT tag, COUNT(DISTINCT d) FROM extreme_span "
                          "WHERE tag <> '' GROUP BY tag ORDER BY tag");
  const auto q09 = RunSql(
      &engine, &context,
      "SELECT tag, COUNT(*) AS c, COUNT(DISTINCT d) AS dc FROM extreme_span "
      "GROUP BY tag ORDER BY c DESC, tag ASC LIMIT 2");

  EXPECT_EQ(q04, (std::vector<Row>{Row({Value(int64_t{4})})}));
  EXPECT_EQ(q08_d, (std::vector<Row>{
                       Row({Value(int64_t{1}), Value(int64_t{3})}),
                       Row({Value(int64_t{2}), Value(int64_t{3})}),
                   }));
  EXPECT_EQ(q08_k, (std::vector<Row>{
                       Row({Value(kMin), Value(int64_t{3})}),
                       Row({Value(kMax), Value(int64_t{3})}),
                   }));
  EXPECT_EQ(q10, (std::vector<Row>{
                     Row({Value("a"), Value(int64_t{3})}),
                     Row({Value("b"), Value(int64_t{2})}),
                 }));
  EXPECT_EQ(q09, (std::vector<Row>{
                     Row({Value("a"), Value(int64_t{3}), Value(int64_t{3})}),
                     Row({Value("b"), Value(int64_t{2}), Value(int64_t{2})}),
                 }));
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     FastPathsRespectContainsPrechecksLikePredicates) {
  const std::string prefix = "tlcs_like_guard_" + RandomString();
  Schema schema(
      "like_guard",
      {Column("k", ValueType::kInt64), Column("s1", ValueType::kVarChar),
       Column("s2", ValueType::kVarChar), Column("d", ValueType::kInt64),
       Column("v", ValueType::kDouble)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "like_guard").MoveValue();
    for (int64_t i = 0; i < 40; ++i) {
      const bool keep = (i % 4 == 0);
      const char* s1 = keep ? "xx_keep_yy" : "xx_drop_yy";
      const char* s2 = (i % 2 == 0) ? "g0" : "g1";
      ASSERT_TRUE(
          table
              .Insert(context.txn_, Row({Value(i % 2), Value(s1), Value(s2),
                                         Value(i % 10), Value(1.5)}))
              .HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "like_guard"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto q10_like = RunSql(
      &engine, &context,
      "SELECT s1, COUNT(DISTINCT d) FROM like_guard WHERE s1 LIKE '%keep%' "
      "GROUP BY s1 ORDER BY s1");
  const auto q13_like = RunSql(
      &engine, &context,
      "SELECT k, SUM(v), COUNT(*) FROM like_guard WHERE s1 LIKE '%keep%' "
      "GROUP BY k ORDER BY k");
  const auto two_key_like =
      RunSql(&engine, &context,
             "SELECT s1, s2, SUM(v) FROM like_guard WHERE s1 LIKE '%keep%' "
             "GROUP BY s1, s2 ORDER BY s1, s2");

  EXPECT_EQ(q10_like,
            (std::vector<Row>{Row({Value("xx_keep_yy"), Value(int64_t{5})})}));
  EXPECT_EQ(q13_like, (std::vector<Row>{Row({Value(int64_t{0}), Value(15.0),
                                             Value(int64_t{10})})}));
  EXPECT_EQ(
      two_key_like,
      (std::vector<Row>{Row({Value("xx_keep_yy"), Value("g0"), Value(15.0)})}));
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     ParallelScanPrefilterDoesNotFoldVolatilePredicate) {
  const std::string prefix = "tlcs_volatile_pred_" + RandomString();
  Schema schema("vol_scan", {Column("id", ValueType::kInt64)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "vol_scan").MoveValue();
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_TRUE(table.Insert(context.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "vol_scan"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto rows =
      RunSql(&engine, &context,
             "SELECT COUNT(*) FROM vol_scan WHERE id = -1 OR RAND() < 0.5");

  ASSERT_EQ(rows.size(), 1U);
  const int64_t matched = rows[0][0].AsInt64();
  EXPECT_GT(matched, 0);
  EXPECT_LT(matched, 200);
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, DirectScanAndTopNPaxCompressedPrefilter) {
  const std::string prefix = "tlcs_pax_prefilter_" + RandomString();
  Schema schema(
      "pax_pf",
      {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("v", ValueType::kInt64), Column("tag", ValueType::kVarChar)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "pax_pf").MoveValue();
    for (int64_t i = 0; i < 600; ++i) {
      const Value k_val = (i % 17 == 0) ? Value() : Value(i % 100);
      const char* tag = (i % 3 == 0) ? "keep_row" : "drop_row";
      ASSERT_TRUE(table
                      .Insert(context.txn_, Row({Value(i), k_val, Value(i * 10),
                                                 Value(std::string(tag))}))
                      .HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "pax_pf"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto exact_scan =
      RunSql(&engine, &context,
             "SELECT id, v FROM pax_pf WHERE k >= 10 AND k <= 12 ORDER BY id");
  const auto partial_scan =
      RunSql(&engine, &context,
             "SELECT id FROM pax_pf WHERE k >= 10 AND k <= 12 AND tag LIKE "
             "'%keep%' ORDER BY id");
  const auto empty_scan = RunSql(
      &engine, &context, "SELECT id FROM pax_pf WHERE k > 50 AND k < 40");
  const auto topn_exact = RunSql(
      &engine, &context,
      "SELECT id, k FROM pax_pf WHERE k >= 10 AND k <= 12 ORDER BY id DESC "
      "LIMIT 3");

  std::vector<Row> expected_exact;
  std::vector<Row> expected_partial;
  for (int64_t i = 0; i < 600; ++i) {
    if (i % 17 == 0) {
      continue;
    }
    const int64_t k = i % 100;
    if (k >= 10 && k <= 12) {
      expected_exact.push_back(Row({Value(i), Value(i * 10)}));
      if (i % 3 == 0) {
        expected_partial.push_back(Row({Value(i)}));
      }
    }
  }
  EXPECT_EQ(exact_scan, expected_exact);
  EXPECT_EQ(partial_scan, expected_partial);
  EXPECT_TRUE(empty_scan.empty());
  ASSERT_EQ(topn_exact.size(), 3U);
  EXPECT_EQ(topn_exact[0][0].AsInt64(),
            expected_exact[expected_exact.size() - 1][0].AsInt64());
  EXPECT_EQ(topn_exact[1][0].AsInt64(),
            expected_exact[expected_exact.size() - 2][0].AsInt64());
  EXPECT_EQ(topn_exact[2][0].AsInt64(),
            expected_exact[expected_exact.size() - 3][0].AsInt64());
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, DenseFastPathsDoNotDoubleApplyOffset) {
  const std::string prefix = "tlcs_dense_offset_" + RandomString();
  Schema schema(
      "dense_off",
      {Column("k", ValueType::kInt64), Column("tag", ValueType::kVarChar),
       Column("u", ValueType::kInt64), Column("v", ValueType::kDouble)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "dense_off").MoveValue();
    for (int64_t i = 0; i < 600; ++i) {
      const int64_t g = i % 6;
      const int64_t u = (g * 10) + ((i / 6) % (g + 1));
      ASSERT_TRUE(
          table
              .Insert(context.txn_,
                      Row({Value(g), Value("g" + std::to_string(g)), Value(u),
                           Value(static_cast<double>(g + 1))}))
              .HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "dense_off"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto int_distinct = RunSql(
      &engine, &context,
      "SELECT k, COUNT(DISTINCT u) AS c FROM dense_off GROUP BY k ORDER BY k "
      "LIMIT 2 OFFSET 2");
  const auto dict_distinct = RunSql(
      &engine, &context,
      "SELECT tag, COUNT(DISTINCT u) AS c FROM dense_off GROUP BY tag ORDER BY "
      "tag LIMIT 2 OFFSET 2");
  const auto int_sum_count = RunSql(
      &engine, &context,
      "SELECT k, SUM(v) AS s, COUNT(*) AS c FROM dense_off GROUP BY k ORDER BY "
      "k LIMIT 2 OFFSET 2");
  const auto tail_offset = RunSql(
      &engine, &context,
      "SELECT k, SUM(v) AS s FROM dense_off GROUP BY k ORDER BY k LIMIT 2 "
      "OFFSET 4");

  EXPECT_EQ(int_distinct, (std::vector<Row>{Row({Value(2), Value(3)}),
                                            Row({Value(3), Value(4)})}));
  EXPECT_EQ(dict_distinct, (std::vector<Row>{Row({Value("g2"), Value(3)}),
                                             Row({Value("g3"), Value(4)})}));
  EXPECT_EQ(int_sum_count,
            (std::vector<Row>{Row({Value(2), Value(300.0), Value(100)}),
                              Row({Value(3), Value(400.0), Value(100)})}));
  EXPECT_EQ(tail_offset, (std::vector<Row>{Row({Value(4), Value(500.0)}),
                                           Row({Value(5), Value(600.0)})}));
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest, PkPayloadAbsorptionCompactsNonFlatColumns) {
  const std::string prefix = "tlcs_pk_absorb_nonflat_" + RandomString();
  Schema dim_schema("dim_nf", {Column("id", ValueType::kInt64,
                                      Constraint(Constraint::kPrimaryKey)),
                               Column("label", ValueType::kVarChar)});
  Schema fact_schema(
      "fact_nf",
      {Column("fk", ValueType::kInt64), Column("cat", ValueType::kVarChar),
       Column("grp", ValueType::kInt64), Column("val", ValueType::kDouble)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, dim_schema).GetStatus(),
              Status::kSuccess);
    ASSERT_EQ(db->CreateTable(context, fact_schema).GetStatus(),
              Status::kSuccess);
    auto dim = db->GetTable(context, "dim_nf").MoveValue();
    auto fact = db->GetTable(context, "fact_nf").MoveValue();
    for (int64_t id = 1; id <= 20; ++id) {
      ASSERT_TRUE(
          dim.Insert(context.txn_,
                     Row({Value(id), Value(id % 2 == 0 ? "even" : "odd")}))
              .HasValue());
    }
    static constexpr std::array<const char*, 3> kCats = {"alpha", "beta",
                                                         "gamma"};
    for (int64_t i = 0; i < 600; ++i) {
      // Every 5th row is a dangling FK (not present in dim_nf) so PK payload
      // absorption must compact surviving rows across dict/FOR columns.
      const int64_t fk = (i % 5 == 0) ? 999 : ((i % 20) + 1);
      const char* cat = kCats[static_cast<size_t>(i % 3)];
      const int64_t grp = 100 + (i % 4);
      ASSERT_TRUE(fact.Insert(context.txn_, Row({Value(fk), Value(cat),
                                                 Value(grp), Value(1.5)}))
                      .HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "dim_nf"), Status::kSuccess);
    ASSERT_EQ(db->CompactTableToTlcs(context, "fact_nf"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto got =
      RunSql(&engine, &context,
             "SELECT d.label, f.cat, f.grp, SUM(f.val), COUNT(*) "
             "FROM fact_nf f JOIN dim_nf d ON f.fk = d.id "
             "GROUP BY d.label, f.cat, f.grp ORDER BY d.label, f.cat, f.grp");

  std::map<std::tuple<std::string, std::string, int64_t>,
           std::pair<double, int64_t>>
      expected;
  static constexpr std::array<const char*, 3> kCats = {"alpha", "beta",
                                                       "gamma"};
  for (int64_t i = 0; i < 600; ++i) {
    if (i % 5 == 0) {
      continue;
    }
    const int64_t fk = (i % 20) + 1;
    auto& acc = expected[{fk % 2 == 0 ? "even" : "odd",
                          kCats[static_cast<size_t>(i % 3)], 100 + (i % 4)}];
    acc.first += 1.5;
    acc.second += 1;
  }
  std::vector<Row> expected_rows;
  expected_rows.reserve(expected.size());
  for (const auto& [key, val] : expected) {
    expected_rows.push_back(
        Row({Value(std::string(std::get<0>(key))),
             Value(std::string(std::get<1>(key))), Value(std::get<2>(key)),
             Value(val.first), Value(val.second)}));
  }
  EXPECT_EQ(got, expected_rows);
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     MultiGroupByRegexReplaceKeysPreserveIndependentValues) {
  const std::string prefix = "tlcs_multi_rx_" + RandomString();
  Schema schema("rx_multi", {Column("a", ValueType::kVarChar),
                             Column("b", ValueType::kVarChar),
                             Column("v", ValueType::kInt64)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "rx_multi").MoveValue();
    static constexpr std::array<const char*, 3> kA = {"ax1", "ax2", "ax3"};
    static constexpr std::array<const char*, 3> kB = {"bp1", "bp2", "bp3"};
    for (int64_t i = 0; i < 450; ++i) {
      ASSERT_TRUE(table
                      .Insert(context.txn_,
                              Row({Value(kA[static_cast<size_t>(i % 3)]),
                                   Value(kB[static_cast<size_t>((i / 3) % 3)]),
                                   Value((i % 7) + 1)}))
                      .HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "rx_multi"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto got = RunSql(&engine, &context,
                          "SELECT REGEXP_REPLACE(a, 'x', 'y') AS ka, "
                          "REGEXP_REPLACE(b, 'p', 'q') AS kb, SUM(v), COUNT(*) "
                          "FROM rx_multi GROUP BY 1, 2 ORDER BY 1, 2");

  std::map<std::pair<std::string, std::string>, std::pair<int64_t, int64_t>>
      expected;
  static constexpr std::array<const char*, 3> kAy = {"ay1", "ay2", "ay3"};
  static constexpr std::array<const char*, 3> kBq = {"bq1", "bq2", "bq3"};
  for (int64_t i = 0; i < 450; ++i) {
    auto& acc = expected[{kAy[static_cast<size_t>(i % 3)],
                          kBq[static_cast<size_t>((i / 3) % 3)]}];
    acc.first += (i % 7) + 1;
    acc.second += 1;
  }
  std::vector<Row> expected_rows;
  expected_rows.reserve(expected.size());
  for (const auto& [key, val] : expected) {
    expected_rows.push_back(
        Row({Value(std::string(key.first)), Value(std::string(key.second)),
             Value(val.first), Value(val.second)}));
  }
  EXPECT_EQ(got, expected_rows);
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     StarTlcsSingleIntervalGroupKeyMergesEquivalentSpellings) {
  const std::string prefix = "tlcs_star_iv_" + RandomString();
  Column iv_col("iv", ValueType::kVarChar);
  iv_col.SetInterval(true);
  Schema dim_schema("dim_iv", {Column("id", ValueType::kInt64), iv_col});
  Schema fact_schema("fact_iv", {Column("fk", ValueType::kInt64),
                                 Column("val", ValueType::kInt64)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, dim_schema).GetStatus(),
              Status::kSuccess);
    ASSERT_EQ(db->CreateTable(context, fact_schema).GetStatus(),
              Status::kSuccess);
    auto dim = db->GetTable(context, "dim_iv").MoveValue();
    auto fact = db->GetTable(context, "fact_iv").MoveValue();
    ASSERT_TRUE(
        dim.Insert(context.txn_, Row({Value(int64_t{1}),
                                      Value("1-0 0 0:0:0").WithInterval()}))
            .HasValue());
    ASSERT_TRUE(
        dim.Insert(context.txn_, Row({Value(int64_t{2}),
                                      Value("0-12 0 0:0:0").WithInterval()}))
            .HasValue());
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_TRUE(fact.Insert(context.txn_,
                              Row({Value((i % 2) + 1), Value(int64_t{3})}))
                      .HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "fact_iv"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto got = RunSql(&engine, &context,
                          "SELECT d.iv, SUM(f.val), COUNT(*) "
                          "FROM fact_iv f JOIN dim_iv d ON f.fk = d.id "
                          "GROUP BY d.iv");

  ASSERT_EQ(got.size(), 1U);
  EXPECT_EQ(got[0][1], Value(int64_t{1200}));
  EXPECT_EQ(got[0][2], Value(int64_t{400}));
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     TlcsDictGroupedCountDistinctFoldsSchemaCiGroupKey) {
  const std::string prefix = "tlcs_ci_cd_" + RandomString();
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Schema schema("t_ci_cd", {ci_col, Column("x", ValueType::kInt64)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "t_ci_cd").MoveValue();
    for (int64_t i = 0; i < 200; ++i) {
      const std::string key = (i % 2 == 0) ? "a" : "A";
      ASSERT_TRUE(table
                      .Insert(context.txn_, Row({Value(std::string(key)),
                                                 Value(int64_t{i % 10})}))
                      .HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "t_ci_cd"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto got = RunSql(&engine, &context,
                          "SELECT ci, COUNT(DISTINCT x) "
                          "FROM t_ci_cd GROUP BY ci");
  const auto got_filtered = RunSql(&engine, &context,
                                   "SELECT ci, COUNT(DISTINCT x) "
                                   "FROM t_ci_cd WHERE ci <> 'z' GROUP BY ci");

  ASSERT_EQ(got.size(), 1U);
  EXPECT_EQ(got[0][1], Value(int64_t{10}));
  ASSERT_EQ(got_filtered.size(), 1U);
  EXPECT_EQ(got_filtered[0][1], Value(int64_t{10}));
  {
    const ScopedEnvVar legacy_guard("TINYLAMB_EXEC_ENGINE", "legacy");
    const auto got_legacy =
        RunSql(&engine, &context,
               "SELECT ci, COUNT(DISTINCT x) "
               "FROM t_ci_cd WHERE ci <> 'z' GROUP BY ci ORDER BY ci");
    ASSERT_EQ(got_legacy.size(), 1U);
    EXPECT_EQ(got_legacy[0][1], Value(int64_t{10}));
  }
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     DirectTlcsScanTopNRespectsSchemaCiCollationOnBareSortKey) {
  const std::string prefix = "tlcs_ci_topn_" + RandomString();
  Column s_col("s", ValueType::kVarChar);
  s_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Schema schema("t_ci_topn", {s_col, Column("v", ValueType::kInt64)});
  auto db = Database::Create(prefix).MoveValue();
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "t_ci_topn").MoveValue();
    ASSERT_TRUE(table.Insert(context.txn_, Row({Value("B"), Value(int64_t{1})}))
                    .HasValue());
    ASSERT_TRUE(table.Insert(context.txn_, Row({Value("a"), Value(int64_t{2})}))
                    .HasValue());
    ASSERT_TRUE(table.Insert(context.txn_, Row({Value("C"), Value(int64_t{3})}))
                    .HasValue());
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "t_ci_topn"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto top1 =
      RunSql(&engine, &context, "SELECT s FROM t_ci_topn ORDER BY s LIMIT 1");
  const auto all_ordered =
      RunSql(&engine, &context, "SELECT s FROM t_ci_topn ORDER BY s");

  ASSERT_EQ(top1.size(), 1U);
  EXPECT_EQ(top1[0][0].AsStringView(), "a");
  ASSERT_EQ(all_ordered.size(), 3U);
  EXPECT_EQ(all_ordered[0][0].AsStringView(), "a");
  EXPECT_EQ(all_ordered[1][0].AsStringView(), "B");
  EXPECT_EQ(all_ordered[2][0].AsStringView(), "C");
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     CompressedJitCompoundInt64PredicateAndProjectionMatchesAst) {
  const std::string prefix = "tlcs_comp_jit_" + RandomString();
  Schema schema(
      "t_comp_jit",
      {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  auto db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 4500;
  constexpr std::array<int64_t, 5> kDictVals{-50, 0, 25, 100, 300};
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "t_comp_jit").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      const Value va =
          (i % 29 == 0) ? Value() : Value(int64_t{1000 + (i % 200)});
      const Value vb = (i % 19 == 0)
                           ? Value()
                           : Value(kDictVals[static_cast<size_t>(i % 5)]);
      const Value vc(int64_t{42});
      const Value vd =
          (i % 23 == 0) ? Value() : Value(((i % 7 == 0) ? 0 : (i - 2000)));
      ASSERT_TRUE(table.Insert(context.txn_, Row({va, vb, vc, vd})).HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "t_comp_jit"), Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const std::string pred_sql =
      "SELECT a, b, c, d FROM t_comp_jit "
      "WHERE (a * 3 + b) > (c * 75) AND d <> 0 "
      "ORDER BY d, a, b";
  const std::string proj_sql =
      "SELECT a * 2 + b - c AS v, d FROM t_comp_jit "
      "ORDER BY d, v LIMIT 250";

  const auto fast_pred = RunSql(&engine, &context, pred_sql);
  const auto fast_proj = RunSql(&engine, &context, proj_sql);

  std::vector<Row> ast_pred;
  std::vector<Row> ast_proj;
  {
    const ScopedEnvVar legacy_guard("TINYLAMB_EXEC_ENGINE", "legacy");
    const ScopedEnvVar no_bc_guard("TINYLAMB_DISABLE_BYTECODE", "1");
    ast_pred = RunSql(&engine, &context, pred_sql);
    ast_proj = RunSql(&engine, &context, proj_sql);
  }

  EXPECT_GT(fast_pred.size(), 100U);
  ASSERT_EQ(fast_pred.size(), ast_pred.size());
  for (size_t i = 0; i < fast_pred.size(); ++i) {
    EXPECT_EQ(fast_pred[i].values_, ast_pred[i].values_) << "pred row=" << i;
  }
  ASSERT_EQ(fast_proj.size(), 250U);
  ASSERT_EQ(fast_proj.size(), ast_proj.size());
  for (size_t i = 0; i < fast_proj.size(); ++i) {
    EXPECT_EQ(fast_proj[i].values_, ast_proj[i].values_) << "proj row=" << i;
  }
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     HighCardinalityVarCharGroupByBailsToPartitionedParallelSum) {
  const std::string prefix = "tlcs_b1_high_card_" + RandomString();
  Schema schema("uservisits_b1", {Column("dest_url", ValueType::kVarChar),
                                  Column("ad_revenue", ValueType::kInt64)});
  auto db = Database::Create(prefix).MoveValue();
  constexpr int64_t kDistinct = 40000;
  constexpr int64_t kRows = 80000;
  int64_t expected_grand_total = 0;
  int64_t expected_top_total = 0;
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CreateTable(context, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(context, "uservisits_b1").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t k = i % kDistinct;
      const int64_t rev = (k == 0) ? 100000 : ((k % 97) + 1);
      expected_grand_total += rev;
      if (k == 0) {
        expected_top_total += rev;
      }
      ASSERT_TRUE(
          table
              .Insert(context.txn_,
                      Row({Value("page-" + std::to_string(k)), Value(rev)}))
              .HasValue());
    }
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }
  {
    auto context = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(context, "uservisits_b1"),
              Status::kSuccess);
    ASSERT_EQ(context.PreCommit(), Status::kSuccess);
  }

  auto context = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto rows = RunSql(&engine, &context,
                           "SELECT dest_url, SUM(ad_revenue) AS total "
                           "FROM uservisits_b1 "
                           "GROUP BY dest_url "
                           "ORDER BY total DESC");

  ASSERT_EQ(rows.size(), static_cast<size_t>(kDistinct));
  EXPECT_EQ(rows[0][0].AsStringView(), "page-0");
  EXPECT_EQ(rows[0][1].AsInt64(), expected_top_total);
  int64_t actual_grand_total = 0;
  for (size_t i = 0; i < rows.size(); ++i) {
    const int64_t total = rows[i][1].AsInt64();
    actual_grand_total += total;
    if (i > 0) {
      EXPECT_GE(rows[i - 1][1].AsInt64(), total) << "row=" << i;
    }
  }
  EXPECT_EQ(actual_grand_total, expected_grand_total);
  db->DeleteAll();
}

TEST(ColumnarTlcsFastPathTest,
     StageScheduleLeavesNumericLenOnlyEmptyAndUsesStreamCache) {
  const Schema schema(
      "t_x20", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble),
                Column("s", ValueType::kVarChar)});
  relational_detail::ColumnarPredicateSet numeric_preds;
  relational_detail::TypedFilterCompare pred;
  pred.left = 0;
  pred.op = BinaryOperation::kGreaterThanEquals;
  pred.constant_payload = true;
  pred.int_constant = 10;
  numeric_preds.compares.push_back(std::move(pred));
  numeric_preds.col_referenced = {1, 0, 0};
  numeric_preds.col_needs_varchar_bytes = {0, 0, 0};
  const Expression sum_v = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp("v"), false);
  const std::vector<relational_detail::ColGroupKeySpec> num_keys = {
      MakeKeySpec(relational_detail::ColKeyKind::kColInt64, 0, "k")};
  const std::vector<relational_detail::ColAggSpec> num_aggs = {
      MakeAggSpec(&sum_v->AsAggregateExpression(),
                  relational_detail::ColAggKind::kSumDouble, 1)};

  const relational_detail::ColumnarStageSchedule num_sched =
      relational_detail::BuildColumnarStageSchedule(schema, numeric_preds,
                                                    num_keys, num_aggs);

  EXPECT_TRUE(num_sched.stage1b_len_only.empty());
  EXPECT_TRUE(num_sched.stage2_len_only.empty());

  const Expression sum_len = std::make_shared<AggregateExpression>(
      AggregationType::kSum,
      FunctionCallExp("octet_length", {ColumnValueExp("s")}), false);
  const std::vector<relational_detail::ColAggSpec> len_aggs = {
      MakeAggSpec(&sum_v->AsAggregateExpression(),
                  relational_detail::ColAggKind::kSumDouble, 1),
      MakeAggSpec(&sum_len->AsAggregateExpression(),
                  relational_detail::ColAggKind::kSumByteLen, 2)};

  const relational_detail::ColumnarStageSchedule len_sched =
      relational_detail::BuildColumnarStageSchedule(schema, numeric_preds,
                                                    num_keys, len_aggs);

  EXPECT_TRUE(len_sched.stage1b_len_only.empty());
  ASSERT_EQ(len_sched.stage2_len_only.size(), len_sched.stage2_cols.size());
  for (size_t i = 0; i < len_sched.stage2_cols.size(); ++i) {
    if (len_sched.stage2_cols[i] == 2) {
      EXPECT_EQ(len_sched.stage2_len_only[i], 1U);
    } else {
      EXPECT_EQ(len_sched.stage2_len_only[i], 0U);
    }
  }

  const std::string prefix = "tlcs_x20_cache_" + RandomString();
  auto db = Database::Create(prefix).MoveValue();
  constexpr int64_t kRows = 20000;
  double expected_sum = 0.0;
  int64_t expected_cnt = 0;
  {
    auto ctx = db->BeginContext();
    ASSERT_EQ(db->CreateTable(ctx, schema).GetStatus(), Status::kSuccess);
    auto table = db->GetTable(ctx, "t_x20").MoveValue();
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t k = i % 50;
      const double v = static_cast<double>((i % 100) + 1) * 0.25;
      if (k >= 10) {
        expected_sum += v;
        ++expected_cnt;
      }
      ASSERT_TRUE(
          table.Insert(ctx.txn_, Row({Value(k), Value(v), Value("row")}))
              .HasValue());
    }
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  {
    auto ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "t_x20"), Status::kSuccess);
    ASSERT_EQ(ctx.PreCommit(), Status::kSuccess);
  }

  auto& budget = ProcessMemoryBudget::Global();
  const size_t query_used_before = budget.QueryUsed();
  auto ctx = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  const auto cold =
      RunSql(&engine, &ctx, "SELECT COUNT(*), SUM(v) FROM t_x20 WHERE k >= 10");
  const auto warm =
      RunSql(&engine, &ctx, "SELECT COUNT(*), SUM(v) FROM t_x20 WHERE k >= 10");

  ASSERT_EQ(cold.size(), 1U);
  ASSERT_EQ(warm.size(), 1U);
  EXPECT_EQ(cold[0][0].AsInt64(), expected_cnt);
  EXPECT_EQ(warm[0][0].AsInt64(), expected_cnt);
  EXPECT_NEAR(cold[0][1].value.double_value, expected_sum, 1e-6);
  EXPECT_NEAR(warm[0][1].value.double_value, expected_sum, 1e-6);
  EXPECT_EQ(budget.QueryUsed(), query_used_before);
  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
