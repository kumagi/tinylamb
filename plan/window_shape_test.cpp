/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
// The plan half of the window operator's two memory shapes
// (plan/window_plan.hpp): which shape a row estimate selects, and the ordering
// contract that differs between them.
//
// What the plan layer owns:
//   * the memory policy (budget -> row capacity) and the estimate-driven
//     choice between the buffered and the spill-capable shape;
//   * the ordering claim: a buffered window still appends columns to the rows
//     its child produced, so it keeps the child's order, while a spill-capable
//     window emits one spill file at a time and must claim nothing -- the claim
//     is decided before the runtime row count is known, so a mis-estimate can
//     only be conservative;
//   * the condition that makes a spill split safe at all: every call has to
//     partition by the same expression list, because a row's spill file is
//     chosen from that one key.
//
// The operator half (executor/window_coeval_test.cpp and
// executor/detail/pipeline/pipeline_p3b_test.cpp) drives what the executor
// does with the policy it was handed.
#include <gtest/gtest.h>

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

Schema TwoColumnSchema() {
  return Schema(
      "t", {Column("g", ValueType::kInt64), Column("k", ValueType::kInt64)});
}

// ROW_NUMBER() OVER (PARTITION BY <key> [ORDER BY k]).
std::shared_ptr<WindowFunctionCallExpression> RowNumber(
    const std::string& partition_column, bool with_order) {
  auto window = std::make_shared<WindowFunctionCallExpression>();
  window->function = "ROW_NUMBER";
  window->partition_by = {ColumnValueExp(ColumnName(partition_column))};
  if (with_order) {
    WindowOrderTerm term;
    term.expression = ColumnValueExp(ColumnName("k"));
    window->order_by = {term};
  }
  return window;
}

// <function>(k) OVER (), or <function>() for the argument-free functions.
std::shared_ptr<WindowFunctionCallExpression> OverAll(
    const std::string& function) {
  auto window = std::make_shared<WindowFunctionCallExpression>();
  window->function = function;
  if (function != "ROW_NUMBER" && function != "COUNT") {
    window->args = {ColumnValueExp(ColumnName("k"))};
  }
  return window;
}

NamedExpression Output(const std::string& name,
                       std::shared_ptr<WindowFunctionCallExpression> window) {
  return {name, Expression(std::move(window))};
}

Plan OrderedLeaf() {
  Plan leaf = std::make_shared<ValuesPlan>(
      TwoColumnSchema(),
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{2})})});
  SortKey key;
  key.expression = ColumnValueExp(ColumnName("k"));
  return std::make_shared<SortPlan>(std::move(leaf), std::vector<SortKey>{key});
}

WindowMemoryPolicy SpillingPolicy() {
  WindowMemoryPolicy policy;
  policy.memory_budget_bytes = kWindowDefaultMemoryBudgetBytes;
  return policy;
}

}  // namespace

TEST(WindowShapeTest, PolicyPicksTheShapeFromTheRowEstimate) {
  const size_t capacity = WindowRowCapacity(SpillingPolicy());
  EXPECT_EQ(capacity,
            kWindowDefaultMemoryBudgetBytes / kWindowEstimatedRowBytes);
  // An unbounded policy is "buffered only" and can never be outgrown.
  EXPECT_EQ(WindowRowCapacity(WindowMemoryPolicy{}),
            std::numeric_limits<size_t>::max());
  // At the capacity the input still fits, so the buffered shape (which keeps
  // the child's order) survives; one row past it hands the node a budget.
  EXPECT_EQ(
      WindowPolicyForRows(static_cast<double>(capacity)).memory_budget_bytes,
      0U);
  EXPECT_NE(WindowPolicyForRows(static_cast<double>(capacity) + 1)
                .memory_budget_bytes,
            0U);
  // A NaN (degenerate) estimate must not turn the spilling shape on by
  // accident; an infinite estimate means "too big to fit" and spills.
  EXPECT_NE(WindowPolicyForRows(std::numeric_limits<double>::infinity())
                .memory_budget_bytes,
            0U);
  EXPECT_EQ(WindowPolicyForRows(std::numeric_limits<double>::quiet_NaN())
                .memory_budget_bytes,
            0U);
}

TEST(WindowShapeTest, InsertsAfterEmptyAnalyzeDoNotRestoreMeasuredStats) {
  const Schema sc = TwoColumnSchema();
  Table table(sc, 1);
  TableStatistics stats(sc);
  const auto empty = ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {},
                                               {}, {}, {}, 0.0);
  stats.Assign(0, {empty, empty});
  stats.SetModificationCount(20);

  const WindowPlan window(std::make_shared<FullScanPlan>(table, stats),
                          {Output("rn", RowNumber("g", true))});

  EXPECT_EQ(window.GetStats().Rows(), 20U);
  EXPECT_FALSE(window.GetStats().Column(0).IsMeasured());
  EXPECT_FALSE(window.GetStats().IsMeasured());
}

// Statistics of an empty ANALYZE followed by `inserted` rows.
TableStatistics EmptyAnalyzeThenInsert(const Schema& sc, uint64_t inserted) {
  const auto empty = ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {},
                                               {}, {}, {}, 0.0);
  TableStatistics stats(sc);
  stats.Assign(0, {empty, empty});
  stats.SetModificationCount(inserted);
  return stats;
}

TEST(WindowShapeTest, DataDependentOutputsStayUnmeasuredAfterEmptyAnalyze) {
  const Schema sc = TwoColumnSchema();
  Table table(sc, 1);
  const auto scan =
      std::make_shared<FullScanPlan>(table, EmptyAnalyzeThenInsert(sc, 20));
  auto rank = OverAll("ROW_NUMBER");
  rank->function = "RANK";
  rank->order_by = RowNumber("g", true)->order_by;
  auto count_k = OverAll("SUM");
  count_k->function = "COUNT";
  auto count_per_g = RowNumber("g", false);
  count_per_g->function = "COUNT";
  const std::vector<NamedExpression> outputs = {
      Output("total", OverAll("SUM")),
      Output("mean", OverAll("AVG")),
      Output("low", OverAll("MIN")),
      Output("rn", RowNumber("g", true)),
      Output("rank", rank),
      Output("count_k", count_k),
      Output("count_per_g", count_per_g),
  };

  const auto window = std::make_shared<WindowPlan>(scan, outputs);

  EXPECT_EQ(window->EmitRowCount(), 20U);
  EXPECT_FALSE(window->GetStats().IsMeasured());
  for (size_t i = 0; i < outputs.size(); ++i) {
    SCOPED_TRACE(outputs[i].name);
    EXPECT_TRUE(window->GetStats().Column(sc.ColumnCount() + i).Unmeasured());
    // A measured all-NULL column would prove these predicates (almost) empty.
    const auto positive = BinaryExpressionExp(
        ColumnValueExp(ColumnName(outputs[i].name)),
        BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{1})));
    EXPECT_GT(SelectionPlan(window, positive).EmitRowCount(), 1U);
  }
}

TEST(WindowShapeTest, RowCountOutputsStayMeasuredAfterEmptyAnalyze) {
  const Schema sc = TwoColumnSchema();
  Table table(sc, 1);
  const auto scan =
      std::make_shared<FullScanPlan>(table, EmptyAnalyzeThenInsert(sc, 1000));
  auto ordered = OverAll("ROW_NUMBER");
  ordered->order_by = RowNumber("g", true)->order_by;
  auto tile = OverAll("ROW_NUMBER");
  tile->function = "NTILE";
  tile->args = {ConstantValueExp(Value(int64_t{4}))};
  auto rank = OverAll("ROW_NUMBER");
  rank->function = "RANK";
  auto star = OverAll("COUNT");
  star->args = {ColumnValueExp(ColumnName("*"))};
  const auto window = std::make_shared<WindowPlan>(
      scan, std::vector<NamedExpression>{
                Output("star", star), Output("rn", OverAll("ROW_NUMBER")),
                Output("rn_ordered", ordered), Output("n", OverAll("COUNT")),
                Output("tile", tile), Output("rank", rank)});
  const auto rows = [&](const char* column, BinaryOperation op, int64_t v) {
    return SelectionPlan(window,
                         BinaryExpressionExp(ColumnValueExp(ColumnName(column)),
                                             op, ConstantValueExp(Value(v))))
        .EmitRowCount();
  };

  EXPECT_FALSE(window->GetStats().IsMeasured());
  for (const char* rn : {"rn", "rn_ordered"}) {
    SCOPED_TRACE(rn);
    EXPECT_EQ(rows(rn, BinaryOperation::kGreaterThan, 999), 1U);
    EXPECT_NEAR(
        static_cast<double>(rows(rn, BinaryOperation::kGreaterThanEquals, 996)),
        5.0, 1.0);
    EXPECT_NEAR(
        static_cast<double>(rows(rn, BinaryOperation::kLessThanEquals, 500)),
        500.0, 5.0);
  }
  for (const char* count : {"n", "star"}) {
    SCOPED_TRACE(count);
    EXPECT_EQ(rows(count, BinaryOperation::kEquals, 1000), 1000U);
    EXPECT_EQ(rows(count, BinaryOperation::kGreaterThan, 1000), 1U);
  }
  EXPECT_NEAR(static_cast<double>(rows("tile", BinaryOperation::kEquals, 2)),
              250.0, 5.0);
  EXPECT_EQ(rows("rank", BinaryOperation::kEquals, 1), 1000U);
}

TEST(WindowShapeTest, WindowOutputsFollowLiveRowsAfterDml) {
  const Schema sc = TwoColumnSchema();
  Table table(sc, 1);
  const auto constant = [](int64_t v) {
    const ValueFrequency all{Value(v), 100, false};
    return ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 1, {}, {all},
                                     {all}, {all}, 0.0, 0.0, 0.0, 8.0, 0, false,
                                     true);
  };
  const std::vector<NamedExpression> outputs = {Output("total", OverAll("SUM")),
                                                Output("n", OverAll("COUNT"))};
  // {total mutations, deletions} -> live rows.
  for (const auto& [mods, deleted, live] :
       std::vector<std::tuple<uint64_t, uint64_t, int64_t>>{
           {0, 0, 100}, {1900, 0, 2000}, {95, 95, 5}}) {
    SCOPED_TRACE(live);
    TableStatistics stats(sc);
    stats.Assign(100, {constant(1), constant(3)});
    stats.SetModificationCount(mods);
    stats.SetDeletedModificationCount(deleted);

    const WindowPlan window(std::make_shared<FullScanPlan>(table, stats),
                            outputs);

    EXPECT_EQ(window.EmitRowCount(), static_cast<size_t>(live));
    const auto& total = window.GetStats().Column(2).MostCommonValues();
    const auto& count = window.GetStats().Column(3).MostCommonValues();
    ASSERT_EQ(total.size(), 1U);
    ASSERT_EQ(count.size(), 1U);
    EXPECT_EQ(total.front().value, Value(live * 3));
    EXPECT_EQ(count.front().value, Value(live));
  }
}

TEST(WindowShapeTest, FixedWindowTypesSurvivePlanning) {
  auto rank = RowNumber("g", true);
  rank->function = "RANK";
  auto avg = RowNumber("g", false);
  avg->function = "AVG";
  avg->args = {ColumnValueExp(ColumnName("k"))};
  auto lag = RowNumber("g", true);
  lag->function = "LAG";
  lag->args = avg->args;

  WindowPlan plan(OrderedLeaf(), {Output("rn", rank), Output("mean", avg),
                                  Output("prev", lag)});

  EXPECT_EQ(plan.GetSchema().GetColumn(2).Type(), ValueType::kInt64);
  EXPECT_EQ(plan.GetSchema().GetColumn(3).Type(), ValueType::kDouble);
  EXPECT_EQ(plan.GetSchema().GetColumn(4).Type(), ValueType::kNull);
}

TEST(WindowShapeTest, DirectFloatingAggregatesPreserveType) {
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("v", ValueType::kDouble)});
  auto leaf = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(1), Value(2.5)})});
  std::vector<NamedExpression> outputs;
  for (const auto* fn : {"SUM", "MIN", "MAX", "AVG"}) {
    auto call = RowNumber("g", false);
    call->function = fn;
    call->args = {ColumnValueExp(ColumnName("v"))};
    outputs.push_back(Output(fn, call));
  }

  WindowPlan plan(leaf, outputs);

  for (size_t i = 0; i < outputs.size(); ++i)
    EXPECT_EQ(plan.GetSchema().GetColumn(i + 2).Type(), ValueType::kDouble);
}

TEST(WindowShapeTest, OnlyTheBufferedShapeKeepsTheChildOrderClaim) {
  const std::vector<Expression> required = {ColumnValueExp(ColumnName("k"))};
  const std::vector<bool> ascending = {true};
  std::vector<NamedExpression> outputs = {
      Output("$win0", RowNumber("g", /*with_order=*/true))};

  const auto buffered = std::make_shared<WindowPlan>(OrderedLeaf(), outputs);
  EXPECT_FALSE(buffered->SpillCapable());
  EXPECT_TRUE(buffered->IsOrderedBy(required, ascending));

  const auto spilling =
      std::make_shared<WindowPlan>(OrderedLeaf(), outputs, SpillingPolicy());
  EXPECT_TRUE(spilling->SpillCapable());
  // The spill shape emits one file at a time, so it cannot promise the child's
  // order.
  EXPECT_FALSE(spilling->IsOrderedBy(required, ascending));
  // A trivial requirement is still satisfied (nothing to deliver).
  EXPECT_TRUE(spilling->IsOrderedBy({}, {}));

  std::ostringstream buffered_dump;
  buffered->Dump(buffered_dump, 0);
  EXPECT_EQ(buffered_dump.str().find("spill"), std::string::npos)
      << buffered_dump.str();
  std::ostringstream spilling_dump;
  spilling->Dump(spilling_dump, 0);
  EXPECT_NE(spilling_dump.str().find("spill: partitions="), std::string::npos)
      << spilling_dump.str();
}

TEST(WindowShapeTest, SpillNeedsOnePartitionKeySharedByEveryCall) {
  std::vector<NamedExpression> same_key = {
      Output("$win0", RowNumber("g", /*with_order=*/true)),
      Output("$win1", RowNumber("g", /*with_order=*/false))};
  const auto shareable =
      std::make_shared<WindowPlan>(OrderedLeaf(), same_key, SpillingPolicy());
  EXPECT_TRUE(shareable->CallsShareOnePartitionKey());
  EXPECT_TRUE(shareable->SpillCapable());

  // Different PARTITION BY lists: a spill file chosen from one key could cut
  // the other call's partition in half, so the shape stays buffered.
  std::vector<NamedExpression> different_keys = {
      Output("$win0", RowNumber("g", /*with_order=*/true)),
      Output("$win1", RowNumber("k", /*with_order=*/false))};
  const auto unshareable = std::make_shared<WindowPlan>(
      OrderedLeaf(), different_keys, SpillingPolicy());
  EXPECT_FALSE(unshareable->CallsShareOnePartitionKey());
  EXPECT_FALSE(unshareable->SpillCapable());
  // No spill means the child's order survives even under a finite budget.
  EXPECT_TRUE(
      unshareable->IsOrderedBy({ColumnValueExp(ColumnName("k"))}, {true}));

  // No call at all is also not spillable: there is nothing to group.
  const auto empty = std::make_shared<WindowPlan>(
      OrderedLeaf(), std::vector<NamedExpression>{}, SpillingPolicy());
  EXPECT_FALSE(empty->CallsShareOnePartitionKey());
  EXPECT_FALSE(empty->SpillCapable());
}

TEST(WindowShapeTest, PreservesL4NormAndLinfExactUpperAcrossWindowPlan) {
  class StatsLeafPlan final : public PlanBase {
   public:
    StatsLeafPlan(Schema schema, TableStatistics stats, size_t rows)
        : schema_(std::move(schema)), stats_(std::move(stats)), rows_(rows) {}
    [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
    [[nodiscard]] const TableStatistics& GetStats() const override {
      return stats_;
    }
    [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
    [[nodiscard]] size_t AccessRowCount() const override { return rows_; }
    [[nodiscard]] size_t EmitRowCount() const override { return rows_; }
    void Dump(std::ostream& out, int indent) const override {
      out << Indent(static_cast<size_t>(indent)) << "StatsLeaf\n";
    }
    [[nodiscard]] std::string ToString() const override { return "StatsLeaf"; }

   private:
    Schema schema_;
    TableStatistics stats_;
    size_t rows_{0};
  };

  const Schema schema = TwoColumnSchema();
  ColumnStats g_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, /*nn=*/100, /*null=*/0, /*ndv=*/20, {}, {}, {}, {},
      0.0, 0.0, 0.0, 8.0, 0, false, true);
  g_cs.SetNormsV9(/*l1=*/100.0, /*l2=*/40.0, /*l4=*/25.0, /*linf=*/20.0,
                  /*l2_est=*/38.0, /*norms_exact_upper=*/true,
                  /*linf_exact_upper=*/true);

  ColumnStats k_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, /*nn=*/100, /*null=*/0, /*ndv=*/100, {}, {}, {}, {},
      0.0, 0.0, 0.0, 8.0, 0, false, true);
  k_cs.SetNormsV9(/*l1=*/100.0, /*l2=*/0.0, /*l4=*/0.0, /*linf=*/1.0,
                  /*l2_est=*/10.0, /*norms_exact_upper=*/false,
                  /*linf_exact_upper=*/true);

  TableStatistics st(schema);
  st.Assign(100, {std::move(g_cs), std::move(k_cs)});
  const Plan leaf = std::make_shared<StatsLeafPlan>(schema, std::move(st), 100);
  const std::vector<NamedExpression> outputs = {
      Output("rn", RowNumber("g", /*with_order=*/true))};

  const WindowPlan full_win(leaf, outputs);
  const ColumnStats& full_g = full_win.GetStats().Column(0);
  EXPECT_TRUE(full_g.NormsExactUpper());
  EXPECT_TRUE(full_g.LinfExactUpper());
  EXPECT_DOUBLE_EQ(full_g.DegreeL1Norm(), 100.0);
  EXPECT_DOUBLE_EQ(full_g.DegreeL2Norm(), 40.0);
  EXPECT_DOUBLE_EQ(full_g.DegreeL4Norm(), 25.0);
  EXPECT_DOUBLE_EQ(full_g.DegreeLinfNorm(), 20.0);
  EXPECT_DOUBLE_EQ(full_g.DegreeL2Est(), 38.0);

  const ColumnStats& full_k = full_win.GetStats().Column(1);
  EXPECT_FALSE(full_k.NormsExactUpper());
  EXPECT_TRUE(full_k.LinfExactUpper());
  EXPECT_DOUBLE_EQ(full_k.DegreeLinfNorm(), 1.0);

  // Ranking-limit subsetting also preserves exact upper-bound L4 and Linf.
  const WindowPlan topk_win(leaf, outputs, WindowMemoryPolicy{},
                            /*ranking_limit=*/2);
  const ColumnStats& topk_g = topk_win.GetStats().Column(0);
  EXPECT_TRUE(topk_g.NormsExactUpper());
  EXPECT_DOUBLE_EQ(topk_g.DegreeL4Norm(), 25.0);
  EXPECT_TRUE(topk_win.GetStats().Column(1).LinfExactUpper());
  EXPECT_DOUBLE_EQ(topk_win.GetStats().Column(1).DegreeLinfNorm(), 1.0);
}

TEST(WindowShapeTest, RankingLimitSlotPreservedAndClearedWithoutCap) {
  const Plan leaf =
      std::make_shared<ValuesPlan>(TwoColumnSchema(), std::vector<Row>{});
  const std::vector<NamedExpression> outputs = {
      Output("rn", RowNumber("g", /*with_order=*/true))};

  const WindowPlan no_cap_with_slot(leaf, outputs, WindowMemoryPolicy{},
                                    std::nullopt, size_t{0});
  const WindowPlan cap_only(leaf, outputs, WindowMemoryPolicy{}, size_t{3});
  const WindowPlan cap_and_slot(leaf, outputs, WindowMemoryPolicy{}, size_t{3},
                                size_t{0});

  EXPECT_EQ(no_cap_with_slot.RankingLimit(), std::nullopt);
  EXPECT_EQ(no_cap_with_slot.RankingLimitSlot(), std::nullopt);
  EXPECT_EQ(cap_only.RankingLimit(), std::optional<size_t>{3});
  EXPECT_EQ(cap_only.RankingLimitSlot(), std::nullopt);
  EXPECT_NE(cap_only.ToString().find("(ranking_limit=3)"), std::string::npos);
  EXPECT_EQ(cap_and_slot.RankingLimit(), std::optional<size_t>{3});
  EXPECT_EQ(cap_and_slot.RankingLimitSlot(), std::optional<size_t>{0});
  EXPECT_NE(cap_and_slot.ToString().find("(ranking_limit=3, slot=0)"),
            std::string::npos);
}

}  // namespace tinylamb
