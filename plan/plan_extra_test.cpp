/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/random_string.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "gtest/gtest.h"
#include "index/index.hpp"
#include "index/index_schema.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/derived_input_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/join_ce.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/minmax_index_plan.hpp"
#include "plan/multi_index_covering_scan_plan.hpp"
#include "plan/output_statistics.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/skip_scan_distinct_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/unnest_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "table/stats/extended_stats.hpp"
#include "table/stats/hll_sketch.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

Plan MakeValuesChild(size_t rows = 2) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  std::vector<Row> data;
  data.reserve(rows);
  for (size_t i = 0; i < rows; ++i) {
    data.emplace_back(Row({Value(static_cast<int64_t>(i)), Value("r")}));
  }
  return std::make_shared<ValuesPlan>(schema, std::move(data));
}

std::string DumpToString(const PlanBase& plan, int indent = 0) {
  std::ostringstream oss;
  plan.Dump(oss, indent);
  return oss.str();
}

// Leaf plan reporting the saturated SIZE_MAX row estimate that
// RecursiveCte/Product-style plans produce, to pin SamplePlan's narrowing.
class SaturatedRowsPlan final : public PlanBase {
 public:
  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return Stats();
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return LeafSchema();
  }
  [[nodiscard]] size_t AccessRowCount() const override {
    return std::numeric_limits<size_t>::max();
  }
  [[nodiscard]] size_t EmitRowCount() const override {
    return std::numeric_limits<size_t>::max();
  }
  void Dump(std::ostream& out, int indent) const override {
    out << Indent(static_cast<size_t>(indent)) << "Saturated\n";
  }
  [[nodiscard]] std::string ToString() const override { return "Saturated"; }

 private:
  static const Schema& LeafSchema() {
    static const Schema schema;
    return schema;
  }
  static const TableStatistics& Stats() {
    static const TableStatistics stats{LeafSchema()};
    return stats;
  }
};

}  // namespace

TEST(PlanAuditTest, SemiAndAntiApplyCannotExpandOuterCardinality) {
  const Plan outer = MakeValuesChild(3);
  const Plan inner = MakeValuesChild(2);
  for (JoinKind kind : {JoinKind::kSemi, JoinKind::kAnti, JoinKind::kInner}) {
    const ApplyPlan plan(outer, inner, Expression{}, kind);
    const size_t expected = kind == JoinKind::kInner ? 6 : 2;
    EXPECT_EQ(plan.EmitRowCount(), expected);
    EXPECT_EQ(plan.GetStats().Rows(), expected);
    if (kind != JoinKind::kInner) {
      EXPECT_LE(plan.EmitRowCount(), outer->EmitRowCount());
    }
  }
}

TEST(PlanAuditTest, SetCardinalityUsesEveryBranch) {
  const auto empty = MakeValuesChild(0);
  const auto left = MakeValuesChild(2);
  const auto right = MakeValuesChild(3);
  for (const auto kind :
       {SetOperationKind::kUnion, SetOperationKind::kUnionAll}) {
    SetOperationPlan plan({empty, right}, kind);
    EXPECT_EQ(plan.EmitRowCount(), 3U);
    EXPECT_EQ(plan.GetStats().Rows(), 3U);
  }
  for (const auto kind :
       {SetOperationKind::kIntersect, SetOperationKind::kIntersectAll}) {
    EXPECT_EQ(SetOperationPlan({right, left}, kind).EmitRowCount(), 2U);
    EXPECT_EQ(SetOperationPlan({right, empty}, kind).EmitRowCount(), 0U);
  }
}

TEST(PlanAuditTest, EmptySetOperationHasEmptyStatistics) {
  const SetOperationPlan plan({}, SetOperationKind::kUnionAll);
  EXPECT_EQ(plan.GetStats().Rows(), 0U);
  EXPECT_EQ(plan.EmitRowCount(), 0U);
  EXPECT_EQ(plan.GetSchema().ColumnCount(), 0U);
}

TEST(PlanAuditTest, MalformedMinMaxDescriptionDoesNotDereferenceExpression) {
  for (const Expression& expression :
       {Expression{}, ConstantValueExp(Value(1))}) {
    MinMaxIndexPlan plan(MakeValuesChild(), NamedExpression("x", expression), 0,
                         false);
    EXPECT_NE(plan.ToString().find("invalid aggregate"), std::string::npos);
    EXPECT_NE(DumpToString(plan).find("invalid aggregate"), std::string::npos);
  }
}

TEST(DistinctPlanExtraTest, DumpToStringAndDelegation) {
  Plan child = MakeValuesChild();
  DistinctPlan plain(child);
  EXPECT_EQ(plain.ToString(), "HashDistinct");
  EXPECT_FALSE(plain.HasDistinctOn());
  std::string dump = DumpToString(plain);
  EXPECT_NE(dump.find("HashDistinct"), std::string::npos);
  EXPECT_EQ(dump.find("on=["), std::string::npos);
  EXPECT_NE(dump.find("Values (rows=2)"), std::string::npos);

  // Delegation to the child for every structural property.
  EXPECT_EQ(plain.AccessRowCount(), 2U);
  EXPECT_EQ(plain.EmitRowCount(), 2U);
  EXPECT_EQ(plain.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(plain.ScanSource(), nullptr);
  EXPECT_TRUE(plain.IsOrderedBy({}, {}));
  EXPECT_TRUE(plain.IsOrderedBy({}, {}, {}));
  EXPECT_EQ(plain.Child().get(), child.get());

  DistinctPlan keyed(child, {ColumnValueExp("a")});
  EXPECT_TRUE(keyed.HasDistinctOn());
  ASSERT_EQ(keyed.DistinctOn().size(), 1U);
  dump = DumpToString(keyed);
  // 'a' also occurs in the "HashDistinct" header, so a bare find('a') is a
  // tautology. Look for the key column inside the "(on=[...])" region only.
  const size_t on_pos = dump.find("on=[");
  ASSERT_NE(on_pos, std::string::npos);
  const size_t close_pos = dump.find(']', on_pos);
  ASSERT_NE(close_pos, std::string::npos);
  EXPECT_LT(dump.find('a', on_pos), close_pos);
}

TEST(SortDistinctPlanExtraTest, DumpToStringAndDelegation) {
  Plan child = MakeValuesChild();
  SortDistinctPlan plan(child);
  EXPECT_EQ(plan.ToString(), "SortDistinct");
  std::string dump = DumpToString(plan);
  EXPECT_NE(dump.find("SortDistinct"), std::string::npos);
  EXPECT_NE(dump.find("Values (rows=2)"), std::string::npos);
  EXPECT_EQ(plan.AccessRowCount(), 2U);
  EXPECT_EQ(plan.EmitRowCount(), 2U);
  EXPECT_EQ(plan.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(plan.Child().get(), child.get());
}

TEST(SetOperationPlanExtraTest, SchemaCoercionAndErrors) {
  const Schema ints("t", {Column("a", ValueType::kInt64)});
  const Schema doubles("t", {Column("a", ValueType::kDouble)});
  Plan int_child =
      std::make_shared<ValuesPlan>(ints, std::vector<Row>{Row({Value(1)})});
  Plan double_child = std::make_shared<ValuesPlan>(
      doubles, std::vector<Row>{Row({Value(1.5)})});

  // INT64 + DOUBLE coerces to DOUBLE.
  SetOperationPlan coerced({int_child, double_child}, SetOperationKind::kUnion);
  ASSERT_EQ(coerced.GetSchema().ColumnCount(), 1U);
  EXPECT_EQ(coerced.GetSchema().GetColumn(0).Type(), ValueType::kDouble);

  // Identical types stay put.
  SetOperationPlan same({int_child, int_child}, SetOperationKind::kUnionAll);
  EXPECT_EQ(same.GetSchema().GetColumn(0).Type(), ValueType::kInt64);

  // Temporal + VARCHAR coerces to the temporal type in either order without
  // carrying a VARCHAR collation onto the temporal output column.
  Column ci_text("a", ValueType::kVarChar);
  ci_text.SetCollation(1);
  Plan text_child =
      std::make_shared<ValuesPlan>(Schema("t", {ci_text}), std::vector<Row>{});
  for (const ValueType tv :
       {ValueType::kDate, ValueType::kTimestamp, ValueType::kDatetime,
        ValueType::kTime, ValueType::kInterval}) {
    Plan temp_child = std::make_shared<ValuesPlan>(
        Schema("t", {Column("a", tv)}), std::vector<Row>{});
    for (const SetOperationKind kind :
         {SetOperationKind::kUnionAll, SetOperationKind::kUnion}) {
      const SetOperationPlan lhs({temp_child, text_child}, kind);
      const SetOperationPlan rhs({text_child, temp_child}, kind);
      EXPECT_EQ(lhs.GetSchema().GetColumn(0).Type(), tv);
      EXPECT_EQ(lhs.GetSchema().GetColumn(0).GetCollation(), 0U);
      EXPECT_EQ(rhs.GetSchema().GetColumn(0).Type(), tv);
      EXPECT_EQ(rhs.GetSchema().GetColumn(0).GetCollation(), 0U);
    }
  }

  const Schema wide(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  Plan wide_child = std::make_shared<ValuesPlan>(
      wide, std::vector<Row>{Row({Value(1), Value(2)})});
  // Width and emptiness are now validated by SetOperationExecutor at
  // execution time; the plan builds a best-effort schema without throwing
  // (no-exception-rule-migration.md).
  EXPECT_NO_THROW(
      SetOperationPlan({int_child, wide_child}, SetOperationKind::kUnion));
  EXPECT_NO_THROW(SetOperationPlan({}, SetOperationKind::kUnion));
}

TEST(SetOperationPlanExtraTest, UntypedNullArmAdoptsNativeTemporalType) {
  auto arm = [](Column col) -> Plan {
    return std::make_shared<ValuesPlan>(Schema("t", {std::move(col)}),
                                        std::vector<Row>{});
  };
  const auto tm = arm(Column("tm", ValueType::kTime));
  const auto dt = arm(Column("dt", ValueType::kDatetime));
  const auto null = arm(Column("first", ValueType::kNull));

  for (auto op : {SetOperationKind::kUnion, SetOperationKind::kUnionAll,
                  SetOperationKind::kIntersect, SetOperationKind::kExcept}) {
    const SetOperationPlan leading_null({null, tm, tm}, op);
    const SetOperationPlan inner_null({dt, null, dt}, op);

    const auto& first = leading_null.GetSchema().GetColumn(0);
    EXPECT_EQ(first.Name().name, "first");
    EXPECT_EQ(first.Type(), ValueType::kTime);
    EXPECT_EQ(inner_null.GetSchema().GetColumn(0).Type(), ValueType::kDatetime);
  }
}

TEST(SetOperationPlanExtraTest, RowCountsOrderingAndDump) {
  Plan left = MakeValuesChild(/*rows=*/2);
  Plan right = MakeValuesChild(/*rows=*/3);

  SetOperationPlan union_all({left, right}, SetOperationKind::kUnionAll);
  EXPECT_EQ(union_all.AccessRowCount(), 5U);
  EXPECT_EQ(union_all.EmitRowCount(), 5U);  // UNION ALL adds everything

  SetOperationPlan union_dedup({left, right}, SetOperationKind::kUnion);
  EXPECT_EQ(union_dedup.AccessRowCount(), 5U);
  EXPECT_EQ(union_dedup.EmitRowCount(),
            3U);  // exact multi-column HLL overlap (R2-P1-28)

  // ToString per operation kind.
  EXPECT_EQ(union_dedup.ToString(), "Union");
  EXPECT_EQ(SetOperationPlan({left}, SetOperationKind::kIntersect).ToString(),
            "Intersect");
  EXPECT_EQ(
      SetOperationPlan({left}, SetOperationKind::kIntersectAll).ToString(),
      "IntersectAll");
  EXPECT_EQ(SetOperationPlan({left}, SetOperationKind::kExcept).ToString(),
            "Except");
  EXPECT_EQ(SetOperationPlan({left}, SetOperationKind::kExceptAll).ToString(),
            "ExceptAll");
  EXPECT_EQ(union_all.ToString(), "UnionAll");

  // UNION ALL with ORDER BY runs as MergeAppend and claims the order.
  std::vector<SortKey> order{SortKey{.expression = ColumnValueExp("a"),
                                     .ascending = true,
                                     .nulls_first = std::nullopt}};
  SetOperationPlan merge_append({left, right}, SetOperationKind::kUnionAll,
                                order);
  EXPECT_EQ(merge_append.ToString(), "MergeAppend");
  EXPECT_TRUE(merge_append.IsOrderedBy({ColumnValueExp("a")}, {true}));
  EXPECT_TRUE(merge_append.IsOrderedBy({ColumnValueExp("a")}, {true}, {true}));
  EXPECT_FALSE(
      merge_append.IsOrderedBy({ColumnValueExp("a")}, {true}, {false}));
  EXPECT_FALSE(merge_append.IsOrderedBy({ColumnValueExp("a")}, {false}));
  EXPECT_FALSE(merge_append.IsOrderedBy({ColumnValueExp("b")}, {true}));
  EXPECT_FALSE(merge_append.IsOrderedBy(
      {ColumnValueExp("a"), ColumnValueExp("b")}, {true, true}));
  EXPECT_FALSE(merge_append.IsOrderedBy({ColumnValueExp("a")}, {true, false}));
  // Without order keys nothing is promised.
  EXPECT_FALSE(union_all.IsOrderedBy({ColumnValueExp("a")}, {true}));

  std::string dump = DumpToString(merge_append);
  EXPECT_NE(dump.find("MergeAppend\n"), std::string::npos);
  // Children render two columns deeper than the set-operation header.
  EXPECT_NE(dump.find("  Values (rows=2)"), std::string::npos);
  EXPECT_NE(dump.find("  Values (rows=3)"), std::string::npos);
  EXPECT_EQ(merge_append.Operation(), SetOperationKind::kUnionAll);
  EXPECT_EQ(merge_append.Children().size(), 2U);
  EXPECT_EQ(merge_append.OrderKeys().size(), 1U);
}

TEST(IncrementalSortPlanExtraTest, IsOrderedByNullsFirstAndDump) {
  Plan child = MakeValuesChild();
  std::vector<SortKey> prefix{SortKey{.expression = ColumnValueExp("a"),
                                      .ascending = true,
                                      .nulls_first = std::nullopt}};
  std::vector<SortKey> suffix{SortKey{.expression = ColumnValueExp("b"),
                                      .ascending = false,
                                      .nulls_first = std::nullopt}};
  IncrementalSortPlan plan(child, prefix, suffix);

  // A prefix of the composite key list satisfies ordering, while extra or
  // mismatched keys do not.
  EXPECT_TRUE(plan.IsOrderedBy({ColumnValueExp("a"), ColumnValueExp("b")},
                               {true, false}));
  EXPECT_TRUE(plan.IsOrderedBy({ColumnValueExp("a")}, {true}));
  EXPECT_FALSE(plan.IsOrderedBy(
      {ColumnValueExp("a"), ColumnValueExp("b"), ColumnValueExp("c")},
      {true, false, true}));
  EXPECT_FALSE(plan.IsOrderedBy({ColumnValueExp("a"), ColumnValueExp("b")},
                                {true, true}));
  EXPECT_FALSE(plan.IsOrderedBy({ColumnValueExp("b"), ColumnValueExp("a")},
                                {false, true}));

  // Three-arg overload: nulls_first defaults to the ascending direction, so
  // an explicit request must agree with the plan's effective placement.
  EXPECT_TRUE(plan.IsOrderedBy({ColumnValueExp("a"), ColumnValueExp("b")},
                               {true, false}, {std::nullopt, std::nullopt}));
  EXPECT_TRUE(plan.IsOrderedBy({ColumnValueExp("a"), ColumnValueExp("b")},
                               {true, false}, {true, false}));
  EXPECT_FALSE(plan.IsOrderedBy({ColumnValueExp("a"), ColumnValueExp("b")},
                                {true, false}, {false, std::nullopt}));
  // Trailing nulls_first entries fall back to the ascending direction, so a
  // short vector behaves exactly like the all-nullopt one.
  EXPECT_TRUE(plan.IsOrderedBy({ColumnValueExp("a"), ColumnValueExp("b")},
                               {true, false}, {true}));

  // ToString lists both key groups with their directions.
  const std::string expected =
      "IncrementalSort presorted=" + ColumnValueExp("a")->ToString() +
      " ASC sorting=" + ColumnValueExp("b")->ToString() + " DESC";
  EXPECT_EQ(plan.ToString(), expected);
  std::string dump = DumpToString(plan);
  EXPECT_NE(dump.find(expected), std::string::npos);

  // No prefix keys: only the sorting group is listed.
  IncrementalSortPlan bare(child, {}, suffix);
  EXPECT_EQ(bare.ToString(), "IncrementalSort sorting=" +
                                 ColumnValueExp("b")->ToString() + " DESC");
}

TEST(GroupByPlanExtraTest, DumpAndCardinalityCaps) {
  Plan child = MakeValuesChild(/*rows=*/4);
  GroupByPlan plan(child, nullptr,
                   Schema("out", {Column("c", ValueType::kInt64)}));
  EXPECT_EQ(plan.ToString(), "GroupByFinish");
  EXPECT_EQ(plan.EmitRowCount(), 1U);
  EXPECT_EQ(plan.AccessRowCount(), 4U);
  GroupByPlan grouped(child, nullptr,
                      Schema("out", {Column("c", ValueType::kInt64)}), true);
  EXPECT_EQ(grouped.EmitRowCount(), 4U);
  EXPECT_EQ(grouped.GetStats().Rows(), 4U);
  EXPECT_EQ(plan.GetSchema().ColumnCount(), 1U);
  EXPECT_EQ(plan.Child().get(), child.get());
  EXPECT_EQ(plan.Statement(), nullptr);
  std::string dump = DumpToString(plan);
  EXPECT_NE(dump.find("GroupByFinish"), std::string::npos);
  EXPECT_NE(dump.find("Values (rows=4)"), std::string::npos);
}

TEST(GroupByPlanExtraTest, EstimatesDistinctGroupsWithFdAndGuards) {
  const Schema sc(
      "t", {Column("id", ValueType::kInt64), Column("city", ValueType::kInt64),
            Column("state", ValueType::kInt64)});
  const Schema out_sc("out", {Column("city", ValueType::kInt64),
                              Column("state", ValueType::kInt64),
                              Column("cnt", ValueType::kInt64)});
  Table tbl(sc, 1);
  TableStatistics st(sc);
  st.Assign(4000,
            {ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 4000, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 50, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 10, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0)},
            0, true);
  st.SetFunctionalDepsForTesting({stats::FunctionalDependencyStat{
      .determinant_cols = {1}, .dependent_col = 2, .degree = 1.0}});
  const auto full = std::make_shared<FullScanPlan>(tbl, st);
  const auto narrowed =
      std::make_shared<FullScanPlan>(*full, std::vector<slot_t>{1, 2});
  TableStatistics unmeasured_st(sc);
  unmeasured_st.Assign(
      4000,
      {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64),
       ColumnStats(ValueType::kInt64)},
      0, false);
  const auto unmeasured = std::make_shared<FullScanPlan>(tbl, unmeasured_st);
  TableStatistics empty_st(sc);
  empty_st.Assign(0,
                  {ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {},
                                             {}, {}, 0.0),
                   ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {},
                                             {}, {}, 0.0),
                   ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {},
                                             {}, {}, 0.0)},
                  0, true);
  const auto empty = std::make_shared<FullScanPlan>(tbl, empty_st);
  const auto make_stmt = [](std::vector<Expression> keys) {
    auto s = std::make_shared<SelectStatement>();
    s->SetGroupBy(std::move(keys));
    return s;
  };
  const auto fd_stmt = make_stmt({ColumnValueExp(ColumnName("t", "city")),
                                  ColumnValueExp(ColumnName("t", "state"))});
  const auto having_stmt =
      make_stmt({ColumnValueExp(ColumnName("t", "city")),
                 ColumnValueExp(ColumnName("t", "state"))});
  having_stmt->SetHaving(BinaryExpressionExp(
      AggregateExpressionExp(AggregationType::kCount,
                             ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{1}))));
  const auto expr_stmt =
      make_stmt({BinaryExpressionExp(ColumnValueExp(ColumnName("t", "city")),
                                     BinaryOperation::kAdd,
                                     ConstantValueExp(Value(int64_t{1}))),
                 ColumnValueExp(ColumnName("t", "state"))});
  const auto group_by_all_stmt =
      make_stmt({ColumnValueExp(ColumnName("t", "city"))});
  group_by_all_stmt->SetGroupByAll(true);
  const auto empty_keys_stmt = std::make_shared<SelectStatement>();

  const GroupByPlan with_fd(narrowed, fd_stmt, out_sc, true);
  const GroupByPlan with_limit(narrowed, fd_stmt, out_sc, true, size_t{10});
  const GroupByPlan with_having(narrowed, having_stmt, out_sc, true);
  const GroupByPlan with_unmeasured(unmeasured, fd_stmt, out_sc, true);
  const GroupByPlan with_empty(empty, fd_stmt, out_sc, true);
  const GroupByPlan with_expr(narrowed, expr_stmt, out_sc, true);
  const GroupByPlan with_group_by_all(narrowed, group_by_all_stmt, out_sc,
                                      true);
  const GroupByPlan with_empty_keys(narrowed, empty_keys_stmt, out_sc, true);
  const GroupByPlan ungrouped(narrowed, fd_stmt, out_sc, false);

  EXPECT_EQ(with_fd.EmitRowCount(), 50U);
  EXPECT_EQ(with_limit.EmitRowCount(), 10U);
  EXPECT_EQ(with_having.EmitRowCount(), 50U);
  EXPECT_EQ(with_unmeasured.EmitRowCount(), 4000U);
  EXPECT_EQ(with_empty.EmitRowCount(), 0U);
  EXPECT_EQ(with_expr.EmitRowCount(), 4000U);
  EXPECT_EQ(with_group_by_all.EmitRowCount(), 4000U);
  EXPECT_EQ(with_empty_keys.EmitRowCount(), 4000U);
  EXPECT_EQ(ungrouped.EmitRowCount(), 1U);
}

class SkipScanDistinctPlanExtraTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "plan_extra-" + RandomString();
    db_ = Database::Create(prefix_).MoveValue();
    ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
    ASSIGN_OR_ASSERT_FAIL(
        Table, created,
        db_->CreateTable(*ctx_,
                         Schema("t", {Column("a", ValueType::kInt64),
                                      Column("b", ValueType::kVarChar)})));
    table_ = std::make_unique<Table>(std::move(created));
    index_ = std::make_unique<Index>("t_idx", std::vector<slot_t>{0}, 0);
  }
  void TearDown() override {
    ctx_.reset();
    index_.reset();
    table_.reset();
    db_->DeleteAll();
    db_.reset();
  }

  std::string prefix_;
  std::unique_ptr<Database> db_;
  std::unique_ptr<TransactionContext> ctx_;
  std::unique_ptr<Table> table_;
  std::unique_ptr<Index> index_;
};

TEST_F(SkipScanDistinctPlanExtraTest, NanGuardUsesProjectedKeyStatistics) {
  Index second_key("second_key", std::vector<slot_t>{1}, 0);
  const Schema projected("out", {Column("b", ValueType::kDouble)});
  TableStatistics stats(projected);
  auto column = ColumnStats::FromRawParts(
      ValueType::kDouble, 1, 0, 1, {},
      {{.value = Value(std::numeric_limits<double>::quiet_NaN()), .count = 1}},
      {}, {}, 0.0);
  stats.Assign(1, {column});
  SkipScanDistinctPlan plan(*table_, second_key, stats, true,
                            {NamedExpression("b", ColumnValueExp("b"))},
                            projected);
  EXPECT_FALSE(plan.IsOrderedBy({ColumnValueExp("b")}, {true}));
}

TEST_F(SkipScanDistinctPlanExtraTest, StatsDrivenRowCountsAndOrdering) {
  const Schema out("out", {Column("a", ValueType::kInt64)});
  TableStatistics stats(Schema("t", {Column("a", ValueType::kInt64)}));
  stats.Assign(123, {ColumnStats(ValueType::kInt64)});
  ASSERT_EQ(stats.Rows(), 123U);
  ASSERT_EQ(stats.Columns(), 1U);
  ASSERT_EQ(stats.Column(0).Distinct(), 0U);

  SkipScanDistinctPlan plan(*table_, *index_, stats, /*ascending=*/true,
                            {NamedExpression("a", ColumnValueExp("a"))}, out);

  EXPECT_EQ(plan.ToString(), "SkipScanDistinct");
  EXPECT_EQ(plan.AccessRowCount(), 123U);
  // Unknown NDV conservatively retains the input cardinality.
  EXPECT_EQ(plan.EmitRowCount(), 123U);
  EXPECT_EQ(plan.ScanSource(), table_.get());
  EXPECT_EQ(plan.GetStats().Rows(), 123U);
  EXPECT_EQ(plan.GetSchema().ColumnCount(), 1U);

  // Asc skip scan only claims the ascending order of its distinct column.
  EXPECT_TRUE(plan.IsOrderedBy({ColumnValueExp("a")}, {true}));
  EXPECT_TRUE(plan.IsOrderedBy({ColumnValueExp("a")}, {true}, {true}));
  EXPECT_FALSE(plan.IsOrderedBy({ColumnValueExp("a")}, {true}, {false}));
  EXPECT_FALSE(plan.IsOrderedBy({ColumnValueExp("a")}, {false}));
  EXPECT_FALSE(plan.IsOrderedBy({ColumnValueExp("b")}, {true}));
  EXPECT_FALSE(plan.IsOrderedBy({}, {}));

  std::string dump = DumpToString(plan);
  EXPECT_NE(dump.find("SkipScanDistinct"), std::string::npos);

  // A descending walk claims nothing.
  SkipScanDistinctPlan desc(*table_, *index_, stats, /*ascending=*/false,
                            {NamedExpression("a", ColumnValueExp("a"))}, out);
  EXPECT_FALSE(desc.IsOrderedBy({ColumnValueExp("a")}, {true}));

  // Empty input has no distinct rows.
  TableStatistics empty(Schema("none", {}));
  SkipScanDistinctPlan none(*table_, *index_, empty, true,
                            {NamedExpression("a", ColumnValueExp("a"))}, out);
  EXPECT_EQ(none.EmitRowCount(), 0U);
  EXPECT_EQ(none.AccessRowCount(), 0U);

  const size_t max_rows = std::numeric_limits<size_t>::max();
  stats.Assign(max_rows, {ColumnStats(ValueType::kInt64)});
  SkipScanDistinctPlan max_count(*table_, *index_, stats, true,
                                 {NamedExpression("a", ColumnValueExp("a"))},
                                 out);
  EXPECT_EQ(max_count.EmitRowCount(), max_rows);
}

TEST(PlanExtraTest, RelationRenamePreservesColumnTypeAndConstraint) {
  Column col1("c1", ValueType::kInt64, Constraint(Constraint::kUnique));
  col1.SetUnsigned(true);
  Column col2("c2", ValueType::kVarChar, Constraint(Constraint::kNothing));
  Schema src_schema("orig_table", {col1, col2});
  Plan values = std::make_shared<ValuesPlan>(src_schema, std::vector<Row>{});
  RelationRenamePlan rename(values, "renamed_alias", "orig_table");

  const Schema& renamed_schema = rename.GetSchema();
  ASSERT_EQ(renamed_schema.ColumnCount(), 2U);

  const Column& rcol1 = renamed_schema.GetColumn(0);
  EXPECT_EQ(rcol1.Name().schema, "renamed_alias");
  EXPECT_EQ(rcol1.Name().name, "c1");
  EXPECT_EQ(rcol1.Type(), ValueType::kInt64);
  EXPECT_TRUE(rcol1.IsUnsigned());
  EXPECT_TRUE(rcol1.GetConstraint().IsUnique());

  const Column& rcol2 = renamed_schema.GetColumn(1);
  EXPECT_EQ(rcol2.Name().schema, "renamed_alias");
  EXPECT_EQ(rcol2.Name().name, "c2");
  EXPECT_EQ(rcol2.Type(), ValueType::kVarChar);
  EXPECT_FALSE(rcol2.IsUnsigned());

  EXPECT_EQ(rename.ToString(), "Rename: orig_table AS renamed_alias");
}

TEST(PlanExtraTest, SamplePlanSaturatedChildRowCountStaysInRange) {
  const Plan child = std::make_shared<SaturatedRowsPlan>();
  const size_t saturated = std::numeric_limits<size_t>::max();

  TableSampleSpec percent_spec;
  percent_spec.method = TableSampleMethod::kBernoulli;
  percent_spec.unit = TableSampleUnit::kPercent;
  percent_spec.size = ConstantValueExp(Value(100));
  EXPECT_EQ(std::make_shared<SamplePlan>(child, percent_spec)->EmitRowCount(),
            saturated);

  // 50% of the saturated estimate lands on 2^63 -- the double input already
  // rounded SIZE_MAX up to 2^64, so the estimate stays approximate.
  TableSampleSpec half_spec = percent_spec;
  half_spec.size = ConstantValueExp(Value(50));
  EXPECT_EQ(std::make_shared<SamplePlan>(child, half_spec)->EmitRowCount(),
            size_t{1} << 63);

  // A UINT64 row limit at SIZE_MAX must not round up to 2^64 either.
  TableSampleSpec reservoir_spec;
  reservoir_spec.method = TableSampleMethod::kReservoir;
  reservoir_spec.unit = TableSampleUnit::kRows;
  reservoir_spec.size =
      ConstantValueExp(Value(static_cast<int64_t>(-1)).WithUnsigned());
  EXPECT_EQ(std::make_shared<SamplePlan>(child, reservoir_spec)->EmitRowCount(),
            saturated);
}

TEST(PlanExtraTest, RelationRenameTranslatesUnqualifiedOrderColumns) {
  Schema src_schema("orig_table", {Column("c1", ValueType::kInt64),
                                   Column("c2", ValueType::kInt64)});
  Plan values = std::make_shared<ValuesPlan>(src_schema, std::vector<Row>{});
  Plan sorted = std::make_shared<SortPlan>(
      values,
      std::vector<SortKey>{{ColumnValueExp(ColumnName("orig_table", "c1")),
                            true, std::nullopt}});
  RelationRenamePlan rename(sorted, "alias", "orig_table");

  EXPECT_TRUE(
      rename.IsOrderedBy({ColumnValueExp(ColumnName("alias", "c1"))}, {true}));
  EXPECT_TRUE(
      rename.IsOrderedBy({ColumnValueExp(ColumnName("", "c1"))}, {true}));
  EXPECT_TRUE(rename.IsOrderedBy({ColumnValueExp(ColumnName("", "c1"))}, {true},
                                 {true}));
  EXPECT_FALSE(
      rename.IsOrderedBy({ColumnValueExp(ColumnName("other", "c1"))}, {true}));
  EXPECT_FALSE(
      rename.IsOrderedBy({ColumnValueExp(ColumnName("", "c2"))}, {true}));
}

TEST(PlanExtraTest, ProjectionOrderChecksQualifierAndNullsFirstSize) {
  Schema src_schema("", {Column(ColumnName("t1", "id"), ValueType::kInt64),
                         Column(ColumnName("t2", "id"), ValueType::kInt64)});
  Plan values = std::make_shared<ValuesPlan>(src_schema, std::vector<Row>{});
  Plan sorted = std::make_shared<SortPlan>(
      values, std::vector<SortKey>{{ColumnValueExp(ColumnName("t1", "id")),
                                    true, std::nullopt}});
  ProjectionPlan projected(
      sorted,
      std::vector<NamedExpression>{
          NamedExpression("", ColumnValueExp(ColumnName("t1", "id"))),
          NamedExpression("id", ColumnValueExp(ColumnName("t2", "id")))});

  EXPECT_TRUE(
      projected.IsOrderedBy({ColumnValueExp(ColumnName("t1", "id"))}, {true}));
  EXPECT_FALSE(
      projected.IsOrderedBy({ColumnValueExp(ColumnName("t2", "id"))}, {true}));
  EXPECT_FALSE(
      projected.IsOrderedBy({ColumnValueExp(ColumnName("", "id"))}, {true}));
  EXPECT_FALSE(projected.IsOrderedBy({ColumnValueExp(ColumnName("t1", "id"))},
                                     {true}, {true, false}));
  EXPECT_TRUE(projected.IsOrderedBy({ColumnValueExp(ColumnName("t1", "id"))},
                                    {true}, {true}));
}

TEST(PlanExtraTest, ExplainPrintsBothEmptyAndPopulatedInfo) {
  Schema schema("items", {Column("id", ValueType::kInt64)});
  DummyScanPlan dummy;

  std::ostringstream empty_explain;
  dummy.Explain(empty_explain, 0);
  EXPECT_EQ(empty_explain.str(), "DummyScan (one row)");

  ValuesPlan values(schema, {Row({Value(int64_t{1})})});
  PlanExplainInfo info;
  info.rule_name = "values";
  info.physical_operator = "Values";
  info.required_properties = "none";
  info.provided_properties = "none";
  info.applied_rules = "rule_a,rule_b";
  values.SetExplainInfo(info);
  std::ostringstream populated_explain;
  values.Explain(populated_explain, 2);

  EXPECT_NE(populated_explain.str().find("Rule: values"), std::string::npos);
  EXPECT_NE(populated_explain.str().find("Physical operator: Values"),
            std::string::npos);
  EXPECT_NE(populated_explain.str().find("Applied rules: rule_a,rule_b"),
            std::string::npos);
  EXPECT_EQ(values.Rows().size(), 1U);
  EXPECT_TRUE(values.EnforcesDistinct());
  EXPECT_TRUE(values.IsOrderedBy({}, {}, {}));
  EXPECT_FALSE(values.IsOrderedBy({ColumnValueExp("id")}, {true}, {true}));
  EXPECT_TRUE(dummy.IsOrderedBy({}, {}, {}));
  EXPECT_TRUE(dummy.EnforcesDistinct());
  EXPECT_EQ(dummy.AccessRowCount(), 1U);
  EXPECT_EQ(dummy.EmitRowCount(), 1U);
  EXPECT_EQ(dummy.ScanSource(), nullptr);
}

TEST(PlanExtraTest, UnnestAndRecursiveCtePlanForwardParamsAndSchemas) {
  Schema base_schema("t", {Column("id", ValueType::kInt64)});
  Plan child = std::make_shared<ValuesPlan>(base_schema,
                                            std::vector<Row>{Row({Value(1)})});
  Expression param_expr =
      std::make_shared<ParameterSlot>(0, Value(int64_t{42}));
  Schema explicit_section(
      "arr", {Column(ColumnName("arr", "elem"), ValueType::kInt64)});

  UnnestPlan explicit_unnest(child, param_expr, "arr", "pos", explicit_section);
  EXPECT_TRUE(explicit_unnest.ContainsParameterSlots());
  std::vector<Expression> slots;
  size_t cursor = 0;
  EXPECT_TRUE(
      explicit_unnest.InstallParameterSlots({Value(9)}, &cursor, &slots));
  EXPECT_EQ(slots.size(), 1U);
  EXPECT_EQ(explicit_unnest.Alias(), "arr");
  EXPECT_EQ(explicit_unnest.OffsetAlias(), "pos");
  EXPECT_EQ(explicit_unnest.UnnestExpr().get(), param_expr.get());
  EXPECT_EQ(explicit_unnest.Child().get(), child.get());
  EXPECT_EQ(explicit_unnest.UnnestSection().ColumnCount(), 1U);
  EXPECT_EQ(explicit_unnest.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(explicit_unnest.ScanSource(), nullptr);
  EXPECT_EQ(explicit_unnest.EmitRowCount(), 10U);
  EXPECT_EQ(explicit_unnest.AccessRowCount(), 1U);
  EXPECT_NE(explicit_unnest.ToString().find("UnnestPlan"), std::string::npos);

  UnnestPlan inferred_unnest(nullptr, ConstantValueExp(Value(1)), "", "off",
                             Schema("", {}));
  EXPECT_EQ(inferred_unnest.GetSchema().ColumnCount(), 2U);
  EXPECT_FALSE(inferred_unnest.ContainsParameterSlots());

  Schema param_schema("p", {Column("x", ValueType::kInt64)});
  Expression child_param = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(1, Value(int64_t{0})));
  Plan filtered_child =
      std::make_shared<SelectionPlan>(child, child_param, child->GetStats());
  RecursiveDepthSpec depth{.column = "depth", .lower = 0, .upper = 5};
  RecursiveCtePlan cte(child, filtered_child, "r", nullptr, depth,
                       explicit_section);
  EXPECT_TRUE(cte.ContainsParameterSlots());
  slots.clear();
  cursor = 0;
  EXPECT_TRUE(cte.InstallParameterSlots({Value(1), Value(2)}, &cursor, &slots));
  EXPECT_EQ(cte.CteName(), "r");
  EXPECT_EQ(cte.Child().get(), child.get());
  const auto& depth_spec = cte.DepthSpec();
  ASSERT_TRUE(depth_spec.has_value());
  if (depth_spec.has_value()) {
    EXPECT_EQ(depth_spec->upper, 5);
  }
  EXPECT_EQ(cte.ScanSource(), nullptr);
  EXPECT_FALSE(cte.IsOrderedBy({}, {}, {}));
  EXPECT_FALSE(cte.IsOrderedBy({ColumnValueExp("x")}, {true}));
  EXPECT_FALSE(cte.EnforcesDistinct());
  EXPECT_NE(cte.ToString().find("RecursiveCtePlan"), std::string::npos);

  RecursiveCtePlan anchor_only(child, "r2", nullptr);
  EXPECT_EQ(anchor_only.GetSchema().ColumnCount(), 1U);
  EXPECT_FALSE(anchor_only.ContainsParameterSlots());
}

TEST(PlanExtraTest, MinMaxSampleApplyAndSortAccessorsCoverage) {
  Schema array_schema(
      "t", {Column("arr", ValueType::kArray), Column("v", ValueType::kInt64)});
  Plan child = std::make_shared<ValuesPlan>(array_schema, std::vector<Row>{});

  Expression max_arr =
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("arr"));
  Plan sel_param = std::make_shared<SelectionPlan>(
      child,
      BinaryExpressionExp(
          ColumnValueExp("v"), BinaryOperation::kEquals,
          std::make_shared<ParameterSlot>(0, Value(int64_t{0}))),
      child->GetStats());
  MinMaxIndexPlan mm(sel_param, NamedExpression("m", max_arr), 0, true);
  EXPECT_EQ(mm.GetSchema().GetColumn(0).Type(), ValueType::kArray);
  EXPECT_TRUE(mm.ContainsParameterSlots());
  std::vector<Expression> slots;
  size_t cursor = 0;
  EXPECT_TRUE(mm.InstallParameterSlots({Value(1)}, &cursor, &slots));
  EXPECT_EQ(mm.ValueSlot(), 0U);
  EXPECT_TRUE(mm.Reverse());
  EXPECT_EQ(mm.Child().get(), sel_param.get());
  EXPECT_EQ(mm.AccessRowCount(), 1U);
  EXPECT_EQ(mm.EmitRowCount(), 1U);
  EXPECT_NE(mm.ToString().find("MAX limit=1 reverse"), std::string::npos);

  MinMaxIndexPlan bad_mm(child, NamedExpression("x", ColumnValueExp("v")), 1,
                         false);
  EXPECT_EQ(bad_mm.ToString(), "MinMaxIndexScan invalid aggregate");

  TableSampleSpec res_spec;
  res_spec.method = TableSampleMethod::kReservoir;
  res_spec.size = ConstantValueExp(Value(int64_t{5}));
  res_spec.weight_alias = "w";
  res_spec.with_weight = true;
  SamplePlan res_sample(child, res_spec);
  EXPECT_EQ(res_sample.Child().get(), child.get());
  EXPECT_EQ(res_sample.Spec().method, TableSampleMethod::kReservoir);
  EXPECT_EQ(res_sample.Spec().weight_alias, "w");
  EXPECT_TRUE(res_sample.Spec().with_weight);
  EXPECT_EQ(res_sample.ScanSource(), nullptr);
  EXPECT_EQ(res_sample.AccessRowCount(), 0U);
  EXPECT_EQ(res_sample.OrderCollation(), Collation::kNone);
  EXPECT_FALSE(res_sample.OrderIsMeasured());
  EXPECT_FALSE(res_sample.IsOrderedBy({ColumnValueExp("v")}, {true}));
  EXPECT_FALSE(res_sample.IsOrderedBy({ColumnValueExp("v")}, {true}, {true}));
  EXPECT_FALSE(res_sample.EnforcesLimit(10, 0));
  Plan capped_child = std::make_shared<LimitPlan>(child, 10, 0);
  SamplePlan capped_sample(capped_child, res_spec);
  EXPECT_TRUE(capped_sample.EnforcesLimit(10, 0));
  EXPECT_FALSE(capped_sample.EnforcesLimit(10, 1));
  EXPECT_NE(res_sample.ToString().find("Sample"), std::string::npos);

  TableSampleSpec sys_spec;
  sys_spec.method = TableSampleMethod::kSystem;
  sys_spec.size = ConstantValueExp(Value(50.0));
  SamplePlan sys_sample(child, sys_spec);
  EXPECT_EQ(sys_sample.OrderCollation(), Collation::kNone);
  EXPECT_FALSE(sys_sample.OrderIsMeasured());
  EXPECT_FALSE(sys_sample.ContainsParameterSlots());

  ApplyPlan semi_apply(child, std::shared_ptr<const SelectStatement>{}, "sub",
                       nullptr, JoinKind::kSemi, array_schema);
  EXPECT_EQ(semi_apply.Kind(), JoinKind::kSemi);
  EXPECT_EQ(semi_apply.Alias(), "sub");
  EXPECT_EQ(semi_apply.Child().get(), child.get());
  EXPECT_EQ(semi_apply.InnerChild(), nullptr);
  EXPECT_EQ(semi_apply.InnerQuery(), nullptr);
  EXPECT_EQ(semi_apply.Predicate(), nullptr);
  EXPECT_EQ(semi_apply.GetSchema().ColumnCount(), 2U);
  EXPECT_NE(semi_apply.ToString().find("Apply"), std::string::npos);

  SortDistinctPlan sdist(child);
  EXPECT_EQ(sdist.Child().get(), child.get());
  EXPECT_EQ(sdist.ScanSource(), nullptr);
  EXPECT_TRUE(sdist.EnforcesDistinct());
  EXPECT_FALSE(sdist.EnforcesLimit(10, 0));
  SortDistinctPlan capped_sdist(capped_child);
  EXPECT_FALSE(capped_sdist.EnforcesLimit(10, 0));
  EXPECT_FALSE(capped_sdist.EnforcesLimit(10, 1));
  SortPlan capped_sort(capped_child, {SortKey{.expression = ColumnValueExp("v"),
                                              .ascending = true,
                                              .nulls_first = std::nullopt}});
  EXPECT_FALSE(capped_sort.EnforcesLimit(10, 0));
  EXPECT_FALSE(capped_sort.EnforcesLimit(10, 1));
  EXPECT_FALSE(sdist.ContainsParameterSlots());
  EXPECT_EQ(sdist.OrderCollation(), Collation::kNone);
  EXPECT_FALSE(sdist.OrderIsMeasured());
  EXPECT_FALSE(sdist.IsOrderedBy({ColumnValueExp("v")}, {true}));
  EXPECT_FALSE(sdist.IsOrderedBy({ColumnValueExp("v")}, {true}, {true}));

  DistinctPlan dist(child);
  EXPECT_TRUE(dist.EnforcesDistinct());
  EXPECT_FALSE(dist.HasDistinctOn());
  EXPECT_EQ(dist.Child().get(), child.get());
  EXPECT_EQ(dist.OrderCollation(), Collation::kNone);
  EXPECT_FALSE(dist.OrderIsMeasured());

  EmptyPlan empty(child);
  EXPECT_EQ(empty.ScanSource(), nullptr);
  EXPECT_EQ(empty.AccessRowCount(), 0U);
  EXPECT_EQ(empty.EmitRowCount(), 0U);
  EXPECT_TRUE(empty.EnforcesDistinct());
  EXPECT_TRUE(empty.EnforcesLimit(5, 3));
  EXPECT_TRUE(empty.IsOrderedBy({ColumnValueExp("v")}, {true}));
  EXPECT_TRUE(empty.IsOrderedBy({ColumnValueExp("v")}, {true}, {true}));
}

TEST(PlanExtraTest, BandRenameLimitAggregationAndScanRegressions) {
  Schema left_s(
      "l", {Column("k", ValueType::kInt64), Column("a", ValueType::kArray)});
  Schema right_s("r", {Column("k", ValueType::kInt64)});
  Plan sorted_l = std::make_shared<SortPlan>(
      std::make_shared<ValuesPlan>(left_s,
                                   std::vector<Row>{Row({Value(1), Value()})}),
      std::vector<SortKey>{{ColumnValueExp(ColumnName("l", "k")), true, true}});
  Plan sorted_r = std::make_shared<SortPlan>(
      std::make_shared<ValuesPlan>(right_s, std::vector<Row>{Row({Value(1)})}),
      std::vector<SortKey>{{ColumnValueExp(ColumnName("r", "k")), true, true}});

  Expression band_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("r", "k")));
  BandJoinPlan left_band(sorted_l, {ColumnName("l", "k")}, sorted_r,
                         {ColumnName("r", "k")}, JoinKind::kLeftOuter,
                         BinaryOperation::kLessThan, band_pred);
  EXPECT_FALSE(
      left_band.IsOrderedBy({ColumnValueExp(ColumnName("l", "k"))}, {true}));

  BandJoinPlan inner_band(sorted_l, {ColumnName("l", "k")}, sorted_r,
                          {ColumnName("r", "k")}, JoinKind::kInner,
                          BinaryOperation::kLessThan, band_pred);
  EXPECT_TRUE(
      inner_band.IsOrderedBy({ColumnValueExp(ColumnName("l", "k"))}, {true}));
  EXPECT_EQ(inner_band.Kind(), JoinKind::kInner);
  EXPECT_EQ(inner_band.Comparison(), BinaryOperation::kLessThan);
  EXPECT_EQ(inner_band.LeftKeys().size(), 1U);
  EXPECT_EQ(inner_band.RightKeys().size(), 1U);
  EXPECT_NE(inner_band.ToString().find("BandJoin"), std::string::npos);

  RelationRenamePlan renamed(sorted_l, "alias_l", "l");
  EXPECT_TRUE(renamed.IsOrderedBy({ColumnValueExp(ColumnName("alias_l", "k"))},
                                  {true}));
  EXPECT_EQ(renamed.OrderCollation(), Collation::kNone);
  EXPECT_FALSE(renamed.OrderIsMeasured());
  EXPECT_NE(renamed.ToString().find("Rename"), std::string::npos);

  LimitPlan limited(sorted_l, 5, 2);
  EXPECT_TRUE(limited.EnforcesLimit(5, 2));
  EXPECT_FALSE(limited.EnforcesLimit(4, 2));
  EXPECT_EQ(limited.LimitCount(), 5U);
  EXPECT_EQ(limited.LimitOffset(), 2U);
  EXPECT_EQ(limited.OrderCollation(), Collation::kNone);
  EXPECT_FALSE(limited.OrderIsMeasured());
  EXPECT_NE(limited.ToString().find("Limit"), std::string::npos);

  AggregatePayload agg_payload;
  agg_payload.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName("l", "k")))};
  agg_payload.aggregates = {
      NamedExpression("k", ColumnValueExp(ColumnName("l", "k"))),
      NamedExpression("a", ColumnValueExp(ColumnName("l", "a")))};
  AggregationPlan hash_agg(sorted_l, std::move(agg_payload),
                           AggregationStrategy::kHash);
  EXPECT_EQ(hash_agg.OrderCollation(), Collation::kNone);
  EXPECT_EQ(hash_agg.GetSchema().GetColumn(2).Type(), ValueType::kArray);

  std::string db_name = "plan_extra_db_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext ctx = db->BeginContext();
  Schema sc("t_cov",
            {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar),
             Column("c", ValueType::kDouble)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
  ASSERT_SUCCESS(db->CreateIndex(ctx, "t_cov", IndexSchema("idx_ac", {0, 2})));
  ASSERT_SUCCESS(db->CreateIndex(ctx, "t_cov", IndexSchema("idx_a", {0})));
  ASSERT_SUCCESS(db->CreateIndex(ctx, "t_cov", IndexSchema("idx_b", {1})));
  for (int i = 0; i < 5; ++i) {
    ASSERT_SUCCESS(
        tbl.Insert(ctx.txn_, Row({Value(int64_t{i}), Value("x"), Value(1.0)}))
            .GetStatus());
  }
  ASSERT_SUCCESS(ctx.PreCommit());
  TransactionContext ctx2 = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fresh_tbl,
                        ctx2.GetTable("t_cov"));
  TableStatistics stats(sc);
  FullScanPlan base_scan(*fresh_tbl, stats);
  FullScanPlan widened_subset(base_scan, std::vector<slot_t>{2});
  EXPECT_EQ(widened_subset.GetSchema().ColumnCount(), 1U);

  std::vector<BitmapIndexRange> multi_ranges;
  BitmapIndexRange r1;
  r1.index = &fresh_tbl->GetIndex(1);
  r1.begin_key = {Value(int64_t{1})};
  r1.end_key = {Value(int64_t{2})};
  BitmapIndexRange r2;
  r2.index = &fresh_tbl->GetIndex(2);
  r2.begin_key = {Value("x")};
  multi_ranges.push_back(std::move(r1));
  multi_ranges.push_back(std::move(r2));
  MultiIndexCoveringScanPlan mic(
      *fresh_tbl, stats, std::move(multi_ranges),
      BinaryExpressionExp(
          ColumnValueExp("a"), BinaryOperation::kEquals,
          std::make_shared<ParameterSlot>(0, Value(int64_t{0}))),
      2, 3);
  EXPECT_TRUE(mic.ContainsParameterSlots());
  std::vector<Expression> mic_slots;
  size_t mic_cursor = 0;
  EXPECT_TRUE(mic.InstallParameterSlots({Value(1)}, &mic_cursor, &mic_slots));
  EXPECT_EQ(mic.CoveredSlots().size(), 2U);
  EXPECT_EQ(mic.ScanSource(), fresh_tbl.get());
  EXPECT_NE(mic.ToString().find("MultiIndexCoveringScan"), std::string::npos);

  IndexScanPlan double_suffix(*fresh_tbl, fresh_tbl->GetIndex(0), stats,
                              {Value(int64_t{1})}, {Value(int64_t{2})}, true,
                              nullptr, {ColumnName("t_cov", "c")});
  EXPECT_FALSE(double_suffix.IsOrderedBy({ColumnValueExp("c")}, {true}));
  ASSERT_SUCCESS(ctx2.PreCommit());
  db->DeleteAll();
}

TEST(PlanExtraTest, PlanWrapperAccessorsAndSpillWindowCoverage) {
  Plan base = MakeValuesChild(2);
  Schema sc = base->GetSchema();
  std::vector<Expression> slots;
  size_t cursor = 0;

  EmptyPlan empty(base);
  EXPECT_EQ(empty.ScanSource(), nullptr);
  EXPECT_EQ(empty.GetStats().Rows(), 0U);
  EXPECT_EQ(empty.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(empty.AccessRowCount(), 0U);
  EXPECT_EQ(empty.EmitRowCount(), 0U);
  EXPECT_TRUE(empty.IsOrderedBy({}, {}));
  EXPECT_TRUE(empty.IsOrderedBy({}, {}, {}));
  EXPECT_TRUE(empty.EnforcesLimit(5, 0));
  EXPECT_TRUE(empty.EnforcesDistinct());

  DistinctPlan distinct(base);
  EXPECT_EQ(distinct.ScanSource(), nullptr);
  EXPECT_EQ(distinct.GetStats().Rows(), 2U);
  EXPECT_EQ(distinct.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(distinct.AccessRowCount(), 2U);
  EXPECT_EQ(distinct.EmitRowCount(), 2U);
  EXPECT_FALSE(distinct.IsOrderedBy({ColumnValueExp("a")}, {true}));
  EXPECT_FALSE(distinct.IsOrderedBy({ColumnValueExp("a")}, {true}, {true}));
  EXPECT_FALSE(distinct.EnforcesLimit(10, 0));
  EXPECT_FALSE(distinct.ContainsParameterSlots());
  EXPECT_TRUE(distinct.InstallParameterSlots({}, &cursor, &slots));

  SortDistinctPlan sort_distinct(base);
  EXPECT_EQ(sort_distinct.GetStats().Rows(), 2U);
  EXPECT_EQ(sort_distinct.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(sort_distinct.AccessRowCount(), 2U);
  EXPECT_EQ(sort_distinct.EmitRowCount(), 2U);
  EXPECT_TRUE(sort_distinct.InstallParameterSlots({}, &cursor, &slots));

  LimitPlan limit(base, 1, 0);
  EXPECT_EQ(limit.ScanSource(), nullptr);
  EXPECT_EQ(limit.GetStats().Rows(), 1U);
  EXPECT_EQ(limit.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(limit.AccessRowCount(), 2U);
  EXPECT_EQ(limit.EmitRowCount(), 1U);
  EXPECT_FALSE(limit.ContainsParameterSlots());
  EXPECT_TRUE(limit.InstallParameterSlots({}, &cursor, &slots));
  EXPECT_TRUE(limit.EnforcesDistinct());
  EXPECT_FALSE(LimitPlan(base, 2, 0).EnforcesDistinct());
  EXPECT_EQ(limit.Src().get(), base.get());

  RelationRenamePlan rename(base, "r", "t");
  EXPECT_EQ(rename.GetSource().get(), base.get());
  EXPECT_EQ(rename.ScanSource(), nullptr);
  EXPECT_EQ(rename.GetStats().Rows(), 2U);
  EXPECT_EQ(rename.AccessRowCount(), 2U);
  EXPECT_EQ(rename.EmitRowCount(), 2U);
  EXPECT_FALSE(rename.ContainsParameterSlots());
  EXPECT_TRUE(rename.InstallParameterSlots({}, &cursor, &slots));
  EXPECT_FALSE(rename.EnforcesLimit(10, 0));
  EXPECT_FALSE(rename.EnforcesDistinct());
  EXPECT_EQ(rename.RelationName(), "r");
  EXPECT_EQ(rename.PhysicalName(), "t");

  TopNPlan topn(base,
                {TopNKey{.expression = ColumnValueExp("a"),
                         .ascending = true,
                         .nulls_first = std::nullopt,
                         .collation = Collation::kNone}},
                1, 0);
  EXPECT_EQ(topn.ScanSource(), nullptr);
  EXPECT_EQ(topn.GetStats().Rows(), 1U);
  EXPECT_EQ(topn.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(topn.AccessRowCount(), 2U);
  EXPECT_TRUE(topn.EnforcesLimit(1, 0));
  EXPECT_TRUE(topn.EnforcesDistinct());
  EXPECT_EQ(topn.Child().get(), base.get());
  EXPECT_EQ(topn.Keys().size(), 1U);
  EXPECT_EQ(topn.Limit(), 1U);
  EXPECT_EQ(topn.Offset(), 0U);
  EXPECT_FALSE(topn.WithTies());

  IncrementalSortPlan inc(base,
                          {SortKey{.expression = ColumnValueExp("a"),
                                   .ascending = true,
                                   .nulls_first = std::nullopt,
                                   .collation = Collation::kCaseInsensitive}},
                          {SortKey{.expression = ColumnValueExp("b"),
                                   .ascending = false,
                                   .nulls_first = true,
                                   .collation = Collation::kNone}});
  EXPECT_FALSE(inc.ContainsParameterSlots());
  EXPECT_TRUE(inc.InstallParameterSlots({}, &cursor, &slots));
  EXPECT_EQ(inc.ScanSource(), nullptr);
  EXPECT_EQ(inc.GetStats().Rows(), 2U);
  EXPECT_EQ(inc.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(inc.AccessRowCount(), 2U);
  EXPECT_EQ(inc.EmitRowCount(), 2U);
  EXPECT_EQ(inc.Child().get(), base.get());
  EXPECT_EQ(inc.OrderCollation(), Collation::kCaseInsensitive);
  EXPECT_NE(inc.ToString().find("COLLATE und:ci"), std::string::npos);

  GroupByPlan groupby(base, std::shared_ptr<const SelectStatement>{}, sc,
                      /*grouped=*/false, /*finite_limit=*/size_t{1});
  EXPECT_EQ(groupby.ScanSource(), nullptr);
  EXPECT_EQ(groupby.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(groupby.GetStats().Rows(), 1U);
  EXPECT_EQ(groupby.AccessRowCount(), 2U);
  EXPECT_EQ(groupby.EmitRowCount(), 1U);
  EXPECT_EQ(groupby.Child().get(), base.get());
  EXPECT_EQ(groupby.Statement(), nullptr);
  EXPECT_FALSE(groupby.ContainsParameterSlots());
  EXPECT_TRUE(groupby.InstallParameterSlots({}, &cursor, &slots));
  EXPECT_EQ(groupby.ToString(), "GroupByFinish");
  std::ostringstream gb_dump;
  groupby.Dump(gb_dump, 0);
  EXPECT_NE(gb_dump.str().find("GroupByFinish"), std::string::npos);

  auto win_fn = std::make_shared<WindowFunctionCallExpression>();
  win_fn->function = "ROW_NUMBER";
  win_fn->partition_by = {ColumnValueExp("a")};
  win_fn->args = {std::make_shared<ParameterSlot>(0, Value(int64_t{1}))};
  WindowPlan spill_window(base, {NamedExpression("$win0", win_fn)},
                          WindowMemoryPolicy{.memory_budget_bytes = 64,
                                             .spill_partition_count = 4});
  EXPECT_TRUE(spill_window.SpillCapable());
  EXPECT_EQ(spill_window.ScanSource(), nullptr);
  EXPECT_EQ(spill_window.GetStats().Rows(), 2U);
  EXPECT_EQ(spill_window.GetSchema().ColumnCount(), 3U);
  EXPECT_EQ(spill_window.AccessRowCount(), 2U);
  EXPECT_EQ(spill_window.EmitRowCount(), 2U);
  EXPECT_EQ(spill_window.GetSource().get(), base.get());
  EXPECT_EQ(spill_window.WindowOutputs().size(), 1U);
  EXPECT_EQ(spill_window.Memory().spill_partition_count, 4U);
  EXPECT_EQ(spill_window.OrderCollation(), Collation::kNone);
  EXPECT_FALSE(spill_window.OrderIsMeasured());
  EXPECT_FALSE(spill_window.IsOrderedBy({ColumnValueExp("a")}, {true}, {true}));
  EXPECT_TRUE(spill_window.ContainsParameterSlots());
  slots.clear();
  cursor = 0;
  EXPECT_TRUE(
      spill_window.InstallParameterSlots({Value(int64_t{5})}, &cursor, &slots));
  std::ostringstream win_dump;
  spill_window.Dump(win_dump, 0);
  EXPECT_NE(win_dump.str().find("spill: partitions=4"), std::string::npos);

  Schema l_schema("l", {Column("k", ValueType::kInt64)});
  Schema r_schema("r", {Column("k", ValueType::kInt64)});
  Plan sorted_l = std::make_shared<SortPlan>(
      std::make_shared<ValuesPlan>(l_schema, std::vector<Row>{}),
      std::vector<SortKey>{
          SortKey{.expression = ColumnValueExp(ColumnName("l", "k")),
                  .ascending = true,
                  .nulls_first = std::nullopt,
                  .collation = Collation::kNone}});
  Plan sorted_r = std::make_shared<SortPlan>(
      std::make_shared<ValuesPlan>(r_schema, std::vector<Row>{}),
      std::vector<SortKey>{
          SortKey{.expression = ColumnValueExp(ColumnName("r", "k")),
                  .ascending = true,
                  .nulls_first = std::nullopt,
                  .collation = Collation::kNone}});
  Expression join_param = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kLessThan,
      std::make_shared<ParameterSlot>(0, Value(int64_t{9})));
  MergeJoinPlan merge_right(sorted_l, {ColumnName("l", "k")}, sorted_r,
                            {ColumnName("r", "k")}, JoinKind::kRightOuter,
                            join_param);
  EXPECT_FALSE(merge_right.IsOrderedBy({ColumnValueExp(ColumnName("l", "k"))},
                                       {true}, {true}));
  EXPECT_TRUE(merge_right.ContainsParameterSlots());
  slots.clear();
  cursor = 0;
  EXPECT_TRUE(
      merge_right.InstallParameterSlots({Value(int64_t{9})}, &cursor, &slots));
  EXPECT_EQ(merge_right.ScanSource(), nullptr);
  EXPECT_NE(merge_right.Residual(), nullptr);

  ApplyPlan correlated_apply(base, base,
                             std::shared_ptr<const SelectStatement>{}, "sub",
                             join_param, JoinKind::kInner, Schema{});
  std::ostringstream apply_dump;
  correlated_apply.Dump(apply_dump, 0);
  EXPECT_EQ(correlated_apply.InnerChild().get(), base.get());
  EXPECT_NE(apply_dump.str().find("ON "), std::string::npos);
}

TEST(PlanExtraTest, PlanExtraCoverageBoost) {
  Schema mixed_schema("t", {Column(ColumnName("", "unqual"), ValueType::kInt64),
                            Column(ColumnName("t", "a"), ValueType::kInt64),
                            Column(ColumnName("t", "b"), ValueType::kVarChar),
                            Column(ColumnName("t", "d"), ValueType::kDouble),
                            Column(ColumnName("t", "dt"), ValueType::kDate),
                            Column(ColumnName("t", "arr"), ValueType::kArray)});
  Plan child = std::make_shared<ValuesPlan>(mixed_schema, std::vector<Row>{});

  TableSampleSpec res_partitioned;
  res_partitioned.method = TableSampleMethod::kReservoir;
  res_partitioned.size = Value(int64_t{5}) == Value(int64_t{5})
                             ? ConstantValueExp(Value(int64_t{-1}))
                             : ConstantValueExp(Value(int64_t{1}));
  res_partitioned.partition_by = {ColumnValueExp("a")};
  SamplePlan sp_part(child, res_partitioned);
  EXPECT_EQ(sp_part.EmitRowCount(), 0U);

  TableSampleSpec res_null;
  res_null.method = TableSampleMethod::kReservoir;
  res_null.size = ConstantValueExp(Value());
  res_null.with_weight = true;
  res_null.weight_alias = "w";
  SamplePlan sp_null(child, res_null);
  EXPECT_EQ(sp_null.GetSchema().ColumnCount(), 7U);

  TableSampleSpec res_param;
  res_param.method = TableSampleMethod::kReservoir;
  res_param.size = std::make_shared<ParameterSlot>(0, Value(int64_t{2}));
  res_param.repeatable_seed =
      std::make_shared<ParameterSlot>(1, Value(int64_t{42}));
  res_param.partition_by = {
      std::make_shared<ParameterSlot>(2, Value(int64_t{1}))};
  SamplePlan sp_param(child, res_param);
  std::vector<Expression> sp_slots;
  size_t sp_cursor = 0;
  std::ostringstream sp_dump;
  sp_param.Dump(sp_dump, 0);
  EXPECT_TRUE(sp_param.ContainsParameterSlots());
  EXPECT_TRUE(sp_param.InstallParameterSlots(
      {Value(int64_t{2}), Value(int64_t{42}), Value(int64_t{1})}, &sp_cursor,
      &sp_slots));
  EXPECT_EQ(sp_slots.size(), 3U);
  EXPECT_NE(sp_dump.str().find("Sample:"), std::string::npos);

  TableSampleSpec sys_bad;
  sys_bad.method = TableSampleMethod::kSystem;
  sys_bad.size = ConstantValueExp(Value("bad"));
  SamplePlan sp_bad(child, sys_bad);
  EXPECT_EQ(sp_bad.EmitRowCount(), 0U);

  TableSampleSpec sys_over;
  sys_over.method = TableSampleMethod::kSystem;
  sys_over.size = ConstantValueExp(Value(150.0));
  SamplePlan sp_over(child, sys_over);
  EXPECT_EQ(sp_over.EmitRowCount(), 0U);

  TableSampleSpec sys_int;
  sys_int.method = TableSampleMethod::kSystem;
  sys_int.size = ConstantValueExp(Value(int64_t{50}));
  SamplePlan sp_int(child, sys_int);
  EXPECT_EQ(sp_int.EmitRowCount(), 0U);

  Schema l_schema("l", {Column("k", ValueType::kInt64)});
  Schema r_schema("r", {Column("k", ValueType::kInt64)});
  Plan non_empty_l = std::make_shared<ValuesPlan>(
      l_schema,
      std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})});
  Plan non_empty_r = std::make_shared<ValuesPlan>(
      r_schema,
      std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})});
  Expression param_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kLessThan,
      std::make_shared<ParameterSlot>(0, Value(int64_t{10})));

  BandJoinPlan band_outer(non_empty_l, {ColumnName("l", "k")}, non_empty_r,
                          {ColumnName("r", "k")}, JoinKind::kLeftOuter,
                          BinaryOperation::kLessThan, param_pred);
  EXPECT_FALSE(
      band_outer.IsOrderedBy({ColumnValueExp(ColumnName("l", "k"))}, {true}));
  EXPECT_EQ(band_outer.AccessRowCount(), 4U);
  EXPECT_EQ(band_outer.EmitRowCount(), 4U);
  EXPECT_TRUE(band_outer.ContainsParameterSlots());
  std::vector<Expression> band_slots;
  size_t band_cursor = 0;
  EXPECT_TRUE(band_outer.InstallParameterSlots({Value(int64_t{5})},
                                               &band_cursor, &band_slots));
  EXPECT_EQ(band_slots.size(), 1U);

  AggregatePayload agg_types;
  agg_types.group_keys = {NamedExpression("?", nullptr),
                          NamedExpression("a", ColumnValueExp("a"))};
  agg_types.aggregates = {
      NamedExpression("null_agg", nullptr),
      NamedExpression("d_passthru", ColumnValueExp(ColumnName("t", "d"))),
      NamedExpression("b_passthru", ColumnValueExp(ColumnName("t", "b"))),
      NamedExpression("dt_passthru", ColumnValueExp(ColumnName("t", "dt"))),
      NamedExpression("missing_passthru", ColumnValueExp("no_such_col")),
      NamedExpression("min_b", std::make_shared<AggregateExpression>(
                                   AggregationType::kMin,
                                   ColumnValueExp(ColumnName("t", "b")))),
      NamedExpression("max_dt", std::make_shared<AggregateExpression>(
                                    AggregationType::kMax,
                                    ColumnValueExp(ColumnName("t", "dt")))),
      NamedExpression("min_arr", std::make_shared<AggregateExpression>(
                                     AggregationType::kMin,
                                     ColumnValueExp(ColumnName("t", "arr")))),
      NamedExpression("min_missing", std::make_shared<AggregateExpression>(
                                         AggregationType::kMin,
                                         ColumnValueExp("no_such_col")))};
  AggregationPlan hash_agg(child, agg_types, AggregationStrategy::kHash);
  EXPECT_NE(hash_agg.ToString().find("HashAggregate"), std::string::npos);
  AggregationPlan stream_agg(child, agg_types, AggregationStrategy::kStream);
  EXPECT_NE(stream_agg.ToString().find("StreamAggregate"), std::string::npos);
  EXPECT_EQ(hash_agg.GetSchema().GetColumn(3).Type(), ValueType::kDouble);
  EXPECT_EQ(hash_agg.GetSchema().GetColumn(4).Type(), ValueType::kVarChar);
  EXPECT_EQ(hash_agg.GetSchema().GetColumn(5).Type(), ValueType::kDate);
  EXPECT_EQ(hash_agg.GetSchema().GetColumn(6).Type(), ValueType::kInt64);
  EXPECT_EQ(hash_agg.GetSchema().GetColumn(7).Type(), ValueType::kVarChar);
  EXPECT_EQ(hash_agg.GetSchema().GetColumn(8).Type(), ValueType::kDate);
  EXPECT_EQ(hash_agg.GetSchema().GetColumn(9).Type(), ValueType::kArray);
  EXPECT_EQ(hash_agg.GetSchema().GetColumn(10).Type(), ValueType::kInt64);

  MinMaxIndexPlan sum_invalid(
      child,
      NamedExpression(
          "s", std::make_shared<AggregateExpression>(
                   AggregationType::kSum, ColumnValueExp("no_such_col"))),
      0, false);
  EXPECT_EQ(sum_invalid.ToString(), "MinMaxIndexScan invalid aggregate");
  EXPECT_EQ(sum_invalid.GetSchema().GetColumn(0).Type(), ValueType::kInt64);

  DistinctPlan distinct_on(
      child, {ColumnValueExp("a"), nullptr,
              std::make_shared<ParameterSlot>(0, Value(int64_t{3}))});
  std::ostringstream dist_dump;
  distinct_on.Dump(dist_dump, 0);
  EXPECT_NE(dist_dump.str().find(", ?,"), std::string::npos);
  EXPECT_TRUE(distinct_on.ContainsParameterSlots());
  std::vector<Expression> dist_slots;
  size_t dist_cursor = 0;
  EXPECT_TRUE(distinct_on.InstallParameterSlots({Value(int64_t{3})},
                                                &dist_cursor, &dist_slots));
  EXPECT_EQ(dist_slots.size(), 1U);

  Plan int_col = std::make_shared<ValuesPlan>(
      Schema("i", {Column("x", ValueType::kInt64)}), std::vector<Row>{});
  Plan dbl_col = std::make_shared<ValuesPlan>(
      Schema("d", {Column("x", ValueType::kDouble)}), std::vector<Row>{});
  Expression order_param = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(0, Value(int64_t{1})));
  SetOperationPlan union_param({int_col, dbl_col}, SetOperationKind::kUnionAll,
                               {SortKey{.expression = order_param,
                                        .ascending = true,
                                        .nulls_first = std::nullopt,
                                        .collation = Collation::kNone}});
  EXPECT_EQ(union_param.GetSchema().GetColumn(0).Type(), ValueType::kDouble);
  EXPECT_TRUE(union_param.ContainsParameterSlots());
  EXPECT_FALSE(union_param.EnforcesDistinct());
  std::vector<Expression> union_slots;
  size_t union_cursor = 0;
  EXPECT_TRUE(union_param.InstallParameterSlots({Value(int64_t{1})},
                                                &union_cursor, &union_slots));
  EXPECT_EQ(union_slots.size(), 1U);

  IncrementalSortPlan inc_multi(child,
                                {SortKey{.expression = ColumnValueExp("a"),
                                         .ascending = true,
                                         .nulls_first = false,
                                         .collation = Collation::kNone},
                                 SortKey{.expression = nullptr,
                                         .ascending = false,
                                         .nulls_first = std::nullopt,
                                         .collation = Collation::kNone}},
                                {});
  EXPECT_NE(inc_multi.ToString().find("NULLS LAST,<null>"), std::string::npos);
}

TEST(PlanExtraTest, DistinctPlanOnlyForwardsSpillPreservedChildOrdering) {
  Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  Plan leaf = std::make_shared<ValuesPlan>(schema, std::vector<Row>{});

  Expression expr_key = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));
  Plan expr_sorted = MakeSortPlan(leaf,
                                  {SortKey{.expression = expr_key,
                                           .ascending = true,
                                           .nulls_first = std::nullopt,
                                           .collation = Collation::kNone}},
                                  10.0);
  DistinctPlan distinct_over_expr(expr_sorted);

  Expression col_a = ColumnValueExp(schema.GetColumn(0).Name());
  Plan col_sorted = MakeSortPlan(leaf,
                                 {SortKey{.expression = col_a,
                                          .ascending = true,
                                          .nulls_first = std::nullopt,
                                          .collation = Collation::kNone}},
                                 10.0);
  DistinctPlan distinct_over_col(col_sorted);

  EXPECT_TRUE(expr_sorted->IsOrderedBy({expr_key}, {true}));
  EXPECT_FALSE(distinct_over_expr.IsOrderedBy({expr_key}, {true}));
  EXPECT_TRUE(distinct_over_col.IsOrderedBy({col_a}, {true}));
}

TEST(PlanExtraTest, CrossStatsScaleBothInputsToLiveProduct) {
  const Schema lsc("l", {Column("k", ValueType::kInt64)});
  const Schema rsc("r", {Column("k", ValueType::kInt64)});
  Table lt(lsc, 1), rt(rsc, 2);
  TableStatistics lst(lsc), rst(rsc);
  lst.Assign(900, {plan_detail::MakeUniformIntRangeStats(1, 900, 900, 0)});
  lst.SetModificationCount(100);
  rst.Assign(0, {ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {},
                                           {}, {}, 0.0)});
  rst.SetModificationCount(10);
  const Plan l = std::make_shared<FullScanPlan>(lt, lst);
  const Plan r = std::make_shared<FullScanPlan>(rt, rst);
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k")),
                          BinaryOperation::kAdd,
                          ColumnValueExp(ColumnName("r", "k"))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{10})));

  const auto cross = std::make_shared<ProductPlan>(l, r);
  const ProductPlan reversed(r, l);
  const SelectionPlan filtered(cross, pred);

  EXPECT_EQ(cross->GetStats().Rows(), 10000U);
  EXPECT_EQ(cross->GetStats().LiveRows(), cross->EmitRowCount());
  EXPECT_EQ(cross->GetStats().Column(0).NonNullCount(), 10000U);
  EXPECT_FALSE(cross->GetStats().Column(1).IsMeasured());
  EXPECT_EQ(reversed.GetStats().Rows(), 10000U);
  EXPECT_FALSE(reversed.GetStats().Column(0).IsMeasured());
  EXPECT_EQ(reversed.GetStats().Column(1).NonNullCount(), 10000U);
  EXPECT_GT(filtered.EmitRowCount(), 0U);
}

TEST(PlanExtraTest, DerivedInputEmitsLiveRows) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const auto rows = [&](size_t analyzed, uint64_t mods, uint64_t deleted) {
    TableStatistics stats(schema);
    stats.Assign(analyzed,
                 {ColumnStats::FromRawParts(ValueType::kInt64, analyzed, 0,
                                            analyzed, {}, {}, {}, {}, 0.0)},
                 0, true);
    stats.SetModificationCount(mods);
    stats.SetDeletedModificationCount(deleted);
    return DerivedInputPlan(nullptr,
                            {.schema = schema, .stats = std::move(stats)})
        .EmitRowCount();
  };

  EXPECT_EQ(rows(0, 0, 0), 0U);
  EXPECT_EQ(rows(0, 16, 0), 16U);
  EXPECT_EQ(rows(400, 380, 380), 20U);
  EXPECT_EQ(rows(20, 380, 0), 400U);
  EXPECT_EQ(rows(20, 0, 0), 20U);
}

TEST(PlanExtraTest, JoinedStatsIgnoresEmptyAnalyzeAfterInserts) {
  const Schema lsc("l", {Column("k", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  TableStatistics lst(lsc), rst(rsc);
  lst.Assign(1000, {plan_detail::MakeUniformIntRangeStats(1, 1000, 1000, 0)});
  const auto empty =
      ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {}, {}, {}, 0.0,
                                0.0, 0.0, 0.0, 0, /*norms_exact_upper=*/true);
  rst.Assign(0, {empty, empty});
  rst.SetModificationCount(500);
  const std::vector<ColumnName> lk{ColumnName("l", "k")};
  const std::vector<ColumnName> rk{ColumnName("r", "k")};

  const auto joined =
      plan_detail::JoinedStats(lst, lsc, rst, rsc, JoinKind::kInner, 500, lk,
                               rk, {.left_unique_on_keys = true});
  const auto reversed =
      plan_detail::JoinedStats(rst, rsc, lst, lsc, JoinKind::kInner, 500, rk,
                               lk, {.right_unique_on_keys = true});
  const auto semi = plan_detail::JoinedStats(lst, lsc, rst, rsc,
                                             JoinKind::kSemi, 500, lk, rk);

  EXPECT_EQ(joined.Column(0).Distinct(), 500U);
  EXPECT_EQ(reversed.Column(2).Distinct(), 500U);
  EXPECT_EQ(semi.Column(0).Distinct(), 500U);
  EXPECT_FALSE(joined.IsMeasured());
  for (size_t i = 0; i < 2; ++i) {
    EXPECT_FALSE(joined.Column(i + 1).IsMeasured());
    EXPECT_FALSE(joined.Column(i + 1).NormsExactUpper());
    EXPECT_FALSE(reversed.Column(i).IsMeasured());
    EXPECT_FALSE(reversed.Column(i).NormsExactUpper());
  }
}

TEST(PlanExtraTest, JoinedStatsClampsKeysIntersectsBoundsAndPadsOuterNulls) {
  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("w", ValueType::kInt64)});
  TableStatistics lst(lsc);
  lst.Assign(
      100,
      {ColumnStats::FromRawParts(
           ValueType::kInt64, 80, 20, 50, {},
           {ValueFrequency{.value = Value(int64_t{1}), .count = 2}},
           {ValueFrequency{.value = Value(int64_t{100}), .count = 2}}, {}, 1.0,
           12.0, 4.0, 8.0, 0, /*norms_exact_upper=*/true, /*is_measured=*/true,
           /*is_non_decreasing=*/true, /*base_domain_ndv=*/500),
       ColumnStats::FromRawParts(ValueType::kInt64, 90, 10, 40, {}, {}, {}, {},
                                 0.0, 10.0, 3.0, 8.0, 0, true, true, true)},
      /*layout_generation=*/7, /*is_measured=*/true);
  TableStatistics rst(rsc);
  rst.Assign(
      50,
      {ColumnStats::FromRawParts(
           ValueType::kInt64, 45, 5, 10, {},
           {ValueFrequency{.value = Value(int64_t{40}), .count = 5}},
           {ValueFrequency{.value = Value(int64_t{200}), .count = 5}}, {}, 1.0,
           15.0, 5.0, 8.0, 0, /*norms_exact_upper=*/true, /*is_measured=*/true,
           /*is_non_decreasing=*/true, /*base_domain_ndv=*/200),
       ColumnStats::FromRawParts(ValueType::kInt64, 50, 0, 25, {}, {}, {}, {},
                                 0.0, 7.0, 2.0, 8.0, 0, true, true, true)},
      /*layout_generation=*/9, /*is_measured=*/true);

  const TableStatistics inner =
      plan_detail::JoinedStats(lst, lsc, rst, rsc, JoinKind::kInner, 60,
                               {ColumnName("l", "k")}, {ColumnName("r", "k")});
  const TableStatistics inner_uniq_r = plan_detail::JoinedStats(
      lst, lsc, rst, rsc, JoinKind::kInner, 60, {ColumnName("l", "k")},
      {ColumnName("r", "k")}, {.right_unique_on_keys = true});
  const std::vector<bool> ns{true};
  const TableStatistics inner_ns = plan_detail::JoinedStats(
      lst, lsc, rst, rsc, JoinKind::kInner, 60, {ColumnName("l", "k")},
      {ColumnName("r", "k")}, {.key_null_safe = &ns});
  const TableStatistics left_outer = plan_detail::JoinedStats(
      lst, lsc, rst, rsc, JoinKind::kLeftOuter, 100, {ColumnName("l", "k")},
      {ColumnName("r", "k")}, {.unmatched_left = 40});
  const TableStatistics full_outer = plan_detail::JoinedStats(
      lst, lsc, rst, rsc, JoinKind::kFullOuter, 110, {ColumnName("l", "k")},
      {ColumnName("r", "k")}, {.unmatched_left = 40, .unmatched_right = 10});

  EXPECT_EQ(inner.LayoutGeneration(), 0U);
  EXPECT_EQ(inner.Column(0).NullCount(), 0U);
  EXPECT_EQ(inner.Column(0).NonNullCount(), 60U);
  EXPECT_LE(inner.Column(0).Distinct(), 10U);
  EXPECT_EQ(inner.Column(0).BaseDomainNdv(), 500U);
  EXPECT_EQ(inner.Column(2).NullCount(), 0U);
  EXPECT_LE(inner.Column(2).Distinct(), 10U);
  EXPECT_EQ(inner.Column(2).BaseDomainNdv(), 200U);
  ASSERT_FALSE(inner.Column(0).LowestValues().empty());
  ASSERT_FALSE(inner.Column(0).HighestValues().empty());
  EXPECT_EQ(inner.Column(0).LowestValues().front().value, Value(int64_t{40}));
  EXPECT_EQ(inner.Column(0).HighestValues().front().value, Value(int64_t{100}));
  EXPECT_FALSE(inner.Column(0).IsNonDecreasing());
  EXPECT_FALSE(inner.Column(0).NormsExactUpper());
  EXPECT_FALSE(inner.Column(2).NormsExactUpper());
  EXPECT_TRUE(inner_uniq_r.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(inner_uniq_r.Column(0).DegreeLinfNorm(), 4.0);
  EXPECT_FALSE(inner_uniq_r.Column(0).IsNonDecreasing());
  EXPECT_FALSE(inner_uniq_r.Column(2).NormsExactUpper());
  EXPECT_GT(inner_ns.Column(0).NullCount(), 0U);
  EXPECT_EQ(left_outer.Column(0).NullCount(), 20U);
  EXPECT_EQ(left_outer.Column(2).NullCount(), 40U);
  EXPECT_EQ(left_outer.Column(2).NonNullCount(), 60U);
  EXPECT_EQ(left_outer.Column(3).NullCount(), 40U);
  EXPECT_GE(full_outer.Column(0).NullCount(), 10U);
  EXPECT_GE(full_outer.Column(3).NullCount(), 40U);

  Table ltbl(lsc, 1);
  Table rtbl(rsc, 2);
  ProductPlan pp(std::make_shared<FullScanPlan>(ltbl, lst),
                 {ColumnName("l", "k")},
                 std::make_shared<FullScanPlan>(rtbl, rst),
                 {ColumnName("r", "k")}, JoinKind::kInner, size_t{60});
  EXPECT_EQ(pp.GetStats().Column(0).NullCount(), 0U);
  pp.SetJoinNotes({true}, nullptr);
  EXPECT_GT(pp.GetStats().Column(0).NullCount(), 0U);

  const Schema r_uniq_sc(
      "ru", {Column("k", ValueType::kInt64, Constraint(Constraint::kUnique)),
             Column("v", ValueType::kInt64)});
  const Schema r_pk_sc("rp", {Column("k", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey)),
                              Column("v", ValueType::kInt64)});
  Table r_uniq_tbl(r_uniq_sc, 3);
  Table r_pk_tbl(r_pk_sc, 4);
  const Index r_uniq_idx("idx_ru_k", {0}, 10, {}, IndexMode::kUnique);
  const Index r_pk_idx("idx_rp_k", {0}, 11, {}, IndexMode::kUnique);
  ProductPlan lk_uniq(std::make_shared<FullScanPlan>(ltbl, lst),
                      {ColumnName("l", "k")}, r_uniq_tbl, r_uniq_idx,
                      {ColumnName("ru", "k")}, rst, size_t{60});
  ProductPlan lk_pk(std::make_shared<FullScanPlan>(ltbl, lst),
                    {ColumnName("l", "k")}, r_pk_tbl, r_pk_idx,
                    {ColumnName("rp", "k")}, rst, size_t{60});
  EXPECT_TRUE(lk_uniq.GetStats().Column(0).NormsExactUpper());
  EXPECT_TRUE(lk_pk.GetStats().Column(0).NormsExactUpper());
  lk_uniq.SetJoinNotes({true}, nullptr);
  lk_pk.SetJoinNotes({true}, nullptr);
  EXPECT_FALSE(lk_uniq.GetStats().Column(0).NormsExactUpper());
  EXPECT_TRUE(lk_pk.GetStats().Column(0).NormsExactUpper());
}

TEST(PlanExtraTest, DistinctPlanDoesNotYaoShrinkKeyNdv) {
  const Schema sc1("t", {Column("a", ValueType::kInt64)});
  Table tbl1(sc1, 1);
  TableStatistics st1(sc1);
  st1.Assign(1000,
             {ColumnStats::FromRawParts(
                 ValueType::kInt64, 950, 50, 100, {},
                 {ValueFrequency{.value = Value(int64_t{1}), .count = 10}},
                 {ValueFrequency{.value = Value(int64_t{100}), .count = 10}},
                 {ValueFrequency{.value = Value(int64_t{7}), .count = 25}}, 0.0,
                 95.0, 25.0, 8.0, 0, false, true, true, 500)},
             3, true);
  const Schema sc2(
      "t2", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  Table tbl2(sc2, 2);
  TableStatistics st2(sc2);
  st2.Assign(1000,
             {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 50, {}, {},
                                        {}, {}, 0.0, 0.0, 0.0, 8.0),
              ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 50, {}, {},
                                        {}, {}, 0.0, 0.0, 0.0, 8.0)},
             3, true);
  TableStatistics all_null(sc1);
  all_null.Assign(10,
                  {ColumnStats::FromRawParts(ValueType::kInt64, 0, 10, 0, {},
                                             {}, {}, {}, 0.0)},
                  0, true);

  const DistinctPlan d1(std::make_shared<FullScanPlan>(tbl1, st1));
  const DistinctPlan d2(std::make_shared<FullScanPlan>(tbl2, st2));
  const DistinctPlan d_on(std::make_shared<FullScanPlan>(tbl2, st2),
                          {ColumnValueExp(ColumnName("t2", "a"))});
  const DistinctPlan d_null(std::make_shared<FullScanPlan>(tbl1, all_null));

  EXPECT_EQ(d1.GetStats().Column(0).NullCount(), 1U);
  EXPECT_EQ(d1.GetStats().Column(0).NonNullCount(), 100U);
  EXPECT_EQ(d1.GetStats().Column(0).Distinct(), 100U);
  EXPECT_FALSE(d1.GetStats().Column(0).NormsExactUpper());
  EXPECT_FALSE(d1.GetStats().Column(0).IsNonDecreasing());
  EXPECT_DOUBLE_EQ(d1.GetStats().Column(0).DegreeLinfNorm(), 1.0);
  EXPECT_DOUBLE_EQ(d1.GetStats().Column(0).DegreeL2Norm(), 10.0);
  EXPECT_EQ(d1.GetStats().Column(0).BaseDomainNdv(), 500U);
  ASSERT_EQ(d1.GetStats().Column(0).LowestValues().size(), 1U);
  EXPECT_EQ(d1.GetStats().Column(0).LowestValues().front().count, 1U);
  ASSERT_EQ(d1.GetStats().Column(0).MostCommonValues().size(), 1U);
  EXPECT_EQ(d1.GetStats().Column(0).MostCommonValues().front().count, 1U);
  EXPECT_EQ(d2.GetStats().Column(0).Distinct(),
            std::min<size_t>(50U, d2.GetStats().Rows()));
  EXPECT_EQ(d2.GetStats().Column(1).Distinct(),
            std::min<size_t>(50U, d2.GetStats().Rows()));
  EXPECT_EQ(d_on.GetStats().Column(0).Distinct(), 50U);
  EXPECT_FALSE(d_on.GetStats().Column(0).NormsExactUpper());
  EXPECT_LT(d_on.GetStats().Column(1).Distinct(), 50U);
  EXPECT_EQ(d_null.GetStats().Column(0).NonNullCount(), 0U);
  EXPECT_EQ(d_null.GetStats().Column(0).Distinct(), 0U);

  std::vector<ValueFrequency> many_mcvs;
  many_mcvs.push_back(ValueFrequency{.value = Value(int64_t{0}), .count = 0});
  for (int64_t v = 1; v <= 10; ++v) {
    many_mcvs.push_back(ValueFrequency{.value = Value(v), .count = 2});
  }
  std::vector<ValueFrequency> many_hi;
  for (int64_t v = 96; v <= 100; ++v) {
    many_hi.push_back(ValueFrequency{.value = Value(v), .count = 2});
  }
  TableStatistics capped_st(sc1);
  capped_st.Assign(
      5,
      {ColumnStats::FromRawParts(ValueType::kInt64, 5, 0, 3, {}, {},
                                 std::move(many_hi), std::move(many_mcvs), 0.0,
                                 0.0, 0.0, 8.0, 0, false, true)},
      0, true);
  const DistinctPlan d_cap(std::make_shared<FullScanPlan>(tbl1, capped_st));
  ASSERT_EQ(d_cap.GetStats().Column(0).NonNullCount(), 3U);
  ASSERT_EQ(d_cap.GetStats().Column(0).HighestValues().size(), 3U);
  EXPECT_EQ(d_cap.GetStats().Column(0).HighestValues().front().value,
            Value(int64_t{98}));
  EXPECT_EQ(d_cap.GetStats().Column(0).HighestValues().back().value,
            Value(int64_t{100}));
  ASSERT_EQ(d_cap.GetStats().Column(0).MostCommonValues().size(), 3U);
  EXPECT_EQ(d_cap.GetStats().Column(0).MostCommonValues()[0].value,
            Value(int64_t{1}));
  for (const ValueFrequency& vf :
       d_cap.GetStats().Column(0).MostCommonValues()) {
    EXPECT_EQ(vf.count, 1U);
  }
}

TEST(PlanExtraTest, GroupedStatsPreservesMetadataHandlesAllNullAndHaving) {
  Column key_col("k", ValueType::kVarChar);
  key_col.SetCollation(2);
  const Schema in_sc("t", {key_col, Column("v", ValueType::kInt64)});
  Table tbl(in_sc, 1);
  TableStatistics in_st(in_sc);
  in_st.Assign(100,
               {ColumnStats::FromRawParts(
                    ValueType::kVarChar, 90, 10, 9, {},
                    {ValueFrequency{.value = Value("a"), .count = 15}},
                    {ValueFrequency{.value = Value("z"), .count = 15}}, {}, 0.0,
                    0.0, 0.0, 12.5, /*collation=*/2, false, true, false,
                    /*base_domain_ndv=*/42),
                ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {},
                                          {}, {}, {}, 0.0, 0.0, 0.0, 8.0)},
               0, true);
  TableStatistics null_st(in_sc);
  null_st.Assign(10,
                 {ColumnStats::FromRawParts(ValueType::kVarChar, 0, 10, 0, {},
                                            {}, {}, {}, 0.0, 0.0, 0.0, 0.0, 2),
                  ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {},
                                            {}, {}, {}, 0.0)},
                 0, true);
  const Schema out_sc("", {key_col, Column("cnt", ValueType::kInt64)});
  const std::vector<NamedExpression> keys{
      NamedExpression("k", ColumnValueExp(ColumnName("t", "k")))};

  const TableStatistics gs =
      plan_detail::GroupedStats(in_st, in_sc, keys, out_sc, 10);
  const TableStatistics gs_null =
      plan_detail::GroupedStats(null_st, in_sc, keys, out_sc, 1);
  AggregatePayload pl;
  pl.group_keys = keys;
  pl.aggregates = {NamedExpression(
      "cnt", AggregateExpressionExp(AggregationType::kCount,
                                    ColumnValueExp(ColumnName("t", "v"))))};
  pl.estimated_groups = 10.0;
  pl.having = BinaryExpressionExp(ColumnValueExp(ColumnName("", "cnt")),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{5})));
  const HashAggregatePlan agg_having(std::make_shared<FullScanPlan>(tbl, in_st),
                                     pl);

  EXPECT_EQ(gs.Column(0).NullCount(), 1U);
  EXPECT_EQ(gs.Column(0).NonNullCount(), 9U);
  EXPECT_EQ(gs.Column(0).Distinct(), 9U);
  EXPECT_FALSE(gs.Column(0).NormsExactUpper());
  EXPECT_DOUBLE_EQ(gs.Column(0).DegreeLinfNorm(), 1.0);
  EXPECT_DOUBLE_EQ(gs.Column(0).DegreeL2Norm(), 3.0);
  EXPECT_DOUBLE_EQ(gs.Column(0).AvgWidthBytes(), 12.5);
  EXPECT_EQ(gs.Column(0).CollationId(), 2U);
  EXPECT_EQ(gs.Column(0).BaseDomainNdv(), 42U);
  ASSERT_EQ(gs.Column(0).LowestValues().size(), 1U);
  EXPECT_EQ(gs.Column(0).LowestValues().front().count, 1U);
  EXPECT_EQ(gs_null.Column(0).NonNullCount(), 0U);
  EXPECT_EQ(gs_null.Column(0).Distinct(), 0U);
  // 100 rows / 10 groups -> mean 10, sd 3: most groups pass cnt > 5, few pass
  // cnt > 12, and none pass cnt > 100.
  EXPECT_GE(agg_having.EmitRowCount(), 7U);
  EXPECT_LE(agg_having.EmitRowCount(), 10U);
  pl.having = BinaryExpressionExp(ColumnValueExp(ColumnName("", "cnt")),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{12})));
  const HashAggregatePlan agg_hi(std::make_shared<FullScanPlan>(tbl, in_st),
                                 pl);
  EXPECT_LT(agg_hi.EmitRowCount(), 6U);
  pl.having = BinaryExpressionExp(ColumnValueExp(ColumnName("", "cnt")),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{100})));
  const HashAggregatePlan agg_none(std::make_shared<FullScanPlan>(tbl, in_st),
                                   pl);
  EXPECT_EQ(agg_none.EmitRowCount(), 1U);
  EXPECT_DOUBLE_EQ(agg_none.GetStats().Column(1).EstimateRange(
                       Value(int64_t{100}), false, std::nullopt, false),
                   0.0);
}

TEST(PlanExtraTest, AggregationPlanDerivesFentNeumannStatsAndKeepsKeyDist) {
  const Schema sc(
      "t", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  Table tbl(sc, 1);
  TableStatistics st(sc);
  const ColumnStats k1_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 100,
      {HistogramBucket{Value(int64_t{1}), Value(int64_t{50}), 450, 49, 10},
       HistogramBucket{Value(int64_t{50}), Value(int64_t{100}), 450, 50, 10}},
      {ValueFrequency{Value(int64_t{1}), 0, false}},
      {ValueFrequency{Value(int64_t{100}), 10, false}},
      {ValueFrequency{Value(int64_t{25}), 100, false}}, 0.0, 0.0, 0.0, 8.0, 0,
      false, true);
  const ColumnStats k2_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 800, 200, 10, {}, {}, {}, {},
                                0.0, 0.0, 0.0, 8.0, 0, false, true);
  const ColumnStats v_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 1000, 0, 100,
      {HistogramBucket{Value(int64_t{1}), Value(int64_t{50}), 500, 50, 10},
       HistogramBucket{Value(int64_t{50}), Value(int64_t{100}), 500, 50, 10}},
      {ValueFrequency{Value(int64_t{1}), 10, false}},
      {ValueFrequency{Value(int64_t{100}), 10, false}}, {}, 0.0, 0.0, 0.0, 8.0,
      0, false, true);
  st.Assign(1000, {k1_cs, k2_cs, v_cs}, 0, true);
  st.SetFunctionalDepsForTesting({stats::FunctionalDependencyStat{
      .determinant_cols = {0}, .dependent_col = 1, .degree = 1.0}});
  const Plan src = std::make_shared<FullScanPlan>(tbl, st);
  const Expression k1 = ColumnValueExp(ColumnName("t", "k1"));
  const Expression k2 = ColumnValueExp(ColumnName("t", "k2"));
  const Expression v = ColumnValueExp(ColumnName("t", "v"));

  AggregatePayload pl;
  pl.group_keys = {NamedExpression("k1", k1)};
  pl.aggregates = {
      NamedExpression("cnt",
                      AggregateExpressionExp(AggregationType::kCount, nullptr)),
      NamedExpression("cd", std::make_shared<AggregateExpression>(
                                AggregationType::kCount, v, /*distinct=*/true)),
      NamedExpression("sm", AggregateExpressionExp(AggregationType::kSum, v)),
      NamedExpression("av", AggregateExpressionExp(AggregationType::kAvg, v)),
      NamedExpression("mn", AggregateExpressionExp(AggregationType::kMin, v)),
      NamedExpression("mx", AggregateExpressionExp(AggregationType::kMax, v)),
      NamedExpression("any_v",
                      AggregateExpressionExp(AggregationType::kAnyValue, v)),
  };
  pl.estimated_groups = 100.0;
  const HashAggregatePlan agg(src, pl);
  const TableStatistics& out = agg.GetStats();

  // Single-key MCV has count=1, synthetic count==0 bound stays 0, hist kept.
  ASSERT_EQ(out.Column(0).MostCommonValues().size(), 1U);
  EXPECT_EQ(out.Column(0).MostCommonValues()[0].count, 1U);
  ASSERT_EQ(out.Column(0).LowestValues().size(), 1U);
  EXPECT_EQ(out.Column(0).LowestValues()[0].count, 0U);
  EXPECT_EQ(out.Column(0).Histogram().size(), 2U);
  EXPECT_FALSE(out.Column(0).NormsExactUpper());

  // COUNT, COUNT(DISTINCT), SUM, AVG, MIN, MAX, ANY_VALUE are all measured.
  for (size_t i = 1; i <= 7; ++i) {
    SCOPED_TRACE(i);
    EXPECT_TRUE(out.Column(i).IsMeasured());
    EXPECT_EQ(out.Column(i).NonNullCount(), 100U);
  }
  // AVG(v) stays within [1, 100] and concentrates near 50.
  EXPECT_DOUBLE_EQ(
      out.Column(4).EstimateRange(Value(101.0), true, std::nullopt, false),
      0.0);
  EXPECT_GT(out.Column(4).EstimateRange(Value(30.0), true, Value(70.0), true),
            60.0);
  // MIN(v) shifts toward [1, 50] while MAX(v) shifts toward (50, 100].
  EXPECT_GT(out.Column(5).EstimateRange(std::nullopt, false, Value(int64_t{50}),
                                        true),
            90.0);
  EXPECT_GT(out.Column(6).EstimateRange(Value(int64_t{50}), false, std::nullopt,
                                        false),
            90.0);
  // SUM(v) centers around ~500 (10 * 50), so SUM(v) > 100000 is 0.
  EXPECT_DOUBLE_EQ(out.Column(3).EstimateRange(Value(int64_t{100000}), false,
                                               std::nullopt, false),
                   0.0);

  // Multi-key GROUP BY remaps FDs and scales NULL count proportionally.
  AggregatePayload mpl;
  mpl.group_keys = {NamedExpression("k2", k2), NamedExpression("k1", k1)};
  mpl.estimated_groups = 100.0;
  const HashAggregatePlan magg(src, mpl);
  ASSERT_NE(magg.GetStats().FunctionalDeps(), nullptr);
  ASSERT_EQ(magg.GetStats().FunctionalDeps()->size(), 1U);
  EXPECT_EQ((*magg.GetStats().FunctionalDeps())[0].determinant_cols,
            (std::vector<size_t>{1}));
  EXPECT_EQ((*magg.GetStats().FunctionalDeps())[0].dependent_col, 0U);
  EXPECT_EQ(magg.GetStats().Column(0).NullCount(), 20U);

  // Empty-input scalar agg: COUNT = 0, SUM = NULL.
  const Plan empty_src = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  AggregatePayload epl;
  epl.aggregates = {
      NamedExpression("cnt",
                      AggregateExpressionExp(AggregationType::kCount, nullptr)),
      NamedExpression("sm", AggregateExpressionExp(AggregationType::kSum, v)),
  };
  const HashAggregatePlan eagg(empty_src, epl);
  EXPECT_EQ(eagg.EmitRowCount(), 1U);
  EXPECT_DOUBLE_EQ(eagg.GetStats().Column(0).EstimateEqual(Value(int64_t{0})),
                   1.0);
  EXPECT_EQ(eagg.GetStats().Column(1).NonNullCount(), 0U);
  EXPECT_EQ(eagg.GetStats().Column(1).NullCount(), 1U);
}

TEST(PlanExtraTest, ProjectedStatsKeepsPriorOnlyForInjectiveNullPreservingOps) {
  const Schema sc("t", {Column("x", ValueType::kInt64)});
  Table tbl(sc, 1);
  TableStatistics st(sc);
  st.Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kInt64, 80, 20, 50, {}, {}, {}, {},
                                 0.5, 10.0, 2.0, 8.0, 0, true, true, true, 50)},
      1, true);
  const Plan src = std::make_shared<FullScanPlan>(tbl, st);
  const Expression x = ColumnValueExp(ColumnName("t", "x"));
  const auto c = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const std::vector<NamedExpression> targets{
      NamedExpression("add",
                      BinaryExpressionExp(x, BinaryOperation::kAdd, c(1))),
      NamedExpression(
          "rsub", BinaryExpressionExp(c(10), BinaryOperation::kSubtract, x)),
      NamedExpression("mul3",
                      BinaryExpressionExp(x, BinaryOperation::kMultiply, c(3))),
      NamedExpression(
          "neg", std::make_shared<UnaryExpression>(x, UnaryOperation::kMinus)),
      NamedExpression("bnot", std::make_shared<UnaryExpression>(
                                  x, UnaryOperation::kBitwiseNot)),
      NamedExpression("mod2",
                      BinaryExpressionExp(x, BinaryOperation::kModulo, c(2))),
      NamedExpression("div2",
                      BinaryExpressionExp(x, BinaryOperation::kDivide, c(2))),
      NamedExpression("mul0",
                      BinaryExpressionExp(x, BinaryOperation::kMultiply, c(0))),
      NamedExpression("add_null",
                      BinaryExpressionExp(x, BinaryOperation::kAdd,
                                          ConstantValueExp(Value()))),
      NamedExpression("coal",
                      std::make_shared<FunctionCallExpression>(
                          "coalesce", std::vector<Expression>{x, c(0)})),
      NamedExpression("nulif", std::make_shared<FunctionCallExpression>(
                                   "nullif", std::vector<Expression>{x, c(0)})),
  };

  const ProjectionPlan proj(src, targets);
  const TableStatistics& out = proj.GetStats();

  for (size_t i = 0; i < 5; ++i) {
    SCOPED_TRACE(i);
    EXPECT_TRUE(out.Column(i).IsMeasured());
    EXPECT_EQ(out.Column(i).NonNullCount(), 80U);
    EXPECT_EQ(out.Column(i).NullCount(), 20U);
    EXPECT_EQ(out.Column(i).Distinct(), 50U);
    EXPECT_FALSE(out.Column(i).NormsExactUpper());
    EXPECT_FALSE(out.Column(i).IsNonDecreasing());
    EXPECT_EQ(out.Column(i).BaseDomainNdv(), 0U);
  }
  for (size_t i = 5; i < targets.size(); ++i) {
    SCOPED_TRACE(i);
    if (i == 9) {
      // COALESCE(x, 0) folds the 20 NULLs into the fallback constant 0.
      EXPECT_TRUE(out.Column(i).IsMeasured());
      EXPECT_EQ(out.Column(i).NonNullCount(), 100U);
      EXPECT_EQ(out.Column(i).NullCount(), 0U);
      EXPECT_EQ(out.Column(i).Distinct(), 51U);
      ASSERT_EQ(out.Column(i).MostCommonValues().size(), 1U);
      EXPECT_EQ(out.Column(i).MostCommonValues()[0].value, Value(int64_t{0}));
      EXPECT_EQ(out.Column(i).MostCommonValues()[0].count, 20U);
      EXPECT_TRUE(out.Column(i).LowestValues().empty());
      continue;
    }
    EXPECT_TRUE(out.Column(i).Unmeasured());
  }
}

TEST(PlanExtraTest, NarrowedScanAndProjectionPreserveRowSampleAndDeriveStats) {
  const Schema sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  Table tbl(sc, 1);
  TableStatistics st(sc);
  const ColumnStats a_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 80, 20, 10,
      {HistogramBucket{Value(int64_t{1}), Value(int64_t{10}), 60, 9, 10}},
      {ValueFrequency{Value(int64_t{1}), 5, false}},
      {ValueFrequency{Value(int64_t{10}), 10, false}},
      {ValueFrequency{Value(int64_t{5}), 20, false}}, 0.0, 0.0, 0.0, 8.0, 0,
      false, true);
  const ColumnStats b_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 10, {}, {}, {}, {},
                                0.0, 0.0, 0.0, 8.0, 0, false, true);
  const ColumnStats s_cs =
      ColumnStats::FromRawParts(ValueType::kVarChar, 90, 10, 5, {},
                                {ValueFrequency{Value("A"), 20, false}},
                                {ValueFrequency{Value("z"), 10, false}},
                                {ValueFrequency{Value("Foo"), 30, false},
                                 ValueFrequency{Value("foo"), 20, false},
                                 ValueFrequency{Value("Bar"), 10, false}},
                                0.0, 0.0, 0.0, 3.0, 0, false, true);
  st.Assign(100, {a_cs, b_cs, s_cs}, 0, true);
  std::vector<Row> sample;
  sample.reserve(64);
  for (int64_t i = 0; i < 64; ++i) {
    // Perfectly correlated a == b so a = 1 AND b = 1 is ~1/2 instead of 1/100.
    const int64_t v = (i % 2 == 0) ? 1 : 2;
    sample.emplace_back(Row({Value(v), Value(v), Value("Foo")}));
  }
  st.SetRowSampleForTesting(std::move(sample), {uint8_t{1U << 2U}});

  const auto full = std::make_shared<FullScanPlan>(tbl, st);
  const FullScanPlan narrowed(*full, std::vector<slot_t>{1, 0});
  const Expression a = ColumnValueExp(ColumnName("t", "a"));
  const Expression b = ColumnValueExp(ColumnName("t", "b"));
  const Expression s = ColumnValueExp(ColumnName("t", "s"));
  const Expression corr_pred = BinaryExpressionExp(
      BinaryExpressionExp(a, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(b, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))));

  ASSERT_NE(narrowed.GetStats().RowSample(), nullptr);
  EXPECT_EQ(narrowed.GetStats().RowSample()->size(), 64U);
  EXPECT_EQ((*narrowed.GetStats().RowSample())[0].Count(), 2U);
  EXPECT_DOUBLE_EQ(
      narrowed.GetStats().EstimateSelectivity(narrowed.GetSchema(), corr_pred),
      full->GetStats().EstimateSelectivity(full->GetSchema(), corr_pred));

  const FullScanPlan only_trunc(*full, std::vector<slot_t>{2});
  EXPECT_EQ(only_trunc.GetStats().RowSample(), nullptr);

  const std::vector<NamedExpression> targets{
      NamedExpression("c_null", ConstantValueExp(Value())),
      NamedExpression("c_42", ConstantValueExp(Value(int64_t{42}))),
      NamedExpression("a_dbl", std::make_shared<CastExpression>(a, "FLOAT64")),
      NamedExpression("s_safe_int",
                      std::make_shared<CastExpression>(s, "INT64", true)),
      NamedExpression("s_int",
                      std::make_shared<CastExpression>(s, "INT64", false)),
      NamedExpression(
          "coal_mcv",
          std::make_shared<FunctionCallExpression>(
              "coalesce",
              std::vector<Expression>{a, ConstantValueExp(Value(int64_t{5}))})),
      NamedExpression("coal_hist_hi",
                      std::make_shared<FunctionCallExpression>(
                          "ifnull",
                          std::vector<Expression>{
                              a, ConstantValueExp(Value(int64_t{10}))})),
      NamedExpression("s_low", std::make_shared<FunctionCallExpression>(
                                   "lower", std::vector<Expression>{s})),
      NamedExpression("a_plus_1",
                      BinaryExpressionExp(a, BinaryOperation::kAdd,
                                          ConstantValueExp(Value(int64_t{1})))),
      NamedExpression("bad_div",
                      BinaryExpressionExp(a, BinaryOperation::kDivide,
                                          ConstantValueExp(Value(int64_t{0})))),
  };
  const ProjectionPlan proj(full, targets);
  const TableStatistics& ps = proj.GetStats();

  EXPECT_TRUE(ps.Column(0).IsMeasured());
  EXPECT_EQ(ps.Column(0).NonNullCount(), 0U);
  EXPECT_EQ(ps.Column(0).NullCount(), 100U);
  EXPECT_EQ(ps.Column(1).NonNullCount(), 100U);
  EXPECT_EQ(ps.Column(1).Distinct(), 1U);
  EXPECT_DOUBLE_EQ(ps.Column(1).EstimateEqual(Value(int64_t{42})), 100.0);

  EXPECT_EQ(ps.Column(2).Type(), ValueType::kDouble);
  EXPECT_EQ(ps.Column(2).NonNullCount(), 80U);
  ASSERT_EQ(ps.Column(2).Histogram().size(), 1U);
  EXPECT_EQ(ps.Column(2).Histogram()[0].lower, Value(1.0));
  EXPECT_EQ(ps.Column(2).Histogram()[0].upper, Value(10.0));
  EXPECT_TRUE(ps.Column(3).Unmeasured());
  EXPECT_TRUE(ps.Column(4).IsMeasured());
  EXPECT_EQ(ps.Column(4).NonNullCount(), 90U);

  // COALESCE(a, 5) merges 20 NULLs into existing MCV 5 (20 -> 40), hist intact.
  EXPECT_EQ(ps.Column(5).NonNullCount(), 100U);
  EXPECT_EQ(ps.Column(5).Distinct(), 10U);
  EXPECT_DOUBLE_EQ(ps.Column(5).EstimateEqual(Value(int64_t{5})), 40.0);
  ASSERT_EQ(ps.Column(5).Histogram().size(), 1U);
  EXPECT_EQ(ps.Column(5).Histogram()[0].count, 60U);

  // IFNULL(a, 10) moves bucket upper repeat_count (10) + 20 NULLs into MCV 10,
  // keeping sum(mcv) + sum(hist) == 100.
  EXPECT_EQ(ps.Column(6).NonNullCount(), 100U);
  EXPECT_EQ(ps.Column(6).Distinct(), 10U);
  EXPECT_DOUBLE_EQ(ps.Column(6).EstimateEqual(Value(int64_t{10})), 30.0);
  ASSERT_EQ(ps.Column(6).Histogram().size(), 1U);
  EXPECT_EQ(ps.Column(6).Histogram()[0].count, 50U);
  EXPECT_EQ(ps.Column(6).Histogram()[0].repeat_count, 0U);

  // LOWER(s) merges "Foo" (30) + "foo" (20) -> "foo" (50), reduces NDV 5 -> 4,
  // and drops order-dependent bounds.
  EXPECT_EQ(ps.Column(7).NonNullCount(), 90U);
  EXPECT_EQ(ps.Column(7).NullCount(), 10U);
  EXPECT_EQ(ps.Column(7).Distinct(), 4U);
  EXPECT_TRUE(ps.Column(7).LowestValues().empty());
  EXPECT_TRUE(ps.Column(7).Histogram().empty());
  ASSERT_EQ(ps.Column(7).MostCommonValues().size(), 2U);
  EXPECT_EQ(ps.Column(7).MostCommonValues()[0].value, Value("foo"));
  EXPECT_EQ(ps.Column(7).MostCommonValues()[0].count, 50U);

  // Row sample evaluated a + 1 cleanly, while truncating s_low (source s
  // truncated) and bad_div (division by zero).
  ASSERT_NE(ps.RowSampleDataPtr(), nullptr);
  ASSERT_NE(ps.RowSample(), nullptr);
  EXPECT_EQ(ps.RowSample()->size(), 64U);
  EXPECT_FALSE(ps.RowSampleDataPtr()->IsColumnElided(8));
  EXPECT_EQ((*ps.RowSample())[0][8], Value(int64_t{2}));
  EXPECT_TRUE(ps.RowSampleDataPtr()->IsColumnElided(7));
  EXPECT_TRUE(ps.RowSampleDataPtr()->IsColumnElided(9));
}

TEST(PlanExtraTest, EstimateDistinctExprsAppliesDomainCapsAndCoverageDedup) {
  const Schema sc(
      "t", {Column("x", ValueType::kInt64), Column("d", ValueType::kDate)});
  TableStatistics st(sc);
  st.Assign(
      1000,
      {ColumnStats::FromRawParts(
           ValueType::kInt64, 1000, 0, 500, {},
           {ValueFrequency{Value(int64_t{0}), 1, false}},
           {ValueFrequency{Value(int64_t{999}), 1, false}}, {}, 0.0, 0.0, 0.0,
           8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kDate, 900, 100, 365, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0, 0, false, true)},
      0, true);
  const Expression x = ColumnValueExp(ColumnName("t", "x"));
  const Expression d = ColumnValueExp(ColumnName("t", "d"));
  const Expression mod5 = BinaryExpressionExp(
      x, BinaryOperation::kModulo, ConstantValueExp(Value(int64_t{5})));
  const Expression month = std::make_shared<FunctionCallExpression>(
      "extract_month", std::vector<Expression>{d});
  const Expression is_null =
      std::make_shared<UnaryExpression>(d, UnaryOperation::kIsNull);
  const Expression case_e = std::make_shared<CaseExpression>(
      std::vector<std::pair<Expression, Expression>>{
          {BinaryExpressionExp(x, BinaryOperation::kGreaterThan,
                               ConstantValueExp(Value(int64_t{10}))),
           ConstantValueExp(Value("hi"))},
          {BinaryExpressionExp(x, BinaryOperation::kGreaterThan,
                               ConstantValueExp(Value(int64_t{5}))),
           ConstantValueExp(Value("hi"))}},
      ConstantValueExp(Value("lo")));

  EXPECT_DOUBLE_EQ(plan_detail::EstimateDistinctExprs(st, sc, {}), 1.0);
  const std::vector<Expression> c_only{ConstantValueExp(Value(int64_t{7}))};
  EXPECT_DOUBLE_EQ(plan_detail::EstimateDistinctExprs(st, sc, c_only), 1.0);
  const std::vector<Expression> mod_only{mod5};
  EXPECT_DOUBLE_EQ(plan_detail::EstimateDistinctExprs(st, sc, mod_only), 5.0);
  const std::vector<Expression> x_and_mod{x, mod5};
  EXPECT_DOUBLE_EQ(plan_detail::EstimateDistinctExprs(st, sc, x_and_mod),
                   500.0);
  const std::vector<Expression> m_only{month};
  EXPECT_DOUBLE_EQ(plan_detail::EstimateDistinctExprs(st, sc, m_only), 13.0);
  const std::vector<Expression> n_only{is_null};
  EXPECT_DOUBLE_EQ(plan_detail::EstimateDistinctExprs(st, sc, n_only), 2.0);
  const std::vector<Expression> case_only{case_e};
  EXPECT_DOUBLE_EQ(plan_detail::EstimateDistinctExprs(st, sc, case_only), 2.0);
}

TEST(PlanExtraTest, SetOperationPlanMergesHllSketchesAndGuardsDomainMismatch) {
  auto hll_a = std::make_shared<stats::HllSketch>();
  auto hll_b = std::make_shared<stats::HllSketch>();
  for (uint64_t i = 1; i <= 100; ++i) {
    hll_a->AddHash(i * 0x9E3779B97F4A7C15ULL);
  }
  for (uint64_t i = 51; i <= 150; ++i) {
    hll_b->AddHash(i * 0x9E3779B97F4A7C15ULL);
  }
  const Schema sa("a", {Column("k", ValueType::kInt64)});
  const Schema sb("b", {Column("k", ValueType::kInt64)});
  Column ucol("k", ValueType::kInt64);
  ucol.SetUnsigned(true);
  const Schema su("u", {ucol});
  Table ta(sa, 1), tb(sb, 2), tu(su, 3);
  TableStatistics sta(sa), stb(sb), stu(su);
  sta.Assign(100,
             {ColumnStats::FromRawParts(
                 ValueType::kInt64, 100, 0, 100, {},
                 {ValueFrequency{.value = Value(int64_t{1}), .count = 1}},
                 {ValueFrequency{.value = Value(int64_t{100}), .count = 1}}, {},
                 0.0, 0.0, 0.0, 8.0, 0, false, true, false, 100, hll_a)},
             0, true);
  stb.Assign(100,
             {ColumnStats::FromRawParts(
                 ValueType::kInt64, 100, 0, 100, {},
                 {ValueFrequency{.value = Value(int64_t{51}), .count = 1}},
                 {ValueFrequency{.value = Value(int64_t{150}), .count = 1}}, {},
                 0.0, 0.0, 0.0, 8.0, 0, false, true, false, 100, hll_b)},
             0, true);
  stu.Assign(100,
             {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                        {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false,
                                        true, false, 100, hll_b)},
             0, true);
  const Plan pa = std::make_shared<FullScanPlan>(ta, sta);
  const Plan pb = std::make_shared<FullScanPlan>(tb, stb);
  const Plan pu = std::make_shared<FullScanPlan>(tu, stu);

  const SetOperationPlan u_all({pa, pb}, SetOperationKind::kUnionAll);
  const SetOperationPlan inter({pa, pb}, SetOperationKind::kIntersect);
  const SetOperationPlan diff({pa, pb}, SetOperationKind::kExcept);
  const SetOperationPlan mixed_sign({pa, pu}, SetOperationKind::kUnionAll);

  EXPECT_EQ(u_all.GetStats().Column(0).Distinct(), 150U);
  EXPECT_NE(u_all.GetStats().Column(0).Hll(), nullptr);
  ASSERT_FALSE(u_all.GetStats().Column(0).LowestValues().empty());
  ASSERT_FALSE(u_all.GetStats().Column(0).HighestValues().empty());
  EXPECT_EQ(u_all.GetStats().Column(0).LowestValues().front().value,
            Value(int64_t{1}));
  EXPECT_EQ(u_all.GetStats().Column(0).HighestValues().front().value,
            Value(int64_t{150}));
  EXPECT_EQ(inter.GetStats().Column(0).Distinct(), 50U);
  EXPECT_EQ(inter.GetStats().Column(0).Hll(), nullptr);
  EXPECT_EQ(diff.GetStats().Column(0).Distinct(), 50U);
  EXPECT_EQ(diff.GetStats().Column(0).Hll(), nullptr);
  EXPECT_EQ(mixed_sign.GetStats().Column(0).Distinct(), 200U);
  EXPECT_EQ(mixed_sign.GetStats().Column(0).Hll(), nullptr);

  TableStatistics sta_dup(sa);
  sta_dup.Assign(200,
                 {ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 100, {},
                                            {}, {}, {}, 0.0, 0.0, 0.0, 8.0, 0,
                                            false, true, false, 100, hll_a)},
                 0, true);
  const Plan pa_dup = std::make_shared<FullScanPlan>(ta, sta_dup);
  const Schema sa2(
      "a2", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema sb2(
      "b2", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  Table ta2(sa2, 4), tb2(sb2, 5);
  TableStatistics sta2(sa2), stb2(sb2);
  sta2.Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true, false, 100,
                                 hll_a),
       ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true)},
      0, true);
  stb2.Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true, false, 100,
                                 hll_a),
       ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true)},
      0, true);
  const Plan pa2 = std::make_shared<FullScanPlan>(ta2, sta2);
  const Plan pb2 = std::make_shared<FullScanPlan>(tb2, stb2);

  const SetOperationPlan diff_all({pa_dup, pa}, SetOperationKind::kExceptAll);
  const SetOperationPlan diff_multi({pa2, pb2}, SetOperationKind::kExcept);

  EXPECT_EQ(diff_all.GetStats().Column(0).Distinct(), 100U);
  EXPECT_EQ(diff_multi.GetStats().Column(0).Distinct(), 100U);
}

TEST(PlanExtraTest, SetOperationPlanMergesMcvAndHistogramAcrossUnion) {
  const Schema sa("a", {Column("k", ValueType::kInt64)});
  const Schema sb("b", {Column("k", ValueType::kInt64)});
  const Schema sn("n", {Column("k", ValueType::kInt64)});
  Table ta(sa, 11), tb(sb, 12), tn(sn, 13);
  TableStatistics sta(sa), stb(sb), stn(sn);
  sta.Assign(
      100,
      {ColumnStats::FromRawParts(
          ValueType::kInt64, 90, 10, 11,
          {HistogramBucket{Value(int64_t{10}), Value(int64_t{19}), 40, 10, 4}},
          {ValueFrequency{.value = Value(int64_t{1}), .count = 50}},
          {ValueFrequency{.value = Value(int64_t{19}), .count = 4}},
          {ValueFrequency{.value = Value(int64_t{1}), .count = 50}}, 0.0, 0.0,
          0.0, 8.0, 0, false, true)},
      0, true);
  stb.Assign(
      100,
      {ColumnStats::FromRawParts(
          ValueType::kInt64, 100, 0, 12,
          {HistogramBucket{Value(int64_t{15}), Value(int64_t{24}), 50, 10, 5}},
          {ValueFrequency{.value = Value(int64_t{1}), .count = 30}},
          {ValueFrequency{.value = Value(int64_t{24}), .count = 5}},
          {ValueFrequency{.value = Value(int64_t{1}), .count = 30},
           ValueFrequency{.value = Value(int64_t{12}), .count = 20}},
          0.0, 0.0, 0.0, 8.0, 0, false, true)},
      0, true);
  stn.Assign(
      25,
      {ColumnStats::FromRawParts(ValueType::kInt64, 0, 25, 0, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 0.0, 0, false, true)},
      0, true);
  const Plan pa = std::make_shared<FullScanPlan>(ta, sta);
  const Plan pb = std::make_shared<FullScanPlan>(tb, stb);
  const Plan pn = std::make_shared<FullScanPlan>(tn, stn);

  const SetOperationPlan u_all({pa, pb, pn}, SetOperationKind::kUnionAll);
  const ColumnStats& cs_all = u_all.GetStats().Column(0);

  EXPECT_EQ(cs_all.NonNullCount(), 190U);
  EXPECT_EQ(cs_all.NullCount(), 35U);
  ASSERT_EQ(cs_all.MostCommonValues().size(), 2U);
  EXPECT_EQ(cs_all.MostCommonValues()[0].value, Value(int64_t{1}));
  EXPECT_EQ(cs_all.MostCommonValues()[0].count, 80U);
  EXPECT_EQ(cs_all.MostCommonValues()[1].value, Value(int64_t{12}));
  // 20 from branch b MCV + 4 (40/10) shifted from branch a bucket [10, 19].
  EXPECT_EQ(cs_all.MostCommonValues()[1].count, 24U);
  ASSERT_EQ(cs_all.Histogram().size(), 1U);
  EXPECT_EQ(cs_all.Histogram()[0].lower, Value(int64_t{10}));
  EXPECT_EQ(cs_all.Histogram()[0].upper, Value(int64_t{24}));
  EXPECT_EQ(cs_all.Histogram()[0].count, 86U);
  EXPECT_LE(80U + 24U + cs_all.Histogram()[0].count, cs_all.NonNullCount());

  // UNION (distinct, single-col) caps MCV and bucket multiplicities to 1.
  const SetOperationPlan u_dist({pa, pb}, SetOperationKind::kUnion);
  const ColumnStats& cs_dist = u_dist.GetStats().Column(0);
  ASSERT_FALSE(cs_dist.MostCommonValues().empty());
  for (const ValueFrequency& vf : cs_dist.MostCommonValues()) {
    EXPECT_EQ(vf.count, 1U);
  }
  size_t total_dist = cs_dist.MostCommonValues().size();
  for (const HistogramBucket& hb : cs_dist.Histogram()) {
    EXPECT_EQ(hb.count, hb.distinct);
    EXPECT_EQ(hb.repeat_count, 1U);
    total_dist += hb.count;
  }
  EXPECT_LE(total_dist, cs_dist.NonNullCount());
}

TEST(PlanExtraTest, WindowUnnestApplyAndValuesPropagateStats) {
  const Schema sc(
      "t", {Column("i", ValueType::kInt64), Column("s", ValueType::kVarChar),
            Column("d", ValueType::kDate)});
  const Plan empty_vals = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  const Plan small_vals = std::make_shared<ValuesPlan>(
      sc, std::vector<Row>{
              Row({Value(int64_t{1}), Value("a"), Value::Date("2026-01-10")}),
              Row({Value(int64_t{1}), Value("b"), Value::Date("2026-01-20")}),
              Row({Value(), Value("c"), Value::Date("2026-01-30")}),
          });
  std::vector<Row> big_rows;
  big_rows.reserve(1025);
  for (int64_t i = 0; i < 1025; ++i) {
    big_rows.emplace_back(
        Row({Value(i), Value("x"), Value::Date("2026-01-01")}));
  }
  const Plan big_vals = std::make_shared<ValuesPlan>(sc, std::move(big_rows));

  const auto mk_win = [](std::string fn, std::vector<Expression> args) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = std::move(fn);
    w->args = std::move(args);
    return Expression(std::move(w));
  };
  const WindowPlan win(
      small_vals,
      {NamedExpression("rn", mk_win("ROW_NUMBER", {})),
       NamedExpression("cnt", mk_win("COUNT", {})),
       NamedExpression("si",
                       mk_win("SUM", {ColumnValueExp(ColumnName("t", "i"))})),
       NamedExpression("ms",
                       mk_win("MIN", {ColumnValueExp(ColumnName("t", "s"))})),
       NamedExpression("md",
                       mk_win("MAX", {ColumnValueExp(ColumnName("t", "d"))})),
       NamedExpression("ai",
                       mk_win("AVG", {ColumnValueExp(ColumnName("t", "i"))}))});
  const UnnestPlan unnest(small_vals, ColumnValueExp(ColumnName("t", "i")), "u",
                          "off", Schema());
  const Schema isc("r", {Column("rk", ValueType::kInt64)});
  const Plan inner_vals = std::make_shared<ValuesPlan>(
      isc, std::vector<Row>{Row({Value(int64_t{9})})});
  const ApplyPlan apply(small_vals, inner_vals, nullptr, JoinKind::kInner);
  const ApplyPlan apply_mark(small_vals, inner_vals, nullptr, JoinKind::kMark);

  EXPECT_TRUE(empty_vals->GetStats().IsMeasured());
  EXPECT_EQ(empty_vals->GetStats().Rows(), 0U);
  EXPECT_TRUE(small_vals->GetStats().IsMeasured());
  EXPECT_EQ(small_vals->GetStats().Column(0).NonNullCount(), 2U);
  EXPECT_EQ(small_vals->GetStats().Column(0).NullCount(), 1U);
  EXPECT_EQ(small_vals->GetStats().Column(0).Distinct(), 1U);
  EXPECT_EQ(small_vals->GetStats().Column(1).Distinct(), 3U);
  EXPECT_TRUE(big_vals->GetStats().IsMeasured());
  EXPECT_TRUE(big_vals->GetStats().Column(0).IsMeasured());

  EXPECT_EQ(win.GetStats().Column(3).Type(), ValueType::kInt64);
  EXPECT_EQ(win.GetStats().Column(4).Type(), ValueType::kInt64);
  EXPECT_EQ(win.GetStats().Column(5).Type(), ValueType::kInt64);
  EXPECT_EQ(win.GetStats().Column(6).Type(), ValueType::kVarChar);
  EXPECT_EQ(win.GetStats().Column(7).Type(), ValueType::kDate);
  EXPECT_EQ(win.GetStats().Column(8).Type(), ValueType::kDouble);
  EXPECT_FALSE(win.GetStats().Column(0).IsNonDecreasing());

  EXPECT_EQ(unnest.GetStats().Rows(), 30U);
  EXPECT_TRUE(unnest.GetStats().Column(0).IsMeasured());
  EXPECT_EQ(unnest.GetStats().Column(0).Distinct(), 1U);
  EXPECT_FALSE(unnest.GetStats().Column(0).NormsExactUpper());
  EXPECT_TRUE(unnest.GetStats().Column(3).Unmeasured());

  EXPECT_EQ(apply.GetStats().Rows(), 3U);
  EXPECT_TRUE(apply.GetStats().Column(0).IsMeasured());
  EXPECT_TRUE(apply.GetStats().Column(3).IsMeasured());
  EXPECT_FALSE(apply.GetStats().Column(0).NormsExactUpper());
  EXPECT_EQ(apply_mark.GetStats().Rows(), 3U);
}

TEST(PlanExtraTest, NativeTemporalTypesAcrossPlanNodesAndBounds) {
  const Schema sc(
      "t",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval)});
  const Value ts1 = Value::Timestamp(
      TimestampValue{.seconds = -10, .nanos = 5, .reserved = 0});
  const Value ts2 = Value::Timestamp(
      TimestampValue{.seconds = 100, .nanos = 250, .reserved = 0});
  const Value dt1 =
      Value::Datetime(TimestampValue{.seconds = 0, .nanos = 1, .reserved = 0});
  const Value dt2 = Value::Datetime(
      TimestampValue{.seconds = 86400, .nanos = 999, .reserved = 0});
  const Value tm1 = Value::TimeFromNanos(1'000);
  const Value tm2 = Value::TimeFromNanos(3'600'000'000'000LL);
  const Value iv1 =
      Value::Interval(IntervalValue{.months = 0, .days = 1, .nanos = 0});
  const Value iv2 =
      Value::Interval(IntervalValue{.months = 1, .days = 0, .nanos = 500});
  const Plan empty_vals = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  const Plan vals = std::make_shared<ValuesPlan>(
      sc, std::vector<Row>{Row({ts1, dt1, tm1, iv1}), Row({ts2, dt2, tm2, iv2}),
                           Row({Value(), Value(), Value(), Value()})});
  const std::vector<ValueType> expected_types{
      ValueType::kTimestamp, ValueType::kDatetime, ValueType::kTime,
      ValueType::kInterval};
  const std::vector<std::string> expected_sql{"TIMESTAMP", "DATETIME", "TIME",
                                              "INTERVAL"};
  const std::vector<std::string> names{"ts", "dt", "tm", "iv"};
  const std::vector<Value> lo_vals{ts1, dt1, tm1, iv1};
  const std::vector<Value> hi_vals{ts2, dt2, tm2, iv2};

  const ProjectionPlan const_proj(
      vals, {NamedExpression("c_ts", ConstantValueExp(ts1)),
             NamedExpression("c_dt", ConstantValueExp(dt1)),
             NamedExpression("c_tm", ConstantValueExp(tm1)),
             NamedExpression("c_iv", ConstantValueExp(iv1))});
  AggregatePayload agg_payload;
  for (size_t i = 0; i < 4; ++i) {
    agg_payload.group_keys.emplace_back("k_" + names[i],
                                        ConstantValueExp(lo_vals[i]));
    agg_payload.aggregates.emplace_back(
        "mn_" + names[i],
        AggregateExpressionExp(AggregationType::kMin,
                               ColumnValueExp(ColumnName("t", names[i]))));
    agg_payload.aggregates.emplace_back(
        "av_" + names[i],
        AggregateExpressionExp(AggregationType::kAnyValue,
                               ColumnValueExp(ColumnName("t", names[i]))));
  }
  const HashAggregatePlan agg(vals, std::move(agg_payload));
  const auto mk_win = [](std::string fn, Expression arg) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = std::move(fn);
    w->args = {std::move(arg)};
    return Expression(std::move(w));
  };
  const WindowPlan win(
      vals,
      {NamedExpression("w_ts",
                       mk_win("MIN", ColumnValueExp(ColumnName("t", "ts")))),
       NamedExpression("w_dt",
                       mk_win("MAX", ColumnValueExp(ColumnName("t", "dt")))),
       NamedExpression("w_tm",
                       mk_win("LAG", ColumnValueExp(ColumnName("t", "tm")))),
       NamedExpression("w_iv",
                       mk_win("LEAD", ColumnValueExp(ColumnName("t", "iv"))))});

  EXPECT_TRUE(empty_vals->GetStats().IsMeasured());
  EXPECT_TRUE(vals->GetStats().IsMeasured());
  for (size_t i = 0; i < 4; ++i) {
    const ColumnStats& cs = vals->GetStats().Column(i);
    EXPECT_EQ(cs.Type(), expected_types[i]);
    EXPECT_EQ(cs.NonNullCount(), 2U);
    EXPECT_EQ(cs.NullCount(), 1U);
    ASSERT_FALSE(cs.LowestValues().empty());
    ASSERT_FALSE(cs.HighestValues().empty());
    EXPECT_EQ(cs.LowestValues().front().value, lo_vals[i]);
    EXPECT_EQ(cs.HighestValues().back().value, hi_vals[i]);

    const Column& pc = const_proj.GetSchema().GetColumn(i);
    EXPECT_EQ(pc.Type(), expected_types[i]);

    EXPECT_EQ(agg.GetSchema().GetColumn(i).Type(), expected_types[i]);
    EXPECT_EQ(agg.GetSchema().GetColumn(4 + (2 * i)).Type(), expected_types[i]);
    EXPECT_EQ(agg.GetSchema().GetColumn(5 + (2 * i)).Type(), expected_types[i]);
    EXPECT_EQ(win.GetStats().Column(4 + i).Type(), expected_types[i]);

    const MinMaxIndexPlan mm(
        vals,
        NamedExpression("m", AggregateExpressionExp(
                                 AggregationType::kMax,
                                 ColumnValueExp(ColumnName("t", names[i])))),
        i, true);
    EXPECT_EQ(mm.GetSchema().GetColumn(0).Type(), expected_types[i]);

    const Plan null_arm = std::make_shared<ValuesPlan>(
        Schema("n", {Column("x", ValueType::kNull)}), std::vector<Row>{});
    const Plan lo_arm = std::make_shared<ValuesPlan>(
        Schema("a", {Column("x", expected_types[i])}),
        std::vector<Row>{Row({lo_vals[i]})});
    const Plan hi_arm = std::make_shared<ValuesPlan>(
        Schema("b", {Column("x", expected_types[i])}),
        std::vector<Row>{Row({hi_vals[i]})});
    const SetOperationPlan u({null_arm, lo_arm, hi_arm},
                             SetOperationKind::kUnionAll);
    EXPECT_EQ(u.GetSchema().GetColumn(0).Type(), expected_types[i]);
    EXPECT_EQ(u.GetSchema().GetColumn(0).RuntimeSqlTypeName(), expected_sql[i]);
    const SetOperationPlan u2({lo_arm, hi_arm}, SetOperationKind::kUnionAll);
    ASSERT_FALSE(u2.GetStats().Column(0).LowestValues().empty());
    ASSERT_FALSE(u2.GetStats().Column(0).HighestValues().empty());
    EXPECT_EQ(u2.GetStats().Column(0).LowestValues().front().value, lo_vals[i]);
    EXPECT_EQ(u2.GetStats().Column(0).HighestValues().front().value,
              hi_vals[i]);

    const auto min_nn = plan_detail::MinNonNull(sc.GetColumn(i));
    ASSERT_TRUE(min_nn.has_value());
    EXPECT_EQ(min_nn->type, expected_types[i]);
    EXPECT_LT(min_nn->EncodeMemcomparableFormat(),
              lo_vals[i].EncodeMemcomparableFormat());
    EXPECT_EQ(plan_detail::BoundForCol(sc.GetColumn(i), lo_vals[i]),
              lo_vals[i]);
    EXPECT_FALSE(
        plan_detail::BoundForCol(sc.GetColumn(i), Value("x")).has_value());
    const auto is_null_ranges = plan_detail::ExtractFilterBounds(
        UnaryExpressionExp(ColumnValueExp(ColumnName("t", names[i])),
                           UnaryOperation::kIsNull),
        sc);
    const auto rit = is_null_ranges.find(static_cast<slot_t>(i));
    ASSERT_NE(rit, is_null_ranges.end());
    EXPECT_EQ(rit->second.max, min_nn);
  }

  const auto make_unmeasured_side = [](const std::string& name, ValueType vt,
                                       page_id_t pid) {
    const Schema s(name, {Column("k", ValueType::kInt64), Column("p", vt)});
    auto tbl = std::make_shared<Table>(s, pid);
    TableStatistics st(s);
    st.Assign(100, {ColumnStats(ValueType::kInt64), ColumnStats(vt)}, 0, false);
    return std::pair{tbl, std::make_shared<FullScanPlan>(*tbl, st)};
  };
  const auto [t_tm, p_tm] = make_unmeasured_side("tm_t", ValueType::kTime, 20);
  const auto [t_ts, p_ts] =
      make_unmeasured_side("ts_t", ValueType::kTimestamp, 21);
  const auto [t_iv, p_iv] =
      make_unmeasured_side("iv_t", ValueType::kInterval, 22);
  const ProductPlan tm_vs_ts(p_tm, {ColumnName("tm_t", "k")}, p_ts,
                             {ColumnName("ts_t", "k")}, JoinKind::kInner,
                             size_t{100});
  const ProductPlan ts_vs_iv(p_ts, {ColumnName("ts_t", "k")}, p_iv,
                             {ColumnName("iv_t", "k")}, JoinKind::kInner,
                             size_t{100});
  const ProductPlan iv_vs_tm(p_iv, {ColumnName("iv_t", "k")}, p_tm,
                             {ColumnName("tm_t", "k")}, JoinKind::kInner,
                             size_t{100});
  EXPECT_TRUE(tm_vs_ts.BuildLeft());
  EXPECT_TRUE(ts_vs_iv.BuildLeft());
  EXPECT_FALSE(iv_vs_tm.BuildLeft());
}

TEST(PlanExtraTest, ProjectionAndNarrowedScanRemapFunctionalDeps) {
  const Schema sc(
      "t",
      {Column("id", ValueType::kInt64), Column("state", ValueType::kInt64),
       Column("city", ValueType::kInt64), Column("other", ValueType::kInt64)});
  Table tbl(sc, 1);
  TableStatistics st(sc);
  st.Assign(4000,
            {ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 4000, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 10, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 50, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 200, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0)},
            0, true);
  st.SetFunctionalDepsForTesting(
      {stats::FunctionalDependencyStat{.determinant_cols = {2},
                                       .dependent_col = 1,
                                       .degree = 1.0,
                                       .support_rows = 4000,
                                       .exact_full_scan = true},
       stats::FunctionalDependencyStat{.determinant_cols = {3},
                                       .dependent_col = 1,
                                       .degree = 1.0,
                                       .support_rows = 4000,
                                       .exact_full_scan = true}});
  const auto full = std::make_shared<FullScanPlan>(tbl, st);
  const Index idx("t_city_state", std::vector<slot_t>{2, 1}, 0);

  const auto narrowed =
      std::make_shared<FullScanPlan>(*full, std::vector<slot_t>{1, 2});
  const DistinctPlan distinct_narrowed(narrowed);
  const FullScanPlan single_col(*full, std::vector<slot_t>{2});
  const IndexOnlyScanPlan ios(tbl, idx, st, {}, {}, true, nullptr, {});
  const ProjectionPlan proj_reordered(
      full, std::vector<ColumnName>{ColumnName("t", "city"),
                                    ColumnName("t", "state")});
  const ProjectionPlan proj_computed(
      full,
      std::vector<NamedExpression>{
          NamedExpression(
              "city_plus",
              BinaryExpressionExp(ColumnValueExp(ColumnName("t", "city")),
                                  BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1})))),
          NamedExpression("state", ColumnValueExp(ColumnName("t", "state")))});
  const ProjectionPlan proj_dropped(
      full,
      std::vector<ColumnName>{ColumnName("t", "id"), ColumnName("t", "city")});

  ASSERT_NE(narrowed->GetStats().FunctionalDeps(), nullptr);
  ASSERT_EQ(narrowed->GetStats().FunctionalDeps()->size(), 1U);
  EXPECT_EQ((*narrowed->GetStats().FunctionalDeps())[0].determinant_cols,
            (std::vector<size_t>{1}));
  EXPECT_EQ((*narrowed->GetStats().FunctionalDeps())[0].dependent_col, 0U);
  EXPECT_DOUBLE_EQ((*narrowed->GetStats().FunctionalDeps())[0].degree, 1.0);
  EXPECT_EQ((*narrowed->GetStats().FunctionalDeps())[0].support_rows, 4000U);
  EXPECT_TRUE((*narrowed->GetStats().FunctionalDeps())[0].exact_full_scan);
  EXPECT_EQ(distinct_narrowed.EmitRowCount(), 50U);
  EXPECT_EQ(single_col.GetStats().FunctionalDeps(), nullptr);
  ASSERT_NE(ios.GetStats().FunctionalDeps(), nullptr);
  ASSERT_EQ(ios.GetStats().FunctionalDeps()->size(), 1U);
  EXPECT_EQ((*ios.GetStats().FunctionalDeps())[0].determinant_cols,
            (std::vector<size_t>{0}));
  EXPECT_EQ((*ios.GetStats().FunctionalDeps())[0].dependent_col, 1U);
  EXPECT_EQ((*ios.GetStats().FunctionalDeps())[0].support_rows, 4000U);
  EXPECT_TRUE((*ios.GetStats().FunctionalDeps())[0].exact_full_scan);
  ASSERT_NE(proj_reordered.GetStats().FunctionalDeps(), nullptr);
  ASSERT_EQ(proj_reordered.GetStats().FunctionalDeps()->size(), 1U);
  EXPECT_EQ((*proj_reordered.GetStats().FunctionalDeps())[0].determinant_cols,
            (std::vector<size_t>{0}));
  EXPECT_EQ((*proj_reordered.GetStats().FunctionalDeps())[0].dependent_col, 1U);
  EXPECT_EQ((*proj_reordered.GetStats().FunctionalDeps())[0].support_rows,
            4000U);
  EXPECT_TRUE((*proj_reordered.GetStats().FunctionalDeps())[0].exact_full_scan);
  EXPECT_DOUBLE_EQ(proj_reordered.GetStats().EstimateDistinctRows({0, 1}),
                   50.0);
  EXPECT_EQ(proj_computed.GetStats().FunctionalDeps(), nullptr);
  EXPECT_EQ(proj_dropped.GetStats().FunctionalDeps(), nullptr);

  // An exact FD with a NOT NULL determinant survives projection into a
  // null-supplying outer-join side via JoinedStats.
  const Schema right_sc(
      "r", {Column("city", ValueType::kInt64, Constraint(Constraint::kNotNull)),
            Column("state", ValueType::kInt64)});
  TableStatistics right_st(right_sc);
  right_st.Assign(4000,
                  {ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 50, {},
                                             {}, {}, {}, 0.0, 0.0, 0.0, 8.0),
                   ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 10, {},
                                             {}, {}, {}, 0.0, 0.0, 0.0, 8.0)},
                  0, true);
  right_st.SetFunctionalDepsForTesting(
      {stats::FunctionalDependencyStat{.determinant_cols = {0},
                                       .dependent_col = 1,
                                       .degree = 1.0,
                                       .support_rows = 4000,
                                       .exact_full_scan = true}});
  Table right_tbl(right_sc, 2);
  const auto right_proj = std::make_shared<ProjectionPlan>(
      std::make_shared<FullScanPlan>(right_tbl, right_st),
      std::vector<ColumnName>{ColumnName("r", "city"),
                              ColumnName("r", "state")});
  const TableStatistics joined = plan_detail::JoinedStats(
      proj_reordered.GetStats(), proj_reordered.GetSchema(),
      right_proj->GetStats(), right_proj->GetSchema(), JoinKind::kLeftOuter,
      4000, {ColumnName("t", "city")}, {ColumnName("r", "city")});
  ASSERT_NE(joined.FunctionalDeps(), nullptr);
  ASSERT_EQ(joined.FunctionalDeps()->size(), 2U);
  EXPECT_EQ((*joined.FunctionalDeps())[0].support_rows, 4000U);
  EXPECT_TRUE((*joined.FunctionalDeps())[0].exact_full_scan);
  EXPECT_EQ((*joined.FunctionalDeps())[1].determinant_cols,
            (std::vector<size_t>{2}));
  EXPECT_EQ((*joined.FunctionalDeps())[1].dependent_col, 3U);
  EXPECT_EQ((*joined.FunctionalDeps())[1].support_rows, 4000U);
  EXPECT_TRUE((*joined.FunctionalDeps())[1].exact_full_scan);
}

TEST(PlanExtraTest, ProjectionAndNarrowedScanRemapIndexStats) {
  const Schema sc(
      "t", {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
            Column("b", ValueType::kInt64), Column("c", ValueType::kInt64)});
  Table tbl(sc, 1);
  TableStatistics st(sc);
  st.Assign(4000,
            {ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 4000, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 10, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 50, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 200, {}, {},
                                       {}, {}, 0.0, 0.0, 0.0, 8.0)},
            0, true);
  IndexStats idx_ab;
  idx_ab.index_name = "idx_ab";
  idx_ab.kind = IndexStatKind::kLsm;
  idx_ab.is_unique = false;
  idx_ab.root_pid = 10;
  idx_ab.prefix_ndv = {10, 60};
  idx_ab.key_cols = {1, 2};
  IndexStats idx_abc_u;
  idx_abc_u.index_name = "idx_abc_u";
  idx_abc_u.kind = IndexStatKind::kLsm;
  idx_abc_u.is_unique = true;
  idx_abc_u.root_pid = 11;
  idx_abc_u.prefix_ndv = {10, 60, 4000};
  idx_abc_u.key_cols = {1, 2, 3};
  IndexStats idx_search;
  idx_search.index_name = "idx_search";
  idx_search.kind = IndexStatKind::kBigramSearch;
  idx_search.root_pid = 12;
  idx_search.prefix_ndv = {10, 60};
  idx_search.key_cols = {1, 2};
  st.SetIndexStats({idx_ab, idx_abc_u, idx_search});
  auto find_idx = [](const TableStatistics& ts,
                     std::string_view name) -> const IndexStats* {
    if (ts.Indexes() == nullptr) {
      return nullptr;
    }
    for (const IndexStats& is : *ts.Indexes()) {
      if (is.index_name == name) {
        return &is;
      }
    }
    return nullptr;
  };
  const auto full = std::make_shared<FullScanPlan>(tbl, st);
  const auto full_with_peek = std::make_shared<FullScanPlan>(
      tbl, st,
      std::vector<IntegerPeekCompare>{
          IntegerPeekCompare{1, BinaryOperation::kEquals, 3}});
  const auto full_limited = std::make_shared<FullScanPlan>(tbl, st, 100);
  const auto full_with_search = std::make_shared<FullScanPlan>(tbl, st);
  full_with_search->SetSearchIndexChoice(FullScanPlan::SearchIndexChoice{
      .index_pos = 0, .index_name = "idx_search", .query = "abc"});

  const FullScanPlan narrowed_ab(*full, std::vector<slot_t>{1, 2});
  const FullScanPlan narrowed_ac(*full, std::vector<slot_t>{1, 3});
  const FullScanPlan narrowed_bc(*full, std::vector<slot_t>{2, 3});
  const FullScanPlan narrowed_single(*full, std::vector<slot_t>{1});
  const FullScanPlan narrowed_peek(*full_with_peek, std::vector<slot_t>{1, 2});
  const FullScanPlan narrowed_limited(*full_limited, std::vector<slot_t>{1, 2});
  const FullScanPlan narrowed_search(*full_with_search,
                                     std::vector<slot_t>{1, 2});
  FullScanPlan pos_unfiltered(tbl, st);
  pos_unfiltered.SetEmitRowPositionColumns("_pid", "_slot");
  FullScanPlan pos_peek(tbl, st,
                        std::vector<IntegerPeekCompare>{IntegerPeekCompare{
                            1, BinaryOperation::kEquals, 3}});
  pos_peek.SetEmitRowPositionColumns("_pid", "_slot");
  const ProjectionPlan proj_ba(
      full,
      std::vector<ColumnName>{ColumnName("t", "b"), ColumnName("t", "a")});
  const ProjectionPlan proj_abc(
      full, std::vector<ColumnName>{ColumnName("t", "a"), ColumnName("t", "b"),
                                    ColumnName("t", "c")});
  const ProjectionPlan proj_dup(
      full, std::vector<NamedExpression>{
                NamedExpression("a1", ColumnValueExp(ColumnName("t", "a"))),
                NamedExpression("a2", ColumnValueExp(ColumnName("t", "a"))),
                NamedExpression("b", ColumnValueExp(ColumnName("t", "b")))});
  const ProjectionPlan proj_dup_only(
      full, std::vector<NamedExpression>{
                NamedExpression("a1", ColumnValueExp(ColumnName("t", "a"))),
                NamedExpression("a2", ColumnValueExp(ColumnName("t", "a")))});
  const ProjectionPlan proj_comp_first(
      full,
      std::vector<NamedExpression>{
          NamedExpression("a_plus", BinaryExpressionExp(
                                        ColumnValueExp(ColumnName("t", "a")),
                                        BinaryOperation::kAdd,
                                        ConstantValueExp(Value(int64_t{1})))),
          NamedExpression("b", ColumnValueExp(ColumnName("t", "b")))});
  const ProjectionPlan proj_comp_second(
      full,
      std::vector<NamedExpression>{
          NamedExpression("a", ColumnValueExp(ColumnName("t", "a"))),
          NamedExpression("b_plus", BinaryExpressionExp(
                                        ColumnValueExp(ColumnName("t", "b")),
                                        BinaryOperation::kAdd,
                                        ConstantValueExp(Value(int64_t{1}))))});
  const ProjectionPlan proj_ab_and_comp(
      full,
      std::vector<NamedExpression>{
          NamedExpression("a", ColumnValueExp(ColumnName("t", "a"))),
          NamedExpression("b", ColumnValueExp(ColumnName("t", "b"))),
          NamedExpression("a_plus", BinaryExpressionExp(
                                        ColumnValueExp(ColumnName("t", "a")),
                                        BinaryOperation::kAdd,
                                        ConstantValueExp(Value(int64_t{1}))))});
  const auto filtered = std::make_shared<SelectionPlan>(
      full, BinaryExpressionExp(ColumnValueExp(ColumnName("t", "a")),
                                BinaryOperation::kEquals,
                                ConstantValueExp(Value(int64_t{1}))));
  const ProjectionPlan proj_filtered(
      filtered,
      std::vector<ColumnName>{ColumnName("t", "a"), ColumnName("t", "b")});

  const IndexStats* n_ab = find_idx(narrowed_ab.GetStats(), "idx_ab");
  ASSERT_NE(n_ab, nullptr);
  EXPECT_EQ(n_ab->key_cols, (std::vector<uint16_t>{0U, 1U}));
  EXPECT_EQ(n_ab->prefix_ndv, (std::vector<uint64_t>{10U, 60U}));
  EXPECT_FALSE(n_ab->is_unique);
  const IndexStats* n_abc = find_idx(narrowed_ab.GetStats(), "idx_abc_u");
  ASSERT_NE(n_abc, nullptr);
  EXPECT_EQ(n_abc->key_cols, (std::vector<uint16_t>{0U, 1U}));
  EXPECT_EQ(n_abc->prefix_ndv, (std::vector<uint64_t>{10U, 60U}));
  EXPECT_FALSE(n_abc->is_unique);
  EXPECT_EQ(find_idx(narrowed_ab.GetStats(), "idx_search"), nullptr);
  EXPECT_DOUBLE_EQ(narrowed_ab.GetStats().EstimateDistinctRows({0, 1}), 60.0);
  EXPECT_DOUBLE_EQ(narrowed_ab.GetStats().EstimateDistinctRows({1, 0}), 60.0);

  EXPECT_EQ(narrowed_ac.GetStats().Indexes(), nullptr);
  EXPECT_EQ(narrowed_bc.GetStats().Indexes(), nullptr);
  EXPECT_EQ(narrowed_single.GetStats().Indexes(), nullptr);
  EXPECT_EQ(narrowed_peek.GetStats().Indexes(), nullptr);
  EXPECT_EQ(narrowed_limited.GetStats().Indexes(), nullptr);
  EXPECT_EQ(narrowed_search.GetStats().Indexes(), nullptr);
  EXPECT_NE(find_idx(pos_unfiltered.GetStats(), "idx_ab"), nullptr);
  EXPECT_DOUBLE_EQ(pos_unfiltered.GetStats().EstimateDistinctRows({1, 2}),
                   60.0);
  EXPECT_EQ(pos_peek.GetStats().Indexes(), nullptr);

  const IndexStats* p_ba = find_idx(proj_ba.GetStats(), "idx_ab");
  ASSERT_NE(p_ba, nullptr);
  EXPECT_EQ(p_ba->key_cols, (std::vector<uint16_t>{1U, 0U}));
  EXPECT_EQ(p_ba->prefix_ndv, (std::vector<uint64_t>{10U, 60U}));
  EXPECT_DOUBLE_EQ(proj_ba.GetStats().EstimateDistinctRows({0, 1}), 60.0);
  EXPECT_DOUBLE_EQ(proj_ba.GetStats().EstimateDistinctRows({1, 0}), 60.0);
  const IndexStats* p_ba_u = find_idx(proj_ba.GetStats(), "idx_abc_u");
  ASSERT_NE(p_ba_u, nullptr);
  EXPECT_FALSE(p_ba_u->is_unique);

  const IndexStats* p_abc_u = find_idx(proj_abc.GetStats(), "idx_abc_u");
  ASSERT_NE(p_abc_u, nullptr);
  EXPECT_EQ(p_abc_u->key_cols, (std::vector<uint16_t>{0U, 1U, 2U}));
  EXPECT_EQ(p_abc_u->prefix_ndv, (std::vector<uint64_t>{10U, 60U, 4000U}));
  EXPECT_TRUE(p_abc_u->is_unique);

  const IndexStats* p_dup = find_idx(proj_dup.GetStats(), "idx_ab");
  ASSERT_NE(p_dup, nullptr);
  EXPECT_EQ(p_dup->key_cols, (std::vector<uint16_t>{0U, 2U}));
  EXPECT_EQ(p_dup->prefix_ndv, (std::vector<uint64_t>{10U, 60U}));
  EXPECT_DOUBLE_EQ(proj_dup.GetStats().EstimateDistinctRows({0, 2}), 60.0);

  EXPECT_EQ(proj_dup_only.GetStats().Indexes(), nullptr);
  EXPECT_EQ(proj_comp_first.GetStats().Indexes(), nullptr);
  EXPECT_EQ(proj_comp_second.GetStats().Indexes(), nullptr);
  const IndexStats* p_ab_comp = find_idx(proj_ab_and_comp.GetStats(), "idx_ab");
  ASSERT_NE(p_ab_comp, nullptr);
  EXPECT_EQ(p_ab_comp->key_cols, (std::vector<uint16_t>{0U, 1U}));
  EXPECT_EQ(p_ab_comp->prefix_ndv, (std::vector<uint64_t>{10U, 60U}));
  EXPECT_EQ(proj_filtered.GetStats().Indexes(), nullptr);

  // Un-narrowed limited / peeked / search-indexed scans must drop IndexStats
  // directly and must not leak them through ProjectionPlan.
  EXPECT_EQ(full_with_peek->GetStats().Indexes(), nullptr);
  EXPECT_EQ(full_limited->GetStats().Indexes(), nullptr);
  EXPECT_EQ(full_with_search->GetStats().Indexes(), nullptr);
  const ProjectionPlan proj_peek(
      full_with_peek,
      std::vector<ColumnName>{ColumnName("t", "a"), ColumnName("t", "b")});
  const ProjectionPlan proj_limited(
      full_limited,
      std::vector<ColumnName>{ColumnName("t", "a"), ColumnName("t", "b")});
  const ProjectionPlan proj_search(
      full_with_search,
      std::vector<ColumnName>{ColumnName("t", "a"), ColumnName("t", "b")});
  EXPECT_EQ(proj_peek.GetStats().Indexes(), nullptr);
  EXPECT_EQ(proj_limited.GetStats().Indexes(), nullptr);
  EXPECT_EQ(proj_search.GetStats().Indexes(), nullptr);

  // Narrowing before SetSearchIndexChoice (matching BuildFullScanAlt) and
  // SetEmitRowPositionColumns before SetSearchIndexChoice must both clear
  // IndexStats on stats_, projected_stats_, and pos_stats_.
  auto narrowed_then_search =
      std::make_shared<FullScanPlan>(*full, std::vector<slot_t>{1, 2});
  ASSERT_NE(find_idx(narrowed_then_search->GetStats(), "idx_ab"), nullptr);
  narrowed_then_search->SetSearchIndexChoice(FullScanPlan::SearchIndexChoice{
      .index_pos = 0, .index_name = "idx_search", .query = "abc"});
  EXPECT_EQ(narrowed_then_search->GetStats().Indexes(), nullptr);
  const ProjectionPlan proj_narrowed_then_search(
      narrowed_then_search,
      std::vector<ColumnName>{ColumnName("t", "a"), ColumnName("t", "b")});
  EXPECT_EQ(proj_narrowed_then_search.GetStats().Indexes(), nullptr);
  narrowed_then_search->SetSearchIndexChoice(std::nullopt);
  EXPECT_EQ(narrowed_then_search->GetStats().Indexes(), nullptr);
  narrowed_then_search->SetEmitRowPositionColumns("_pid", "_slot");
  EXPECT_EQ(narrowed_then_search->GetStats().Indexes(), nullptr);

  FullScanPlan pos_then_search(tbl, st);
  pos_then_search.SetEmitRowPositionColumns("_pid", "_slot");
  ASSERT_NE(find_idx(pos_then_search.GetStats(), "idx_ab"), nullptr);
  pos_then_search.SetSearchIndexChoice(FullScanPlan::SearchIndexChoice{
      .index_pos = 0, .index_name = "idx_search", .query = "abc"});
  EXPECT_EQ(pos_then_search.GetStats().Indexes(), nullptr);
}

TEST(PlanExtraTest, MarkSingleSchemaStatsAndCardinalityCap) {
  const Schema lsc(
      "l", {Column("lk", ValueType::kInt64, Constraint(Constraint::kNotNull)),
            Column("lv", ValueType::kVarChar)});
  const Schema rsc(
      "r",
      {Column("rk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("rv", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  const Plan left = std::make_shared<ValuesPlan>(
      lsc, std::vector<Row>{Row({Value(int64_t{1}), Value(std::string("a"))}),
                            Row({Value(int64_t{2}), Value(std::string("b"))}),
                            Row({Value(int64_t{3}), Value(std::string("c"))})});
  const Plan right = std::make_shared<ValuesPlan>(
      rsc, std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                            Row({Value(int64_t{1}), Value(int64_t{20})})});

  ProductPlan mark_keyed(left, {ColumnName("l", "lk")}, right,
                         {ColumnName("r", "rk")}, JoinKind::kMark);
  EXPECT_EQ(mark_keyed.GetSchema().ColumnCount(), 3U);
  EXPECT_EQ(mark_keyed.GetSchema().GetColumn(2).Name().name, "__mark");
  EXPECT_TRUE(mark_keyed.GetSchema().GetColumn(2).IsBool());
  EXPECT_TRUE(mark_keyed.GetSchema().GetColumn(2).IsNotNull());
  EXPECT_EQ(mark_keyed.GetStats().Columns(), 3U);
  EXPECT_EQ(mark_keyed.EmitRowCount(), 3U);
  mark_keyed.SetMarkMetadata(ColumnName("", "in_flag"), true);
  EXPECT_EQ(mark_keyed.GetSchema().GetColumn(2).Name().name, "in_flag");
  EXPECT_FALSE(mark_keyed.GetSchema().GetColumn(2).IsNotNull());
  EXPECT_TRUE(mark_keyed.MarkNullAware());
  EXPECT_EQ(mark_keyed.GetStats().Columns(), 3U);
  mark_keyed.ApplyJoinCardinality(99, std::nullopt, std::nullopt, false, false);
  EXPECT_EQ(mark_keyed.EmitRowCount(), 3U);

  const ProductPlan mark_cross(left, right, JoinKind::kMark);
  EXPECT_EQ(mark_cross.GetSchema().ColumnCount(), 3U);
  EXPECT_EQ(mark_cross.GetStats().Columns(), 3U);
  EXPECT_EQ(mark_cross.EmitRowCount(), 3U);

  ProductPlan single_keyed(left, {ColumnName("l", "lk")}, right,
                           {ColumnName("r", "rk")}, JoinKind::kSingle);
  ASSERT_EQ(single_keyed.GetSchema().ColumnCount(), 4U);
  EXPECT_TRUE(single_keyed.GetSchema().GetColumn(0).IsNotNull());
  EXPECT_FALSE(single_keyed.GetSchema().GetColumn(2).IsNotNull());
  EXPECT_FALSE(single_keyed.GetSchema().GetColumn(3).IsNotNull());
  EXPECT_EQ(single_keyed.GetSchema().GetColumn(2).GetConstraint().ctype,
            Constraint::kNothing);
  EXPECT_EQ(single_keyed.EmitRowCount(), 3U);
  single_keyed.ApplyJoinCardinality(42, std::nullopt, std::nullopt, false,
                                    false);
  EXPECT_EQ(single_keyed.EmitRowCount(), 3U);
}

TEST(PlanExtraTest, OptionalLimitAndTopNDistinguishZeroFromUnlimited) {
  const Schema sc("t", {Column("x", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(5);
  for (int64_t i = 0; i < 5; ++i) {
    rows.emplace_back(std::vector<Value>{Value(i)});
  }
  const Plan src = std::make_shared<ValuesPlan>(sc, std::move(rows));

  const LimitPlan lim_zero(src, std::optional<size_t>{0}, 0);
  const LimitPlan lim_unbounded(src, std::nullopt, 2);
  const LimitPlan lim_legacy_zero(src, size_t{0}, 2);
  EXPECT_EQ(lim_zero.LimitCountOpt(), std::optional<size_t>{0});
  EXPECT_EQ(lim_zero.EmitRowCount(), 0U);
  EXPECT_TRUE(lim_zero.EnforcesDistinct());
  EXPECT_TRUE(lim_zero.EnforcesLimit(std::optional<size_t>{0}, 0));
  EXPECT_FALSE(lim_zero.EnforcesLimit(std::nullopt, 0));
  EXPECT_EQ(lim_zero.ToString(), "Limit: 0 offset 0");

  EXPECT_EQ(lim_unbounded.LimitCountOpt(), std::nullopt);
  EXPECT_EQ(lim_unbounded.LimitCount(), 0U);
  EXPECT_EQ(lim_unbounded.EmitRowCount(), 3U);
  EXPECT_FALSE(lim_unbounded.EnforcesDistinct());
  EXPECT_TRUE(lim_unbounded.EnforcesLimit(std::nullopt, 2));
  EXPECT_FALSE(lim_unbounded.EnforcesLimit(std::optional<size_t>{0}, 2));
  EXPECT_EQ(lim_unbounded.ToString(), "Limit: unlimited offset 2");

  EXPECT_EQ(lim_legacy_zero.LimitCountOpt(), std::nullopt);
  EXPECT_EQ(lim_legacy_zero.EmitRowCount(), 3U);

  const std::vector<TopNKey> keys{
      TopNKey{.expression = ColumnValueExp(ColumnName("t", "x")),
              .ascending = true,
              .nulls_first = std::nullopt}};
  const TopNPlan topn_zero_legacy(src, keys, size_t{0}, 0);
  const TopNPlan topn_zero_opt(src, keys, std::optional<size_t>{0}, 0);
  const TopNPlan topn_unbounded(src, keys, std::nullopt, 2);
  EXPECT_EQ(topn_zero_legacy.LimitOpt(), std::optional<size_t>{0});
  EXPECT_EQ(topn_zero_legacy.EmitRowCount(), 0U);
  EXPECT_TRUE(topn_zero_legacy.EnforcesDistinct());
  EXPECT_EQ(topn_zero_opt.EmitRowCount(), 0U);
  EXPECT_TRUE(topn_zero_opt.EnforcesLimit(std::optional<size_t>{0}, 0));
  EXPECT_FALSE(topn_zero_opt.EnforcesLimit(std::nullopt, 0));

  EXPECT_EQ(topn_unbounded.LimitOpt(), std::nullopt);
  EXPECT_EQ(topn_unbounded.Limit(), 0U);
  EXPECT_EQ(topn_unbounded.EmitRowCount(), 3U);
  EXPECT_FALSE(topn_unbounded.EnforcesDistinct());
  EXPECT_NE(topn_unbounded.ToString().find("limit=unlimited"),
            std::string::npos);
}

TEST(PlanExtraTest, WindowPlanRankingLimitMetadataAndFingerprint) {
  const Schema sc(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Plan src = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  auto win_fn = std::make_shared<WindowFunctionCallExpression>();
  win_fn->function = "ROW_NUMBER";
  win_fn->partition_by = {ColumnValueExp(ColumnName("t", "p"))};
  win_fn->order_by = {WindowOrderTerm{
      .expression = ColumnValueExp(ColumnName("t", "v")), .ascending = true}};
  const std::vector<NamedExpression> outs{NamedExpression("rn", win_fn)};

  const WindowPlan unbounded(src, outs, WindowMemoryPolicy{});
  const WindowPlan bounded(src, outs, WindowMemoryPolicy{},
                           std::optional<size_t>{3});
  EXPECT_EQ(unbounded.RankingLimit(), std::nullopt);
  EXPECT_EQ(unbounded.ToString().find("ranking_limit="), std::string::npos);
  EXPECT_EQ(bounded.RankingLimit(), std::optional<size_t>{3});
  EXPECT_NE(bounded.ToString().find("ranking_limit=3"), std::string::npos);
}

TEST(PlanExtraTest, IndexScanPointRangesMustBeStrictlyAscendingForOrder) {
  const std::string db_name = "plan_extra_pts_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext ctx = db->BeginContext();
  const Schema sc("t_pts", {Column("x", ValueType::kInt64),
                            Column("y", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
  (void)tbl;
  ASSERT_SUCCESS(db->CreateIndex(ctx, "t_pts", IndexSchema("idx_x", {0})));
  ASSERT_SUCCESS(ctx.PreCommit());
  TransactionContext rctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fresh, rctx.GetTable("t_pts"));
  const Index& idx = fresh->GetIndex(0);
  const TableStatistics stats(sc);
  using KeyRange = std::pair<std::vector<Value>, std::vector<Value>>;
  const std::vector<KeyRange> asc_pts = {
      {{Value(int64_t{1})}, {Value(int64_t{1})}},
      {{Value(int64_t{2})}, {Value(int64_t{2})}},
      {{Value(int64_t{3})}, {Value(int64_t{3})}},
  };
  const std::vector<KeyRange> desc_pts = {
      {{Value(int64_t{3})}, {Value(int64_t{3})}},
      {{Value(int64_t{2})}, {Value(int64_t{2})}},
      {{Value(int64_t{1})}, {Value(int64_t{1})}},
  };
  const std::vector<KeyRange> dup_pts = {
      {{Value(int64_t{1})}, {Value(int64_t{1})}},
      {{Value(int64_t{1})}, {Value(int64_t{1})}},
  };
  const std::vector<ColumnName> prov = {ColumnName("t_pts", "x")};
  const std::vector<Expression> ord = {
      ColumnValueExp(ColumnName("t_pts", "x"))};

  const IndexScanPlan fwd(*fresh, idx, stats, asc_pts, /*ascending=*/true,
                          nullptr, prov);
  const IndexScanPlan rev(*fresh, idx, stats, asc_pts, /*ascending=*/false,
                          nullptr, prov);
  const IndexScanPlan bad_desc(*fresh, idx, stats, desc_pts,
                               /*ascending=*/false, nullptr, prov);
  const IndexScanPlan bad_dup(*fresh, idx, stats, dup_pts, /*ascending=*/true,
                              nullptr, prov);

  EXPECT_TRUE(fwd.IsOrderedBy(ord, {true}));
  EXPECT_FALSE(fwd.IsOrderedBy(ord, {false}));
  EXPECT_TRUE(rev.IsOrderedBy(ord, {false}));
  EXPECT_FALSE(rev.IsOrderedBy(ord, {true}));
  EXPECT_FALSE(bad_desc.IsOrderedBy(ord, {false}));
  EXPECT_FALSE(bad_dup.IsOrderedBy(ord, {true}));
}

TEST(PlanExtraTest, SyntheticBoundaryStatsUseZeroCountSentinel) {
  const Schema sc(
      "u", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const auto make_branch = [&](int64_t lo, int64_t hi, size_t rows,
                               size_t ndv) {
    std::vector<Row> data;
    data.reserve(rows);
    for (size_t i = 0; i < rows; ++i) {
      const int64_t v = lo + static_cast<int64_t>(i % std::max<size_t>(1, ndv));
      data.emplace_back(
          std::vector<Value>{Value(std::min(v, hi)), Value(int64_t{1})});
    }
    return std::make_shared<ValuesPlan>(sc, std::move(data));
  };
  const Plan b1 = make_branch(0, 4, 200, 5);
  const Plan b2 = make_branch(0, 4, 200, 5);

  const SetOperationPlan uall({b1, b2}, SetOperationKind::kUnionAll);
  const ColumnStats& ua = uall.GetStats().Column(0);

  ASSERT_FALSE(ua.LowestValues().empty());
  ASSERT_FALSE(ua.HighestValues().empty());
  EXPECT_EQ(ua.LowestValues().front().count, 0U);
  EXPECT_EQ(ua.HighestValues().front().count, 0U);
  EXPECT_GT(ua.EstimateEqual(Value(int64_t{0})), 10.0);

  const Schema lsc("l", {Column("k", ValueType::kInt64)});
  const Schema rsc("r", {Column("k", ValueType::kInt64)});
  TableStatistics lst(lsc);
  TableStatistics rst(rsc);
  lst.Assign(500,
             {ColumnStats::FromRawParts(
                 ValueType::kInt64, 500, 0, 10, {},
                 {ValueFrequency{.value = Value(int64_t{0}), .count = 50}},
                 {ValueFrequency{.value = Value(int64_t{9}), .count = 50}}, {},
                 0.0, 0.0, 0.0, 8.0, 0, false, /*is_measured=*/true)},
             0, true);
  rst.Assign(500,
             {ColumnStats::FromRawParts(
                 ValueType::kInt64, 500, 0, 10, {},
                 {ValueFrequency{.value = Value(int64_t{2}), .count = 50}},
                 {ValueFrequency{.value = Value(int64_t{7}), .count = 50}}, {},
                 0.0, 0.0, 0.0, 8.0, 0, false, /*is_measured=*/true)},
             0, true);

  const TableStatistics joined =
      plan_detail::JoinedStats(lst, lsc, rst, rsc, JoinKind::kInner, 300,
                               {ColumnName("l", "k")}, {ColumnName("r", "k")});
  const ColumnStats& jk = joined.Column(0);

  ASSERT_FALSE(jk.LowestValues().empty());
  ASSERT_FALSE(jk.HighestValues().empty());
  EXPECT_EQ(jk.LowestValues().front().value, Value(int64_t{2}));
  EXPECT_EQ(jk.LowestValues().front().count, 0U);
  EXPECT_EQ(jk.HighestValues().front().value, Value(int64_t{7}));
  EXPECT_EQ(jk.HighestValues().front().count, 0U);
  EXPECT_GT(jk.EstimateEqual(Value(int64_t{2})), 10.0);

  const TableStatistics grouped = plan_detail::GroupedStats(
      uall.GetStats(), sc,
      {NamedExpression("a", ColumnValueExp(ColumnName("u", "a"))),
       NamedExpression("b", ColumnValueExp(ColumnName("u", "b")))},
      sc, 50);

  ASSERT_FALSE(grouped.Column(0).LowestValues().empty());
  EXPECT_EQ(grouped.Column(0).LowestValues().front().count, 0U);
}

TEST(PlanExtraTest, IndexRangeStatsSetsPostRangeCountsAndPreservesNulls) {
  const std::string db_name = "plan_extra_irs_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext ctx = db->BeginContext();
  const Schema sc("t_irs", {Column("x", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(ctx, sc));
  (void)tbl;
  ASSERT_SUCCESS(db->CreateIndex(ctx, "t_irs", IndexSchema("idx_x", {0})));
  ASSERT_SUCCESS(ctx.PreCommit());
  TransactionContext rctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fresh, rctx.GetTable("t_irs"));
  const Index& idx = fresh->GetIndex(0);
  std::vector<HistogramBucket> hist;
  for (int64_t i = 0; i < 10; ++i) {
    hist.push_back(HistogramBucket{.lower = Value(i),
                                   .upper = Value(i),
                                   .count = 10,
                                   .distinct = 1,
                                   .repeat_count = 10});
  }
  TableStatistics src(sc);
  src.Assign(120,
             {ColumnStats::FromRawParts(
                 ValueType::kInt64, 100, 20, 10, std::move(hist),
                 {ValueFrequency{.value = Value(int64_t{0}), .count = 10}},
                 {ValueFrequency{.value = Value(int64_t{9}), .count = 10}}, {},
                 0.0, 0.0, 0.0, 8.0, 0, false, /*is_measured=*/true)},
             42, true);

  const TableStatistics eq_st = plan_detail::IndexRangeStats(
      src, idx, {Value(int64_t{3})}, {Value(int64_t{3})});
  const TableStatistics hi_st =
      plan_detail::IndexRangeStats(src, idx, {}, {Value(int64_t{1})});

  EXPECT_EQ(eq_st.Rows(), 10U);
  EXPECT_EQ(eq_st.Column(0).NonNullCount(), 10U);
  EXPECT_EQ(eq_st.Column(0).NullCount(), 0U);
  EXPECT_EQ(eq_st.Column(0).Distinct(), 1U);
  EXPECT_EQ(hi_st.Column(0).NullCount(), 20U);
  EXPECT_EQ(hi_st.Column(0).NonNullCount() + hi_st.Column(0).NullCount(),
            hi_st.Rows());
  EXPECT_GE(hi_st.Column(0).Distinct(), 1U);
}

TEST(PlanExtraTest, OuterJoinsClearNotNullAndPrimaryKeyOnNullSupplyingSide) {
  Column l_pk("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
  Column l_nn("v", ValueType::kInt64, Constraint(Constraint::kNotNull));
  Column l_flag("f", ValueType::kInt64);
  l_flag.SetNotNull(true);
  Column r_pk("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
  Column r_nn("v", ValueType::kInt64, Constraint(Constraint::kNotNull));
  Column r_flag("f", ValueType::kInt64);
  r_flag.SetNotNull(true);
  const Schema lsc("l", {l_pk, l_nn, l_flag});
  const Schema rsc("r", {r_pk, r_nn, r_flag});
  const Plan lp = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan rp = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const std::vector<ColumnName> lk{ColumnName("l", "id")};
  const std::vector<ColumnName> rk{ColumnName("r", "id")};
  const Expression lt_pred = BinaryExpressionExp(
      ColumnValueExp(lk[0]), BinaryOperation::kLessThan, ColumnValueExp(rk[0]));
  const auto check_side = [](const Schema& sc, size_t base, bool expect_nn) {
    for (size_t i = 0; i < 3; ++i) {
      const Column& c = sc.GetColumn(base + i);
      EXPECT_EQ(c.IsNotNull(), expect_nn) << "slot=" << (base + i);
      if (!expect_nn) {
        EXPECT_NE(c.GetConstraint().ctype, Constraint::kPrimaryKey);
        EXPECT_NE(c.GetConstraint().ctype, Constraint::kNotNull);
      }
    }
  };

  for (const auto& [kind, l_nn_ok, r_nn_ok] :
       std::vector<std::tuple<JoinKind, bool, bool>>{
           {JoinKind::kInner, true, true},
           {JoinKind::kLeftOuter, true, false},
           {JoinKind::kRightOuter, false, true},
           {JoinKind::kFullOuter, false, false},
           {JoinKind::kSingle, true, false},
       }) {
    const ProductPlan pp(lp, lk, rp, rk, kind);
    const MergeJoinPlan mj(lp, lk, rp, rk, kind);
    const BandJoinPlan bj(lp, lk, rp, rk, kind, BinaryOperation::kLessThan,
                          lt_pred);

    check_side(pp.GetSchema(), 0, l_nn_ok);
    check_side(pp.GetSchema(), 3, r_nn_ok);
    check_side(mj.GetSchema(), 0, l_nn_ok);
    check_side(mj.GetSchema(), 3, r_nn_ok);
    check_side(bj.GetSchema(), 0, l_nn_ok);
    check_side(bj.GetSchema(), 3, r_nn_ok);
  }
}

TEST(PlanExtraTest, ExtractFilterBoundsRejectsNonConstInAndIntersectsInLists) {
  const Schema sc(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Expression x = ColumnValueExp(ColumnName("t", "x"));
  const Expression y = ColumnValueExp(ColumnName("t", "y"));
  const auto lit = [](int64_t v) { return ConstantValueExp(Value(v)); };

  {
    std::unordered_map<slot_t, std::vector<Value>> pts;
    const Expression pred = InExpressionExp(x, {lit(1), y});

    (void)plan_detail::ExtractFilterBounds(pred, sc, &pts, nullptr, nullptr);

    EXPECT_TRUE(pts.empty());
  }

  {
    std::unordered_map<slot_t, std::vector<Value>> pts;
    const Expression pred = BinaryExpressionExp(
        InExpressionExp(x, {lit(1), lit(2)}), BinaryOperation::kAnd,
        InExpressionExp(x, {lit(2), lit(3)}));

    (void)plan_detail::ExtractFilterBounds(pred, sc, &pts, nullptr, nullptr);

    ASSERT_EQ(pts.count(0), 1U);
    ASSERT_EQ(pts[0].size(), 1U);
    EXPECT_EQ(pts[0][0], Value(int64_t{2}));
  }

  {
    std::unordered_map<slot_t, std::vector<Value>> pts;
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(InExpressionExp(x, {lit(1), lit(2)}),
                            BinaryOperation::kAnd,
                            InExpressionExp(x, {lit(3), lit(4)})),
        BinaryOperation::kAnd, InExpressionExp(x, {lit(1), lit(5)}));

    (void)plan_detail::ExtractFilterBounds(pred, sc, &pts, nullptr, nullptr);

    ASSERT_EQ(pts.count(0), 1U);
    EXPECT_TRUE(pts[0].empty());
  }
}

TEST(SetOperationPlanExtraTest, CommonSetValueTypePromotesNumericAndStruct) {
  const Schema left_sc(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kNumeric),
            Column("c", ValueType::kNumeric), Column("d", ValueType::kDouble),
            Column("e", ValueType::kVarChar), Column("f", ValueType::kStruct)});
  const Schema right_sc(
      "r", {Column("a", ValueType::kNumeric), Column("b", ValueType::kInt64),
            Column("c", ValueType::kDouble), Column("d", ValueType::kNumeric),
            Column("e", ValueType::kStruct), Column("f", ValueType::kVarChar)});
  const Plan left = std::make_shared<ValuesPlan>(left_sc, std::vector<Row>{});
  const Plan right = std::make_shared<ValuesPlan>(right_sc, std::vector<Row>{});

  const SetOperationPlan u({left, right}, SetOperationKind::kUnionAll);
  const Schema& out = u.GetSchema();

  ASSERT_EQ(out.ColumnCount(), 6U);
  EXPECT_EQ(out.GetColumn(0).Type(), ValueType::kNumeric);
  EXPECT_EQ(out.GetColumn(1).Type(), ValueType::kNumeric);
  EXPECT_EQ(out.GetColumn(2).Type(), ValueType::kDouble);
  EXPECT_EQ(out.GetColumn(3).Type(), ValueType::kDouble);
  EXPECT_EQ(out.GetColumn(4).Type(), ValueType::kStruct);
  EXPECT_EQ(out.GetColumn(5).Type(), ValueType::kStruct);
}

TEST(SetOperationPlanExtraTest, PreservesDeclaredColumnTypeMetadata) {
  auto arm = [](std::vector<Column> cols) -> Plan {
    return std::make_shared<ValuesPlan>(Schema("t", std::move(cols)),
                                        std::vector<Row>{});
  };
  Column bcol("b", ValueType::kInt64);
  bcol.SetBool(true);
  Column i32("i32", ValueType::kInt64);
  i32.SetIntegerBits(32);
  Column i16("i16", ValueType::kInt64);
  i16.SetIntegerBits(16);
  Column f32("f32", ValueType::kDouble);
  f32.SetDeclaredNumericKind(DeclaredNumericKind::kFloat32);
  Column s10("s", ValueType::kVarChar);
  s10.SetMaxLength(10);
  Column s20("s", ValueType::kVarChar);
  s20.SetMaxLength(20);
  Column num("n", ValueType::kNumeric);
  num.SetNumericParameters(12, 3);
  Column by8("by", ValueType::kBytes);
  by8.SetMaxLength(8);
  Column vec("v", ValueType::kBytes);
  vec.SetVectorDimension(4);
  Column arr("a", ValueType::kArray);
  ASSERT_SUCCESS(arr.SetNestedColumns({Column("", ValueType::kInt64)}));
  Column st("st", ValueType::kStruct);
  ASSERT_SUCCESS(st.SetNestedColumns({Column("k", ValueType::kInt64)}));

  const Plan p1 = arm({bcol, i32, f32, s10, num, by8, vec, arr, st});
  const Plan p2 = arm({bcol, i16, f32, s20, num, by8, vec, arr, st});
  const Plan pnull =
      arm({Column("b", ValueType::kNull), Column("i32", ValueType::kNull),
           Column("f32", ValueType::kNull), Column("s", ValueType::kNull),
           Column("n", ValueType::kNull), Column("by", ValueType::kNull),
           Column("v", ValueType::kNull), Column("a", ValueType::kNull),
           Column("st", ValueType::kNull)});

  const SetOperationPlan u({pnull, p1, p2}, SetOperationKind::kUnionAll);
  const Schema& out = u.GetSchema();

  EXPECT_TRUE(out.GetColumn(0).IsBool());
  EXPECT_EQ(out.GetColumn(1).IntegerBits(), 32U);
  EXPECT_TRUE(out.GetColumn(2).IsFloat32());
  EXPECT_EQ(out.GetColumn(3).MaxLength(), 20U);
  EXPECT_EQ(out.GetColumn(4).NumericPrecision(), 12U);
  EXPECT_EQ(out.GetColumn(4).NumericScale(), 3U);
  EXPECT_EQ(out.GetColumn(5).MaxLength(), 8U);
  EXPECT_TRUE(out.GetColumn(6).IsVector());
  EXPECT_EQ(out.GetColumn(6).VectorDimension(), 4U);
  ASSERT_TRUE(out.GetColumn(7).HasNestedType());
  EXPECT_EQ(out.GetColumn(7).NestedColumns()[0].Type(), ValueType::kInt64);
  ASSERT_TRUE(out.GetColumn(8).HasNestedType());
  EXPECT_EQ(out.GetColumn(8).NestedColumns()[0].Name().name, "k");

  // Mixed BOOL + INT32 widens to plain INT64; VARCHAR(10) + VARCHAR(MAX) -> 0;
  // INT64 + NUMERIC(12, 3) -> unconstrained NUMERIC; differing VECTOR dims ->
  // 0.
  Column vec8("v", ValueType::kBytes);
  vec8.SetVectorDimension(8);
  const Plan pmix = arm({i32, Column("s", ValueType::kVarChar),
                         Column("n", ValueType::kInt64), vec8});
  const Plan pref = arm({bcol, s10, num, vec});
  const Schema& mix_out =
      SetOperationPlan({pref, pmix}, SetOperationKind::kUnionAll).GetSchema();

  EXPECT_FALSE(mix_out.GetColumn(0).IsBool());
  EXPECT_EQ(mix_out.GetColumn(0).IntegerBits(), 64U);
  EXPECT_EQ(mix_out.GetColumn(1).MaxLength(), 0U);
  EXPECT_EQ(mix_out.GetColumn(2).Type(), ValueType::kNumeric);
  EXPECT_EQ(mix_out.GetColumn(2).NumericPrecision(), 0U);
  EXPECT_FALSE(mix_out.GetColumn(3).IsVector());
}

TEST(PlanExtraTest, ApplyAndLeftOuterUnnestClearNullSupplyingConstraints) {
  const Column l_pk("lid", ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  const Column r_pk("rid", ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  const Column r_nn("rv", ValueType::kInt64, Constraint(Constraint::kNotNull));
  const Schema l_sc("l", {l_pk});
  const Schema r_sc("r", {r_pk, r_nn});
  const Plan left = std::make_shared<ValuesPlan>(l_sc, std::vector<Row>{});
  const Plan right = std::make_shared<ValuesPlan>(r_sc, std::vector<Row>{});

  const ApplyPlan left_apply(left, right, nullptr, JoinKind::kLeftOuter,
                             Schema{});
  const ApplyPlan single_apply(left, right, nullptr, JoinKind::kSingle, r_sc);
  const ApplyPlan right_apply(left, right, nullptr, JoinKind::kRightOuter,
                              Schema{});
  const ApplyPlan full_apply(left, right, nullptr, JoinKind::kFullOuter,
                             l_sc + r_sc);
  const ApplyPlan inner_apply(left, right, nullptr, JoinKind::kInner, Schema{});
  const ApplyPlan naa_apply(left, right, nullptr, JoinKind::kNullAwareAnti,
                            Schema{});
  const UnnestPlan left_unnest(left, nullptr, "u", "", r_sc,
                               /*left_outer=*/true);
  const UnnestPlan inner_unnest(left, nullptr, "u", "", r_sc,
                                /*left_outer=*/false);

  EXPECT_TRUE(left_apply.GetSchema().GetColumn(0).IsNotNull());
  EXPECT_FALSE(left_apply.GetSchema().GetColumn(1).IsNotNull());
  EXPECT_EQ(left_apply.GetSchema().GetColumn(1).GetConstraint().ctype,
            Constraint::kNothing);
  EXPECT_FALSE(left_apply.GetSchema().GetColumn(2).IsNotNull());

  EXPECT_TRUE(single_apply.GetSchema().GetColumn(0).IsNotNull());
  EXPECT_FALSE(single_apply.GetSchema().GetColumn(1).IsNotNull());
  EXPECT_FALSE(single_apply.GetSchema().GetColumn(2).IsNotNull());

  EXPECT_FALSE(right_apply.GetSchema().GetColumn(0).IsNotNull());
  EXPECT_EQ(right_apply.GetSchema().GetColumn(0).GetConstraint().ctype,
            Constraint::kNothing);
  EXPECT_TRUE(right_apply.GetSchema().GetColumn(1).IsNotNull());

  EXPECT_FALSE(full_apply.GetSchema().GetColumn(0).IsNotNull());
  EXPECT_FALSE(full_apply.GetSchema().GetColumn(1).IsNotNull());
  EXPECT_FALSE(full_apply.GetSchema().GetColumn(2).IsNotNull());

  EXPECT_TRUE(inner_apply.GetSchema().GetColumn(0).IsNotNull());
  EXPECT_TRUE(inner_apply.GetSchema().GetColumn(1).IsNotNull());
  EXPECT_EQ(naa_apply.GetSchema().ColumnCount(), 1U);
  EXPECT_TRUE(naa_apply.GetSchema().GetColumn(0).IsNotNull());

  EXPECT_TRUE(left_unnest.GetSchema().GetColumn(0).IsNotNull());
  EXPECT_FALSE(left_unnest.GetSchema().GetColumn(1).IsNotNull());
  EXPECT_FALSE(left_unnest.GetSchema().GetColumn(2).IsNotNull());
  EXPECT_TRUE(inner_unnest.GetSchema().GetColumn(1).IsNotNull());
}

TEST(PlanExtraTest, PlanChildrenAndResourceIdsCoverAllWrappers) {
  const Plan left = MakeValuesChild(2);
  const Schema r_sc(
      "r", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  const Plan right = std::make_shared<ValuesPlan>(
      r_sc, std::vector<Row>{Row({Value(int64_t{0}), Value("x")})});
  const Expression col_a = ColumnValueExp(ColumnName("t", "a"));
  const Expression col_b = ColumnValueExp(ColumnName("t", "b"));
  const Expression pred = BinaryExpressionExp(
      col_a, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0})));
  const SortKey sk_a{col_a, true, std::nullopt, Collation::kNone};
  const SortKey sk_b{col_b, false, std::nullopt, Collation::kNone};
  const TopNKey tk_a{col_a, true, std::nullopt, Collation::kNone};

  const ProductPlan prod(left, right);
  const MergeJoinPlan mj(left, {ColumnName("t", "a")}, right,
                         {ColumnName("r", "a")});
  const SelectionPlan sel(left, pred, left->GetStats());
  const ProjectionPlan proj(left, {NamedExpression("a", col_a)});
  const RelationRenamePlan ren(left, "t2", "t");
  const LimitPlan lim(left, std::optional<size_t>{1}, 0);
  const BufferedSortPlan sort(left, {sk_a});
  const IncrementalSortPlan inc_sort(left, {sk_a}, {sk_b});
  const TopNPlan topn(left, {tk_a}, std::optional<size_t>{1}, 0);
  const SetOperationPlan setop({left, right}, SetOperationKind::kUnionAll);

  const std::vector<const PlanBase*> one{left.get()};
  const std::vector<const PlanBase*> two{left.get(), right.get()};
  EXPECT_EQ(prod.PlanChildren(), two);
  EXPECT_EQ(mj.PlanChildren(), two);
  EXPECT_EQ(setop.PlanChildren(), two);
  EXPECT_EQ(sel.PlanChildren(), one);
  EXPECT_EQ(proj.PlanChildren(), one);
  EXPECT_EQ(ren.PlanChildren(), one);
  EXPECT_EQ(lim.PlanChildren(), one);
  EXPECT_EQ(sort.PlanChildren(), one);
  EXPECT_EQ(inc_sort.PlanChildren(), one);
  EXPECT_EQ(topn.PlanChildren(), one);

  const std::vector<const PlanBase*> all{
      left.get(), right.get(), &prod, &mj,       &sel,  &proj,
      &ren,       &lim,        &sort, &inc_sort, &topn, &setop};
  std::unordered_set<uint64_t> ids;
  for (const PlanBase* node : all) {
    const uint64_t id = node->ResourceId();
    EXPECT_NE(id, 0U);
    EXPECT_EQ(node->ResourceId(), id);
    EXPECT_TRUE(ids.insert(id).second);
  }
}

TEST(PlanExtraTest, WindowPlanDerivesStatsAndHonorsRankingLimit) {
  const Schema sc(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
  Table tbl(sc, 1);
  TableStatistics st(sc);
  const ColumnStats p_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 10000, 0, 10, {},
      {ValueFrequency{Value(int64_t{1}), 1000, false}},
      {ValueFrequency{Value(int64_t{10}), 1000, false}}, {}, 0.0, 3162.3,
      1000.0, 8.0, 0, /*norms_exact_upper=*/true, /*is_measured=*/true,
      /*is_non_decreasing=*/true);
  const ColumnStats v_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 10000, 0, 10000,
      {HistogramBucket{Value(int64_t{1}), Value(int64_t{10000}), 10000, 10000,
                       1}},
      {ValueFrequency{Value(int64_t{1}), 1, false}},
      {ValueFrequency{Value(int64_t{10000}), 1, false}}, {}, 0.0, 100.0, 1.0,
      8.0, 0, /*norms_exact_upper=*/true, /*is_measured=*/true);
  st.Assign(10000, {p_cs, v_cs}, 1, true);
  const Plan src = std::make_shared<FullScanPlan>(tbl, st);
  const Expression p = ColumnValueExp(ColumnName("t", "p"));
  const Expression v = ColumnValueExp(ColumnName("t", "v"));
  const auto mk_rn = [&](std::string fn, std::vector<Expression> part,
                         std::vector<Expression> args = {},
                         bool ordered = true) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = std::move(fn);
    w->partition_by = std::move(part);
    w->args = std::move(args);
    if (ordered) {
      w->order_by = {WindowOrderTerm{.expression = v, .ascending = true}};
    }
    return Expression(std::move(w));
  };

  // Q15-style unpartitioned ROW_NUMBER() <= 5 without ranking_limit: 5 / 10000.
  const auto win_full = std::make_shared<WindowPlan>(
      src, std::vector<NamedExpression>{
               NamedExpression("rn", mk_rn("row_number", {}))});
  EXPECT_EQ(win_full->EmitRowCount(), 10000U);
  EXPECT_TRUE(win_full->GetStats().Column(2).IsMeasured());
  EXPECT_NEAR(win_full->GetStats().Column(2).EstimateRange(
                  std::nullopt, false, Value(int64_t{5}), true),
              5.0, 1e-6);

  // With ranking_limit = 5: EmitRowCount == 5 and rn <= 5 has selectivity 1.0
  // (no double-discount when SelectionPlan sits above WindowPlan).
  const auto win_lim = std::make_shared<WindowPlan>(
      src,
      std::vector<NamedExpression>{
          NamedExpression("rn", mk_rn("ROW_NUMBER", {}))},
      WindowMemoryPolicy{}, std::optional<size_t>{5});
  EXPECT_EQ(win_lim->EmitRowCount(), 5U);
  EXPECT_EQ(win_lim->GetStats().Rows(), 5U);
  EXPECT_TRUE(win_lim->GetStats().Column(0).NormsExactUpper());
  EXPECT_FALSE(win_lim->GetStats().Column(0).IsNonDecreasing());
  EXPECT_NEAR(win_lim->GetStats().Column(2).EstimateRange(
                  std::nullopt, false, Value(int64_t{5}), true),
              5.0, 1e-6);

  // Partitioned ROW_NUMBER with 10 partitions and ranking_limit = 3 -> 30 rows.
  const WindowPlan win_part(src,
                            {NamedExpression("rn", mk_rn("ROW_NUMBER", {p}))},
                            WindowMemoryPolicy{}, std::optional<size_t>{3});
  EXPECT_EQ(win_part.EmitRowCount(), 30U);

  // NTILE, PERCENT_RANK, LAG (adds partitions * offset = 20 NULLs), AVG, SUM.
  const WindowPlan win_misc(
      src,
      {NamedExpression(
           "nt", mk_rn("NTILE", {p}, {ConstantValueExp(Value(int64_t{4}))})),
       NamedExpression("pr", mk_rn("PERCENT_RANK", {p})),
       NamedExpression(
           "lg", mk_rn("LAG", {p}, {v, ConstantValueExp(Value(int64_t{2}))})),
       NamedExpression("av", mk_rn("AVG", {p}, {v}, /*ordered=*/false)),
       NamedExpression("sm", mk_rn("SUM", {p}, {v}, /*ordered=*/false))});
  EXPECT_EQ(win_misc.GetStats().Column(2).Distinct(), 4U);
  EXPECT_NEAR(win_misc.GetStats().Column(3).EstimateRange(Value(0.0), true,
                                                          Value(0.5), true),
              5000.0, 20.0);
  EXPECT_EQ(win_misc.GetStats().Column(4).NullCount(), 20U);
  EXPECT_EQ(win_misc.GetStats().Column(4).NonNullCount(), 9980U);
  EXPECT_TRUE(win_misc.GetStats().Column(5).IsMeasured());
  EXPECT_TRUE(win_misc.GetStats().Column(6).IsMeasured());
}

TEST(PlanExtraTest, SetOperationPlanUsesHllWithThreeSeGuardInEmitRowCount) {
  const auto mix = [](uint64_t x) {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27U)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31U);
  };
  const Schema sa("a", {Column("k", ValueType::kInt64)});
  const Schema sb("b", {Column("k", ValueType::kInt64)});
  Table ta(sa, 1), tb(sb, 2);
  const auto mk_plan = [&](Table& t, const Schema& sc, size_t rows, size_t ndv,
                           std::shared_ptr<const stats::HllSketch> hll) {
    TableStatistics st(sc);
    st.Assign(rows,
              {ColumnStats::FromRawParts(
                  ValueType::kInt64, rows, 0, ndv, {}, {}, {}, {}, 0.0, 0.0,
                  0.0, 8.0, 0, false, true, false, ndv, std::move(hll))},
              0, true);
    return std::make_shared<FullScanPlan>(t, st);
  };

  // Sparse-exact disjoint (1..50 vs 51..100) and overlapping (1..100
  // vs 51..150).
  auto s1 = std::make_shared<stats::HllSketch>();
  auto s2 = std::make_shared<stats::HllSketch>();
  auto s3 = std::make_shared<stats::HllSketch>();
  for (uint64_t i = 1; i <= 50; ++i) {
    s1->AddHash(mix(i));
    s2->AddHash(mix(50 + i));
  }
  for (uint64_t i = 26; i <= 75; ++i) {
    s3->AddHash(mix(i));
  }
  const Plan ps1 = mk_plan(ta, sa, 50, 50, s1);
  const Plan ps2 = mk_plan(tb, sb, 50, 50, s2);
  const Plan ps3 = mk_plan(tb, sb, 50, 50, s3);

  const SetOperationPlan u_ov({ps1, ps3}, SetOperationKind::kUnion);
  const SetOperationPlan i_ov({ps1, ps3}, SetOperationKind::kIntersect);
  const SetOperationPlan i_disj({ps1, ps2}, SetOperationKind::kIntersect);
  const SetOperationPlan e_ov({ps1, ps3}, SetOperationKind::kExcept);
  EXPECT_EQ(u_ov.EmitRowCount(), 75U);
  EXPECT_FALSE(u_ov.GetStats().Column(0).NormsExactUpper());
  EXPECT_EQ(i_ov.EmitRowCount(), 25U);
  EXPECT_EQ(i_disj.EmitRowCount(), 0U);
  EXPECT_EQ(e_ov.EmitRowCount(), 25U);

  // Dense disjoint (10k vs 10k): INTERSECT floors at ~0.5*SE (never 0, well
  // below 10k); EXCEPT stays near 10k (no spurious noise drop).
  auto d1 = std::make_shared<stats::HllSketch>();
  auto d2 = std::make_shared<stats::HllSketch>();
  for (uint64_t i = 1; i <= 10000; ++i) {
    d1->AddHash(mix(100000 + i));
    d2->AddHash(mix(200000 + i));
  }
  const Plan pd1 = mk_plan(ta, sa, 10000, 10000, d1);
  const Plan pd2 = mk_plan(tb, sb, 10000, 10000, d2);
  const SetOperationPlan di_disj({pd1, pd2}, SetOperationKind::kIntersect);
  const SetOperationPlan de_disj({pd1, pd2}, SetOperationKind::kExcept);
  EXPECT_GT(di_disj.EmitRowCount(), 0U);
  EXPECT_LT(di_disj.EmitRowCount(), 1000U);
  EXPECT_EQ(de_disj.EmitRowCount(), 10000U);

  // Small (50) vs huge dense (10k): min_ab <= 3*SE, so guard preserves 50.
  const SetOperationPlan di_skew({ps1, pd1}, SetOperationKind::kIntersect);
  EXPECT_EQ(di_skew.EmitRowCount(), 50U);
}

TEST(PlanExtraTest, TopNValuesUnnestRecursiveCteAndApplyDerivedStats) {
  // TopN WITH TIES uses peer-group size and clips row_sample_ in sort order.
  const Schema tsc(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  Table tbl(tsc, 1);
  TableStatistics tst(tsc);
  tst.Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 10, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kVarChar, 100, 0, 100, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 4.0, 0, false, true)},
      0, true);
  std::vector<Row> sample;
  sample.reserve(100);
  for (int64_t i = 99; i >= 0; --i) {
    sample.emplace_back(Row({Value(i / 10), Value("x")}));
  }
  tst.SetRowSampleForTesting(std::move(sample), {uint8_t{1U << 1U}});
  const Plan tsrc = std::make_shared<FullScanPlan>(tbl, tst);
  const TopNKey tk_k{ColumnValueExp(ColumnName("t", "k")), true, std::nullopt,
                     Collation::kNone};
  const TopNPlan topn_ties(tsrc, {tk_k}, std::optional<size_t>{12}, 0,
                           /*with_ties=*/true);
  EXPECT_EQ(topn_ties.EmitRowCount(), 20U);
  ASSERT_NE(topn_ties.GetStats().RowSample(), nullptr);
  EXPECT_EQ(topn_ties.GetStats().RowSample()->size(), 20U);
  for (const Row& r : *topn_ties.GetStats().RowSample()) {
    EXPECT_LE(r[0].value.int_value, 1);
  }
  // Truncated sort key drops row_sample_ instead of leaking unclipped rows.
  const TopNKey tk_s{ColumnValueExp(ColumnName("t", "s")), true, std::nullopt,
                     Collation::kNone};
  const TopNPlan topn_trunc(tsrc, {tk_s}, std::optional<size_t>{10}, 0);
  EXPECT_EQ(topn_trunc.GetStats().RowSample(), nullptr);

  // ValuesPlan > 4096 rows uses deterministic strided sampling + GEE NDV and
  // per-column eligibility (array col stays unmeasured, int col is measured).
  const Schema vsc(
      "v", {Column("x", ValueType::kInt64), Column("arr", ValueType::kArray),
            Column("n", ValueType::kInt64)});
  std::vector<Row> vrows;
  vrows.reserve(6000);
  for (int64_t i = 0; i < 6000; ++i) {
    vrows.emplace_back(
        Row({Value(i), Value::Array({Value(i)}, "INT64"), Value()}));
  }
  const ValuesPlan huge_vals(vsc, std::move(vrows));
  EXPECT_TRUE(huge_vals.GetStats().IsMeasured());
  EXPECT_TRUE(huge_vals.GetStats().Column(0).IsMeasured());
  EXPECT_EQ(huge_vals.GetStats().Column(0).NonNullCount(), 6000U);
  EXPECT_GT(huge_vals.GetStats().Column(0).Distinct(), 2048U);
  EXPECT_FALSE(huge_vals.GetStats().Column(0).NormsExactUpper());
  EXPECT_EQ(huge_vals.GetStats().Column(0).Hll(), nullptr);
  EXPECT_TRUE(huge_vals.GetStats().Column(1).Unmeasured());
  EXPECT_TRUE(huge_vals.GetStats().Column(2).IsMeasured());
  EXPECT_EQ(huge_vals.GetStats().Column(2).NullCount(), 6000U);

  // UnnestPlan: array literal, generate_array, generate_date_array, LEFT OUTER
  // NULL, and WITH OFFSET stats.
  const Expression arr_lit = std::make_shared<ArrayExpression>(
      std::vector<Expression>{ConstantValueExp(Value(int64_t{10})),
                              ConstantValueExp(Value(int64_t{20})),
                              ConstantValueExp(Value(int64_t{30}))},
      "INT64");
  const UnnestPlan u_lit(nullptr, arr_lit, "u", "off", Schema());
  EXPECT_EQ(u_lit.EmitRowCount(), 3U);
  EXPECT_TRUE(u_lit.GetStats().Column(0).IsMeasured());
  EXPECT_EQ(u_lit.GetStats().Column(0).Distinct(), 3U);
  EXPECT_TRUE(u_lit.GetStats().Column(1).IsMeasured());
  EXPECT_EQ(u_lit.GetStats().Column(1).Distinct(), 3U);

  const Expression gen_arr = std::make_shared<FunctionCallExpression>(
      "generate_array",
      std::vector<Expression>{ConstantValueExp(Value(int64_t{1})),
                              ConstantValueExp(Value(int64_t{100})),
                              ConstantValueExp(Value(int64_t{2}))});
  const UnnestPlan u_gen(nullptr, gen_arr, "g", "", Schema());
  EXPECT_EQ(u_gen.EmitRowCount(), 50U);

  const Expression gen_dt = std::make_shared<FunctionCallExpression>(
      "generate_date_array",
      std::vector<Expression>{ConstantValueExp(Value::Date("2026-01-01")),
                              ConstantValueExp(Value::Date("2026-01-10"))});
  const UnnestPlan u_dt(nullptr, gen_dt, "d", "", Schema());
  EXPECT_EQ(u_dt.EmitRowCount(), 10U);

  const Plan outer = MakeValuesChild(4);
  const UnnestPlan u_null_inner(outer, ConstantValueExp(Value()), "u", "off",
                                Schema(), /*left_outer=*/false);
  const UnnestPlan u_null_left(outer, ConstantValueExp(Value()), "u", "off",
                               Schema(), /*left_outer=*/true);
  EXPECT_EQ(u_null_inner.EmitRowCount(), 0U);
  EXPECT_EQ(u_null_left.EmitRowCount(), 4U);
  EXPECT_EQ(u_null_left.GetStats().Column(3).NullCount(), 4U);

  // RecursiveCtePlan: depth_spec_ range, empty range, empty anchor, and
  // measured recursive child geometric sum.
  const Schema rsc("r", {Column("id", ValueType::kInt64),
                         Column("depth", ValueType::kInt64)});
  const Plan empty_anchor =
      std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const Plan anchor = std::make_shared<ValuesPlan>(
      rsc, std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{0})})});
  const Plan rec_step = std::make_shared<ValuesPlan>(
      rsc, std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{1})}),
                            Row({Value(int64_t{3}), Value(int64_t{1})})});
  const RecursiveDepthSpec ds{.column = "depth", .lower = 0, .upper = 3};
  const RecursiveDepthSpec ds_empty{.column = "depth", .lower = 5, .upper = 2};
  EXPECT_EQ(
      RecursiveCtePlan(empty_anchor, "r", nullptr, ds, rsc).EmitRowCount(), 0U);
  EXPECT_EQ(
      RecursiveCtePlan(anchor, "r", nullptr, ds_empty, rsc).EmitRowCount(), 0U);
  const RecursiveCtePlan rc_lin(anchor, "r", nullptr, ds, rsc);
  EXPECT_EQ(rc_lin.EmitRowCount(), 4U);
  EXPECT_TRUE(rc_lin.GetStats().Column(1).IsMeasured());
  EXPECT_EQ(rc_lin.GetStats().Column(1).Distinct(), 4U);
  // 1 + 2 + 4 + 8 = 15.
  EXPECT_EQ(
      RecursiveCtePlan(anchor, rec_step, "r", nullptr, ds, rsc).EmitRowCount(),
      15U);

  // ApplyPlan: measured-empty inner for SEMI/ANTI/LEFT, and inner_query LIMIT.
  const Plan empty_inner = MakeValuesChild(0);
  EXPECT_EQ(
      ApplyPlan(outer, empty_inner, nullptr, JoinKind::kSemi).EmitRowCount(),
      0U);
  EXPECT_EQ(
      ApplyPlan(outer, empty_inner, nullptr, JoinKind::kAnti).EmitRowCount(),
      4U);
  EXPECT_EQ(ApplyPlan(outer, empty_inner, nullptr, JoinKind::kLeftOuter)
                .EmitRowCount(),
            4U);
  auto q_lim = std::make_shared<SelectStatement>();
  q_lim->SetLimit(2);
  EXPECT_EQ(
      ApplyPlan(outer, q_lim, "sq", nullptr, JoinKind::kInner).EmitRowCount(),
      8U);
}

TEST(PlanExtraTest, LazyMergeJoinAndSelectionPlanDeferAndCacheStats) {
  class CountingStatsPlan final : public PlanBase {
   public:
    CountingStatsPlan(Schema schema, TableStatistics stats, size_t rows)
        : schema_(std::move(schema)), stats_(std::move(stats)), rows_(rows) {}
    [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
    [[nodiscard]] const TableStatistics& GetStats() const override {
      ++calls_;
      return stats_;
    }
    [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
    [[nodiscard]] size_t AccessRowCount() const override { return rows_; }
    [[nodiscard]] size_t EmitRowCount() const override { return rows_; }
    void Dump(std::ostream& out, int indent) const override {
      out << Indent(static_cast<size_t>(indent)) << "Counting\n";
    }
    [[nodiscard]] std::string ToString() const override { return "Counting"; }
    [[nodiscard]] size_t calls() const { return calls_; }

   private:
    Schema schema_;
    TableStatistics stats_;
    size_t rows_{0};
    mutable size_t calls_{0};
  };

  const Schema lsc("l", {Column("k", ValueType::kInt64)});
  const Schema rsc("r", {Column("k", ValueType::kInt64)});
  TableStatistics lst(lsc);
  lst.Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 50, {}, {}, {}, {},
                                 1.0, 10.0, 4.0, 8.0, 0, true, true, false)},
      /*layout_generation=*/1, /*is_measured=*/true);
  TableStatistics rst(rsc);
  rst.Assign(
      40,
      {ColumnStats::FromRawParts(ValueType::kInt64, 35, 5, 20, {}, {}, {}, {},
                                 1.0, 8.0, 3.0, 8.0, 0, true, true, false)},
      /*layout_generation=*/1, /*is_measured=*/true);
  auto left = std::make_shared<CountingStatsPlan>(lsc, lst, 100);
  auto right = std::make_shared<CountingStatsPlan>(rsc, rst, 40);

  auto mj = std::make_shared<MergeJoinPlan>(
      left, std::vector<ColumnName>{ColumnName("l", "k")}, right,
      std::vector<ColumnName>{ColumnName("r", "k")}, JoinKind::kLeftOuter,
      Expression(), /*estimated_rows=*/20U, /*left_matched_rows=*/20U,
      /*right_matched_rows=*/std::nullopt, false, true);
  const size_t emit_before = mj->EmitRowCount();

  EXPECT_EQ(emit_before, 100U);
  EXPECT_EQ(left->calls(), 0U);
  EXPECT_EQ(right->calls(), 0U);

  const TableStatistics& mj_st1 = mj->GetStats();
  const TableStatistics& mj_st2 = mj->GetStats();
  const TableStatistics expected_mj = plan_detail::JoinedStats(
      lst, lsc, rst, rsc, JoinKind::kLeftOuter, 100U, {ColumnName("l", "k")},
      {ColumnName("r", "k")},
      {.unmatched_left = 80U, .right_unique_on_keys = true});

  EXPECT_EQ(left->calls(), 1U);
  EXPECT_EQ(right->calls(), 1U);
  EXPECT_EQ(&mj_st1, &mj_st2);
  EXPECT_EQ(mj_st1.Rows(), expected_mj.Rows());
  EXPECT_EQ(mj_st1.Column(1).NullCount(), expected_mj.Column(1).NullCount());
  EXPECT_EQ(mj_st1.Column(1).Distinct(), expected_mj.Column(1).Distinct());

  auto na_left = std::make_shared<CountingStatsPlan>(lsc, lst, 100);
  auto na_right = std::make_shared<CountingStatsPlan>(rsc, rst, 40);
  const MergeJoinPlan na_mj(na_left, {ColumnName("l", "k")}, na_right,
                            {ColumnName("r", "k")}, JoinKind::kNullAwareAnti,
                            Expression(), 25U, 20U);

  EXPECT_EQ(na_mj.EmitRowCount(), 0U);
  EXPECT_EQ(na_left->calls(), 0U);
  EXPECT_EQ(na_right->calls(), 1U);

  const Expression pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{7})));
  auto sel_child = std::make_shared<CountingStatsPlan>(lsc, lst, 100);
  const SelectionPlan lazy_sel(sel_child, pred);
  const SelectionPlan eager_sel(sel_child, pred, lst);

  EXPECT_EQ(sel_child->calls(), 0U);
  EXPECT_EQ(lazy_sel.GetStats().Rows(), eager_sel.GetStats().Rows());
  EXPECT_EQ(lazy_sel.EmitRowCount(), eager_sel.EmitRowCount());
  EXPECT_EQ(sel_child->calls(), 1U);
}

TEST(PlanExtraTest, UnnestPlanPropagatesArrayColumnStatsToElementColumn) {
  Column arr_col("tags", ValueType::kArray);
  ASSERT_SUCCESS(arr_col.SetNestedColumns({Column("", ValueType::kInt64)}));
  const Schema src_sc("t", {Column("id", ValueType::kInt64), arr_col});

  ArrayColumnStats acs;
  acs.empty_count = 10;
  acs.min_len = 0;
  acs.max_len = 6;
  acs.avg_len = 4.0;          // 80 non-null arrays * 4.0 = 320 elements.
  acs.elem_null_frac = 0.25;  // 80 NULL elements, 240 non-null elements.
  acs.elem_ndv = 12;
  acs.elem_mcv = {
      ValueFrequency{.value = Value(int64_t{7}), .count = 120},
      ValueFrequency{.value = Value(int64_t{9}), .count = 60},
  };
  ColumnStats arr_cs =
      ColumnStats::FromRawParts(ValueType::kArray, 80, 20, 1, {}, {}, {}, {},
                                0.0, 0.0, 0.0, 32.0, 0, false, true);
  arr_cs.SetCompositeStats(std::make_shared<CompositeColumnStats>(
      CompositeColumnStats{.data = acs}));

  TableStatistics src_stats(src_sc);
  src_stats.Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {}, {}, {},
                                 1.0, 10.0, 1.0, 8.0, 0, true, true),
       arr_cs},
      /*layout_generation=*/0, /*is_measured=*/true);
  // Also attach a row sample so we verify ArrayColumnStats propagates even
  // when RowSampleData drives the length estimate.
  std::vector<Row> sample_rows;
  for (int64_t i = 0; i < 10; ++i) {
    if (i < 2) {
      sample_rows.emplace_back(std::vector<Value>{Value(i), Value()});
    } else if (i == 2) {
      sample_rows.emplace_back(
          std::vector<Value>{Value(i), Value::Array({}, "INT64")});
    } else {
      sample_rows.emplace_back(std::vector<Value>{
          Value(i), Value::Array({Value(int64_t{7}), Value(int64_t{9}), Value(),
                                  Value(int64_t{1}), Value(int64_t{2})},
                                 "INT64")});
    }
  }
  src_stats.SetRowSampleForTesting(std::move(sample_rows));

  Table tbl(src_sc, 41);
  const Plan scan = std::make_shared<FullScanPlan>(tbl, src_stats);
  const Schema elem_sc("u", {Column("elem", ValueType::kInt64)});

  const UnnestPlan inner_unnest(scan, ColumnValueExp(ColumnName("t", "tags")),
                                "u", "", elem_sc,
                                /*left_outer=*/false);
  const ColumnStats& inner_elem = inner_unnest.GetStats().Column(2);

  EXPECT_TRUE(inner_elem.IsMeasured());
  EXPECT_EQ(inner_elem.Type(), ValueType::kInt64);
  EXPECT_EQ(inner_unnest.EmitRowCount(), 350U);
  EXPECT_EQ(inner_elem.NullCount(), 88U);
  EXPECT_EQ(inner_elem.NonNullCount(), 262U);
  EXPECT_EQ(inner_elem.Distinct(), 12U);
  ASSERT_EQ(inner_elem.MostCommonValues().size(), 2U);
  EXPECT_GT(inner_elem.EstimateEqual(Value(int64_t{7})), 115.0);
  EXPECT_LT(inner_elem.EstimateEqual(Value(int64_t{7})), 145.0);
  EXPECT_GT(inner_elem.EstimateEqual(Value(int64_t{9})), 55.0);
  EXPECT_LT(inner_elem.EstimateEqual(Value(int64_t{9})), 75.0);
  // Residual non-MCV value uses (nn - mcv_mass) / (ndv - 2).
  EXPECT_NEAR(inner_elem.EstimateEqual(Value(int64_t{3})),
              (262.0 - 131.0 - 66.0) / 10.0, 2.0);

  // LEFT OUTER UNNEST adds padded NULL rows for NULL/empty arrays on top of
  // in-array NULL elements (without row sample).
  TableStatistics no_sample_stats(src_sc);
  no_sample_stats.Assign(100, {src_stats.Column(0), arr_cs}, 0, true);
  const Plan scan_ns = std::make_shared<FullScanPlan>(tbl, no_sample_stats);
  const UnnestPlan left_unnest(scan_ns, ColumnValueExp(ColumnName("t", "tags")),
                               "u", "", elem_sc, /*left_outer=*/true);
  const ColumnStats& left_elem = left_unnest.GetStats().Column(2);

  // 320 elements + 30 padded NULL rows (20 NULL arrays + 10 empty arrays) =
  // 350.
  EXPECT_EQ(left_unnest.EmitRowCount(), 350U);
  EXPECT_TRUE(left_elem.IsMeasured());
  // 30 padded NULLs + 25% of 320 (80) in-array NULLs = 110 NULLs, 240 non-null.
  EXPECT_EQ(left_elem.NullCount(), 110U);
  EXPECT_EQ(left_elem.NonNullCount(), 240U);
  EXPECT_EQ(left_elem.Distinct(), 12U);
  EXPECT_NEAR(left_elem.EstimateEqual(Value(int64_t{7})), 120.0, 1.0);
  EXPECT_NEAR(left_elem.EstimateEqual(Value(int64_t{9})), 60.0, 1.0);

  // All-NULL array elements produce measured all-NULL output column stats.
  ArrayColumnStats all_null_acs;
  all_null_acs.avg_len = 2.0;
  all_null_acs.elem_null_frac = 1.0;
  all_null_acs.elem_ndv = 0;
  ColumnStats all_null_arr =
      ColumnStats::FromRawParts(ValueType::kArray, 50, 0, 1, {}, {}, {}, {},
                                0.0, 0.0, 0.0, 16.0, 0, false, true);
  all_null_arr.SetCompositeStats(std::make_shared<CompositeColumnStats>(
      CompositeColumnStats{.data = all_null_acs}));
  TableStatistics all_null_stats(src_sc);
  all_null_stats.Assign(50, {src_stats.Column(0), all_null_arr}, 0, true);
  const Plan scan_an = std::make_shared<FullScanPlan>(tbl, all_null_stats);
  const UnnestPlan an_unnest(scan_an, ColumnValueExp(ColumnName("t", "tags")),
                             "u", "", elem_sc, /*left_outer=*/false);
  const ColumnStats& an_elem = an_unnest.GetStats().Column(2);

  EXPECT_EQ(an_unnest.EmitRowCount(), 100U);
  EXPECT_TRUE(an_elem.IsMeasured());
  EXPECT_EQ(an_elem.NonNullCount(), 0U);
  EXPECT_EQ(an_elem.NullCount(), 100U);
  EXPECT_EQ(an_elem.Distinct(), 0U);
}

TEST(PlanExtraTest, JoinedStatsMultiOriginDistinctAndEquiKeyFdAndShrink) {
  const Schema fact_sc(
      "f", {Column("ik", ValueType::kInt64), Column("dk", ValueType::kInt64)});
  const Schema item_sc(
      "i", {Column("ik", ValueType::kInt64), Column("c1", ValueType::kInt64),
            Column("c2", ValueType::kInt64)});
  const Schema dim_sc(
      "d", {Column("dk", ValueType::kInt64), Column("m", ValueType::kInt64)});
  std::vector<Row> item_rows;
  item_rows.reserve(200);
  for (int64_t i = 0; i < 200; ++i) {
    item_rows.emplace_back(
        std::vector<Value>{Value(i), Value(i % 20), Value(i / 20)});
  }
  TableStatistics fst(fact_sc);
  fst.Assign(50000,
             {ColumnStats::FromRawParts(ValueType::kInt64, 50000, 0, 200, {},
                                        {}, {}, {}, 0.0),
              ColumnStats::FromRawParts(ValueType::kInt64, 50000, 0, 50, {}, {},
                                        {}, {}, 0.0)},
             1, true);
  TableStatistics ist(item_sc);
  ist.Assign(200,
             {ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 200, {}, {},
                                        {}, {}, 0.0),
              ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 20, {}, {},
                                        {}, {}, 0.0),
              ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 10, {}, {},
                                        {}, {}, 0.0)},
             1, true);
  ist.SetRowSampleForTesting(item_rows);
  ist.SetFunctionalDepsForTesting({{{0}, 1, 1.0}});
  TableStatistics dst(dim_sc);
  dst.Assign(50,
             {ColumnStats::FromRawParts(ValueType::kInt64, 50, 0, 50, {}, {},
                                        {}, {}, 0.0),
              ColumnStats::FromRawParts(ValueType::kInt64, 50, 0, 50, {}, {},
                                        {}, {}, 0.0)},
             1, true);

  const TableStatistics fi = plan_detail::JoinedStats(
      fst, fact_sc, ist, item_sc, JoinKind::kInner, 50000,
      {ColumnName("f", "ik")}, {ColumnName("i", "ik")});
  const Schema fi_sc = fact_sc + item_sc;
  const TableStatistics fid = plan_detail::JoinedStats(
      fi, fi_sc, dst, dim_sc, JoinKind::kInner, 50000, {ColumnName("f", "dk")},
      {ColumnName("d", "dk")});
  const Schema fid_sc = fi_sc + dim_sc;
  // Bare-column projection preserves origin groups and samples.
  const Schema proj_sc(
      "p", {Column("ik", ValueType::kInt64), Column("c1", ValueType::kInt64),
            Column("c2", ValueType::kInt64), Column("m", ValueType::kInt64)});
  const TableStatistics proj = plan_detail::ProjectedStats(
      fid, fid_sc,
      {NamedExpression("ik", ColumnValueExp(ColumnName("f", "ik"))),
       NamedExpression("c1", ColumnValueExp(ColumnName("i", "c1"))),
       NamedExpression("c2", ColumnValueExp(ColumnName("i", "c2"))),
       NamedExpression("m", ColumnValueExp(ColumnName("d", "m")))},
      proj_sc);

  // Domain = 200 (item c1,c2) * 50 (dim m) = 10,000 over N = 50,000 => ~9,933.
  EXPECT_GT(proj.EstimateDistinctRows({1, 2, 3}), 9000.0);
  EXPECT_LE(proj.EstimateDistinctRows({1, 2, 3}), 10000.0);
  // Equi-join FD (f.ik -> i.ik) + item FD (i.ik -> i.c1) collapses {f.ik, c1}.
  EXPECT_NEAR(fid.EstimateDistinctRows({0, 3}), 200.0, 1.0);
  // Strict equi-key NDV shrink (200 -> 1) scales item's origin sample down.
  TableStatistics fst1(fact_sc);
  fst1.Assign(1000,
              {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1, {}, {},
                                         {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 50, {}, {},
                                         {}, {}, 0.0)},
              1, true);
  const TableStatistics fi1 = plan_detail::JoinedStats(
      fst1, fact_sc, ist, item_sc, JoinKind::kInner, 1000,
      {ColumnName("f", "ik")}, {ColumnName("i", "ik")});
  EXPECT_LE(fi1.EstimateDistinctRows({3, 4}), 2.0);
  // Zero-NDV equi-key clamps effective_rows to >= 1 (never 0 "unset").
  TableStatistics fst0(fact_sc);
  fst0.Assign(10,
              {ColumnStats::FromRawParts(ValueType::kInt64, 0, 10, 0, {}, {},
                                         {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 5, {}, {},
                                         {}, {}, 0.0)},
              1, true);
  const TableStatistics fi0 = plan_detail::JoinedStats(
      fst0, fact_sc, ist, item_sc, JoinKind::kInner, 10,
      {ColumnName("f", "ik")}, {ColumnName("i", "ik")});
  ASSERT_NE(fi0.Column(3).OriginSample(), nullptr);
  EXPECT_EQ(fi0.Column(3).OriginSample()->effective_rows, 1U);
  EXPECT_LE(fi0.EstimateDistinctRows({3, 4}), 2.0);
}

struct StubStatsPlan final : public PlanBase {
  Schema sc;
  TableStatistics ts;
  StubStatsPlan(Schema s, TableStatistics t)
      : sc(std::move(s)), ts(std::move(t)) {}
  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kValues;
  }
  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const Schema& GetSchema() const override { return sc; }
  [[nodiscard]] const TableStatistics& GetStats() const override { return ts; }
  [[nodiscard]] size_t AccessRowCount() const override { return ts.Rows(); }
  [[nodiscard]] size_t EmitRowCount() const override { return ts.Rows(); }
  void Dump(std::ostream& o, int) const override { o << sc.Name(); }
  [[nodiscard]] std::string ToString() const override {
    return std::string(sc.Name());
  }
};

TEST(PlanExtraTest, ThreeWayJoinCeChecksAllLpPredsForCoverageAndFreshness) {
  const std::string path = "jce_3way_lp_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    for (const char* tname : {"ra", "rb", "rc"}) {
      ASSERT_SUCCESS(
          db->CreateTable(ctx, Schema(tname, {Column("k", ValueType::kInt64),
                                              Column("dt", ValueType::kInt64)}))
              .GetStatus());
      ASSERT_SUCCESS(
          db->CreateIndex(ctx, tname,
                          IndexSchema(std::string("idx_") + tname + "_k", {0},
                                      {}, IndexMode::kUnique)));
    }
    ASSIGN_OR_ASSERT_FAIL(Table, ra, db->GetTable(ctx, "ra"));
    ASSIGN_OR_ASSERT_FAIL(Table, rb, db->GetTable(ctx, "rb"));
    ASSIGN_OR_ASSERT_FAIL(Table, rc, db->GetTable(ctx, "rc"));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          ra.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
      ASSERT_SUCCESS(
          rb.Insert(ctx.txn_, Row({Value(i), Value(100 + i)})).GetStatus());
      ASSERT_SUCCESS(
          rc.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
    }
    for (const char* tname : {"ra", "rb", "rc"}) {
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, tname));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ra, ro.GetTable("ra"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rb, ro.GetTable("rb"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rc, ro.GetTable("rc"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sra,
                        ro.GetStats("ra"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, srb,
                        ro.GetStats("rb"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, src,
                        ro.GetStats("rc"));

  const auto col = [](std::string_view r, std::string_view c) {
    return ColumnValueExp(ColumnName(std::string(r), std::string(c)));
  };
  const auto bin = [](const Expression& l, BinaryOperation op,
                      const Expression& r) {
    return BinaryExpressionExp(l, op, r);
  };
  const Expression eq_ab =
      bin(col("ra", "k"), BinaryOperation::kEquals, col("rb", "k"));
  const Expression eq_bc =
      bin(col("rb", "k"), BinaryOperation::kEquals, col("rc", "k"));
  const Expression gt_ab =
      bin(col("ra", "dt"), BinaryOperation::kGreaterThan, col("rb", "dt"));
  const Expression lt_ab =
      bin(col("ra", "dt"), BinaryOperation::kLessThan, col("rb", "dt"));
  const Expression ns_ab = bin(
      col("ra", "dt"), BinaryOperation::kIsNotDistinctFrom, col("rb", "dt"));
  const Expression unpushed_a = bin(col("ra", "dt"), BinaryOperation::kLessThan,
                                    ConstantValueExp(Value(int64_t{0})));
  const Expression volatile_pred =
      bin(std::make_shared<FunctionCallExpression>("RAND",
                                                   std::vector<Expression>{}),
          BinaryOperation::kLessThan, ConstantValueExp(Value(0.5)));

  const Plan pc = std::make_shared<FullScanPlan>(*rc, *src);
  const Schema ab_sc = ra->GetSchema() + rb->GetSchema();
  auto make_ab_plan = [&](size_t rows) {
    TableStatistics ts(ab_sc);
    ts.Assign(rows,
              {plan_detail::MakeUniformIntRangeStats(0, 19, rows, 0),
               plan_detail::MakeUniformIntRangeStats(0, 19, rows, 0),
               plan_detail::MakeUniformIntRangeStats(0, 19, rows, 0),
               plan_detail::MakeUniformIntRangeStats(100, 119, rows, 0)},
              1, true);
    return std::make_shared<StubStatsPlan>(ab_sc, std::move(ts));
  };

  auto eval_top = [&](const Expression& extra_ab_pred, size_t child_rows,
                      const std::shared_ptr<JoinCeCache>& cache) -> double {
    cascades::Memo memo;
    std::vector<cascades::ConjunctInfo> conjs{{eq_ab, {"ra", "rb"}},
                                              {eq_bc, {"rb", "rc"}}};
    if (extra_ab_pred) {
      conjs.push_back({extra_ab_pred, {"ra", "rb"}});
    }
    const auto g_or = memo.TryBuild({"ra", "rb", "rc"}, conjs);
    EXPECT_TRUE(g_or.HasValue());
    if (!g_or.HasValue()) {
      return -1.0;
    }
    const cascades::GroupId ga = memo.FindGroup({"ra"});
    const cascades::GroupId gb = memo.FindGroup({"rb"});
    const cascades::GroupId gc = memo.FindGroup({"rc"});
    const cascades::GroupId gab = memo.EnsureJoinGroup(ga, gb);
    EXPECT_NE(gab, cascades::kInvalidGroup);
    // Top-level predicate is pure `eq_bc` (empty `card_res`); `extra_ab_pred`
    // lives strictly on the child `{ra, rb}` join.
    const cascades::LogicalExpression top{
        .operation = cascades::LogicalOperator::kJoin,
        .children = {gab, gc},
        .predicate = eq_bc};
    cascades::RuleContext rctx;
    rctx.transaction = &ro;
    rctx.tables = {{"ra", ra}, {"rb", rb}, {"rc", rc}};
    rctx.statistics = {{"ra", sra}, {"rb", srb}, {"rc", src}};
    rctx.ce_cache = cache;
    const auto res = EstimateLogicalOperatorCardinality(
        memo, g_or.Value(), top,
        {cascades::BestPlan{.plan = make_ab_plan(child_rows),
                            .estimated_rows = static_cast<double>(child_rows),
                            .group = gab},
         cascades::BestPlan{.plan = pc, .estimated_rows = 20.0, .group = gc}},
        rctx);
    EXPECT_TRUE(res.has_value());
    return res.has_value() ? res->rows : -1.0;
  };

  // Baseline covered 3-way join uses JoinCE (returns 20 despite child_rows=5).
  EXPECT_DOUBLE_EQ(eval_top(lt_ab, 5, nullptr), 20.0);

  // Child FALSE, unpushed single-rel filter, volatile call, and IS NOT DISTINCT
  // FROM must disable JoinCE instead of letting it override child_rows=5 to 20.
  EXPECT_LT(eval_top(ConstantValueExp(Value(false)), 5, nullptr), 10.0);
  EXPECT_LT(eval_top(unpushed_a, 5, nullptr), 10.0);
  EXPECT_LT(eval_top(volatile_pred, 5, nullptr), 10.0);
  EXPECT_LT(eval_top(ns_ab, 5, nullptr), 10.0);

  // Stale cache primed without child's `ra.dt > rb.dt` must not be reused to
  // return 20.0.
  {
    cascades::Memo pm;
    ASSERT_SUCCESS(pm.TryBuild({"ra", "rb", "rc"},
                               {{eq_ab, {"ra", "rb"}}, {eq_bc, {"rb", "rc"}}})
                       .GetStatus());
    cascades::RuleContext pctx;
    pctx.transaction = &ro;
    pctx.tables = {{"ra", ra}, {"rb", rb}, {"rc", rc}};
    pctx.statistics = {{"ra", sra}, {"rb", srb}, {"rc", src}};
    auto stale = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*stale, pm, {"ra", "rb", "rc"}, {eq_ab, eq_bc},
                                 pctx, true));
    const auto stale_val = EvalCachedJoinCeAndLpBound(
        *stale, pm.RelBits({"ra", "rb", "rc"}), true, false);
    ASSERT_DOUBLE_EQ(stale_val.ce.rows, 20.0);
    EXPECT_DOUBLE_EQ(eval_top(gt_ab, 5, stale), 0.0);
  }

  // Fresh cache primed with child's `ra.dt < rb.dt` is reused.
  {
    cascades::Memo pm;
    ASSERT_SUCCESS(pm.TryBuild({"ra", "rb", "rc"}, {{eq_ab, {"ra", "rb"}},
                                                    {eq_bc, {"rb", "rc"}},
                                                    {lt_ab, {"ra", "rb"}}})
                       .GetStatus());
    cascades::RuleContext pctx;
    pctx.transaction = &ro;
    pctx.tables = {{"ra", ra}, {"rb", rb}, {"rc", rc}};
    pctx.statistics = {{"ra", sra}, {"rb", srb}, {"rc", src}};
    auto fresh = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*fresh, pm, {"ra", "rb", "rc"},
                                 {eq_ab, eq_bc, lt_ab}, pctx, true));
    EXPECT_DOUBLE_EQ(eval_top(lt_ab, 5, fresh), 20.0);
    EXPECT_EQ(fresh->ce_cache.size(), 1U);
  }

  ASSERT_SUCCESS(ro.PreCommit());
  db->DeleteAll();
}

const cascades::ImplementationRule& FindImplRule(std::string_view name) {
  for (const cascades::ImplementationRule& rule :
       DefaultImplementationRules().Rules()) {
    if (rule.Name() == name) {
      return rule;
    }
  }
  ADD_FAILURE() << "missing implementation rule: " << name;
  return DefaultImplementationRules().Rules().front();
}

PlanKind UnwrapLeafScanKind(const PlanBase* p) {
  while (p != nullptr) {
    if (p->NodeKind() == PlanKind::kRelationRename) {
      p = static_cast<const RelationRenamePlan*>(p)->GetSource().get();
    } else if (p->NodeKind() == PlanKind::kProjection) {
      p = static_cast<const ProjectionPlan*>(p)->GetSource().get();
    } else if (p->NodeKind() == PlanKind::kSelection) {
      p = static_cast<const SelectionPlan*>(p)->Src().get();
    } else {
      return p->NodeKind();
    }
  }
  return PlanKind::kValues;
}

TEST(PlanExtraTest, BitmapSkipAndMultiIndexScansChargeResidualFilterCpu) {
  const std::string path = "scan_res_cpu_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const std::string tname = "t_bm";
  const Schema sc(
      tname, {Column("k0", ValueType::kInt64), Column("k1", ValueType::kInt64),
              Column("s", ValueType::kVarChar)});
  const std::string cov_name = "t_cov";
  const Schema cov_sc(cov_name, {Column("k0", ValueType::kInt64),
                                 Column("k1", ValueType::kInt64),
                                 Column("s", ValueType::kVarChar)});
  TransactionContext tx = db->BeginContext();
  ASSERT_SUCCESS(db->CreateTable(tx, sc).GetStatus());
  ASSERT_SUCCESS(db->CreateIndex(
      tx, tname, IndexSchema("idx_k0", {0}, {}, IndexMode::kNonUnique)));
  ASSERT_SUCCESS(db->CreateIndex(
      tx, tname, IndexSchema("idx_k1", {1}, {}, IndexMode::kNonUnique)));
  ASSERT_SUCCESS(db->CreateIndex(
      tx, tname, IndexSchema("idx_k01", {0, 1}, {}, IndexMode::kNonUnique)));
  ASSIGN_OR_ASSERT_FAIL(Table, tbl_v, db->GetTable(tx, tname));
  auto tbl = std::make_shared<Table>(std::move(tbl_v));
  auto st = std::make_shared<TableStatistics>(sc);
  st->Assign(20000,
             {plan_detail::MakeUniformIntRangeStats(0, 1, 20000, 0),
              plan_detail::MakeUniformIntRangeStats(0, 19999, 20000, 0),
              ColumnStats::FromRawParts(ValueType::kVarChar, 20000, 0, 20000,
                                        {}, {}, {}, {}, 0.0, 0.0, 1.0, 16.0)},
             1, true);

  ASSERT_SUCCESS(db->CreateTable(tx, cov_sc).GetStatus());
  ASSERT_SUCCESS(db->CreateIndex(
      tx, cov_name, IndexSchema("idx_ck0", {0}, {2}, IndexMode::kNonUnique)));
  ASSERT_SUCCESS(db->CreateIndex(
      tx, cov_name, IndexSchema("idx_ck1", {1}, {}, IndexMode::kNonUnique)));
  ASSIGN_OR_ASSERT_FAIL(Table, ctbl_v, db->GetTable(tx, cov_name));
  auto ctbl = std::make_shared<Table>(std::move(ctbl_v));
  auto cst = std::make_shared<TableStatistics>(cov_sc);
  cst->Assign(20000,
              {plan_detail::MakeUniformIntRangeStats(0, 1, 20000, 0),
               plan_detail::MakeUniformIntRangeStats(0, 1, 20000, 0),
               ColumnStats::FromRawParts(ValueType::kVarChar, 20000, 0, 20000,
                                         {}, {}, {}, {}, 0.0, 0.0, 1.0, 16.0)},
              1, true);

  auto run_scan = [&](const std::string& rel, const std::shared_ptr<Table>& t,
                      const std::shared_ptr<TableStatistics>& s,
                      const Expression& pred) {
    cascades::Memo memo;
    const cascades::GroupId g = memo.Build({rel}, {{pred, {rel}}});
    cascades::RuleContext rctx;
    rctx.tables = {{rel, t}};
    rctx.statistics = {{rel, s}};
    rctx.effective_dop = 1;
    return FindImplRule("scan").Apply(memo, g, memo.Get(g).expressions.front(),
                                      {}, cascades::PhysicalProperties{}, rctx);
  };
  auto find_kind = [](const std::vector<cascades::PlanAlternative>& alts,
                      PlanKind kind) -> std::vector<cascades::PlanAlternative> {
    std::vector<cascades::PlanAlternative> out;
    for (const auto& a : alts) {
      if (UnwrapLeafScanKind(a.plan.get()) == kind) {
        out.push_back(a);
      }
    }
    return out;
  };
  auto mk_ge = [](const std::string& rel, const std::string& c) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(rel, c)),
                               BinaryOperation::kGreaterThanEquals,
                               ConstantValueExp(Value(int64_t{0})));
  };
  auto mk_eq0 = [](const std::string& rel, const std::string& c) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(rel, c)),
                               BinaryOperation::kEquals,
                               ConstantValueExp(Value(int64_t{0})));
  };
  auto mk_regex = [](const std::string& rel) {
    return std::make_shared<FunctionCallExpression>(
        "REGEXP_CONTAINS",
        std::vector<Expression>{ColumnValueExp(ColumnName(rel, "s")),
                                ConstantValueExp(Value("a.*b"))});
  };
  auto mk_and = [](const Expression& l, const Expression& r) {
    return BinaryExpressionExp(l, BinaryOperation::kAnd, r);
  };
  auto mk_or = [](const Expression& l, const Expression& r) {
    return BinaryExpressionExp(l, BinaryOperation::kOr, r);
  };

  // BitmapScan (kAnd): residual regex adds CPU & total cost.
  const Expression bm_base = mk_and(mk_ge(tname, "k0"), mk_ge(tname, "k1"));
  const Expression bm_regex = mk_and(bm_base, mk_regex(tname));
  const auto bm0 =
      find_kind(run_scan(tname, tbl, st, bm_base), PlanKind::kBitmapScan);
  const auto bm1 =
      find_kind(run_scan(tname, tbl, st, bm_regex), PlanKind::kBitmapScan);
  ASSERT_EQ(bm0.size(), 1U);
  ASSERT_EQ(bm1.size(), 1U);
  EXPECT_NEAR(bm1[0].cost_breakdown.cpu - bm0[0].cost_breakdown.cpu,
              20000.0 * 40.0 * 0.05, 1e-3);
  EXPECT_GT(bm1[0].local_cost, bm0[0].local_cost + 30000.0);

  // BitmapScan (kOr) with equality arms keeps `acc` identical so the CPU delta
  // cleanly isolates the residual regex inside the first disjunct (~10001*2).
  const Expression or_base = mk_or(mk_eq0(tname, "k0"), mk_eq0(tname, "k1"));
  const Expression or_regex =
      mk_or(mk_and(mk_eq0(tname, "k0"), mk_regex(tname)), mk_eq0(tname, "k1"));
  const auto bo0 =
      find_kind(run_scan(tname, tbl, st, or_base), PlanKind::kBitmapScan);
  const auto bo1 =
      find_kind(run_scan(tname, tbl, st, or_regex), PlanKind::kBitmapScan);
  ASSERT_EQ(bo0.size(), 1U);
  ASSERT_EQ(bo1.size(), 1U);
  EXPECT_GT(bo1[0].cost_breakdown.cpu - bo0[0].cost_breakdown.cpu, 15000.0);

  // IndexSkipScan (k1 bound, k0 low-NDV unconstrained): charges residual regex.
  auto find_skip = [&](const std::vector<cascades::PlanAlternative>& alts)
      -> std::vector<cascades::PlanAlternative> {
    std::vector<cascades::PlanAlternative> out;
    for (const auto& a : alts) {
      const PlanBase* p = a.plan.get();
      if (p != nullptr && p->NodeKind() == PlanKind::kIndexScan &&
          static_cast<const IndexScanPlan*>(p)->SkipPrefixCols() > 0) {
        out.push_back(a);
      }
    }
    return out;
  };
  const Expression sk_base = mk_ge(tname, "k1");
  const Expression sk_regex = mk_and(sk_base, mk_regex(tname));
  const auto sk0 = find_skip(run_scan(tname, tbl, st, sk_base));
  const auto sk1 = find_skip(run_scan(tname, tbl, st, sk_regex));
  ASSERT_EQ(sk0.size(), 1U);
  ASSERT_EQ(sk1.size(), 1U);
  EXPECT_GT(sk1[0].cost_breakdown.cpu - sk0[0].cost_breakdown.cpu, 30000.0);
  EXPECT_GT(sk1[0].local_cost - sk0[0].local_cost, 30000.0);

  // MultiIndexCoveringScan with equality arms keeps `access` (and sort_cpu)
  // identical while charging residual regex on the ~5000 intersected rows.
  const Expression mc_base =
      mk_and(mk_eq0(cov_name, "k0"), mk_eq0(cov_name, "k1"));
  const Expression mc_regex = mk_and(mc_base, mk_regex(cov_name));
  const auto mc0 = find_kind(run_scan(cov_name, ctbl, cst, mc_base),
                             PlanKind::kMultiIndexCoveringScan);
  const auto mc1 = find_kind(run_scan(cov_name, ctbl, cst, mc_regex),
                             PlanKind::kMultiIndexCoveringScan);
  ASSERT_EQ(mc0.size(), 1U);
  ASSERT_EQ(mc1.size(), 1U);
  EXPECT_GT(mc1[0].cost_breakdown.cpu - mc0[0].cost_breakdown.cpu, 8000.0);
  EXPECT_GT(mc1[0].local_cost - mc0[0].local_cost, 8000.0);

  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(PlanExtraTest, PointAndRangeIndexScanFilterCpuExcludesOnlyLeadingKeys) {
  const std::string path = "idx_pts_fcpu_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const std::string tname = "t_pts";
  const Schema sc(
      tname,
      {Column("k0", ValueType::kVarChar), Column("k1", ValueType::kInt64),
       Column("c", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  TransactionContext tx = db->BeginContext();
  ASSERT_SUCCESS(db->CreateTable(tx, sc).GetStatus());
  ASSERT_SUCCESS(db->CreateIndex(
      tx, tname, IndexSchema("idx_k01", {0, 1}, {}, IndexMode::kNonUnique)));
  ASSIGN_OR_ASSERT_FAIL(Table, tbl_v, db->GetTable(tx, tname));
  auto tbl = std::make_shared<Table>(std::move(tbl_v));
  auto st = std::make_shared<TableStatistics>(sc);
  st->Assign(
      20000,
      {ColumnStats::FromRawParts(ValueType::kVarChar, 20000, 0, 2, {},
                                 {ValueFrequency{Value("a"), 10000, false}},
                                 {ValueFrequency{Value("b"), 10000, false}},
                                 {ValueFrequency{Value("a"), 10000, false},
                                  ValueFrequency{Value("b"), 10000, false}},
                                 0.0, 0.0, 10000.0, 8.0),
       plan_detail::MakeUniformIntRangeStats(0, 99, 20000, 0),
       plan_detail::MakeUniformIntRangeStats(0, 99, 20000, 0),
       ColumnStats::FromRawParts(ValueType::kVarChar, 20000, 0, 20000, {}, {},
                                 {}, {}, 0.0, 0.0, 1.0, 16.0)},
      1, true);

  const Expression k0 = ColumnValueExp(ColumnName(tname, "k0"));
  const Expression k1 = ColumnValueExp(ColumnName(tname, "k1"));
  const Expression c = ColumnValueExp(ColumnName(tname, "c"));
  const Expression s = ColumnValueExp(ColumnName(tname, "s"));
  auto mk_and = [](const Expression& l, const Expression& r) {
    return BinaryExpressionExp(l, BinaryOperation::kAnd, r);
  };
  const Expression k0_in = InExpressionExp(
      k0, {ConstantValueExp(Value("a")), ConstantValueExp(Value("b"))});
  const Expression k0_eq = BinaryExpressionExp(k0, BinaryOperation::kEquals,
                                               ConstantValueExp(Value("a")));
  const Expression k1_in =
      InExpressionExp(k1, {ConstantValueExp(Value(int64_t{1})),
                           ConstantValueExp(Value(int64_t{2}))});
  const Expression k1_eq = BinaryExpressionExp(
      k1, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
  const Expression c_eq = BinaryExpressionExp(
      c, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
  const Expression regex_k0 = std::make_shared<FunctionCallExpression>(
      "REGEXP_CONTAINS",
      std::vector<Expression>{k0, ConstantValueExp(Value("^a$"))});
  const Expression regex_s = std::make_shared<FunctionCallExpression>(
      "REGEXP_CONTAINS",
      std::vector<Expression>{s, ConstantValueExp(Value("a.*b"))});
  const Expression zero_udf = std::make_shared<FunctionCallExpression>(
      "CUSTOM_ZERO_ARG_UDF", std::vector<Expression>{});

  auto run_idx_alts = [&](const Expression& pred) {
    cascades::Memo memo;
    const cascades::GroupId g = memo.Build({tname}, {{pred, {tname}}});
    cascades::RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    rctx.effective_dop = 1;
    std::vector<cascades::PlanAlternative> pts;
    std::vector<cascades::PlanAlternative> rng;
    for (const auto& a :
         FindImplRule("scan").Apply(memo, g, memo.Get(g).expressions.front(),
                                    {}, cascades::PhysicalProperties{}, rctx)) {
      const PlanBase* p = a.plan.get();
      if (p->NodeKind() == PlanKind::kSelection) {
        p = static_cast<const SelectionPlan*>(p)->Src().get();
      }
      if (p->NodeKind() == PlanKind::kIndexScan) {
        const auto* is = static_cast<const IndexScanPlan*>(p);
        if (!is->PointRanges().empty()) {
          pts.push_back(a);
        } else if (is->SkipPrefixCols() == 0) {
          rng.push_back(a);
        }
      }
    }
    return std::pair{pts, rng};
  };

  // Pure leading IN and eq+IN consume all conjuncts -> 0 residual CPU.
  const auto [pts_only, rng_unused] = run_idx_alts(k0_in);
  ASSERT_EQ(pts_only.size(), 1U);
  EXPECT_DOUBLE_EQ(pts_only[0].cost_breakdown.cpu, 0.0);
  const auto [pts_eq_in, rng_unused2] = run_idx_alts(mk_and(k0_eq, k1_in));
  ASSERT_EQ(pts_eq_in.size(), 1U);
  EXPECT_DOUBLE_EQ(pts_eq_in[0].cost_breakdown.cpu, 0.0);

  // REGEXP_CONTAINS(key_col), 0-col UDF, and non-leading k1=1 are NOT skipped.
  const auto [pts_rx, r1] = run_idx_alts(mk_and(k0_in, regex_k0));
  ASSERT_EQ(pts_rx.size(), 1U);
  EXPECT_GT(pts_rx[0].cost_breakdown.cpu, 1000.0);
  const auto [pts_udf, r2] = run_idx_alts(mk_and(k0_in, zero_udf));
  ASSERT_EQ(pts_udf.size(), 1U);
  EXPECT_GT(pts_udf[0].cost_breakdown.cpu, 1000.0);
  const auto [pts_k1, r3] = run_idx_alts(mk_and(k0_in, k1_eq));
  ASSERT_EQ(pts_k1.size(), 1U);
  EXPECT_GT(pts_k1[0].cost_breakdown.cpu, 0.0);

  // Range/eq IndexScan also charges REGEXP_CONTAINS(key_col) and 0-col UDF.
  const auto [p4, rng_rx] = run_idx_alts(mk_and(k0_eq, regex_k0));
  ASSERT_EQ(rng_rx.size(), 1U);
  EXPECT_GT(rng_rx[0].cost_breakdown.cpu, 1000.0);
  const auto [p5, rng_udf] = run_idx_alts(mk_and(k0_eq, zero_udf));
  ASSERT_EQ(rng_udf.size(), 1U);
  EXPECT_GT(rng_udf[0].cost_breakdown.cpu, 1000.0);

  // Short-circuit decay: selective `c = 1` (1%) attenuates trailing `regex_s`
  // on both point and range IndexScan (matching FullScan).
  const auto [pts_heavy, r6] = run_idx_alts(mk_and(k0_in, regex_s));
  const auto [pts_decay, r7] =
      run_idx_alts(mk_and(k0_in, mk_and(c_eq, regex_s)));
  ASSERT_EQ(pts_heavy.size(), 1U);
  ASSERT_EQ(pts_decay.size(), 1U);
  EXPECT_LT(pts_decay[0].cost_breakdown.cpu,
            pts_heavy[0].cost_breakdown.cpu * 0.25);

  const auto [p8, rng_heavy] = run_idx_alts(mk_and(k0_eq, regex_s));
  const auto [p9, rng_decay] =
      run_idx_alts(mk_and(k0_eq, mk_and(c_eq, regex_s)));
  ASSERT_EQ(rng_heavy.size(), 1U);
  ASSERT_EQ(rng_decay.size(), 1U);
  EXPECT_LT(rng_decay[0].cost_breakdown.cpu,
            rng_heavy[0].cost_breakdown.cpu * 0.25);

  (void)rng_unused;
  (void)rng_unused2;
  (void)r1;
  (void)r2;
  (void)r3;
  (void)p4;
  (void)p5;
  (void)r6;
  (void)r7;
  (void)p8;
  (void)p9;
  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(PlanExtraTest, ImplSelectionElidesDuplicateThroughProjectionAndScans) {
  const std::string path = "impl_sel_dup_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const std::string tname = "t_sel";
  const Schema sc(
      tname, {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  TransactionContext tx = db->BeginContext();
  ASSERT_SUCCESS(db->CreateTable(tx, sc).GetStatus());
  ASSERT_SUCCESS(db->CreateIndex(
      tx, tname, IndexSchema("idx_xy", {0}, {1}, IndexMode::kNonUnique)));
  ASSIGN_OR_ASSERT_FAIL(Table, tbl_v, db->GetTable(tx, tname));
  auto tbl = std::make_shared<Table>(std::move(tbl_v));
  auto st = std::make_shared<TableStatistics>(sc);
  st->Assign(1000,
             {plan_detail::MakeUniformIntRangeStats(0, 999, 1000, 0),
              plan_detail::MakeUniformIntRangeStats(0, 999, 1000, 0)},
             1, true);
  const Index& idx = tbl->GetIndex(0);

  auto gt5 = [](const ColumnName& cn) {
    return BinaryExpressionExp(ColumnValueExp(cn),
                               BinaryOperation::kGreaterThan,
                               ConstantValueExp(Value(int64_t{5})));
  };
  const Expression inner_pred = gt5(ColumnName(tname, "x"));

  auto run_sel = [&](const Plan& child, const Expression& pred) {
    cascades::Memo memo;
    const cascades::GroupId g = memo.Build({tname}, {});
    cascades::RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    const cascades::LogicalExpression le{
        .operation = cascades::LogicalOperator::kSelection,
        .children = {g},
        .predicate = pred};
    return FindImplRule("selection")
        .Apply(memo, g, le,
               {cascades::BestPlan{
                   .plan = child, .estimated_rows = 500.0, .group = g}},
               cascades::PhysicalProperties{}, rctx);
  };

  // Projection(Selection(FullScan)) with identity (preserving qualifier) and
  // explicitly aliased pass-through columns.
  const Plan fs = std::make_shared<FullScanPlan>(*tbl, *st);
  const Plan sel_fs = std::make_shared<SelectionPlan>(fs, inner_pred);
  const Plan proj_id = std::make_shared<ProjectionPlan>(
      sel_fs,
      std::vector<ColumnName>{ColumnName(tname, "x"), ColumnName(tname, "y")});
  const auto r_id = run_sel(proj_id, inner_pred);
  ASSERT_EQ(r_id.size(), 1U);
  EXPECT_EQ(r_id[0].plan.get(), proj_id.get());
  EXPECT_DOUBLE_EQ(r_id[0].local_cost, 0.0);

  const Plan proj_alias = std::make_shared<ProjectionPlan>(
      sel_fs,
      std::vector<NamedExpression>{
          NamedExpression("x", ColumnValueExp(ColumnName(tname, "x"))),
          NamedExpression("y", ColumnValueExp(ColumnName(tname, "y")))});
  const auto r_alias = run_sel(proj_alias, gt5(ColumnName("", "x")));
  ASSERT_EQ(r_alias.size(), 1U);
  EXPECT_EQ(r_alias[0].plan.get(), proj_alias.get());
  EXPECT_DOUBLE_EQ(r_alias[0].local_cost, 0.0);

  const Plan proj_swap = std::make_shared<ProjectionPlan>(
      sel_fs,
      std::vector<NamedExpression>{
          NamedExpression("y", ColumnValueExp(ColumnName(tname, "x"))),
          NamedExpression("x", ColumnValueExp(ColumnName(tname, "y")))});
  const auto r_swap_match = run_sel(proj_swap, gt5(ColumnName("", "y")));
  ASSERT_EQ(r_swap_match.size(), 1U);
  EXPECT_EQ(r_swap_match[0].plan.get(), proj_swap.get());
  const auto r_swap_miss = run_sel(proj_swap, gt5(ColumnName("", "x")));
  ASSERT_EQ(r_swap_miss.size(), 1U);
  EXPECT_EQ(r_swap_miss[0].plan->NodeKind(), PlanKind::kSelection);

  // Non-pass-through projection expression must NOT be elided.
  const Plan proj_expr = std::make_shared<ProjectionPlan>(
      sel_fs,
      std::vector<NamedExpression>{NamedExpression(
          "a", BinaryExpressionExp(ColumnValueExp(ColumnName(tname, "x")),
                                   BinaryOperation::kAdd,
                                   ConstantValueExp(Value(int64_t{1}))))});
  const auto r_expr = run_sel(proj_expr, gt5(ColumnName("", "a")));
  ASSERT_EQ(r_expr.size(), 1U);
  EXPECT_EQ(r_expr[0].plan->NodeKind(), PlanKind::kSelection);

  // IndexScan, IndexOnlyScan, and BitmapScan (with optional Projection+Rename).
  const Plan is = std::make_shared<IndexScanPlan>(
      *tbl, idx, *st, std::vector<Value>{}, std::vector<Value>{}, true,
      inner_pred, std::vector<ColumnName>{});
  const Plan ren_is = std::make_shared<RelationRenamePlan>(is, "a", tname);
  const auto r_is = run_sel(ren_is, gt5(ColumnName("a", "x")));
  ASSERT_EQ(r_is.size(), 1U);
  EXPECT_EQ(r_is[0].plan.get(), ren_is.get());

  const Plan ios = std::make_shared<IndexOnlyScanPlan>(
      *tbl, idx, *st, std::vector<Value>{}, std::vector<Value>{}, true,
      inner_pred, std::vector<ColumnName>{});
  const Plan proj_ios = std::make_shared<ProjectionPlan>(
      ios, std::vector<NamedExpression>{
               NamedExpression("id", ColumnValueExp(ColumnName(tname, "x")))});
  const auto r_ios = run_sel(proj_ios, gt5(ColumnName("", "id")));
  ASSERT_EQ(r_ios.size(), 1U);
  EXPECT_EQ(r_ios[0].plan.get(), proj_ios.get());

  const Plan bm = std::make_shared<BitmapScanPlan>(
      *tbl, *st, std::vector<BitmapIndexRange>{}, BitmapCombine::kAnd,
      inner_pred, 500, 500);
  const Plan proj_bm = std::make_shared<ProjectionPlan>(
      bm, std::vector<NamedExpression>{
              NamedExpression("k", ColumnValueExp(ColumnName(tname, "x")))});
  const Plan ren_bm = std::make_shared<RelationRenamePlan>(proj_bm, "b", "");
  const auto r_bm = run_sel(ren_bm, gt5(ColumnName("b", "k")));
  ASSERT_EQ(r_bm.size(), 1U);
  EXPECT_EQ(r_bm[0].plan.get(), ren_bm.get());

  // Different predicate on BitmapScan stays wrapped.
  const auto r_bm_diff = run_sel(bm, gt5(ColumnName(tname, "y")));
  ASSERT_EQ(r_bm_diff.size(), 1U);
  EXPECT_EQ(r_bm_diff[0].plan->NodeKind(), PlanKind::kSelection);

  // Lambda capturing a column renamed by Projection (e.g. [x, y AS x]) must
  // NOT be elided because RewriteColumns treats kLambdaExp as opaque.
  const Expression lam = std::make_shared<LambdaExpression>(
      std::vector<std::string>{"e"},
      BinaryExpressionExp(ColumnValueExp(ColumnName("", "e")),
                          BinaryOperation::kGreaterThan,
                          ColumnValueExp(ColumnName("", "x"))));
  const Expression lam_pred = std::make_shared<FunctionCallExpression>(
      "ARRAY_EXISTS",
      std::vector<Expression>{ColumnValueExp(ColumnName("", "arr")), lam});
  const Schema lsc(
      tname, {Column("arr", ValueType::kArray), Column("x", ValueType::kInt64),
              Column("y", ValueType::kInt64)});
  TableStatistics lst(lsc);
  lst.Assign(10,
             {ColumnStats(ValueType::kArray),
              plan_detail::MakeUniformIntRangeStats(0, 9, 10, 0),
              plan_detail::MakeUniformIntRangeStats(0, 9, 10, 0)},
             1, true);
  const Plan lam_sel = std::make_shared<SelectionPlan>(
      std::make_shared<StubStatsPlan>(lsc, std::move(lst)), lam_pred);
  const Plan lam_proj = std::make_shared<ProjectionPlan>(
      lam_sel,
      std::vector<NamedExpression>{
          NamedExpression("arr", ColumnValueExp(ColumnName(tname, "arr"))),
          NamedExpression("x", ColumnValueExp(ColumnName(tname, "y")))});
  const auto r_lam = run_sel(lam_proj, lam_pred);
  ASSERT_EQ(r_lam.size(), 1U);
  EXPECT_EQ(r_lam[0].plan->NodeKind(), PlanKind::kSelection);
  const Plan lam_ren = std::make_shared<RelationRenamePlan>(lam_proj, "s", "");
  const auto r_lam_ren = run_sel(lam_ren, lam_pred);
  ASSERT_EQ(r_lam_ren.size(), 1U);
  EXPECT_EQ(r_lam_ren[0].plan->NodeKind(), PlanKind::kSelection);

  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(PlanExtraTest, IndexJoinTwoColIntervalUsesBoundsAndInclusionExclusion) {
  const std::string path = "ij_interval_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const std::string rname = "r_iv";
  const Schema rsc(
      rname, {Column("k", ValueType::kInt64), Column("dt", ValueType::kInt64),
              Column("p", ValueType::kInt64)});
  TransactionContext tx = db->BeginContext();
  ASSERT_SUCCESS(db->CreateTable(tx, rsc).GetStatus());
  ASSERT_SUCCESS(db->CreateIndex(
      tx, rname, IndexSchema("idx_riv", {0, 1}, {}, IndexMode::kNonUnique)));
  ASSIGN_OR_ASSERT_FAIL(Table, rtbl_v, db->GetTable(tx, rname));
  auto rtbl = std::make_shared<Table>(std::move(rtbl_v));
  IndexStats ridx_st;
  ridx_st.index_name = rtbl->GetIndex(0).sc_.name_;
  ridx_st.kind = IndexStatKind::kLsm;
  ridx_st.root_pid = static_cast<uint64_t>(rtbl->GetIndex(0).Root());
  ridx_st.entry_count = 100000;
  ridx_st.live_entries = 100000;
  ridx_st.has_clustering_stats = true;
  ridx_st.clustering_factor_val = 1.0;

  auto make_rstats = [&](size_t r_nulls) {
    auto rst = std::make_shared<TableStatistics>(rsc);
    rst->Assign(100000,
                {plan_detail::MakeUniformIntRangeStats(0, 9, 100000, 0),
                 plan_detail::MakeUniformIntRangeStats(0, 364, 100000 - r_nulls,
                                                       r_nulls),
                 plan_detail::MakeUniformIntRangeStats(0, 999, 100000, 0)},
                1, true);
    rst->SetIndexStats({ridx_st});
    return rst;
  };
  const auto rst_full = make_rstats(0);
  const auto rst_half_null = make_rstats(50000);

  const Schema lsc("l", {Column("k", ValueType::kInt64),
                         Column("start_dt", ValueType::kInt64),
                         Column("end_dt", ValueType::kInt64)});
  auto lookup_cost = [&](const ColumnStats& cs_lo, const ColumnStats& cs_hi,
                         bool l_measured,
                         const std::shared_ptr<TableStatistics>& rst,
                         bool lo_inc, bool hi_inc) -> double {
    TableStatistics lst(lsc);
    lst.Assign(
        10, {plan_detail::MakeUniformIntRangeStats(0, 9, 10, 0), cs_lo, cs_hi},
        l_measured ? 1 : 0, l_measured);
    const Plan lplan = std::make_shared<StubStatsPlan>(lsc, std::move(lst));
    const Plan rplan = std::make_shared<FullScanPlan>(*rtbl, *rst);
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName(rname, "k")));
    const Expression ge =
        BinaryExpressionExp(ColumnValueExp(ColumnName(rname, "dt")),
                            lo_inc ? BinaryOperation::kGreaterThanEquals
                                   : BinaryOperation::kGreaterThan,
                            ColumnValueExp(ColumnName("l", "start_dt")));
    const Expression le = BinaryExpressionExp(
        ColumnValueExp(ColumnName(rname, "dt")),
        hi_inc ? BinaryOperation::kLessThanEquals : BinaryOperation::kLessThan,
        ColumnValueExp(ColumnName("l", "end_dt")));
    const Expression pred =
        BinaryExpressionExp(BinaryExpressionExp(eq, BinaryOperation::kAnd, ge),
                            BinaryOperation::kAnd, le);
    cascades::Memo memo;
    const cascades::GroupId g =
        memo.Build({"l", rname}, {{pred, {"l", rname}}});
    const cascades::GroupId gl = memo.FindGroup({"l"});
    const cascades::GroupId gr = memo.FindGroup({rname});
    const cascades::LogicalExpression le_node{
        .operation = cascades::LogicalOperator::kJoin,
        .children = {gl, gr},
        .predicate = pred};
    cascades::RuleContext rctx;
    rctx.tables = {{rname, rtbl}};
    rctx.statistics = {{rname, rst}};
    const auto alts =
        FindImplRule("index_join")
            .Apply(
                memo, g, le_node,
                {cascades::BestPlan{
                     .plan = lplan, .estimated_rows = 10.0, .group = gl},
                 cascades::BestPlan{
                     .plan = rplan, .estimated_rows = 100000.0, .group = gr}},
                cascades::PhysicalProperties{}, rctx);
    EXPECT_EQ(alts.size(), 1U);
    return alts.empty() ? -1.0 : alts[0].local_cost;
  };

  // 7-day window over 365 days (~1.92%) beats unmeasured (1/9 = 11.1%) and
  // broad 200-day window (not naive 0.51 * 0.51 = 26%).
  const ColumnStats s7 = plan_detail::MakeUniformIntRangeStats(0, 358, 100, 0);
  const ColumnStats e7 = plan_detail::MakeUniformIntRangeStats(6, 364, 100, 0);
  const ColumnStats s200 =
      plan_detail::MakeUniformIntRangeStats(0, 165, 100, 0);
  const ColumnStats e200 =
      plan_detail::MakeUniformIntRangeStats(199, 364, 100, 0);
  const ColumnStats unmeas(ValueType::kInt64);

  const double c_7 = lookup_cost(s7, e7, true, rst_full, true, true);
  const double c_7_strict = lookup_cost(s7, e7, true, rst_full, false, false);
  const double c_200 = lookup_cost(s200, e200, true, rst_full, true, true);
  const double c_unmeas =
      lookup_cost(unmeas, unmeas, false, rst_full, true, true);
  const double c_partial_unmeas =
      lookup_cost(s7, unmeas, true, rst_full, true, true);
  EXPECT_LT(c_7, c_unmeas * 0.35);
  EXPECT_LT(c_7, c_200 * 0.10);
  EXPECT_LT(c_7_strict, c_7);
  EXPECT_GT(c_partial_unmeas, c_7);

  // Disjoint inverted interval, touching strict bound, and adjacent discrete
  // strict-strict bound all yield 0 selectivity (minimum fetch cost).
  const double c_disjoint =
      lookup_cost(plan_detail::MakeUniformIntRangeStats(200, 300, 100, 0),
                  plan_detail::MakeUniformIntRangeStats(0, 100, 100, 0), true,
                  rst_full, true, true);
  const double c_touch_strict =
      lookup_cost(plan_detail::MakeUniformIntRangeStats(100, 200, 100, 0),
                  plan_detail::MakeUniformIntRangeStats(0, 100, 100, 0), true,
                  rst_full, false, true);
  const double c_adj_strict =
      lookup_cost(plan_detail::MakeUniformIntRangeStats(100, 200, 100, 0),
                  plan_detail::MakeUniformIntRangeStats(0, 101, 100, 0), true,
                  rst_full, false, false);
  EXPECT_LT(c_disjoint, c_7 * 0.15);
  EXPECT_DOUBLE_EQ(c_touch_strict, c_disjoint);
  EXPECT_DOUBLE_EQ(c_adj_strict, c_disjoint);

  // Nullable R.dt reduces selectivity cleanly; nullable L endpoints stay
  // positive instead of falsely collapsing `p_lo + p_hi - nn_r` to 0.
  const double c_null_r = lookup_cost(s7, e7, true, rst_half_null, true, true);
  EXPECT_GT(c_null_r, c_disjoint);
  EXPECT_LT(c_null_r, c_7);

  const ColumnStats s7_null =
      plan_detail::MakeUniformIntRangeStats(0, 358, 50, 50);
  const ColumnStats e7_null =
      plan_detail::MakeUniformIntRangeStats(6, 364, 50, 50);
  const double c_null_l =
      lookup_cost(s7_null, e7_null, true, rst_full, true, true);
  EXPECT_GT(c_null_l, c_disjoint);
  EXPECT_LT(c_null_l, c_7);

  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(PlanExtraTest, MergeJoinOrderIsMeasuredPropagatesFromEitherChild) {
  const std::string path = "mj_meas_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(
            ctx, Schema("MeasMj", {Column("id", ValueType::kInt64,
                                          Constraint(Constraint::kPrimaryKey)),
                                   Column("v", ValueType::kInt64)})));
    for (int i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "MeasMj"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("MeasMj"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("MeasMj"));
  auto measured = std::make_shared<FullScanPlan>(*tbl, *stats);
  auto unmeasured = std::make_shared<FullScanPlan>(*tbl, *stats);
  unmeasured->DisableClusteredOrder();
  ASSERT_TRUE(measured->OrderIsMeasured());
  ASSERT_FALSE(unmeasured->OrderIsMeasured());
  const ColumnName id_col("MeasMj", "id");

  const MergeJoinPlan mj_left(measured, {id_col}, unmeasured, {id_col});
  const MergeJoinPlan mj_right(unmeasured, {id_col}, measured, {id_col});
  const MergeJoinPlan mj_none(unmeasured, {id_col}, unmeasured, {id_col});

  EXPECT_TRUE(mj_left.OrderIsMeasured());
  EXPECT_TRUE(mj_right.OrderIsMeasured());
  EXPECT_FALSE(mj_none.OrderIsMeasured());
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

}  // namespace tinylamb
