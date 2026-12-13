/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/window_function_expression.hpp"
#include "gtest/gtest.h"
#include "index/index.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/index_skip_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/minmax_index_plan.hpp"
#include "plan/multi_index_covering_scan_plan.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/relational_plan.hpp"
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
#include "plan/zigzag_join_plan.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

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
  Executor EmitExecutor(TransactionContext& /*ctx*/) const override {
    return nullptr;
  }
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
    const size_t expected = kind == JoinKind::kInner ? 30 : 3;
    EXPECT_EQ(plan.EmitRowCount(), expected);
    EXPECT_EQ(plan.GetStats().Rows(), expected);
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

TEST(SetOperationPlanExtraTest, RowCountsOrderingAndDump) {
  Plan left = MakeValuesChild(/*rows=*/2);
  Plan right = MakeValuesChild(/*rows=*/3);

  SetOperationPlan union_all({left, right}, SetOperationKind::kUnionAll);
  EXPECT_EQ(union_all.AccessRowCount(), 5U);
  EXPECT_EQ(union_all.EmitRowCount(), 5U);  // UNION ALL adds everything

  SetOperationPlan union_dedup({left, right}, SetOperationKind::kUnion);
  EXPECT_EQ(union_dedup.AccessRowCount(), 5U);
  EXPECT_EQ(union_dedup.EmitRowCount(), 5U);  // unknown branch overlap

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

TEST(RelationalPlanExtraTest, DumpToStringAndRowCounts) {
  RelationalPlan plan(nullptr, Schema("out", {Column("c", ValueType::kInt64)}));
  EXPECT_EQ(plan.ToString(), "RelationalPlan(memo-selected)");
  std::string dump = DumpToString(plan);
  EXPECT_EQ(dump, "RelationalPlan(memo-selected)");
  EXPECT_EQ(DumpToString(plan, 2), "  RelationalPlan(memo-selected)");
  EXPECT_EQ(plan.AccessRowCount(), 0U);
  EXPECT_EQ(plan.EmitRowCount(), 0U);
  EXPECT_EQ(plan.ScanSource(), nullptr);
  EXPECT_EQ(plan.GetStats().Rows(), 0U);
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
  EXPECT_TRUE(capped_sdist.EnforcesLimit(10, 0));
  EXPECT_FALSE(capped_sdist.EnforcesLimit(10, 1));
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

TEST(PlanExtraTest, BandZigZagRenameLimitAggregationAndScanRegressions) {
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

  ZigZagJoinPlan zigzag(sorted_l, ColumnName("l", "k"), sorted_r,
                        ColumnName("r", "k"), BinaryOperation::kEquals,
                        band_pred);
  EXPECT_TRUE(
      zigzag.IsOrderedBy({ColumnValueExp(ColumnName("l", "k"))}, {true}));
  EXPECT_FALSE(zigzag.IsOrderedBy({ColumnValueExp(ColumnName("l", "k"))},
                                  {true}, {false}));
  EXPECT_EQ(zigzag.Operation(), BinaryOperation::kEquals);
  EXPECT_EQ(zigzag.Comparison(), BinaryOperation::kEquals);
  EXPECT_EQ(zigzag.LeftKeys().size(), 1U);
  EXPECT_EQ(zigzag.RightKeys().size(), 1U);
  EXPECT_NE(zigzag.ToString().find("ZigZagJoin"), std::string::npos);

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
  EXPECT_EQ(limit.GetStats().Rows(), 2U);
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
  EXPECT_EQ(topn.GetStats().Rows(), 2U);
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

  IndexSkipScanPlan skip(base);
  EXPECT_FALSE(skip.ContainsParameterSlots());
  EXPECT_TRUE(skip.InstallParameterSlots({}, &cursor, &slots));
  EXPECT_EQ(skip.ScanSource(), nullptr);
  EXPECT_EQ(skip.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(skip.GetStats().Rows(), 2U);
  EXPECT_EQ(skip.GetSource().get(), base.get());
  EXPECT_EQ(skip.AccessRowCount(), 2U);
  EXPECT_EQ(skip.EmitRowCount(), 2U);
  EXPECT_FALSE(skip.IsOrderedBy({ColumnValueExp("a")}, {true}));
  EXPECT_FALSE(skip.IsOrderedBy({ColumnValueExp("a")}, {true}, {true}));
  EXPECT_FALSE(skip.EnforcesLimit(1, 0));
  EXPECT_FALSE(skip.EnforcesDistinct());
  EXPECT_EQ(skip.OrderCollation(), Collation::kNone);
  EXPECT_FALSE(skip.OrderIsMeasured());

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

  ZigZagJoinPlan zz(sorted_l, ColumnName("l", "k"), sorted_r,
                    ColumnName("r", "k"), BinaryOperation::kEquals, join_param);
  EXPECT_TRUE(zz.ContainsParameterSlots());
  slots.clear();
  cursor = 0;
  EXPECT_TRUE(zz.InstallParameterSlots({Value(int64_t{9})}, &cursor, &slots));
  std::ostringstream zz_dump;
  zz.Dump(zz_dump, 0);
  EXPECT_NE(zz_dump.str().find("ZigZagJoin"), std::string::npos);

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

  ZigZagJoinPlan zz_lt(non_empty_l, ColumnName("l", "k"), non_empty_r,
                       ColumnName("r", "k"), BinaryOperation::kLessThan,
                       param_pred);
  EXPECT_EQ(zz_lt.AccessRowCount(), 4U);
  EXPECT_EQ(zz_lt.EmitRowCount(), 4U);
  EXPECT_FALSE(
      zz_lt.IsOrderedBy({ColumnValueExp(ColumnName("l", "k"))}, {false}));
  ZigZagJoinPlan zz_empty(
      std::make_shared<ValuesPlan>(l_schema, std::vector<Row>{}),
      ColumnName("l", "k"), non_empty_r, ColumnName("r", "k"),
      BinaryOperation::kLessThan, param_pred);
  EXPECT_EQ(zz_empty.EmitRowCount(), 0U);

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
  AggregationPlan sort_agg(child, agg_types, AggregationStrategy::kSort);
  EXPECT_NE(sort_agg.ToString().find("SortAggregate"), std::string::npos);
  AggregationPlan stream_agg(child, agg_types, AggregationStrategy::kStream);
  EXPECT_NE(stream_agg.ToString().find("StreamAggregate"), std::string::npos);
  EXPECT_EQ(sort_agg.GetSchema().GetColumn(3).Type(), ValueType::kDouble);
  EXPECT_EQ(sort_agg.GetSchema().GetColumn(4).Type(), ValueType::kVarChar);
  EXPECT_EQ(sort_agg.GetSchema().GetColumn(5).Type(), ValueType::kDate);
  EXPECT_EQ(sort_agg.GetSchema().GetColumn(6).Type(), ValueType::kInt64);
  EXPECT_EQ(sort_agg.GetSchema().GetColumn(7).Type(), ValueType::kVarChar);
  EXPECT_EQ(sort_agg.GetSchema().GetColumn(8).Type(), ValueType::kDate);
  EXPECT_EQ(sort_agg.GetSchema().GetColumn(9).Type(), ValueType::kArray);
  EXPECT_EQ(sort_agg.GetSchema().GetColumn(10).Type(), ValueType::kInt64);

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

TEST(PlanExtraTest, ApplyPlanTraversesParameterSlots) {
  Schema schema("t", {Column("x", ValueType::kInt64)});
  Plan leaf = std::make_shared<ValuesPlan>(schema, std::vector<Row>{});
  Expression outer_pred = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(0, Value(int64_t{1})));
  Expression inner_pred = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(1, Value(int64_t{2})));
  Expression join_pred = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(2, Value(int64_t{3})));
  Plan outer =
      std::make_shared<SelectionPlan>(leaf, outer_pred, leaf->GetStats());
  Plan inner =
      std::make_shared<SelectionPlan>(leaf, inner_pred, leaf->GetStats());
  ApplyPlan apply(outer, inner, join_pred, JoinKind::kInner);
  ApplyPlan plain(leaf, leaf, Expression{}, JoinKind::kInner);
  ApplyPlan with_query(outer, std::make_shared<SelectStatement>(), "sub",
                       Expression{}, JoinKind::kInner);

  std::vector<Expression> slots;
  size_t cursor = 0;
  const bool installed = apply.InstallParameterSlots(
      {Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})}, &cursor,
      &slots);
  std::vector<Expression> query_slots;
  size_t query_cursor = 0;
  const bool query_installed = with_query.InstallParameterSlots(
      {Value(int64_t{1})}, &query_cursor, &query_slots);

  EXPECT_TRUE(apply.ContainsParameterSlots());
  EXPECT_TRUE(installed);
  EXPECT_EQ(slots.size(), 3U);
  EXPECT_FALSE(plain.ContainsParameterSlots());
  EXPECT_FALSE(query_installed);
}

}  // namespace tinylamb
