/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0. */
// The plan half of the grouped aggregation shapes (plan/aggregation_plan.hpp):
// one GROUP BY payload, two physical algorithms, and the order contract each
// shape may promise.
//
// What the plan layer owns:
//   * the payload every shape receives (group keys, aggregates, HAVING, the
//     estimated group count, the memory policy) and the output row shape it
//     implies (keys then aggregates);
//   * the properties the shapes differ on: no order for the hash table (the
//     Sort enforcer supplies order when required), and the group-key order for
//     the streaming shape under its input-order contract;
//   * the memory contract (budget -> group capacity) and the EXPLAIN name;
//   * which shapes the `aggregation` implementation rule offers, and when.
//
// The operator half (executor/grouped_aggregate_test.cpp) drives what each
// shape does with the memory it was handed.
#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/executor_base.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/limit_plan.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "plan/plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using cascades::BestPlan;
using cascades::LogicalExpression;
using cascades::LogicalOperator;
using cascades::PhysicalProperties;
using cascades::PlanAlternative;
using cascades::RuleContext;

const Schema& LeafSchema() {
  static const Schema schema("leaf", {Column("k", ValueType::kInt64),
                                      Column("name", ValueType::kVarChar),
                                      Column("v", ValueType::kDouble)});
  return schema;
}

const TableStatistics& Stats() {
  static const TableStatistics stats{LeafSchema()};
  return stats;
}

const Expression& K() {
  static const Expression key = ColumnValueExp("k");
  return key;
}

const Expression& Name() {
  static const Expression key = ColumnValueExp("name");
  return key;
}

const Expression& V() {
  static const Expression key = ColumnValueExp("v");
  return key;
}

Expression CiName() {
  return std::make_shared<FunctionCallExpression>(
      "collate",
      std::vector<Expression>{Name(), ConstantValueExp(Value("und:ci"))});
}

NamedExpression CountStar() {
  return {"n", AggregateExpressionExp(AggregationType::kCount, nullptr)};
}

NamedExpression SumV() {
  return {"total", AggregateExpressionExp(AggregationType::kSum, V())};
}

Expression HavingGreaterThan(const std::string& column, double threshold) {
  return BinaryExpressionExp(ColumnValueExp(column),
                             BinaryOperation::kGreaterThan,
                             ConstantValueExp(Value(threshold)));
}

// A leaf that reports no order (standing in for a scan) and hands its rows to
// the operator, so the plan -> factory -> operator path can be driven without
// a table.
class LeafPlan final : public ValuesPlan {
 public:
  explicit LeafPlan(std::vector<Row> rows = {})
      : ValuesPlan(LeafSchema(), std::move(rows)) {}
  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return Stats();
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return LeafSchema();
  }
  [[nodiscard]] size_t AccessRowCount() const override { return Rows().size(); }
  [[nodiscard]] size_t EmitRowCount() const override { return Rows().size(); }
  void Dump(std::ostream& out, int indent) const override {
    out << Indent(static_cast<size_t>(indent)) << "Leaf\n";
  }
  [[nodiscard]] std::string ToString() const override { return "Leaf"; }
};

Plan Leaf() { return std::make_shared<LeafPlan>(); }

Plan LeafWith(std::vector<Row> rows) {
  return std::make_shared<LeafPlan>(std::move(rows));
}

// A leaf whose statistics claim `rows` rows with every key distinct, so the
// rule's group estimate is the row count. A small one is what a normal scan
// looks like; a huge one is the case the hash table cannot hold, because its
// groups outgrow the memory budget's group capacity and it has to partition.
Plan WideLeaf(size_t rows) {
  class WideLeafPlan final : public ValuesPlan {
   public:
    explicit WideLeafPlan(size_t rows)
        : ValuesPlan(LeafSchema(), std::vector<Row>{}),
          rows_(rows),
          stats_(TableStatistics(LeafSchema()).ScaleToRows(rows)) {}
    [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
    [[nodiscard]] const TableStatistics& GetStats() const override {
      return stats_;
    }
    [[nodiscard]] const Schema& GetSchema() const override {
      return LeafSchema();
    }
    [[nodiscard]] size_t AccessRowCount() const override { return rows_; }
    [[nodiscard]] size_t EmitRowCount() const override { return rows_; }
    void Dump(std::ostream& out, int indent) const override {
      out << Indent(static_cast<size_t>(indent)) << "WideLeaf\n";
    }
    [[nodiscard]] std::string ToString() const override { return "WideLeaf"; }

   private:
    size_t rows_{0};
    TableStatistics stats_;
  };
  return std::make_shared<WideLeafPlan>(rows);
}

// An ordered leaf, so the stream shape's input-order contract can hold.
Plan OrderedLeaf() {
  class OrderedLeafPlan final : public ValuesPlan {
   public:
    OrderedLeafPlan() : ValuesPlan(LeafSchema(), std::vector<Row>{}) {}
    [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
    [[nodiscard]] const TableStatistics& GetStats() const override {
      return Stats();
    }
    [[nodiscard]] const Schema& GetSchema() const override {
      return LeafSchema();
    }
    [[nodiscard]] size_t AccessRowCount() const override { return 0; }
    [[nodiscard]] size_t EmitRowCount() const override { return 0; }
    [[nodiscard]] bool IsOrderedBy(
        const std::vector<Expression>& expressions,
        const std::vector<bool>& ascending) const override {
      if (expressions.size() != 1 || ascending.size() != 1 || !ascending[0]) {
        return false;
      }
      return expressions[0]->ToString() == K()->ToString();
    }
    [[nodiscard]] bool IsOrderedBy(
        const std::vector<Expression>& expressions,
        const std::vector<bool>& ascending,
        const std::vector<std::optional<bool>>& nulls_first) const override {
      if (!IsOrderedBy(expressions, ascending)) {
        return false;
      }
      return nulls_first.empty() || nulls_first[0].value_or(true);
    }
    void Dump(std::ostream& out, int indent) const override {
      out << Indent(static_cast<size_t>(indent)) << "Leaf (ordered by k)\n";
    }
    [[nodiscard]] std::string ToString() const override {
      return "Leaf (ordered by k)";
    }
  };
  return std::make_shared<OrderedLeafPlan>();
}

AggregatePayload GroupedPayload(std::vector<Expression> keys = {K()},
                                double estimated_groups = 3.0) {
  AggregatePayload payload;
  for (size_t i = 0; i < keys.size(); ++i) {
    payload.group_keys.emplace_back(
        i == 0 ? std::string("k") : "k" + std::to_string(i), keys[i]);
  }
  payload.aggregates = {CountStar(), SumV()};
  payload.estimated_groups = estimated_groups;
  return payload;
}

const cascades::ImplementationRule& RuleByName(const std::string& name) {
  for (const auto& rule : DefaultImplementationRules().Rules()) {
    if (rule.Name() == name) {
      return rule;
    }
  }
  throw std::runtime_error("no implementation rule named " + name);
}

LogicalExpression AggregationLogical(cascades::GroupId child,
                                     std::vector<Expression> keys,
                                     bool having) {
  LogicalExpression logical;
  logical.operation = LogicalOperator::kAggregation;
  logical.children = {child};
  logical.target_list = {CountStar(), SumV()};
  logical.grouping_sets = std::move(keys);
  if (having) {
    logical.predicate = HavingGreaterThan("total", 10.0);
  }
  return logical;
}

std::vector<PlanAlternative> ApplyAggregationRule(
    Plan child, std::vector<Expression> keys, double estimated_rows = 100.0,
    bool having = false, const RuleContext& ctx = RuleContext::Empty()) {
  cascades::Memo memo;
  const cascades::GroupId root = memo.Build({"leaf"});
  const LogicalExpression logical =
      AggregationLogical(root, std::move(keys), having);
  const std::vector<BestPlan> children{
      BestPlan{.plan = std::move(child), .estimated_rows = estimated_rows}};
  return RuleByName("aggregation")
      .Apply(memo, root, logical, children, PhysicalProperties{}, ctx);
}

// The exact shape name, the way the memo reports it as a physical operator.
std::string ShapeName(const Plan& plan) {
  const auto aggregation = std::dynamic_pointer_cast<AggregationPlan>(plan);
  return aggregation == nullptr ? plan->ToString()
                                : aggregation->StrategyName();
}

std::vector<std::string> ShapeNames(
    const std::vector<PlanAlternative>& alternatives) {
  std::vector<std::string> names;
  names.reserve(alternatives.size());
  for (const PlanAlternative& alternative : alternatives) {
    names.push_back(ShapeName(alternative.plan));
  }
  return names;
}

// gtest has no operator<< for a vector of strings, so the shape list is
// rendered once for a failure message.
std::string ShapeList(const std::vector<PlanAlternative>& alternatives) {
  std::ostringstream out;
  const std::vector<std::string> names = ShapeNames(alternatives);
  for (size_t i = 0; i < names.size(); ++i) {
    out << (i == 0 ? "" : ", ") << names[i];
  }
  return out.str();
}

class AggregateShapeTest : public ::testing::Test {
 protected:
  void SetUp() override {
    database_ =
        Database::Create("aggregate_shape_test-" + RandomString()).MoveValue();
  }
  void TearDown() override {
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
  }
  std::unique_ptr<Database> database_;
};

}  // namespace

TEST_F(AggregateShapeTest, ComputedGroupingDoesNotProveAtMostOneRow) {
  for (const int mode : {0, 1, 2}) {
    SCOPED_TRACE(mode);
    cascades::Memo memo;
    (void)memo.Build({"leaf"});
    const auto values = memo.EnsureDerivedGroup({"leaf"}, "values");
    const Schema input("leaf", {Column("k", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
    ASSERT_TRUE(memo.AddExpression(
        values, LogicalExpression{.operation = LogicalOperator::kValues,
                                  .values = {Row({Value(0), Value(1)}),
                                             Row({Value(0), Value(2)}),
                                             Row({Value(0), Value(3)})},
                                  .output_schema = input}));
    const auto aggregate = memo.EnsureDerivedGroup({"leaf"}, "grouped");
    LogicalExpression grouping;
    grouping.operation = LogicalOperator::kAggregation;
    grouping.children = {values};
    grouping.target_list = {CountStar()};
    const Expression key = FunctionCallExp("abs", {ColumnValueExp("leaf.v")});
    (mode == 1 ? grouping.partition_by : grouping.grouping_sets) = {key};
    if (mode == 2) {
      grouping.grouping_sets.push_back(ColumnValueExp("leaf.k"));
    }
    ASSERT_TRUE(memo.AddExpression(aggregate, grouping));
    EXPECT_FALSE(memo.Get(aggregate).logical_properties.max_1_row);
    EXPECT_FALSE(memo.Get(aggregate).logical_properties.IsUniqueOn({"leaf.k"}));
    const auto projection = memo.EnsureDerivedGroup({"leaf"}, "counts");
    ASSERT_TRUE(memo.AddExpression(
        projection, LogicalExpression{.operation = LogicalOperator::kProjection,
                                      .children = {aggregate},
                                      .target_list = {NamedExpression("n")}}));
    const auto root = memo.EnsureDerivedGroup({"leaf"}, "distinct_counts");
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                .children = {projection}}));
    cascades::SearchEngine search(std::move(memo),
                                  cascades::RuleSet::Default());
    search.ExploreForTest(root);
    const auto best = search.Optimize(root, PhysicalProperties{},
                                      DefaultImplementationRules());
    ASSERT_TRUE(best.has_value());
    if (!best.has_value()) {
      return;
    }
    auto context = database_->BeginContext();
    const auto executor = best->plan->EmitExecutor(context);
    std::vector<Row> rows;
    Row row;
    while (executor->Next(&row, nullptr)) {
      rows.push_back(row);
    }
    ASSERT_EQ(executor->GetStatus(), Status::kSuccess);
    EXPECT_EQ(rows, (std::vector<Row>{Row({Value(1)})}));
  }
}

TEST_F(AggregateShapeTest, CountOfNullSupplyingOuterColumnKeepsItsArgument) {
  for (const bool project_right : {false, true}) {
    SCOPED_TRACE(project_right);
    cascades::Memo memo;
    const Schema left_schema("l", {Column("id", ValueType::kInt64,
                                          Constraint(Constraint::kNotNull))});
    const Schema right_schema("r", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kNotNull))});
    memo.SetTableSchemas({{"l", left_schema}, {"r", right_schema}});
    (void)memo.Build({"l", "r"});
    const auto left = memo.EnsureDerivedGroup({"l"}, "left_values");
    const auto right = memo.EnsureDerivedGroup({"r"}, "right_values");
    ASSERT_TRUE(memo.AddExpression(
        left, LogicalExpression{.operation = LogicalOperator::kValues,
                                .values = {Row({Value(1)}), Row({Value(2)})},
                                .output_schema = left_schema}));
    ASSERT_TRUE(memo.AddExpression(
        right, LogicalExpression{.operation = LogicalOperator::kValues,
                                 .values = {Row({Value(1)})},
                                 .output_schema = right_schema}));
    const auto outer = memo.EnsureDerivedGroup({"l", "r"}, "outer");
    ASSERT_TRUE(memo.AddExpression(
        outer,
        LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                          .children = {left, right},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("l.id"), BinaryOperation::kEquals,
                              ColumnValueExp("r.id")),
                          .join_type = 0,
                          .output_schema = left_schema + right_schema}));
    EXPECT_FALSE(memo.Get(outer).logical_properties.IsNotNull("r.id"));
    auto input = outer;
    if (project_right) {
      input = memo.EnsureDerivedGroup({"l", "r"}, "project_outer");
      ASSERT_TRUE(memo.AddExpression(
          input, LogicalExpression{.operation = LogicalOperator::kProjection,
                                   .children = {outer},
                                   .target_list = {NamedExpression(
                                       "id", ColumnValueExp("r.id"))},
                                   .output_schema = right_schema}));
      EXPECT_FALSE(memo.Get(input).logical_properties.IsNotNull("r.id"));
    }
    const auto root = memo.EnsureDerivedGroup({"l", "r"}, "count_outer");
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {input},
                  .target_list = {NamedExpression(
                      "n", AggregateExpressionExp(AggregationType::kCount,
                                                  ColumnValueExp("r.id")))}}));
    ASSIGN_OR_ASSERT_FAIL(normalize::NormalizedMemoRoot, norm,
                          normalize::NormalizeMemoRoot(memo, root));
    cascades::SearchEngine search(std::move(memo),
                                  cascades::RuleSet::Default());
    const auto best = search.Optimize(norm.root, PhysicalProperties{},
                                      DefaultImplementationRules());
    ASSERT_TRUE(best.has_value());
    if (!best.has_value()) {
      return;
    }
    EXPECT_EQ(best->plan->ToString().find("COUNT(*)"), std::string::npos);
    auto context = database_->BeginContext();
    const auto executor = best->plan->EmitExecutor(context);
    Row row;
    ASSERT_TRUE(executor->Next(&row, nullptr));
    EXPECT_EQ(row, Row({Value(1)}));
    EXPECT_FALSE(executor->Next(&row, nullptr));
    EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
  }
}

TEST_F(AggregateShapeTest, ReplacingANotNullColumnWithNullDoesNotRewriteCount) {
  cascades::Memo memo;
  const Schema base(
      "t", {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  memo.SetTableSchemas({{"t", base}});
  (void)memo.Build({"t"});
  const auto values = memo.EnsureDerivedGroup({"t"}, "values");
  ASSERT_TRUE(memo.AddExpression(
      values, LogicalExpression{.operation = LogicalOperator::kValues,
                                .values = {Row({Value(1)}), Row({Value(2)})},
                                .output_schema = base}));
  const auto project = memo.EnsureDerivedGroup({"t"}, "null_projection");
  ASSERT_TRUE(memo.AddExpression(
      project,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {values},
          .target_list = {NamedExpression("id", ConstantValueExp(Value()))},
          .output_schema = Schema("t", {Column("id", ValueType::kInt64)})}));
  EXPECT_FALSE(memo.Get(project).logical_properties.IsNotNull("t.id"));
  const auto root = memo.EnsureDerivedGroup({"t"}, "count_null");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{
                .operation = LogicalOperator::kAggregation,
                .children = {project},
                .target_list = {NamedExpression(
                    "n", AggregateExpressionExp(AggregationType::kCount,
                                                ColumnValueExp("t.id")))}}));
  ASSIGN_OR_ASSERT_FAIL(normalize::NormalizedMemoRoot, norm,
                        normalize::NormalizeMemoRoot(memo, root));
  cascades::SearchEngine search(std::move(memo), cascades::RuleSet::Default());
  const auto best = search.Optimize(norm.root, PhysicalProperties{},
                                    DefaultImplementationRules());
  ASSERT_TRUE(best.has_value());
  if (!best.has_value()) {
    return;
  }
  EXPECT_EQ(best->plan->ToString().find("COUNT(*)"), std::string::npos);
  auto context = database_->BeginContext();
  const auto executor = best->plan->EmitExecutor(context);
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(0)}));
  EXPECT_FALSE(executor->Next(&row, nullptr));
  EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
}

TEST_F(AggregateShapeTest, BareJoinColumnResolvesBeforeInferringEquality) {
  const Schema left_schema(
      "l", {Column("i", ValueType::kInt64), Column("j", ValueType::kInt64)});
  const Schema right_schema("r", {Column("d", ValueType::kDouble)});
  cascades::Memo memo;
  memo.SetTableSchemas({{"l", left_schema}, {"r", right_schema}});
  (void)memo.Build({"l", "r"});
  const auto input = memo.EnsureDerivedGroup({"l", "r"}, "mixed_rows");
  ASSERT_TRUE(memo.AddExpression(
      input,
      LogicalExpression{.operation = LogicalOperator::kValues,
                        .values = {Row({Value(1), Value(1), Value(1.0)})},
                        .output_schema = left_schema + right_schema}));
  const auto filter = memo.EnsureDerivedGroup({"l", "r"}, "mixed_filter");
  const Expression mixed = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kEquals, ColumnValueExp("r.d"));
  const Expression same = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kEquals, ColumnValueExp("l.j"));
  ASSERT_TRUE(memo.AddExpression(
      filter, LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {input},
                                .predicate = BinaryExpressionExp(
                                    mixed, BinaryOperation::kAnd, same)}));
  const auto& props = memo.Get(filter).logical_properties;
  EXPECT_FALSE(props.AreEqual("i", "r.d"));
  EXPECT_TRUE(props.AreEqual("i", "l.j"));
}

TEST_F(AggregateShapeTest, JoinFanoutDoesNotPreserveBasePrimaryKeyUniqueness) {
  cascades::Memo memo;
  const Schema left_schema("l", {Column("id", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey))});
  const Schema right_schema("r", {Column("id", ValueType::kInt64)});
  memo.SetTableSchemas({{"l", left_schema}, {"r", right_schema}});
  (void)memo.Build({"l", "r"});
  const auto left = memo.EnsureDerivedGroup({"l"}, "one_left");
  const auto right = memo.EnsureDerivedGroup({"r"}, "many_right");
  ASSERT_TRUE(memo.AddExpression(
      left, LogicalExpression{.operation = LogicalOperator::kValues,
                              .values = {Row({Value(1)})},
                              .output_schema = left_schema}));
  ASSERT_TRUE(memo.AddExpression(
      right, LogicalExpression{.operation = LogicalOperator::kValues,
                               .values = {Row({Value(1)}), Row({Value(1)})},
                               .output_schema = right_schema}));
  const auto join = memo.EnsureDerivedGroup({"l", "r"}, "fanout");
  ASSERT_TRUE(memo.AddExpression(
      join,
      LogicalExpression{.operation = LogicalOperator::kJoin,
                        .children = {left, right},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp("l.id"), BinaryOperation::kEquals,
                            ColumnValueExp("r.id")),
                        .output_schema = left_schema + right_schema}));
  EXPECT_FALSE(memo.Get(join).logical_properties.IsUniqueOn({"l.id"}));
  const auto project = memo.EnsureDerivedGroup({"l", "r"}, "project_left");
  ASSERT_TRUE(memo.AddExpression(
      project, LogicalExpression{.operation = LogicalOperator::kProjection,
                                 .children = {join},
                                 .target_list = {NamedExpression(
                                     "id", ColumnValueExp("l.id"))},
                                 .output_schema = left_schema}));
  EXPECT_FALSE(memo.Get(project).logical_properties.IsUniqueOn({"l.id"}));
  const auto root = memo.EnsureDerivedGroup({"l", "r"}, "unique_left");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kDistinct,
                              .children = {project}}));
  cascades::SearchEngine search(std::move(memo), cascades::RuleSet::Default());
  search.ExploreForTest(root);
  const auto best =
      search.Optimize(root, PhysicalProperties{}, DefaultImplementationRules());
  ASSERT_TRUE(best.has_value());
  if (!best.has_value()) {
    return;
  }
  auto context = database_->BeginContext();
  const auto executor = best->plan->EmitExecutor(context);
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(1)}));
  EXPECT_FALSE(executor->Next(&row, nullptr));
  EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
}

TEST_F(AggregateShapeTest, StreamingRequiresTheGroupKeysCollation) {
  const Plan input = std::make_shared<BufferedSortPlan>(
      LeafWith({Row({Value(1), Value("a"), Value(1.0)}),
                Row({Value(1), Value("A"), Value(1.0)}),
                Row({Value(1), Value("a"), Value(1.0)})}),
      std::vector<SortKey>{SortKey{.expression = Name(),
                                   .ascending = true,
                                   .nulls_first = std::nullopt,
                                   .collation = Collation::kCaseInsensitive}});
  const auto alternatives = ApplyAggregationRule(input, {Name()}, 3);
  auto context = database_->BeginContext();
  for (const auto& alternative : alternatives) {
    SCOPED_TRACE(ShapeName(alternative.plan));
    EXPECT_EQ(std::dynamic_pointer_cast<StreamAggregatePlan>(alternative.plan),
              nullptr);
    const auto executor = alternative.plan->EmitExecutor(context);
    Row row;
    size_t groups = 0;
    while (executor->Next(&row, nullptr)) {
      ++groups;
    }
    EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
    EXPECT_EQ(groups, 2U);
  }
}

TEST_F(AggregateShapeTest, SearchCanChooseOrderedInputAndStreamAggregate) {
  cascades::Memo memo;
  const auto scan = memo.Build({"leaf"});
  const auto root = memo.EnsureDerivedGroup({"leaf"}, "grouped");
  memo.AddExpression(root, AggregationLogical(scan, {K()}, false));
  cascades::RuleSet logical_rules;
  cascades::SearchEngine search(std::move(memo), logical_rules);
  auto best = search.Optimize(
      root, PhysicalProperties{},
      [&](cascades::GroupId group, const cascades::Memo& current,
          const LogicalExpression& logical,
          const std::vector<BestPlan>& children,
          const PhysicalProperties& required, const RuleContext& context) {
        if (logical.operation == LogicalOperator::kScan) {
          return std::vector<PlanAlternative>{
              {.plan = Leaf(), .local_cost = 100.0, .estimated_rows = 100.0},
              {.plan = OrderedLeaf(),
               .local_cost = 105.0,
               .estimated_rows = 100.0}};
        }
        return RuleByName("aggregation")
            .Apply(current, group, logical, children, required, context);
      },
      RuleContext{});
  ASSERT_TRUE(best);
  // gtest ASSERT_TRUE is the guard; clang-tidy does not model it.
  EXPECT_NE(  // NOLINT(bugprone-unchecked-optional-access)
      std::dynamic_pointer_cast<StreamAggregatePlan>(best->plan), nullptr);
  EXPECT_DOUBLE_EQ(  // NOLINT(bugprone-unchecked-optional-access)
      best->cost, 185.0);
}

TEST_F(AggregateShapeTest,
       GroupingOnlyAlternativeHasAnExecutableImplementation) {
  cascades::Memo memo;
  const auto scan = memo.Build({"leaf"});
  LogicalExpression logical;
  logical.operation = LogicalOperator::kAggregation;
  logical.children = {scan};
  logical.grouping_sets = {K()};
  logical.target_list = {NamedExpression("key", K())};
  const auto alternatives =
      RuleByName("aggregation")
          .Apply(memo, scan, logical,
                 {BestPlan{
                     .plan = LeafWith({Row({Value(1), Value("a"), Value(2)}),
                                       Row({Value(1), Value("b"), Value(3)})}),
                     .estimated_rows = 2.0}},
                 PhysicalProperties{}, RuleContext{});
  ASSERT_EQ(alternatives.size(), 1U);
  auto context = database_->BeginContext();
  auto executor = alternatives.front().plan->EmitExecutor(context);
  Row row;
  ASSERT_TRUE(executor->Next(&row, nullptr));
  EXPECT_EQ(row, Row({Value(1)}));
  EXPECT_FALSE(executor->Next(&row, nullptr));
  EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
}

// ------------------------------------------------------------ payload contract
// --

TEST_F(AggregateShapeTest, EveryShapeCarriesTheSamePayloadAndOutputShape) {
  AggregatePayload payload = GroupedPayload();
  payload.having = HavingGreaterThan("total", 10.0);
  const std::shared_ptr<HashAggregatePlan> hash =
      std::make_shared<HashAggregatePlan>(Leaf(), payload);
  const std::shared_ptr<StreamAggregatePlan> stream =
      std::make_shared<StreamAggregatePlan>(Leaf(), payload);

  for (const std::shared_ptr<AggregationPlan>& plan :
       std::vector<std::shared_ptr<AggregationPlan>>{hash, stream}) {
    EXPECT_EQ(plan->GroupKeys().size(), 1U);
    EXPECT_EQ(plan->GroupKeys().front().name, "k");
    EXPECT_EQ(plan->Aggregates().size(), 2U);
    EXPECT_EQ(plan->GroupKeysToString(), "k");
    EXPECT_TRUE(plan->Having() != nullptr);
    EXPECT_EQ(plan->EstimatedGroups(), 3.0);
    EXPECT_EQ(plan->AccessRowCount(), plan->Child()->AccessRowCount());
    EXPECT_EQ(plan->ScanSource(), plan->Child()->ScanSource());
    // HAVING selectivity filters the 3 estimated groups identically for both
    // shapes while preserving EstimatedGroups() for hash-table sizing.
    EXPECT_LE(plan->EmitRowCount(), 3U);
    EXPECT_GT(plan->EmitRowCount(), 0U);
    EXPECT_EQ(plan->EmitRowCount(), hash->EmitRowCount());
    EXPECT_EQ(plan->GetStats().Rows(), plan->EmitRowCount());
    EXPECT_EQ(plan->GetStats().Columns(), plan->GetSchema().ColumnCount());
    // keys then aggregates: the output row shape the HAVING scope and the
    // projection above both rely on.
    const Schema& schema = plan->GetSchema();
    ASSERT_EQ(schema.ColumnCount(), 3U) << plan->ToString();
    EXPECT_EQ(schema.GetColumn(0).Name().name, "k");
    EXPECT_EQ(schema.GetColumn(0).Type(), ValueType::kInt64);
    EXPECT_EQ(schema.GetColumn(1).Name().name, "n");
    EXPECT_EQ(schema.GetColumn(2).Name().name, "total");
    // Group keys are unique by construction, so a consumer must not add a
    // DISTINCT above this node.
    EXPECT_TRUE(plan->EnforcesDistinct());
    EXPECT_EQ(plan->StrategyName(),
              plan == hash ? "HashAggregate" : "StreamAggregate");
  }
  EXPECT_EQ(hash->Strategy(), AggregationStrategy::kHash);
  EXPECT_EQ(stream->Strategy(), AggregationStrategy::kStream);
}

TEST_F(AggregateShapeTest, TheLegacyScalarPayloadKeepsItsHistoricalShape) {
  // A payload with no keys is one group: the rendering, the schema and the
  // single-row estimate are exactly what they were before the payload existed,
  // so every existing caller (the single-relation fast path, the Cascades
  // rule) keeps working unchanged.
  const std::vector<NamedExpression> aggregates = {CountStar(), SumV()};
  const AggregationPlan base(Leaf(), aggregates);
  EXPECT_EQ(base.ToString(), "HashAggregate {n: COUNT(*), total: SUM(v)}");
  EXPECT_EQ(base.StrategyName(), "HashAggregate");
  EXPECT_EQ(base.GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(base.EmitRowCount(), 1U);
  EXPECT_EQ(base.GetStats().Rows(), 1U);
  EXPECT_TRUE(base.GroupKeys().empty());
  std::ostringstream dump;
  base.Dump(dump, 0);
  EXPECT_NE(dump.str().find("HashAggregate {"), std::string::npos)
      << dump.str();
  // Both shape types still accept the keyless payload directly, and their
  // names stay distinct so EXPLAIN can tell them apart.
  const HashAggregatePlan hash(Leaf(), aggregates);
  const StreamAggregatePlan stream(Leaf(), aggregates);
  EXPECT_NE(hash.ToString(), stream.ToString());
  EXPECT_EQ(hash.StrategyName(), "HashAggregate");
  EXPECT_EQ(stream.StrategyName(), "StreamAggregate");
}

TEST_F(AggregateShapeTest, NonAggregateDateItemKeepsDateOutputType) {
  // A DATE-returning non-aggregate SELECT item must get the same schema type
  // as a MIN/MAX aggregate over a DATE: the old catch-all to kInt64 made the
  // plan's output schema disagree with the value the executor produced.
  const std::vector<NamedExpression> aggregates = {
      NamedExpression("d", ConstantValueExp(Value::Date("2020-01-01")))};
  const HashAggregatePlan plan(Leaf(), aggregates);
  ASSERT_EQ(plan.GetSchema().ColumnCount(), 1U);
  EXPECT_EQ(plan.GetSchema().GetColumn(0).Type(), ValueType::kDate);
}

TEST_F(AggregateShapeTest, ParameterSlotsCoverKeysAggregatesAndHaving) {
  AggregatePayload payload;
  payload.group_keys.emplace_back(
      "k", std::make_shared<ParameterSlot>(0, Value(int64_t{1})));
  payload.aggregates = {NamedExpression(
      "n",
      AggregateExpressionExp(AggregationType::kSum,
                             std::make_shared<ParameterSlot>(1, Value(2.0))))};
  payload.having = BinaryExpressionExp(
      std::make_shared<ParameterSlot>(2, Value(1.0)),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(0.0)));
  for (const Plan& plan :
       {std::static_pointer_cast<PlanBase>(
            std::make_shared<HashAggregatePlan>(Leaf(), payload)),
        std::static_pointer_cast<PlanBase>(
            std::make_shared<StreamAggregatePlan>(Leaf(), payload))}) {
    EXPECT_TRUE(plan->ContainsParameterSlots());
    std::vector<Expression> slots;
    size_t cursor = 0;
    EXPECT_TRUE(plan->InstallParameterSlots(
        {Value(int64_t{7}), Value(3.5), Value(2.5)}, &cursor, &slots));
    EXPECT_EQ(slots.size(), 3U) << plan->ToString();
    EXPECT_EQ(cursor, 0U);
  }
}

// ------------------------------------------------------------- order contract
// --

TEST_F(AggregateShapeTest, OnlyTheOrderedShapesPromiseAnOrder) {
  const std::shared_ptr<HashAggregatePlan> hash =
      std::make_shared<HashAggregatePlan>(Leaf(), GroupedPayload());
  const std::shared_ptr<StreamAggregatePlan> stream =
      std::make_shared<StreamAggregatePlan>(Leaf(), GroupedPayload());
  const std::vector<bool> ascending{true};
  const std::vector<std::optional<bool>> nulls_first{std::nullopt};
  const std::vector<std::optional<bool>> explicit_nulls_first{true};
  const std::vector<std::optional<bool>> nulls_last{false};

  // A hash table promises nothing: its groups come out in first-appearance
  // order, which is not an order a consumer may rely on.
  EXPECT_FALSE(hash->IsOrderedBy({K()}, ascending));
  EXPECT_FALSE(hash->IsOrderedBy({K()}, ascending, nulls_first));
  // The streaming pass produces the group-key order under its input-order
  // contract.
  for (const std::shared_ptr<AggregationPlan>& plan :
       std::vector<std::shared_ptr<AggregationPlan>>{stream}) {
    EXPECT_TRUE(plan->IsOrderedBy({K()}, ascending)) << plan->ToString();
    EXPECT_TRUE(plan->IsOrderedBy({K()}, ascending, nulls_first))
        << plan->ToString();
    EXPECT_TRUE(plan->IsOrderedBy({K()}, ascending, explicit_nulls_first))
        << plan->ToString();
    // NULLS LAST is a different order: the group-key sort is ascending, which
    // places NULLs first.
    EXPECT_FALSE(plan->IsOrderedBy({K()}, ascending, nulls_last))
        << plan->ToString();
    // A prefix of the delivered order is delivered too, but only a prefix.
    EXPECT_FALSE(plan->IsOrderedBy({K(), Name()}, {true, true}))
        << plan->ToString();
    // ...and not a different direction, a different key, or a different
    // NULL placement.
    EXPECT_FALSE(plan->IsOrderedBy({K()}, {false})) << plan->ToString();
    EXPECT_FALSE(plan->IsOrderedBy({K()}, {false}, explicit_nulls_first))
        << plan->ToString();
    EXPECT_FALSE(plan->IsOrderedBy({Name()}, ascending)) << plan->ToString();
    EXPECT_FALSE(plan->IsOrderedBy({Name()}, ascending, nulls_last))
        << plan->ToString();
  }
  // A keyless payload delivers no order either: it produces one row, which is
  // not a claim any consumer needs.
  const std::shared_ptr<StreamAggregatePlan> scalar =
      std::make_shared<StreamAggregatePlan>(
          Leaf(), AggregatePayload{.aggregates = {CountStar()}});
  EXPECT_FALSE(scalar->IsOrderedBy({K()}, ascending));
  EXPECT_FALSE(scalar->RequiresOrderedInput());
  EXPECT_TRUE(stream->RequiresOrderedInput());
}

TEST_F(AggregateShapeTest, OrderedShapesRejectAnAmbiguousKeyName) {
  const auto left = ColumnValueExp(ColumnName("l", "k"));
  const auto right = ColumnValueExp(ColumnName("r", "k"));
  AggregatePayload payload{
      .group_keys = {NamedExpression("k", right), NamedExpression("k", left)}};
  const StreamAggregatePlan stream(Leaf(), payload);
  EXPECT_FALSE(stream.IsOrderedBy({K()}, {true}));
  EXPECT_TRUE(stream.IsOrderedBy({right}, {true}));
  EXPECT_FALSE(stream.IsOrderedBy({left}, {true}));
}

TEST_F(AggregateShapeTest, TheStreamShapesOrderIsACollatedOne) {
  const std::shared_ptr<StreamAggregatePlan> folded =
      std::make_shared<StreamAggregatePlan>(Leaf(), GroupedPayload({CiName()}));
  EXPECT_EQ(folded->GroupKeysToString(), "collate(name, \"und:ci\")");
  // The key carries a case-insensitive collation, so the delivered order folds
  // too: a case-insensitive requirement is answered, a binary one is not.
  PhysicalProperties folded_requirement;
  folded_requirement.ordering = {ColumnName("name")};
  folded_requirement.collation = "und:ci";
  PhysicalProperties binary_requirement;
  binary_requirement.ordering = {ColumnName("name")};
  binary_requirement.collation = "";
  EXPECT_TRUE(cascades::SatisfiesOrderingCollation(folded, folded_requirement));
  EXPECT_FALSE(
      cascades::SatisfiesOrderingCollation(folded, binary_requirement));
}

// ------------------------------------------------------------- memory contract
// --

TEST_F(AggregateShapeTest, ThePolicyDefinesTheGroupCapacityOfEachShape) {
  AggregateMemoryPolicy memory;
  memory.memory_budget_bytes = 64 * kAggregateEstimatedRowBytes;  // 64 groups

  AggregatePayload spilled = GroupedPayload();
  spilled.memory = memory;
  const HashAggregatePlan hash(Leaf(), spilled);
  const StreamAggregatePlan stream(Leaf(), spilled);

  EXPECT_EQ(AggregateGroupCapacity(memory), 64U);
  EXPECT_EQ(hash.RowCapacity(), 64U);
  // The streaming shape keeps one group, so it has no group table to overflow.
  EXPECT_EQ(stream.RowCapacity(), 1U);
  EXPECT_EQ(hash.Memory().memory_budget_bytes,
            64U * kAggregateEstimatedRowBytes);
  // The default policy is the optimizer's memory budget expressed in groups.
  const AggregateMemoryPolicy defaults;
  EXPECT_EQ(defaults.memory_budget_bytes, kAggregateDefaultMemoryBudgetBytes);
  EXPECT_EQ(AggregateGroupCapacity(),
            defaults.memory_budget_bytes / kAggregateEstimatedRowBytes);
  EXPECT_EQ(defaults.estimated_row_bytes, kAggregateEstimatedRowBytes);
  // A zero budget is the unbounded policy: no division by zero.
  AggregateMemoryPolicy unbounded;
  unbounded.memory_budget_bytes = 0;
  EXPECT_EQ(AggregateGroupCapacity(unbounded),
            std::numeric_limits<size_t>::max());
  // A budget narrower than one estimated group still admits one group.
  AggregateMemoryPolicy tiny;
  tiny.memory_budget_bytes = 1;
  EXPECT_EQ(AggregateGroupCapacity(tiny), 1U);
}

// -------------------------------------------------------------------- EXPLAIN
// --

TEST_F(AggregateShapeTest, ExplainNamesTheShapeItsKeysAndItsMemoryContract) {
  AggregateMemoryPolicy memory;
  memory.memory_budget_bytes = 320;  // 5 groups of the estimated width
  AggregatePayload budgeted = GroupedPayload();
  budgeted.memory = memory;
  const Plan hash = std::make_shared<HashAggregatePlan>(Leaf(), budgeted);
  const Plan stream = std::make_shared<StreamAggregatePlan>(Leaf(), budgeted);

  EXPECT_EQ(hash->ToString(),
            "HashAggregate: [k] {n: COUNT(*), total: SUM(v)} (hash table, "
            "budget=320B, groups=5)");
  EXPECT_EQ(stream->ToString(),
            "StreamAggregate: [k] {n: COUNT(*), total: SUM(v)} (streaming, "
            "groups=1)");
  // The name before the first colon is what the memo reports as the physical
  // operator, so no shape may hide a colon in its name.
  for (const Plan& plan : {hash, stream}) {
    const std::string text = plan->ToString();
    ASSERT_NE(text.find(':'), std::string::npos) << text;
    EXPECT_EQ(text.substr(0, text.find(':')),
              std::dynamic_pointer_cast<AggregationPlan>(plan)->StrategyName());
    std::ostringstream dump;
    plan->Dump(dump, 0);
    EXPECT_NE(dump.str().find("Leaf"), std::string::npos) << dump.str();
    EXPECT_NE(
        dump.str().find(
            std::dynamic_pointer_cast<AggregationPlan>(plan)->StrategyName()),
        std::string::npos)
        << dump.str();
  }
}

TEST_F(AggregateShapeTest, ExplainInfoCarriesTheRuleAndTheDeliveredOrdering) {
  PhysicalProperties required;
  required.ordering = {ColumnName("k")};
  required.sort_ascending = {true};

  // An ordered child, so both shapes are on the table.
  std::vector<PlanAlternative> alternatives =
      ApplyAggregationRule(OrderedLeaf(), {K()});
  ASSERT_EQ(alternatives.size(), 2U) << ShapeList(alternatives);
  const Expression& key = K();
  const std::vector<bool> ascending{true};
  const std::vector<std::optional<bool>> nulls_first{true};

  for (PlanAlternative& alternative : alternatives) {
    alternative.rule_name = "aggregation";
    cascades::AttachPlanExplainInfo(alternative, required,
                                    RuleContext::Empty());
    const PlanExplainInfo& info = alternative.plan->ExplainInfo();
    EXPECT_EQ(info.rule_name, "aggregation");
    EXPECT_NE(info.required_properties.find("k ASC"), std::string::npos)
        << info.required_properties;
    const bool promises_order = info.physical_operator != "HashAggregate";
    EXPECT_EQ(info.provided_properties.find("k ASC") != std::string::npos,
              promises_order)
        << info.provided_properties;
    // The delivered order is what the shape promises, and only the streaming
    // shape promises it: a consumer that needs the group-key order gets it from
    // StreamAggregate for free, while the hash table relies on the Sort
    // enforcer.
    const bool ordered =
        alternative.plan->IsOrderedBy({key}, ascending, nulls_first);
    EXPECT_EQ(ordered, promises_order) << info.physical_operator;
  }
}

// ------------------------------------------------------- implementation rule
// --

TEST_F(AggregateShapeTest, TheRuleOffersHashForUnorderedGroupedInput) {
  const std::vector<PlanAlternative> alternatives =
      ApplyAggregationRule(Leaf(), {K()});
  // A grouped node over an unordered input offers only the hash table; the
  // streaming shape needs an ordered input, and ordered consumers use the Sort
  // enforcer.
  ASSERT_EQ(ShapeNames(alternatives),
            (std::vector<std::string>{"HashAggregate"}));
  const auto hash =
      std::dynamic_pointer_cast<HashAggregatePlan>(alternatives[0].plan);
  ASSERT_NE(hash, nullptr);
  EXPECT_EQ(hash->GroupKeys().size(), 1U);
  EXPECT_EQ(hash->Aggregates().size(), 2U);
  EXPECT_DOUBLE_EQ(alternatives[0].estimated_rows, 0.0);
  EXPECT_EQ(alternatives[0].plan->EmitRowCount(),
            static_cast<size_t>(alternatives[0].estimated_rows));
}

TEST_F(AggregateShapeTest, TheStreamShapeNeedsAnOrderedInput) {
  // The same node over a child that already delivers the group-key order may
  // use the streaming shape, which is a single pass with no table and no sort.
  const std::vector<PlanAlternative> ordered =
      ApplyAggregationRule(OrderedLeaf(), {K()});
  ASSERT_EQ(ShapeNames(ordered),
            (std::vector<std::string>{"HashAggregate", "StreamAggregate"}));
  const auto stream =
      std::dynamic_pointer_cast<StreamAggregatePlan>(ordered[1].plan);
  ASSERT_NE(stream, nullptr);
  EXPECT_TRUE(stream->RequiresOrderedInput());
  EXPECT_EQ(stream->GroupKeys().size(), 1U);
  // A keyless payload is one group, so the streaming shape is valid over any
  // input order and is always offered.
  const std::vector<PlanAlternative> scalar = ApplyAggregationRule(Leaf(), {});
  ASSERT_EQ(ShapeNames(scalar),
            (std::vector<std::string>{"HashAggregate", "StreamAggregate"}));
  const auto scalar_stream =
      std::dynamic_pointer_cast<StreamAggregatePlan>(scalar[1].plan);
  ASSERT_NE(scalar_stream, nullptr);
  EXPECT_FALSE(scalar_stream->RequiresOrderedInput());
  EXPECT_EQ(scalar[0].plan->EmitRowCount(), 1U);
}

TEST_F(AggregateShapeTest, AGroupedNodeWithAHavingCarriesTheFilter) {
  const std::vector<PlanAlternative> alternatives =
      ApplyAggregationRule(Leaf(), {K()}, 100.0, /*having=*/true);
  ASSERT_EQ(alternatives.size(), 1U) << ShapeList(alternatives);
  EXPECT_EQ(ShapeNames(alternatives),
            (std::vector<std::string>{"HashAggregate"}));
  for (const PlanAlternative& alternative : alternatives) {
    const auto plan =
        std::dynamic_pointer_cast<AggregationPlan>(alternative.plan);
    ASSERT_NE(plan, nullptr);
    EXPECT_TRUE(plan->Having() != nullptr) << alternative.plan->ToString();
    EXPECT_FALSE(plan->ContainsParameterSlots());
    // The HAVING is a predicate over the group's output row, so it must be
    // evaluated against the schema the shape produces (keys then aggregates).
    EXPECT_EQ(plan->GetSchema().GetColumn(0).Name().name, "k");
    EXPECT_EQ(plan->GetSchema()
                  .GetColumn(plan->GetSchema().ColumnCount() - 1)
                  .Name()
                  .name,
              "total");
  }
  // The rule still declines the shapes the engine cannot express: a
  // row-position requirement cannot survive an aggregation.
  cascades::Memo memo;
  const cascades::GroupId root = memo.Build({"leaf"});
  PhysicalProperties positioned;
  positioned.require_row_position = true;
  const std::vector<BestPlan> children{
      BestPlan{.plan = Leaf(), .estimated_rows = 100.0}};
  EXPECT_TRUE(RuleByName("aggregation")
                  .Apply(memo, root, AggregationLogical(root, {K()}, false),
                         children, positioned, RuleContext::Empty())
                  .empty());
  EXPECT_TRUE(DefaultImplementationRules().Contains("aggregation"));
}

TEST_F(AggregateShapeTest, ScalarStatsDistinguishEmptyAnalyzeFromEmptyInput) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  Table table(schema, 1);
  TableStatistics stats(schema);
  stats.Assign(0,
               {ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {},
                                          {}, {}, 0.0)},
               1, true);
  const auto empty = std::make_shared<FullScanPlan>(table, stats);
  stats.SetModificationCount(50);
  const auto grown = std::make_shared<FullScanPlan>(table, stats);
  const auto positive =
      BinaryExpressionExp(ColumnValueExp("n"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0)));

  for (const auto type : {AggregationType::kSum, AggregationType::kMin,
                          AggregationType::kMax, AggregationType::kCount}) {
    const std::vector<NamedExpression> targets{
        {"n", AggregateExpressionExp(type, K())}};
    const auto agg = std::make_shared<AggregationPlan>(grown, targets);
    const AggregationPlan empty_agg(empty, targets);

    EXPECT_FALSE(agg->GetStats().IsMeasured());
    EXPECT_TRUE(agg->GetStats().Column(0).Unmeasured());
    EXPECT_EQ(SelectionPlan(agg, positive).EmitRowCount(), 1U);
    EXPECT_TRUE(empty_agg.GetStats().IsMeasured());
    EXPECT_EQ(empty_agg.GetStats().Column(0).NullCount(),
              type == AggregationType::kCount ? 0U : 1U);
  }

  const AggregationPlan grouped(
      grown,
      AggregatePayload{.group_keys = {{"k", K()}},
                       .aggregates = {{"n", AggregateExpressionExp(
                                                AggregationType::kMax, K())}},
                       .estimated_groups = 5.0},
      AggregationStrategy::kHash);

  EXPECT_FALSE(grouped.GetStats().IsMeasured());
  EXPECT_TRUE(grouped.GetStats().Column(0).Unmeasured());
  EXPECT_TRUE(grouped.GetStats().Column(1).Unmeasured());

  for (const auto& count :
       {CountStar(),
        NamedExpression("n", AggregateExpressionExp(AggregationType::kCount,
                                                    ColumnValueExp("*")))}) {
    const auto agg = std::make_shared<AggregationPlan>(
        grown, std::vector<NamedExpression>{count});

    ASSERT_TRUE(agg->GetStats().IsMeasured());
    const auto& mcv = agg->GetStats().Column(0).MostCommonValues();
    ASSERT_EQ(mcv.size(), 1U);
    EXPECT_EQ(mcv.front().value, Value(50));
    EXPECT_EQ(SelectionPlan(agg, positive).EmitRowCount(), 1U);
  }
}

// One nullable INT64 column whose non-null values are 10, 11, ... with the
// given frequencies, analyzed exactly and then changed by `added` / `deleted`
// rows.
TableStatistics KeyStatsAfterDml(const Schema& schema,
                                 const std::vector<size_t>& counts,
                                 size_t nulls, uint64_t added,
                                 uint64_t deleted) {
  std::vector<ValueFrequency> mcv;
  size_t nn = 0;
  for (size_t i = 0; i < counts.size(); ++i) {
    mcv.push_back({Value(static_cast<int64_t>(10 + i)), counts[i], false});
    nn += counts[i];
  }
  const std::vector<ValueFrequency> low{mcv.front()};
  const std::vector<ValueFrequency> high{mcv.back()};
  const auto linf = static_cast<double>(std::ranges::max(counts));
  TableStatistics stats(schema);
  stats.Assign(nn + nulls, {ColumnStats::FromRawParts(
                               ValueType::kInt64, nn, nulls, counts.size(), {},
                               low, high, std::move(mcv), 0.0, 0.0, linf, 8.0,
                               0, /*norms_exact_upper=*/true, true)});
  stats.SetModificationCount(added + deleted);
  stats.SetDeletedModificationCount(deleted);
  return stats;
}

TEST_F(AggregateShapeTest, GroupedEstimatesUseLiveRowsAfterDml) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  Table table(schema, 1);
  const auto grouped = [&](const TableStatistics& stats, AggregationType type,
                           BinaryOperation op, int64_t bound) {
    return HashAggregatePlan(
        std::make_shared<FullScanPlan>(table, stats),
        AggregatePayload{
            .group_keys = {{"k", K()}},
            .aggregates = {{"n", AggregateExpressionExp(type, K())}},
            .having = BinaryExpressionExp(ColumnValueExp("n"), op,
                                          ConstantValueExp(Value(bound))),
            .estimated_groups = 10.0});
  };
  constexpr auto kLess = BinaryOperation::kLessThan;
  constexpr auto kGreater = BinaryOperation::kGreaterThan;

  // Ten keys, 4 -> 80 rows each.
  const auto grown =
      KeyStatsAfterDml(schema, std::vector<size_t>(10, 4), 0, 760, 0);
  // Ten keys, 200 -> 10 rows each.
  const auto shrunk =
      KeyStatsAfterDml(schema, std::vector<size_t>(10, 200), 0, 0, 1900);

  EXPECT_GE(
      grouped(grown, AggregationType::kCount, kGreater, 50).EmitRowCount(), 9U);
  EXPECT_LE(grouped(grown, AggregationType::kCount, kLess, 50).EmitRowCount(),
            1U);
  EXPECT_GE(grouped(grown, AggregationType::kSum, kGreater, 600).EmitRowCount(),
            9U);
  EXPECT_GE(grouped(shrunk, AggregationType::kSum, kLess, 1000).EmitRowCount(),
            9U);
  EXPECT_LE(
      grouped(shrunk, AggregationType::kSum, kGreater, 1000).EmitRowCount(),
      1U);
  EXPECT_GE(grouped(shrunk, AggregationType::kCount, kLess, 50).EmitRowCount(),
            9U);
}

TEST_F(AggregateShapeTest, GroupSizeSkewScalesWithLiveRows) {
  // k = 10 holds 110 of 200 rows; every other key and the NULL group hold 10.
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  Table table(schema, 1);
  std::vector<size_t> counts(9, 10);
  counts.front() = 110;
  const auto fraction_above = [&](uint64_t added, uint64_t deleted,
                                  double bound) {
    const HashAggregatePlan agg(
        std::make_shared<FullScanPlan>(
            table, KeyStatsAfterDml(schema, counts, 10, added, deleted)),
        AggregatePayload{.group_keys = {{"k", K()}},
                         .aggregates = {CountStar()},
                         .estimated_groups = 10.0});
    const ColumnStats& n = agg.GetStats().Column(1);
    return n.EstimateRange(Value(static_cast<int64_t>(bound)), false,
                           std::nullopt, false) /
           static_cast<double>(n.NonNullCount());
  };

  const double base = fraction_above(0, 0, 40);

  EXPECT_GT(base, 0.05);
  // Ten groups quantize the histogram, so allow one group of rounding.
  EXPECT_NEAR(fraction_above(3800, 0, 800), base, 0.11);
  EXPECT_NEAR(fraction_above(0, 100, 20), base, 0.11);
}

TEST_F(AggregateShapeTest, AggregateBoundsAndMeansStayInLiveRowUnits) {
  // 100 distinct keys, 20% NULL: 1000 analyzed rows and every DML direction.
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  Table table(schema, 1);
  const auto number = [](const ValueFrequency& vf) {
    return vf.value.type == ValueType::kDouble
               ? vf.value.value.double_value
               : static_cast<double>(vf.value.value.int_value);
  };
  for (const auto& [added, deleted] :
       std::vector<std::pair<uint64_t, uint64_t>>{
           {0, 0}, {19000, 0}, {0, 950}, {0, 999}, {0, 1000}, {500, 500}}) {
    SCOPED_TRACE("added=" + std::to_string(added) +
                 " deleted=" + std::to_string(deleted));
    const TableStatistics stats = KeyStatsAfterDml(
        schema, std::vector<size_t>(100, 8), 200, added, deleted);
    const auto live = static_cast<double>(stats.LiveRows());
    const auto scan = std::make_shared<FullScanPlan>(table, stats);
    const std::vector<NamedExpression> targets{
        {"n", AggregateExpressionExp(AggregationType::kCount, K())},
        {"s", AggregateExpressionExp(AggregationType::kSum, K())},
        {"a", AggregateExpressionExp(AggregationType::kAvg, K())},
        {"lo", AggregateExpressionExp(AggregationType::kMin, K())},
        {"hi", AggregateExpressionExp(AggregationType::kMax, K())},
        {"d", std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                    K(), /*distinct=*/true)}};

    const AggregationPlan scalar(scan, targets);
    const HashAggregatePlan grouped(scan,
                                    AggregatePayload{.group_keys = {{"k", K()}},
                                                     .aggregates = targets,
                                                     .estimated_groups = 5.0});

    const auto point = [&](size_t i) {
      const auto& mcv = scalar.GetStats().Column(i).MostCommonValues();
      return mcv.empty() ? -1.0 : number(mcv.front());
    };
    EXPECT_NEAR(point(0), live * 0.8, 0.5);
    EXPECT_NEAR(point(1), std::max(1.0, live * 0.8) * 59.5, 1.0);
    EXPECT_NEAR(point(2), 59.5, 0.01);
    EXPECT_LE(point(5), std::max(1.0, live * 0.8));
    EXPECT_LE(point(5), 100.0);
    for (size_t i = 0; i < targets.size(); ++i) {
      SCOPED_TRACE(targets[i].name);
      const ColumnStats& c = grouped.GetStats().Column(1 + i);
      ASSERT_TRUE(c.IsMeasured());
      ASSERT_FALSE(c.LowestValues().empty());
      ASSERT_FALSE(c.HighestValues().empty());
      const double lo = number(c.LowestValues().front());
      const double hi = number(c.HighestValues().back());
      EXPECT_TRUE(std::isfinite(lo) && std::isfinite(hi));
      EXPECT_LE(lo, hi);
    }
    // The expected group size sits inside the derived COUNT and SUM ranges.
    const double groups = std::min(5.0, live);
    const double mean = live * 0.8 / groups;
    const auto covers = [&](size_t i, double v) {
      const ColumnStats& c = grouped.GetStats().Column(i);
      EXPECT_LE(number(c.LowestValues().front()), std::ceil(v));
      EXPECT_GE(number(c.HighestValues().back()), std::floor(v));
    };
    covers(1, mean);
    covers(2, std::max(1.0, mean) * 59.5);
  }
}

TEST_F(AggregateShapeTest, TheGroupedEstimateIsTheDistinctKeyCount) {
  // A grouped node's row count is the number of groups, not the number of input
  // rows: the parent operators above it cost against the group count. A real
  // measured table is the honest way to check the estimate, so this builds one.
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, table,
      database_->CreateTable(
          setup, Schema("wide", {Column("k", ValueType::kInt64),
                                 Column("name", ValueType::kVarChar),
                                 Column("v", ValueType::kDouble)})));
  constexpr size_t kRows = 1000;
  constexpr size_t kDistinct = 7;
  for (size_t i = 0; i < kRows; ++i) {
    ASSERT_SUCCESS(
        table
            .Insert(setup.txn_, Row({Value(static_cast<int64_t>(i % kDistinct)),
                                     Value("row"), Value(1.0)}))
            .GetStatus());
  }
  ASSERT_SUCCESS(setup.txn_.PreCommit());
  {
    TransactionContext analyze = database_->BeginContext();
    SqlEngine engine(*database_);
    std::vector<Row> ignored;
    StatusOr<Executor> prepared = engine.Prepare(analyze, "ANALYZE");
    ASSERT_TRUE(prepared.HasValue());
    Row analyzed;
    ASSERT_TRUE(prepared.Value()->Next(&analyzed, nullptr));
    ASSERT_EQ(prepared.Value()->GetStatus(), Status::kSuccess);
    ASSERT_SUCCESS(analyze.PreCommit());
  }
  TransactionContext ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("wide"));
  ASSERT_EQ(stats->Rows(), kRows);
  const Plan wide = std::make_shared<FullScanPlan>(table, *stats);
  const std::vector<PlanAlternative> alternatives =
      ApplyAggregationRule(wide, {ColumnValueExp("wide.k")}, kRows);
  ASSERT_EQ(alternatives.size(), 1U) << ShapeList(alternatives);
  // kDistinct distinct keys over kRows rows: the grouped output is one row per
  // distinct key, not one row per input row.
  EXPECT_EQ(alternatives[0].plan->EmitRowCount(), kDistinct)
      << alternatives[0].plan->ToString();
  EXPECT_EQ(alternatives[0].estimated_rows, static_cast<double>(kDistinct));
  EXPECT_EQ(ctx.GetStats("wide").Value()->Rows(), kRows);
}

TEST_F(AggregateShapeTest, EveryAlternativeIsExactlyOneStrategy) {
  // The rule offers the shapes as separate alternatives, never as one plan that
  // is two shapes at once: each alternative's dynamic type, its Strategy() and
  // the name the memo reports have to agree, or a consumer (EXPLAIN, the cost
  // model, the factory) could not tell which algorithm it is looking at.
  // Both plan types are final, so a cross cast is a compile error rather than
  // a silent second algorithm.
  for (const Plan& child : {Leaf(), OrderedLeaf()}) {
    const std::vector<PlanAlternative> alternatives =
        ApplyAggregationRule(child, {K()});
    ASSERT_GE(alternatives.size(), 1U) << ShapeList(alternatives);
    std::vector<std::string> names;
    names.reserve(alternatives.size());
    for (const PlanAlternative& alternative : alternatives) {
      const auto plan =
          std::dynamic_pointer_cast<AggregationPlan>(alternative.plan);
      ASSERT_NE(plan, nullptr) << alternative.plan->ToString();
      const std::string name = plan->StrategyName();
      names.push_back(name);
      const std::string description = plan->ToString();
      EXPECT_EQ(description.substr(0, description.find(':')), name);
      EXPECT_TRUE(description.starts_with(name)) << description;
      if (name == "HashAggregate") {
        EXPECT_NE(
            std::dynamic_pointer_cast<HashAggregatePlan>(alternative.plan),
            nullptr);
        EXPECT_EQ(plan->Strategy(), AggregationStrategy::kHash);
        EXPECT_EQ(
            std::dynamic_pointer_cast<StreamAggregatePlan>(alternative.plan),
            nullptr);
      } else if (name == "StreamAggregate") {
        EXPECT_NE(
            std::dynamic_pointer_cast<StreamAggregatePlan>(alternative.plan),
            nullptr);
        EXPECT_EQ(plan->Strategy(), AggregationStrategy::kStream);
        EXPECT_EQ(
            std::dynamic_pointer_cast<HashAggregatePlan>(alternative.plan),
            nullptr);
      } else {
        FAIL() << "unexpected aggregation shape " << name;
      }
      EXPECT_EQ(plan->GroupKeys().size(), 1U) << name;
      EXPECT_EQ(plan->Aggregates().size(), 2U) << name;
      EXPECT_EQ(alternative.estimated_rows, plan->EmitRowCount()) << name;
    }
    EXPECT_EQ(names[0], "HashAggregate") << ShapeList(alternatives);
    // No duplicates: the same shape offered twice is a cost tie that would let
    // the search pick an arbitrary one.
    std::vector<std::string> unique(names);
    std::sort(unique.begin(), unique.end());
    EXPECT_EQ(std::adjacent_find(unique.begin(), unique.end()), unique.end())
        << ShapeList(alternatives);
  }
}

TEST_F(AggregateShapeTest,
       TheStrategyChoiceFollowsTheGroupTableMemoryContract) {
  // HashAggregate prices its memory contract via EstimateMemorySpillCost: while
  // estimated groups stay inside AggregateGroupCapacity() it pays no spill, and
  // once they outgrow it partitioned hash aggregation prices its spill I/O.
  // When output order is required over an unordered input, the Sort enforcer
  // adds the downstream sort separately.
  const size_t kCapacity = AggregateGroupCapacity();
  struct RestoreBudget {
    size_t saved = QueryMemoryBudget::Global().Limit();
    ~RestoreBudget() { QueryMemoryBudget::Global().ResetForTest(saved); }
  } restore_budget;
  QueryMemoryBudget::Global().ResetForTest(kAggregateDefaultMemoryBudgetBytes);
  RuleContext single_thread_ctx = RuleContext::Empty();
  single_thread_ctx.effective_dop = 1;
  const std::vector<PlanAlternative> narrow = ApplyAggregationRule(
      WideLeaf(1000), {K()}, 1000.0, /*having=*/false, single_thread_ctx);
  ASSERT_EQ(narrow.size(), 1U) << ShapeList(narrow);
  const std::vector<PlanAlternative> wide =
      ApplyAggregationRule(WideLeaf(20000000), {K()}, 20000000.0,
                           /*having=*/false, single_thread_ctx);
  ASSERT_EQ(wide.size(), 1U) << ShapeList(wide);

  EXPECT_LT(narrow[0].plan->EmitRowCount(), kCapacity);
  EXPECT_DOUBLE_EQ(narrow[0].local_cost, 1000.0)
      << "a group table inside the budget costs one pass over the input";
  EXPECT_GT(wide[0].plan->EmitRowCount(), kCapacity);
  EXPECT_GT(wide[0].local_cost, 20000000.0)
      << "an oversized group table must not be priced as one pass";

  cascades::MemoryBudget budget;
  budget.max_memory_bytes =
      static_cast<double>(kAggregateDefaultMemoryBudgetBytes);
  budget.row_size_bytes = static_cast<double>(kAggregateEstimatedRowBytes);
  EXPECT_DOUBLE_EQ(cascades::EstimateMemorySpillCost(
                       cascades::OperatorCostKind::kSort, 1000.0, budget),
                   0.0);
  const double wide_hash_spill = cascades::EstimateMemorySpillCost(
      cascades::OperatorCostKind::kSort, 20000000.0, budget);
  EXPECT_GT(wide_hash_spill, 0.0);
  EXPECT_DOUBLE_EQ(wide[0].local_cost, 20000000.0 + wide_hash_spill);
  EXPECT_EQ(AggregateGroupCapacity(),
            kAggregateDefaultMemoryBudgetBytes / kAggregateEstimatedRowBytes);
}

// --------------------------------------------------- factory wiring (V4)
// -------

TEST_F(AggregateShapeTest, EachShapeEmitsItsOwnOperator) {
  std::vector<Row> rows;
  rows.reserve(32);
  for (int64_t i = 0; i < 32; ++i) {
    rows.emplace_back(
        Row({Value(i % 4), Value("row"), Value(static_cast<double>(i))}));
  }
  std::vector<Row> sorted_rows = rows;
  std::ranges::stable_sort(sorted_rows, [](const Row& a, const Row& b) {
    return a[0].value.int_value < b[0].value.int_value;
  });
  TransactionContext ctx = database_->BeginContext();
  AggregateMemoryPolicy memory;
  memory.memory_budget_bytes = 8 * kAggregateEstimatedRowBytes;

  AggregatePayload budgeted = GroupedPayload();
  budgeted.memory = memory;
  const auto hash_plan =
      std::make_shared<HashAggregatePlan>(LeafWith(rows), budgeted);
  const auto stream_plan =
      std::make_shared<StreamAggregatePlan>(LeafWith(sorted_rows), budgeted);

  EXPECT_EQ(hash_plan->Strategy(), AggregationStrategy::kHash);
  EXPECT_EQ(hash_plan->Memory().memory_budget_bytes,
            memory.memory_budget_bytes);
  EXPECT_EQ(hash_plan->RowCapacity(), 8U);
  EXPECT_EQ(stream_plan->Strategy(), AggregationStrategy::kStream);
  EXPECT_TRUE(stream_plan->RequiresOrderedInput());
  EXPECT_EQ(stream_plan->RowCapacity(), 1U);

  std::ostringstream dump;
  hash_plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("HashAggregate"), std::string::npos) << dump.str();
  EXPECT_NE(dump.str().find("budget="), std::string::npos) << dump.str();
  stream_plan->Dump(dump, 0);
  EXPECT_NE(dump.str().find("StreamAggregate"), std::string::npos)
      << dump.str();

  const auto drain = [](const Executor& exec) {
    std::vector<Row> out;
    Row row;
    while (exec->Next(&row, nullptr)) {
      out.push_back(row);
      row = Row();
    }
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    return out;
  };
  const Executor hash = hash_plan->EmitExecutor(ctx);
  const Executor stream = stream_plan->EmitExecutor(ctx);
  ASSERT_NE(hash, nullptr);
  ASSERT_NE(stream, nullptr);

  std::vector<Row> hash_out = drain(hash);
  const std::vector<Row> stream_out = drain(stream);
  std::ranges::sort(hash_out, [](const Row& a, const Row& b) {
    return a[0].value.int_value < b[0].value.int_value;
  });
  ASSERT_EQ(hash_out.size(), 4U);
  EXPECT_EQ(stream_out, hash_out);
  for (int64_t k = 0; k < 4; ++k) {
    EXPECT_EQ(hash_out[static_cast<size_t>(k)][0], Value(k));
    EXPECT_EQ(hash_out[static_cast<size_t>(k)][1], Value(int64_t{8}));
    EXPECT_EQ(hash_out[static_cast<size_t>(k)][2],
              Value(static_cast<double>((8 * k) + 112)));
  }
}

TEST_F(AggregateShapeTest, EachShapeEmitsItsOwnStrategySettings) {
  constexpr size_t kTestAggRows = 32768;
  constexpr size_t kManyRows = 4 * kTestAggRows;
  class ManyRowLeafPlan final : public ValuesPlan {
   public:
    ManyRowLeafPlan()
        : ValuesPlan(LeafSchema(), [] {
            std::vector<Row> rows;
            rows.reserve(kManyRows);
            for (int64_t i = 0; std::cmp_less(i, kManyRows); ++i) {
              rows.emplace_back(Row({Value(i), Value("row"), Value(1.0)}));
            }
            return rows;
          }()) {}
    [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
    [[nodiscard]] const TableStatistics& GetStats() const override {
      return Stats();
    }
    [[nodiscard]] const Schema& GetSchema() const override {
      return LeafSchema();
    }
    [[nodiscard]] size_t AccessRowCount() const override { return kManyRows; }
    [[nodiscard]] size_t EmitRowCount() const override { return kManyRows; }
    void Dump(std::ostream& out, int indent) const override {
      out << Indent(static_cast<size_t>(indent)) << "ManyRowLeaf\n";
    }
    [[nodiscard]] std::string ToString() const override {
      return "ManyRowLeaf";
    }
  };
  TransactionContext ctx = database_->BeginContext();
  AggregateMemoryPolicy memory;
  memory.memory_budget_bytes = 8 * kAggregateEstimatedRowBytes;
  AggregatePayload budgeted = GroupedPayload();
  budgeted.memory = memory;

  const auto hash_plan = std::make_shared<HashAggregatePlan>(
      std::make_shared<ManyRowLeafPlan>(), budgeted);
  EXPECT_EQ(hash_plan->RowCapacity(), 8U);
  EXPECT_FALSE(hash_plan->IsOrderedBy({K()}, {true}));
  const Executor hash_executor = hash_plan->EmitExecutor(ctx);
  ASSERT_NE(hash_executor, nullptr);
  EXPECT_EQ(hash_executor->GetStatus(), Status::kSuccess);

  const auto stream_plan = std::make_shared<StreamAggregatePlan>(
      std::make_shared<ManyRowLeafPlan>(), budgeted);
  EXPECT_TRUE(stream_plan->RequiresOrderedInput());
  EXPECT_EQ(stream_plan->RowCapacity(), 1U);
  EXPECT_TRUE(stream_plan->IsOrderedBy({K()}, {true}));
  const Executor stream_executor = stream_plan->EmitExecutor(ctx);
  ASSERT_NE(stream_executor, nullptr);
  EXPECT_EQ(stream_executor->GetStatus(), Status::kSuccess);

  std::vector<Row> rows;
  rows.reserve(8);
  for (int64_t i = 0; i < 8; ++i) {
    rows.emplace_back(Row({Value(i % 4), Value("row"), Value(1.0)}));
  }
  AggregatePayload keyed = budgeted;
  keyed.memory = AggregateMemoryPolicy{};
  const Executor hash =
      std::make_shared<HashAggregatePlan>(LeafWith(rows), keyed)
          ->EmitExecutor(ctx);
  std::vector<Row> hash_rows;
  Row row;
  while (hash->Next(&row, nullptr)) {
    hash_rows.push_back(row);
    row = Row();
  }
  EXPECT_EQ(hash->GetStatus(), Status::kSuccess);
  std::ranges::sort(hash_rows, [](const Row& a, const Row& b) {
    return a[0].value.int_value < b[0].value.int_value;
  });
  ASSERT_EQ(hash_rows.size(), 4U);
  for (int64_t k = 0; k < 4; ++k) {
    EXPECT_EQ(hash_rows[static_cast<size_t>(k)],
              Row({Value(k), Value(int64_t{2}), Value(2.0)}));
  }
}

TEST_F(AggregateShapeTest, AKeylessShapeKeepsTheHistoricalScalarOperators) {
  TransactionContext ctx = database_->BeginContext();
  std::vector<Row> rows;
  rows.reserve(8);
  for (int64_t i = 0; i < 8; ++i) {
    rows.emplace_back(Row({Value(i), Value("row"), Value(1.0)}));
  }
  const auto payload = AggregatePayload{.aggregates = {CountStar(), SumV()}};
  for (const Plan& plan :
       {std::static_pointer_cast<PlanBase>(
            std::make_shared<HashAggregatePlan>(LeafWith(rows), payload)),
        std::static_pointer_cast<PlanBase>(
            std::make_shared<StreamAggregatePlan>(LeafWith(rows), payload))}) {
    const Executor executor = plan->EmitExecutor(ctx);
    ASSERT_NE(executor, nullptr) << plan->ToString();
    Row row;
    ASSERT_TRUE(executor->Next(&row, nullptr)) << plan->ToString();
    EXPECT_EQ(row[0], Value(int64_t{8})) << plan->ToString();
    EXPECT_EQ(row[1], Value(8.0)) << plan->ToString();
    EXPECT_FALSE(executor->Next(&row, nullptr)) << plan->ToString();
    EXPECT_EQ(executor->GetStatus(), Status::kSuccess) << plan->ToString();
  }
  class ManyRowLeafPlan final : public ValuesPlan {
   public:
    ManyRowLeafPlan()
        : ValuesPlan(LeafSchema(), [] {
            std::vector<Row> rows;
            constexpr size_t kTestAggRows = 32768;
            rows.reserve(kTestAggRows);
            for (int64_t i = 0; std::cmp_less(i, kTestAggRows); ++i) {
              rows.emplace_back(Row({Value(i), Value("row"), Value(1.0)}));
            }
            return rows;
          }()) {}
    [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
    [[nodiscard]] const TableStatistics& GetStats() const override {
      return Stats();
    }
    [[nodiscard]] const Schema& GetSchema() const override {
      return LeafSchema();
    }
    [[nodiscard]] size_t AccessRowCount() const override { return 32768; }
    [[nodiscard]] size_t EmitRowCount() const override { return 32768; }
    void Dump(std::ostream& out, int indent) const override {
      out << Indent(static_cast<size_t>(indent)) << "ManyRowLeaf\n";
    }
    [[nodiscard]] std::string ToString() const override {
      return "ManyRowLeaf";
    }
  };
  for (const Plan& plan :
       {std::static_pointer_cast<PlanBase>(std::make_shared<HashAggregatePlan>(
            std::make_shared<ManyRowLeafPlan>(), payload)),
        std::static_pointer_cast<PlanBase>(
            std::make_shared<StreamAggregatePlan>(
                std::make_shared<ManyRowLeafPlan>(), payload))}) {
    const Executor executor = plan->EmitExecutor(ctx);
    ASSERT_NE(executor, nullptr) << plan->ToString();
    Row row;
    ASSERT_TRUE(executor->Next(&row, nullptr)) << plan->ToString();
    EXPECT_EQ(row[0], Value(static_cast<int64_t>(32768))) << plan->ToString();
    EXPECT_EQ(row[1], Value(static_cast<double>(32768))) << plan->ToString();
    EXPECT_FALSE(executor->Next(&row, nullptr)) << plan->ToString();
    EXPECT_EQ(executor->GetStatus(), Status::kSuccess) << plan->ToString();
  }
}

TEST_F(AggregateShapeTest, OrderedGroupBySqlUsesSortEnforcerAndPreservesOrder) {
  TransactionContext setup = database_->BeginContext();
  SqlEngine engine(*database_);
  const auto run = [&](TransactionContext& ctx, const std::string& sql) {
    std::vector<Row> out;
    StatusOr<Executor> exec = engine.Prepare(ctx, sql);
    EXPECT_TRUE(exec.HasValue()) << engine.LastError();
    if (!exec.HasValue()) {
      return out;
    }
    Row row;
    while (exec.Value()->Next(&row, nullptr)) {
      out.push_back(row);
      row = Row();
    }
    EXPECT_EQ(exec.Value()->GetStatus(), Status::kSuccess);
    return out;
  };
  (void)run(setup, "CREATE TABLE grp_ord (k INT64, v INT64);");
  (void)run(setup,
            "INSERT INTO grp_ord VALUES (3, 10), (NULL, 5), (1, 2), "
            "(3, 20), (2, 7), (NULL, 4), (1, 8);");
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext ctx = database_->BeginReadOnlyContext();
  const std::vector<Row> asc =
      run(ctx,
          "SELECT k, COUNT(*), SUM(v) FROM grp_ord GROUP BY k ORDER BY k ASC;");
  const std::vector<Row> asc_nulls_last =
      run(ctx,
          "SELECT k, COUNT(*), SUM(v) FROM grp_ord GROUP BY k "
          "ORDER BY k ASC NULLS LAST;");
  const std::vector<Row> desc = run(
      ctx,
      "SELECT k, COUNT(*), SUM(v) FROM grp_ord GROUP BY k ORDER BY k DESC;");

  ASSERT_EQ(asc.size(), 4U);
  EXPECT_EQ(asc[0], Row({Value(), Value(int64_t{2}), Value(int64_t{9})}));
  EXPECT_EQ(asc[1],
            Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{10})}));
  EXPECT_EQ(asc[2],
            Row({Value(int64_t{2}), Value(int64_t{1}), Value(int64_t{7})}));
  EXPECT_EQ(asc[3],
            Row({Value(int64_t{3}), Value(int64_t{2}), Value(int64_t{30})}));
  ASSERT_EQ(asc_nulls_last.size(), 4U);
  EXPECT_EQ(asc_nulls_last[0], asc[1]);
  EXPECT_EQ(asc_nulls_last[1], asc[2]);
  EXPECT_EQ(asc_nulls_last[2], asc[3]);
  EXPECT_EQ(asc_nulls_last[3], asc[0]);
  ASSERT_EQ(desc.size(), 4U);
  EXPECT_EQ(desc[0], asc[3]);
  EXPECT_EQ(desc[1], asc[2]);
  EXPECT_EQ(desc[2], asc[1]);
  EXPECT_EQ(desc[3], asc[0]);
  ASSERT_SUCCESS(ctx.PreCommit());
}

// #1014: TopNPlan::EmitRowCount must agree with TopNExecutor on an empty
// bound. The executor returns before any tie logic for limit==0, so WITH
// TIES cannot lift an empty bound -- the old `limit_ == 0 && !with_ties_`
// early-return let the estimate report the full input row count.
TEST(TopNEmitRowCountTest, ZeroLimitWithTiesEstimatesZero) {
  const Plan input =
      LeafWith(std::vector<Row>(10, Row({Value(), Value(), Value()})));
  const Expression key = ColumnValueExp(ColumnName("k"));
  const std::vector<TopNKey> keys{{key, true, std::nullopt}};
  EXPECT_EQ(TopNPlan(input, keys, /*limit=*/0, /*offset=*/0,
                     /*with_ties=*/true)
                .EmitRowCount(),
            0U);
  EXPECT_EQ(TopNPlan(input, keys, 0, 0, false).EmitRowCount(), 0U);
  // Controls: a non-empty WITH TIES bound still estimates the remainder
  // (ties can extend to every input row), and the plain bound stays
  // min(remaining, limit).
  EXPECT_EQ(TopNPlan(input, keys, 3, 0, true).EmitRowCount(), 10U);
  EXPECT_EQ(TopNPlan(input, keys, 3, 0, false).EmitRowCount(), 3U);
  EXPECT_EQ(TopNPlan(input, keys, 0, 4, true).EmitRowCount(), 0U);
}

TEST(TopNEmitRowCountTest, PriorOffsetIsAlreadySkippedByChild) {
  const Plan input =
      LeafWith(std::vector<Row>(15, Row({Value(), Value(), Value()})));
  const Expression key = ColumnValueExp(ColumnName("k"));
  const std::vector<TopNKey> keys{{key, true, std::nullopt}};

  // Halo TopN: inner TopN already skipped prior_offset=5 rows, so `input` has
  // halo_count=15 rows and only this node's own offset=5 applies to `input`.
  const TopNPlan halo_topn(input, keys, /*limit=*/10, /*offset=*/5,
                           /*with_ties=*/false, /*prior_offset=*/5);

  EXPECT_EQ(halo_topn.EmitRowCount(), 10U);
  EXPECT_TRUE(halo_topn.EnforcesLimit(10, 10));
  EXPECT_EQ(TopNPlan(input, keys, 10, 5, /*with_ties=*/true, /*prior_offset=*/5)
                .EmitRowCount(),
            10U);
  EXPECT_EQ(TopNPlan(input, keys, 5, 15, /*with_ties=*/false,
                     /*prior_offset=*/5)
                .EmitRowCount(),
            0U);
}

// T2668: keys carry NULLS placement into the order contract that
// IsOrderedBy compares, so the render must not hide it.  Explicit
// spellings print the clause; unspecified keys keep the historical
// rendering (default semantics unchanged).
TEST_F(AggregateShapeTest, SortAndTopNRenderExplicitNullsPlacement) {
  const Plan sorted = std::make_shared<SortPlan>(
      Leaf(),
      std::vector<SortKey>{
          SortKey{.expression = Name(),
                  .ascending = true,
                  .nulls_first = std::nullopt},
          SortKey{.expression = K(), .ascending = false, .nulls_first = true}});
  const std::string sort_text = sorted->ToString();
  EXPECT_NE(sort_text.find("NULLS FIRST"), std::string::npos) << sort_text;
  EXPECT_EQ(sort_text.find("name ASC NULLS"), std::string::npos) << sort_text;

  const Plan plain = std::make_shared<SortPlan>(
      Leaf(), std::vector<SortKey>{
                  SortKey{.expression = Name(), .nulls_first = std::nullopt}});
  EXPECT_EQ(plain->ToString().find("NULLS"), std::string::npos);

  const Plan topn = std::make_shared<TopNPlan>(
      Leaf(),
      std::vector<TopNKey>{TopNKey{
          .expression = Name(), .ascending = true, .nulls_first = false}},
      3, 0);
  const std::string topn_text = topn->ToString();
  EXPECT_NE(topn_text.find("NULLS LAST"), std::string::npos) << topn_text;
}

// T2406: PlanBase::DumpChild bounds the render recursion so EXPLAIN over
// a pathologically deep tree truncates instead of overflowing the stack.
TEST_F(AggregateShapeTest, PlanDumpTruncatesDeepChildren) {
  Plan deep = Leaf();
  for (int i = 0; i < 600; ++i) {
    deep = std::make_shared<LimitPlan>(std::move(deep), 10, 0);
  }
  std::ostringstream dump;
  dump << deep;
  const std::string text = dump.str();
  EXPECT_NE(text.find("(truncated at depth 512)"), std::string::npos);
  size_t limit_lines = 0;
  for (size_t pos = text.find("Limit: 10 offset 0"); pos != std::string::npos;
       pos = text.find("Limit: 10 offset 0", pos + 1)) {
    ++limit_lines;
  }
  EXPECT_EQ(
      limit_lines,
      256U)  // one per two indentation units up to kMaxPlanDumpDepth (512)
      << "exactly the levels up to the cap render";
  EXPECT_EQ(text.find("Leaf"), std::string::npos) << "deep child truncated";

  std::ostringstream shallow;
  Plan top = std::make_shared<LimitPlan>(Leaf(), 10, 0);
  shallow << top;
  EXPECT_EQ(shallow.str().find("truncated"), std::string::npos);
  EXPECT_NE(shallow.str().find("Leaf"), std::string::npos);
}

TEST_F(AggregateShapeTest, ValuePickingAggregatesPreserveChildCollation) {
  Column name("name", ValueType::kVarChar);
  name.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  name.SetNotNull(true);
  const auto leaf =
      std::make_shared<ValuesPlan>(Schema("", {name}), std::vector<Row>{});
  const auto nullable = FunctionCallExp(
      "coalesce",
      {CastExpressionExp(ConstantValueExp(Value()), "VARCHAR"), Name()});

  for (const auto type : {AggregationType::kMin, AggregationType::kMax,
                          AggregationType::kAnyValue}) {
    const AggregationPlan agg(
        leaf,
        std::vector<NamedExpression>{
            {"plain", AggregateExpressionExp(type, Name())},
            {"explicit", AggregateExpressionExp(type, CiName())},
            {"nullable", AggregateExpressionExp(type, nullable)}},
        AggregationStrategy::kHash);

    const Schema& schema = agg.GetSchema();
    EXPECT_FALSE(schema.GetColumn(0).IsNotNull());
    EXPECT_EQ(CollationOf(schema.GetColumn(0).GetCollation()),
              Collation::kBinary);
    EXPECT_EQ(CollationOf(schema.GetColumn(1).GetCollation()),
              Collation::kCaseInsensitive);
    EXPECT_EQ(CollationOf(schema.GetColumn(2).GetCollation()),
              Collation::kBinary);
  }
}

TEST_F(AggregateShapeTest, SumPreservesUnsignedAndPartialAggSchemaTypes) {
  Column ucol("u", ValueType::kInt64);
  ucol.SetUnsigned(true);
  const Schema sc(
      "t", {Column("i", ValueType::kInt64), ucol,
            Column("d", ValueType::kDouble), Column("n", ValueType::kNumeric)});
  const auto leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});

  auto make_agg = [](AggregationType at, Expression child, PartialAggMode mode,
                     const std::string& elem = "") {
    auto a = std::make_shared<AggregateExpression>(at, std::move(child), false);
    a->SetPartialMode(mode);
    a->SetArrayElementSqlType(elem);
    return a;
  };
  const std::vector<NamedExpression> aggs{
      {"su_col", make_agg(AggregationType::kSum, ColumnValueExp("u"),
                          PartialAggMode::kNone)},
      {"su_cast",
       make_agg(AggregationType::kSum,
                std::make_shared<CastExpression>(ColumnValueExp("i"), "UINT64"),
                PartialAggMode::kNone)},
      {"su_elem", make_agg(AggregationType::kSum, ColumnValueExp("i"),
                           PartialAggMode::kNone, "UINT64")},
      {"si_plain", make_agg(AggregationType::kSum, ColumnValueExp("i"),
                            PartialAggMode::kNone)},
      {"pi", make_agg(AggregationType::kSum, ColumnValueExp("i"),
                      PartialAggMode::kPartial, "INT64")},
      {"pu", make_agg(AggregationType::kSum, ColumnValueExp("u"),
                      PartialAggMode::kPartial, "UINT64")},
      {"pd", make_agg(AggregationType::kSum, ColumnValueExp("d"),
                      PartialAggMode::kPartial, "FLOAT64")},
      {"fi", make_agg(AggregationType::kSum, ColumnValueExp("pi"),
                      PartialAggMode::kFinal, "INT64")},
      {"fu", make_agg(AggregationType::kSum, ColumnValueExp("pu"),
                      PartialAggMode::kFinal, "UINT64")},
      {"fd", make_agg(AggregationType::kSum, ColumnValueExp("pd"),
                      PartialAggMode::kFinal, "FLOAT64")},
      {"fa", make_agg(AggregationType::kAvg, ColumnValueExp("pi"),
                      PartialAggMode::kFinal, "INT64")},
      {"fn", make_agg(AggregationType::kAvg, ColumnValueExp("n"),
                      PartialAggMode::kFinal, "NUMERIC")},
      {"ci", make_agg(AggregationType::kSum, ColumnValueExp("pi"),
                      PartialAggMode::kCombine, "INT64")},
      {"cn", make_agg(AggregationType::kAvg, ColumnValueExp("n"),
                      PartialAggMode::kCombine, "NUMERIC")},
      {"fbn_sum", make_agg(AggregationType::kSum, ColumnValueExp("n"),
                           PartialAggMode::kFinal, "BIGNUMERIC")},
      {"fbn_avg", make_agg(AggregationType::kAvg, ColumnValueExp("n"),
                           PartialAggMode::kFinal, "BIGNUMERIC")},
  };
  const HashAggregatePlan plan(leaf, aggs);
  const Schema& out = plan.GetSchema();

  EXPECT_EQ(out.GetColumn(0).Type(), ValueType::kInt64);
  EXPECT_TRUE(out.GetColumn(0).IsUnsigned());
  EXPECT_EQ(out.GetColumn(1).Type(), ValueType::kInt64);
  EXPECT_TRUE(out.GetColumn(1).IsUnsigned());
  EXPECT_EQ(out.GetColumn(2).Type(), ValueType::kInt64);
  EXPECT_TRUE(out.GetColumn(2).IsUnsigned());
  EXPECT_EQ(out.GetColumn(3).Type(), ValueType::kInt64);
  EXPECT_FALSE(out.GetColumn(3).IsUnsigned());
  EXPECT_EQ(out.GetColumn(4).Type(), ValueType::kBytes);
  EXPECT_EQ(out.GetColumn(5).Type(), ValueType::kBytes);
  EXPECT_EQ(out.GetColumn(6).Type(), ValueType::kBytes);
  EXPECT_EQ(out.GetColumn(7).Type(), ValueType::kInt64);
  EXPECT_FALSE(out.GetColumn(7).IsUnsigned());
  EXPECT_EQ(out.GetColumn(8).Type(), ValueType::kInt64);
  EXPECT_TRUE(out.GetColumn(8).IsUnsigned());
  EXPECT_EQ(out.GetColumn(9).Type(), ValueType::kDouble);
  EXPECT_EQ(out.GetColumn(10).Type(), ValueType::kDouble);
  EXPECT_EQ(out.GetColumn(11).Type(), ValueType::kNumeric);
  EXPECT_EQ(out.GetColumn(12).Type(), ValueType::kBytes);
  EXPECT_EQ(out.GetColumn(13).Type(), ValueType::kBytes);
  EXPECT_EQ(out.GetColumn(14).Type(), ValueType::kNumeric);
  EXPECT_EQ(out.GetColumn(15).Type(), ValueType::kNumeric);
}

TEST_F(AggregateShapeTest, EagerAggStarJoinSumAvgExactnessAndOocSpill) {
  TransactionContext setup = database_->BeginContext();
  SqlEngine engine(*database_);
  auto run = [&](TransactionContext& ctx, const std::string& sql) {
    std::vector<Row> out;
    StatusOr<Executor> exec = engine.Prepare(ctx, sql);
    EXPECT_TRUE(exec.HasValue()) << sql << " -> " << engine.LastError();
    if (!exec.HasValue()) return out;
    Row row;
    while (exec.Value()->Next(&row, nullptr)) {
      out.push_back(row);
      row = Row();
    }
    EXPECT_EQ(exec.Value()->GetStatus(), Status::kSuccess) << sql;
    return out;
  };
  (void)run(setup,
            "CREATE TABLE ea_dim (id INT64 PRIMARY KEY, cat INT64 NOT NULL);");
  (void)run(setup,
            "CREATE TABLE ea_fact (dim_id INT64 NOT NULL, xi INT64, "
            "xd FLOAT64);");
  for (int64_t d = 0; d < 10; ++d) {
    (void)run(setup, "INSERT INTO ea_dim VALUES (" + std::to_string(d) + ", " +
                         std::to_string(d % 3) + ");");
  }
  // 3,000 fact rows across 10 dim PKs (300x reduction) with ExactF64Sum
  // cancellation (1e16 + 1.0 - 1e16 = 1.0) and NULL values.
  {
    ASSIGN_OR_ASSERT_FAIL(Table, ft, database_->GetTable(setup, "ea_fact"));
    for (int64_t i = 0; i < 3000; ++i) {
      const int64_t dim_id = i % 10;
      const int64_t rep = i / 10;
      Value xi = (rep == 0) ? Value() : Value(rep);
      Value xd;
      if (rep == 0) {
        xd = Value(1e16);
      } else if (rep == 1) {
        xd = Value(1.0);
      } else if (rep == 2) {
        xd = Value(-1e16);
      } else if (rep == 3) {
        xd = Value();
      } else {
        xd = Value(0.0);
      }
      ASSERT_SUCCESS(
          ft.Insert(setup.txn_, Row({Value(dim_id), xi, xd})).GetStatus());
    }
  }
  (void)run(setup, "ANALYZE TABLE ea_dim;");
  (void)run(setup, "ANALYZE TABLE ea_fact;");
  ASSERT_SUCCESS(setup.PreCommit());

  const std::string sql =
      "SELECT d.cat, SUM(f.xi), AVG(f.xi), SUM(f.xd), AVG(f.xd), COUNT(*) "
      "FROM ea_fact f JOIN ea_dim d ON f.dim_id = d.id "
      "GROUP BY d.cat ORDER BY d.cat;";

  TransactionContext ro = database_->BeginReadOnlyContext();
  std::string explain;
  for (const Row& r : run(ro, "EXPLAIN " + sql)) {
    explain += r[0].AsString() + "\n";
  }
  EXPECT_NE(explain.find("PARTIAL"), std::string::npos) << explain;
  EXPECT_NE(explain.find("FINAL"), std::string::npos) << explain;

  const auto mem_rows = run(ro, sql);
  std::vector<Row> spill_rows;
  {
    struct AlwaysSpillGuard {
      bool prev{ProcessMemoryBudget::Global().AlwaysSpillEnabled()};
      AlwaysSpillGuard() {
        ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
      }
      ~AlwaysSpillGuard() {
        ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev);
      }
    } spill_guard;
    spill_rows = run(ro, sql);
  }
  ASSERT_EQ(mem_rows.size(), 3U);
  ASSERT_EQ(spill_rows.size(), 3U);
  // cat 0 has 4 dims (0,3,6,9), cat 1 has 3 dims (1,4,7), cat 2 has 3 dims.
  // Per dim: 299 non-null xi summing 1..299 = 44850; 299 non-null xd summing 1.
  const std::array<int64_t, 3> dims_per_cat = {4, 3, 3};
  for (size_t c = 0; c < 3; ++c) {
    const int64_t dc = dims_per_cat[c];
    for (const auto& rows : {mem_rows, spill_rows}) {
      EXPECT_EQ(rows[c][0], Value(static_cast<int64_t>(c)));
      EXPECT_EQ(rows[c][1], Value(dc * 44850));
      EXPECT_DOUBLE_EQ(rows[c][2].AsDouble(), 150.0);
      EXPECT_DOUBLE_EQ(rows[c][3].AsDouble(), static_cast<double>(dc));
      EXPECT_DOUBLE_EQ(rows[c][4].AsDouble(), 1.0 / 299.0);
      EXPECT_EQ(rows[c][5], Value(dc * 300));
    }
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST_F(AggregateShapeTest, EagerAggTwoSidedSqlParityOverflowNullsAndSpill) {
  TransactionContext setup = database_->BeginContext();
  SqlEngine engine(*database_);
  auto run_status = [&](TransactionContext& ctx, const std::string& sql,
                        std::vector<Row>* out) -> Status {
    StatusOr<Executor> exec = engine.Prepare(ctx, sql);
    if (!exec.HasValue()) return exec.GetStatus();
    Row row;
    while (exec.Value()->Next(&row, nullptr)) {
      out->push_back(row);
      row = Row();
    }
    return exec.Value()->GetStatus();
  };
  auto run = [&](TransactionContext& ctx, const std::string& sql) {
    std::vector<Row> out;
    const Status st = run_status(ctx, sql, &out);
    EXPECT_EQ(st, Status::kSuccess) << sql << " -> " << engine.LastError();
    return out;
  };
  auto explain_of = [&](TransactionContext& ctx, const std::string& sql) {
    std::string text;
    for (const Row& r : run(ctx, "EXPLAIN " + sql)) {
      text += r[0].AsString() + "\n";
    }
    return text;
  };

  (void)run(setup,
            "CREATE TABLE ea2_x (g INT64, k INT64, vi INT64, vd FLOAT64);");
  (void)run(setup,
            "CREATE TABLE ea2_y (g INT64, k INT64, vi INT64, vd FLOAT64);");
  {
    ASSIGN_OR_ASSERT_FAIL(Table, xt, database_->GetTable(setup, "ea2_x"));
    ASSIGN_OR_ASSERT_FAIL(Table, yt, database_->GetTable(setup, "ea2_y"));
    // Group 1: cancelling INT64_MAX (k=1) and -INT64_MAX (k=2), plus 1e308 /
    // -1e308 / 1.0 cancellation, each replicated across many y rows so naive
    // INT64 sum * cnt or naive DOUBLE sum would overflow.
    ASSERT_SUCCESS(
        xt.Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{1}),
                                   Value(INT64_MAX), Value(1e308)}))
            .GetStatus());
    ASSERT_SUCCESS(
        xt.Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{1}),
                                   Value(int64_t{0}), Value(1.0)}))
            .GetStatus());
    ASSERT_SUCCESS(
        xt.Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{2}),
                                   Value(-INT64_MAX), Value(-1e308)}))
            .GetStatus());
    // Group 2: all-NULL vi on x, -0.0 on vd.
    for (int i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(
          xt.Insert(setup.txn_, Row({Value(int64_t{2}), Value(int64_t{3}),
                                     Value(), Value(-0.0)}))
              .GetStatus());
    }
    // Group 3: heavy duplicate fan-out (200 x rows on k=4) so CBO chooses
    // two-sided eager aggregation, plus NULL join keys and an unmatched
    // overflowing key k=999 that must never fail the query.
    for (int i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          xt.Insert(setup.txn_, Row({Value(int64_t{3}), Value(int64_t{4}),
                                     Value(int64_t{5}), Value(2.0)}))
              .GetStatus());
    }
    for (int i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(
          xt.Insert(setup.txn_, Row({Value(int64_t{3}), Value(),
                                     Value(INT64_MAX), Value(1e308)}))
              .GetStatus());
      ASSERT_SUCCESS(
          xt.Insert(setup.txn_, Row({Value(int64_t{99}), Value(int64_t{999}),
                                     Value(INT64_MAX), Value(1e308)}))
              .GetStatus());
    }
    // y side: 50 rows for each matched key k in {1, 2, 3, 4}, plus NULL keys.
    for (int64_t k = 1; k <= 4; ++k) {
      for (int i = 0; i < 50; ++i) {
        ASSERT_SUCCESS(
            yt.Insert(setup.txn_, Row({Value(k % 2), Value(k), Value(k * 10),
                                       Value(static_cast<double>(k))}))
                .GetStatus());
      }
    }
    for (int i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(yt.Insert(setup.txn_, Row({Value(int64_t{0}), Value(),
                                                Value(int64_t{7}), Value(7.0)}))
                         .GetStatus());
    }
  }
  (void)run(setup, "CREATE TABLE ea2_u1 (k INT64, g INT64, v INT64);");
  (void)run(setup, "CREATE TABLE ea2_u2 (k INT64, g INT64, v INT64);");
  {
    ASSIGN_OR_ASSERT_FAIL(Table, u1, database_->GetTable(setup, "ea2_u1"));
    ASSIGN_OR_ASSERT_FAIL(Table, u2, database_->GetTable(setup, "ea2_u2"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          u1.Insert(setup.txn_, Row({Value(i), Value(i % 5), Value(i)}))
              .GetStatus());
      ASSERT_SUCCESS(
          u2.Insert(setup.txn_, Row({Value(i), Value(i % 5), Value(i * 2)}))
              .GetStatus());
    }
  }
  (void)run(setup, "ANALYZE TABLE ea2_x;");
  (void)run(setup, "ANALYZE TABLE ea2_y;");
  (void)run(setup, "ANALYZE TABLE ea2_u1;");
  (void)run(setup, "ANALYZE TABLE ea2_u2;");
  ASSERT_SUCCESS(setup.PreCommit());

  const std::string grouped_sql =
      "SELECT x.g, SUM(x.vi), SUM(y.vi), SUM(x.vd), AVG(y.vd), COUNT(*), "
      "COUNT(x.vi), MIN(x.vi), MAX(y.vi) "
      "FROM ea2_x x JOIN ea2_y y ON x.k = y.k GROUP BY x.g ORDER BY x.g;";
  const std::string unique_sql =
      "SELECT a.g, SUM(a.v), SUM(b.v) FROM ea2_u1 a JOIN ea2_u2 b "
      "ON a.k = b.k GROUP BY a.g ORDER BY a.g;";
  const std::string same_col_sql =
      "SELECT x.g AS xg, y.g AS yg, SUM(x.vi), SUM(y.vi) "
      "FROM ea2_x x JOIN ea2_y y ON x.k = y.k WHERE x.k IN (3, 4) "
      "GROUP BY x.g, y.g ORDER BY xg, yg;";
  const std::string empty_grouped_sql =
      "SELECT x.g, SUM(x.vi), COUNT(*) FROM ea2_x x JOIN ea2_y y "
      "ON x.k = y.k WHERE x.k = -1 GROUP BY x.g;";
  const std::string empty_ungrouped_sql =
      "SELECT SUM(x.vi), SUM(y.vi), COUNT(*), COUNT(x.vi), MIN(x.vi) "
      "FROM ea2_x x JOIN ea2_y y ON x.k = y.k WHERE x.k = -1;";
  const std::string overflow_sql =
      "SELECT x.g, SUM(x.vi), SUM(y.vi) FROM ea2_x x JOIN ea2_y y "
      "ON x.k = y.k WHERE x.k = 1 GROUP BY x.g;";

  TransactionContext ro = database_->BeginReadOnlyContext();
  const std::string plan_text = explain_of(ro, grouped_sql);
  const std::string unique_plan = explain_of(ro, unique_sql);
  const auto mem_rows = run(ro, grouped_sql);
  const auto cached_rows = run(ro, grouped_sql);
  std::vector<Row> spill_rows;
  {
    struct AlwaysSpillGuard {
      bool prev{ProcessMemoryBudget::Global().AlwaysSpillEnabled()};
      AlwaysSpillGuard() {
        ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
      }
      ~AlwaysSpillGuard() {
        ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev);
      }
    } spill_guard;
    spill_rows = run(ro, grouped_sql);
  }
  const auto same_col_rows = run(ro, same_col_sql);
  const auto empty_grouped = run(ro, empty_grouped_sql);
  const auto empty_ungrouped = run(ro, empty_ungrouped_sql);
  std::vector<Row> ov_rows;
  const Status ov_status = run_status(ro, overflow_sql, &ov_rows);

  EXPECT_NE(plan_text.find("__scale_partial_sum"), std::string::npos)
      << plan_text;
  EXPECT_EQ(unique_plan.find("__scale_partial_sum"), std::string::npos)
      << unique_plan;
  for (const auto& rows : {mem_rows, cached_rows, spill_rows}) {
    ASSERT_EQ(rows.size(), 3U);
    // Group 1: k=1 (2 x rows * 50 y rows = 100) + k=2 (1 * 50 = 50) = 150 rows.
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows[0][1], Value(int64_t{0}));
    EXPECT_EQ(rows[0][2], Value(int64_t{100 * 10 + 50 * 20}));
    EXPECT_DOUBLE_EQ(rows[0][3].AsDouble(), 50.0);
    EXPECT_DOUBLE_EQ(rows[0][4].AsDouble(), 200.0 / 150.0);
    EXPECT_EQ(rows[0][5], Value(int64_t{150}));
    EXPECT_EQ(rows[0][6], Value(int64_t{150}));
    EXPECT_EQ(rows[0][7], Value(-INT64_MAX));
    EXPECT_EQ(rows[0][8], Value(int64_t{20}));
    // Group 2: k=3 (40 * 50 = 2000 rows), all-NULL x.vi, -0.0 x.vd.
    EXPECT_EQ(rows[1][0], Value(int64_t{2}));
    EXPECT_TRUE(rows[1][1].IsNull());
    EXPECT_EQ(rows[1][2], Value(int64_t{2000 * 30}));
    EXPECT_EQ(rows[1][3].AsDouble(), 0.0);
    EXPECT_TRUE(std::signbit(rows[1][3].AsDouble()));
    EXPECT_DOUBLE_EQ(rows[1][4].AsDouble(), 3.0);
    EXPECT_EQ(rows[1][5], Value(int64_t{2000}));
    EXPECT_EQ(rows[1][6], Value(int64_t{0}));
    EXPECT_TRUE(rows[1][7].IsNull());
    EXPECT_EQ(rows[1][8], Value(int64_t{30}));
    // Group 3: k=4 (200 * 50 = 10000 rows).
    EXPECT_EQ(rows[2][0], Value(int64_t{3}));
    EXPECT_EQ(rows[2][1], Value(int64_t{50000}));
    EXPECT_EQ(rows[2][2], Value(int64_t{400000}));
    EXPECT_DOUBLE_EQ(rows[2][3].AsDouble(), 20000.0);
    EXPECT_DOUBLE_EQ(rows[2][4].AsDouble(), 4.0);
    EXPECT_EQ(rows[2][5], Value(int64_t{10000}));
    EXPECT_EQ(rows[2][6], Value(int64_t{10000}));
    EXPECT_EQ(rows[2][7], Value(int64_t{5}));
    EXPECT_EQ(rows[2][8], Value(int64_t{40}));
  }
  ASSERT_EQ(same_col_rows.size(), 2U);
  EXPECT_EQ(same_col_rows[0][0], Value(int64_t{2}));
  EXPECT_EQ(same_col_rows[0][1], Value(int64_t{1}));
  EXPECT_TRUE(same_col_rows[0][2].IsNull());
  EXPECT_EQ(same_col_rows[0][3], Value(int64_t{60000}));
  EXPECT_EQ(same_col_rows[1][0], Value(int64_t{3}));
  EXPECT_EQ(same_col_rows[1][1], Value(int64_t{0}));
  EXPECT_EQ(same_col_rows[1][2], Value(int64_t{50000}));
  EXPECT_EQ(same_col_rows[1][3], Value(int64_t{400000}));
  EXPECT_TRUE(empty_grouped.empty());
  ASSERT_EQ(empty_ungrouped.size(), 1U);
  EXPECT_TRUE(empty_ungrouped[0][0].IsNull());
  EXPECT_TRUE(empty_ungrouped[0][1].IsNull());
  EXPECT_EQ(empty_ungrouped[0][2], Value(int64_t{0}));
  EXPECT_EQ(empty_ungrouped[0][3], Value(int64_t{0}));
  EXPECT_TRUE(empty_ungrouped[0][4].IsNull());
  EXPECT_NE(ov_status, Status::kSuccess);
  ASSERT_SUCCESS(ro.Abort());
}

TEST_F(AggregateShapeTest, EagerAggTwoSidedSqlTypesCollationAndHaving) {
  TransactionContext setup = database_->BeginContext();
  SqlEngine engine(*database_);
  auto run = [&](TransactionContext& ctx, const std::string& sql) {
    std::vector<Row> out;
    StatusOr<Executor> exec = engine.Prepare(ctx, sql);
    EXPECT_TRUE(exec.HasValue()) << sql << " -> " << engine.LastError();
    if (!exec.HasValue()) return out;
    Row row;
    while (exec.Value()->Next(&row, nullptr)) {
      out.push_back(row);
      row = Row();
    }
    EXPECT_EQ(exec.Value()->GetStatus(), Status::kSuccess) << sql;
    return out;
  };
  auto explain_of = [&](TransactionContext& ctx, const std::string& sql) {
    std::string text;
    for (const Row& r : run(ctx, "EXPLAIN " + sql)) {
      text += r[0].AsString() + "\n";
    }
    return text;
  };

  (void)run(setup,
            "CREATE TABLE ea2_tx (g INT64, k INT64, kd FLOAT64, "
            "vu UINT64, vn NUMERIC, vi INT64, vd FLOAT64);");
  (void)run(setup,
            "CREATE TABLE ea2_ty (k INT64, kd FLOAT64, vu UINT64, "
            "vn NUMERIC, vi INT64);");
  {
    ASSIGN_OR_ASSERT_FAIL(Table, xt, database_->GetTable(setup, "ea2_tx"));
    ASSIGN_OR_ASSERT_FAIL(Table, yt, database_->GetTable(setup, "ea2_ty"));
    const auto n_quarter = Numeric128::Parse("0.25");
    ASSERT_TRUE(n_quarter.HasValue());
    const auto n_half = Numeric128::Parse("0.50");
    ASSERT_TRUE(n_half.HasValue());
    const double nan_v = std::numeric_limits<double>::quiet_NaN();
    const double inf_v = std::numeric_limits<double>::infinity();
    for (int i = 0; i < 60; ++i) {
      const double kd = (i % 2 == 0) ? -0.0 : 0.0;
      ASSERT_SUCCESS(
          xt.Insert(setup.txn_,
                    Row({Value(int64_t{1}), Value(int64_t{1}), Value(kd),
                         Value(int64_t{3}).WithUnsigned(),
                         Value::Numeric(n_quarter.Value()), Value(int64_t{2}),
                         Value(i == 0 ? inf_v : 1.0)}))
              .GetStatus());
    }
    // Single-match group (weight == 1 exercises Borrow fast path).
    for (int i = 0; i < 3; ++i) {
      ASSERT_SUCCESS(
          xt.Insert(setup.txn_,
                    Row({Value(int64_t{2}), Value(int64_t{2}), Value(nan_v),
                         Value(int64_t{7}).WithUnsigned(),
                         Value::Numeric(n_half.Value()), Value(int64_t{10}),
                         Value(2.0)}))
              .GetStatus());
    }
    for (int i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(
          yt.Insert(setup.txn_,
                    Row({Value(int64_t{1}), Value(0.0),
                         Value(int64_t{5}).WithUnsigned(),
                         Value::Numeric(n_half.Value()), Value(int64_t{4})}))
              .GetStatus());
    }
    ASSERT_SUCCESS(yt.Insert(setup.txn_, Row({Value(int64_t{2}), Value(nan_v),
                                              Value(int64_t{11}).WithUnsigned(),
                                              Value::Numeric(n_quarter.Value()),
                                              Value(int64_t{9})}))
                       .GetStatus());
  }
  (void)run(setup, "ANALYZE TABLE ea2_tx;");
  (void)run(setup, "ANALYZE TABLE ea2_ty;");
  ASSERT_SUCCESS(setup.PreCommit());

  const std::string types_sql =
      "SELECT x.g, SUM(x.vu), SUM(y.vu), SUM(x.vn), SUM(y.vn), "
      "AVG(x.vi), SUM(x.vd), COUNT(*) "
      "FROM ea2_tx x JOIN ea2_ty y ON x.k = y.k "
      "GROUP BY x.g ORDER BY x.g;";
  const std::string dbl_key_sql =
      "SELECT SUM(x.vi), SUM(y.vi), COUNT(*) "
      "FROM ea2_tx x JOIN ea2_ty y ON x.kd = y.kd;";
  const std::string having_sql =
      "SELECT x.g, SUM(x.vi), SUM(y.vi) "
      "FROM ea2_tx x JOIN ea2_ty y ON x.k = y.k "
      "GROUP BY x.g HAVING COUNT(*) > 100 ORDER BY x.g;";
  const std::string self_join_sql =
      "SELECT a.g, SUM(a.vi), SUM(b.vi) "
      "FROM ea2_tx a JOIN ea2_tx b ON a.k = b.k "
      "GROUP BY a.g ORDER BY a.g;";

  TransactionContext ro = database_->BeginReadOnlyContext();
  const std::string types_plan = explain_of(ro, types_sql);
  const auto t_rows = run(ro, types_sql);
  const auto d_rows = run(ro, dbl_key_sql);
  const auto h_rows = run(ro, having_sql);
  const auto s_rows = run(ro, self_join_sql);

  EXPECT_NE(types_plan.find("__scale_partial_sum"), std::string::npos)
      << types_plan;
  ASSERT_EQ(t_rows.size(), 2U);
  EXPECT_EQ(t_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(t_rows[0][1], Value(int64_t{60 * 40 * 3}).WithUnsigned());
  EXPECT_EQ(t_rows[0][2], Value(int64_t{60 * 40 * 5}).WithUnsigned());
  EXPECT_EQ(t_rows[0][3], Value::Numeric(Numeric128::Parse("600.00").Value()));
  EXPECT_EQ(t_rows[0][4], Value::Numeric(Numeric128::Parse("1200.00").Value()));
  EXPECT_DOUBLE_EQ(t_rows[0][5].AsDouble(), 2.0);
  EXPECT_TRUE(std::isinf(t_rows[0][6].AsDouble()) &&
              t_rows[0][6].AsDouble() > 0.0);
  EXPECT_EQ(t_rows[0][7], Value(int64_t{2400}));
  EXPECT_EQ(t_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(t_rows[1][1], Value(int64_t{21}).WithUnsigned());
  EXPECT_EQ(t_rows[1][2], Value(int64_t{33}).WithUnsigned());
  EXPECT_DOUBLE_EQ(t_rows[1][5].AsDouble(), 10.0);
  EXPECT_DOUBLE_EQ(t_rows[1][6].AsDouble(), 6.0);
  EXPECT_EQ(t_rows[1][7], Value(int64_t{3}));

  // NaN = NaN does not match; -0.0 and +0.0 both match +0.0 (60 * 40 = 2400).
  ASSERT_EQ(d_rows.size(), 1U);
  EXPECT_EQ(d_rows[0][0], Value(int64_t{2400 * 2}));
  EXPECT_EQ(d_rows[0][1], Value(int64_t{2400 * 4}));
  EXPECT_EQ(d_rows[0][2], Value(int64_t{2400}));

  ASSERT_EQ(h_rows.size(), 1U);
  EXPECT_EQ(h_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(h_rows[0][1], Value(int64_t{4800}));
  EXPECT_EQ(h_rows[0][2], Value(int64_t{9600}));

  ASSERT_EQ(s_rows.size(), 2U);
  EXPECT_EQ(s_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(s_rows[0][1], Value(int64_t{60 * 60 * 2}));
  EXPECT_EQ(s_rows[0][2], Value(int64_t{60 * 60 * 2}));
  EXPECT_EQ(s_rows[1][0], Value(int64_t{2}));
  EXPECT_EQ(s_rows[1][1], Value(int64_t{3 * 3 * 10}));
  EXPECT_EQ(s_rows[1][2], Value(int64_t{3 * 3 * 10}));
  ASSERT_SUCCESS(ro.Abort());
}

TEST_F(AggregateShapeTest, PermutedStreamAggregateIsNotScaledByParallelDop) {
  constexpr size_t kRows = 10000;
  const Plan sorted = std::make_shared<BufferedSortPlan>(
      WideLeaf(kRows),
      std::vector<SortKey>{
          SortKey{.expression = K(), .ascending = true, .nulls_first = true},
          SortKey{
              .expression = Name(), .ascending = true, .nulls_first = true}});
  RuleContext parallel_ctx = RuleContext::Empty();
  parallel_ctx.effective_dop = 8;

  const auto in_order = ApplyAggregationRule(
      sorted, {K(), Name()}, static_cast<double>(kRows), false, parallel_ctx);
  const auto permuted = ApplyAggregationRule(
      sorted, {Name(), K()}, static_cast<double>(kRows), false, parallel_ctx);

  const auto find_cost = [](const std::vector<PlanAlternative>& alts,
                            auto&& pred) -> std::optional<double> {
    for (const PlanAlternative& alt : alts) {
      if (pred(alt.plan)) {
        return alt.local_cost;
      }
    }
    return std::nullopt;
  };
  const auto hash_cost = find_cost(permuted, [](const Plan& p) {
    return std::dynamic_pointer_cast<HashAggregatePlan>(p) != nullptr;
  });
  const auto in_order_stream_cost = find_cost(in_order, [](const Plan& p) {
    return std::dynamic_pointer_cast<StreamAggregatePlan>(p) != nullptr;
  });
  const auto permuted_stream_cost = find_cost(permuted, [](const Plan& p) {
    const auto proj = std::dynamic_pointer_cast<ProjectionPlan>(p);
    return proj != nullptr && std::dynamic_pointer_cast<StreamAggregatePlan>(
                                  proj->GetSource()) != nullptr;
  });
  ASSERT_TRUE(hash_cost.has_value());
  ASSERT_TRUE(in_order_stream_cost.has_value());
  ASSERT_TRUE(permuted_stream_cost.has_value());
  EXPECT_GT(*in_order_stream_cost, *hash_cost);
  EXPECT_GT(*permuted_stream_cost, *hash_cost);
  EXPECT_GT(*permuted_stream_cost, *in_order_stream_cost);
}

TEST_F(AggregateShapeTest,
       StarFusionDiscountRespectsGroupCapAndNumericExclusion) {
  const std::string sfx = RandomString();
  const std::string f_name = "sf_f_" + sfx;
  const std::string d1_name = "sf_d1_" + sfx;
  const std::string d2_name = "sf_d2_" + sfx;
  TransactionContext tx = database_->BeginContext();
  const Schema fsc(
      f_name,
      {Column("d1_id", ValueType::kInt64), Column("d2_id", ValueType::kInt64),
       Column("k_256", ValueType::kInt64), Column("k_257", ValueType::kInt64),
       Column("k_num", ValueType::kNumeric), Column("v_i64", ValueType::kInt64),
       Column("v_num", ValueType::kNumeric)});
  const Schema d1sc(d1_name, {Column("d1_pk", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey))});
  const Schema d2sc(d2_name, {Column("d2_pk", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey))});
  ASSIGN_OR_ASSERT_FAIL(Table, ft, database_->CreateTable(tx, fsc));
  ASSIGN_OR_ASSERT_FAIL(Table, d1t, database_->CreateTable(tx, d1sc));
  ASSIGN_OR_ASSERT_FAIL(Table, d2t, database_->CreateTable(tx, d2sc));
  ASSERT_SUCCESS(tx.PreCommit());

  auto make_stats = [](const Schema& sc, size_t rows,
                       const std::vector<size_t>& ndvs) {
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(sc.GetColumn(i).Type(), rows, 0,
                                               ndvs[i], {}, {}, {}, {}, 0.0));
    }
    ts.Assign(rows, std::move(cols), /*layout_generation=*/1,
              /*is_measured=*/true);
    return ts;
  };
  constexpr size_t kFactRows = 100000;
  constexpr size_t kDimRows = 1000;
  constexpr size_t kBudgetBytes = size_t{64} << 20;
  const TableStatistics f_stats =
      make_stats(fsc, kFactRows,
                 {kDimRows, kDimRows, 256, 257, 200, kFactRows, kFactRows});
  const TableStatistics d1_stats = make_stats(d1sc, kDimRows, {kDimRows});
  const TableStatistics d2_stats = make_stats(d2sc, kDimRows, {kDimRows});
  const Plan f_scan = std::make_shared<FullScanPlan>(ft, f_stats);
  const Plan d1_scan = std::make_shared<FullScanPlan>(d1t, d1_stats);
  const Plan d2_scan = std::make_shared<FullScanPlan>(d2t, d2_stats);

  auto make_hash_join = [&](const std::vector<std::string>& lrels,
                            const std::string& rrel, const Plan& left,
                            const Plan& right, const std::string& lcol,
                            const std::string& rcol) -> Plan {
    std::vector<std::string> all_rels = lrels;
    all_rels.push_back(rrel);
    cascades::Memo memo;
    const cascades::GroupId gj = memo.Build(all_rels);
    const cascades::GroupId gl = memo.EnsureGroup(lrels);
    const cascades::GroupId gr = memo.EnsureGroup({rrel});
    const LogicalExpression le{
        .operation = LogicalOperator::kJoin,
        .children = {gl, gr},
        .predicate = BinaryExpressionExp(
            ColumnValueExp(ColumnName(f_name, lcol)), BinaryOperation::kEquals,
            ColumnValueExp(ColumnName(rrel, rcol)))};
    RuleContext rctx = RuleContext::Empty();
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = kBudgetBytes;
    const auto alts =
        RuleByName("hash_join")
            .Apply(memo, gj, le,
                   {BestPlan{.plan = left,
                             .estimated_rows = static_cast<double>(kFactRows),
                             .group = gl},
                    BestPlan{.plan = right,
                             .estimated_rows = static_cast<double>(kDimRows),
                             .group = gr}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts.empty() ? Plan{} : alts.front().plan;
  };
  const Plan j1 =
      make_hash_join({f_name}, d1_name, f_scan, d1_scan, "d1_id", "d1_pk");
  const Plan j2 =
      make_hash_join({f_name, d1_name}, d2_name, j1, d2_scan, "d2_id", "d2_pk");
  ASSERT_NE(j1, nullptr);
  ASSERT_NE(j2, nullptr);

  auto agg_cost = [&](const std::vector<std::string>& rels, const Plan& child,
                      const std::string& key_col, AggregationType at,
                      const char* val_col) -> double {
    cascades::Memo memo;
    const cascades::GroupId gc = memo.Build(rels);
    const cascades::GroupId ga = memo.EnsureDerivedGroup(rels, "agg");
    const Expression gk = ColumnValueExp(ColumnName(f_name, key_col));
    const Expression arg = val_col == nullptr
                               ? Expression{}
                               : ColumnValueExp(ColumnName(f_name, val_col));
    const LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gc},
        .target_list = {NamedExpression("k", gk),
                        NamedExpression("a", AggregateExpressionExp(at, arg))},
        .grouping_sets = {gk}};
    RuleContext rctx = RuleContext::Empty();
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = kBudgetBytes;
    const auto alts =
        RuleByName("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{.plan = child,
                             .estimated_rows = static_cast<double>(kFactRows),
                             .group = gc}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts.empty() ? -1.0 : alts.front().local_cost;
  };
  const std::vector<std::string> r1{f_name, d1_name};
  const std::vector<std::string> r2{f_name, d1_name, d2_name};

  const double ok_1h =
      agg_cost(r1, j1, "k_256", AggregationType::kSum, "v_i64");
  const double ok_2h =
      agg_cost(r2, j2, "k_256", AggregationType::kSum, "v_i64");
  const double over_cap_1h =
      agg_cost(r1, j1, "k_257", AggregationType::kSum, "v_i64");
  const double over_cap_2h =
      agg_cost(r2, j2, "k_257", AggregationType::kSum, "v_i64");
  const double num_agg_1h =
      agg_cost(r1, j1, "k_256", AggregationType::kSum, "v_num");
  const double num_agg_2h =
      agg_cost(r2, j2, "k_256", AggregationType::kSum, "v_num");
  const double num_key_1h =
      agg_cost(r1, j1, "k_num", AggregationType::kCount, nullptr);
  const double num_key_2h =
      agg_cost(r2, j2, "k_num", AggregationType::kCount, nullptr);
  const double num_cnt_1h =
      agg_cost(r1, j1, "k_256", AggregationType::kCount, "v_num");
  const double num_cnt_2h =
      agg_cost(r2, j2, "k_256", AggregationType::kCount, "v_num");

  auto agg_expr_cost = [&](const std::vector<std::string>& rels,
                           const Plan& child, const Expression& arg) -> double {
    cascades::Memo memo;
    const cascades::GroupId gc = memo.Build(rels);
    const cascades::GroupId ga = memo.EnsureDerivedGroup(rels, "agg");
    const Expression gk = ColumnValueExp(ColumnName(f_name, "k_256"));
    const LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gc},
        .target_list = {NamedExpression("k", gk),
                        NamedExpression("a", AggregateExpressionExp(
                                                 AggregationType::kSum, arg))},
        .grouping_sets = {gk}};
    RuleContext rctx = RuleContext::Empty();
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = kBudgetBytes;
    const auto alts =
        RuleByName("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{.plan = child,
                             .estimated_rows = static_cast<double>(kFactRows),
                             .group = gc}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts.empty() ? -1.0 : alts.front().local_cost;
  };
  const Expression cast_to_num = std::make_shared<CastExpression>(
      ColumnValueExp(ColumnName(f_name, "v_i64")), "NUMERIC");
  const Expression cast_from_num = std::make_shared<CastExpression>(
      ColumnValueExp(ColumnName(f_name, "v_num")), "INT64");
  const double cast_to_num_1h = agg_expr_cost(r1, j1, cast_to_num);
  const double cast_to_num_2h = agg_expr_cost(r2, j2, cast_to_num);
  const double cast_from_num_1h = agg_expr_cost(r1, j1, cast_from_num);
  const double cast_from_num_2h = agg_expr_cost(r2, j2, cast_from_num);
  auto count_star_cost = [&](const std::vector<std::string>& rels,
                             const Plan& child) -> double {
    cascades::Memo memo;
    const cascades::GroupId gc = memo.Build(rels);
    const cascades::GroupId ga = memo.EnsureDerivedGroup(rels, "agg");
    const Expression gk = ColumnValueExp(ColumnName(f_name, "k_256"));
    const LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gc},
        .target_list = {
            NamedExpression("k", gk),
            NamedExpression("c", AggregateExpressionExp(AggregationType::kCount,
                                                        ColumnValueExp("*")))},
        .grouping_sets = {gk}};
    RuleContext rctx = RuleContext::Empty();
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = kBudgetBytes;
    const auto alts =
        RuleByName("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{.plan = child,
                             .estimated_rows = static_cast<double>(kFactRows),
                             .group = gc}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts.empty() ? -1.0 : alts.front().local_cost;
  };
  const double count_star_1h = count_star_cost(r1, j1);
  const double count_star_2h = count_star_cost(r2, j2);

  EXPECT_NEAR(ok_2h, ok_1h * 0.85, 1e-6);
  EXPECT_NEAR(count_star_2h, count_star_1h * 0.85, 1e-6);
  EXPECT_DOUBLE_EQ(over_cap_2h, over_cap_1h);
  EXPECT_DOUBLE_EQ(num_agg_2h, num_agg_1h);
  EXPECT_DOUBLE_EQ(num_key_2h, num_key_1h);
  EXPECT_DOUBLE_EQ(num_cnt_2h, num_cnt_1h);
  EXPECT_DOUBLE_EQ(cast_to_num_2h, cast_to_num_1h);
  EXPECT_DOUBLE_EQ(cast_from_num_2h, cast_from_num_1h);
}

}  // namespace tinylamb
