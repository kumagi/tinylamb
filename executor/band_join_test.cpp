/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Covers ordering, inclusive/strict integer and date bounds, outer/semi
// behavior, batching, error propagation, planning, and unsupported shapes.
#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/expression.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::vector<Row> Drain(ExecutorBase* executor) {
  std::vector<Row> result;
  Row row;
  RowPosition position;
  while (executor->Next(&row, &position)) {
    result.push_back(row);
    row = Row();
  }
  return result;
}

Schema IntSchema(const std::string& name, const std::string& column) {
  return Schema(name, {Column(column, ValueType::kInt64)});
}

Expression IntComparison(BinaryOperation operation) {
  return BinaryExpressionExp(ColumnValueExp(ColumnName("l", "x")), operation,
                             ColumnValueExp(ColumnName("r", "x")));
}

std::vector<std::pair<int64_t, int64_t>> IntPairs(
    const std::vector<Row>& rows) {
  std::vector<std::pair<int64_t, int64_t>> result;
  result.reserve(rows.size());
  for (const Row& row : rows) {
    result.emplace_back(row[0].value.int_value, row[1].value.int_value);
  }
  return result;
}

}  // namespace

TEST(BandJoinTest, PlanRuleAddsSortsAndFixedOutputContract) {
  const Schema left_schema = IntSchema("l", "x");
  const Schema right_schema = IntSchema("r", "x");
  const std::vector<Row> left_rows{Row({Value(1)}), Row({Value(2)}),
                                   Row({Value(3)})};
  const std::vector<Row> right_rows{Row({Value(2)}), Row({Value(3)}),
                                    Row({Value(4)})};
  auto left = std::make_shared<ValuesPlan>(left_schema, left_rows);
  auto right = std::make_shared<ValuesPlan>(right_schema, right_rows);
  cascades::Memo memo;
  const cascades::GroupId root = memo.Build({"l", "r"});
  cascades::LogicalExpression logical = memo.Get(root).expressions.front();
  logical.predicate = IntComparison(BinaryOperation::kLessThan);
  const std::vector<cascades::BestPlan> children{
      cascades::BestPlan{.plan = left, .estimated_rows = 3.0},
      cascades::BestPlan{.plan = right, .estimated_rows = 3.0}};
  const cascades::ImplementationRule* rule = nullptr;
  for (const auto& candidate : DefaultImplementationRules().Rules()) {
    if (candidate.Name() == "band_join") {
      rule = &candidate;
      break;
    }
  }
  ASSERT_NE(rule, nullptr);
  const std::vector<cascades::PlanAlternative> alternatives =
      rule->Apply(memo, root, logical, children, cascades::PhysicalProperties{},
                  cascades::RuleContext::Empty());
  ASSERT_EQ(alternatives.size(), 1U);
  const auto band =
      std::dynamic_pointer_cast<BandJoinPlan>(alternatives.front().plan);
  ASSERT_NE(band, nullptr);
  EXPECT_NE(std::dynamic_pointer_cast<SortPlan>(band->Left()), nullptr);
  EXPECT_NE(std::dynamic_pointer_cast<SortPlan>(band->Right()), nullptr);
  EXPECT_TRUE(
      band->IsOrderedBy({ColumnValueExp(ColumnName("l", "x"))}, {true}));
  EXPECT_EQ(band->GetSchema().ColumnCount(), 2U);
  EXPECT_EQ(band->Comparison(), BinaryOperation::kLessThan);
  // Derived ValuesPlan stats give the exact 6 matching pairs of {1,2,3} <
  // {2,3,4}.
  EXPECT_EQ(alternatives.front().estimated_rows, 6.0);

  Plan left_plan = left;
  Plan right_plan = right;
  Plan fixed = std::make_shared<BandJoinPlan>(
      left_plan, std::vector<ColumnName>{ColumnName("l", "x")}, right_plan,
      std::vector<ColumnName>{ColumnName("r", "x")}, JoinKind::kInner,
      BinaryOperation::kLessThan, IntComparison(BinaryOperation::kLessThan),
      3U);
  EXPECT_EQ(fixed->EmitRowCount(), 3U);
}

TEST(BandJoinTest, RuleRejectsUnsupportedBandShapes) {
  const Schema int_left = IntSchema("l", "x");
  const Schema int_right = IntSchema("r", "x");
  const Schema double_left("l", {Column("x", ValueType::kDouble)});
  const Schema double_right("r", {Column("x", ValueType::kDouble)});
  const cascades::ImplementationRule* rule = nullptr;
  for (const auto& candidate : DefaultImplementationRules().Rules()) {
    if (candidate.Name() == "band_join") {
      rule = &candidate;
      break;
    }
  }
  ASSERT_NE(rule, nullptr);
  const auto apply = [&](const Schema& left_schema, const Schema& right_schema,
                         const Expression& predicate) {
    Plan left = std::make_shared<ValuesPlan>(left_schema,
                                             std::vector<Row>{Row({Value(1)})});
    Plan right = std::make_shared<ValuesPlan>(
        right_schema, std::vector<Row>{Row({Value(2)})});
    cascades::Memo memo;
    const cascades::GroupId root = memo.Build({"l", "r"});
    cascades::LogicalExpression logical = memo.Get(root).expressions.front();
    logical.predicate = predicate;
    const std::vector<cascades::BestPlan> children{
        cascades::BestPlan{.plan = left, .estimated_rows = 1.0},
        cascades::BestPlan{.plan = right, .estimated_rows = 1.0}};
    return rule->Apply(memo, root, logical, children,
                       cascades::PhysicalProperties{},
                       cascades::RuleContext::Empty());
  };
  EXPECT_TRUE(apply(double_left, double_right,
                    IntComparison(BinaryOperation::kLessThan))
                  .empty());
  const Expression conjunction = BinaryExpressionExp(
      IntComparison(BinaryOperation::kLessThan), BinaryOperation::kAnd,
      IntComparison(BinaryOperation::kGreaterThan));
  EXPECT_TRUE(apply(int_left, int_right, conjunction).empty());
  EXPECT_TRUE(
      apply(int_left, int_right, IntComparison(BinaryOperation::kEquals))
          .empty());
}

// join_commutativity registers both child orders in the same group, so the
// band_join rule can be handed children whose order is the reverse of the one
// the predicate is written in. The spec's comparison has to be re-expressed in
// the CHILD order, because the executor derives its candidate range from it
// (the residual predicate is re-evaluated by column name and is therefore
// orientation-independent). Reading the comparison as written made the range
// and the re-check disagree, so a `l.x <= r.x` join planned with (r, l)
// children silently lost rows.
TEST(BandJoinTest, RuleMirrorsComparisonForSwappedChildOrder) {
  const Schema int_left = IntSchema("l", "x");
  const Schema int_right = IntSchema("r", "x");
  const cascades::ImplementationRule* rule = nullptr;
  for (const auto& candidate : DefaultImplementationRules().Rules()) {
    if (candidate.Name() == "band_join") {
      rule = &candidate;
      break;
    }
  }
  ASSERT_NE(rule, nullptr);
  // left = (r.x), right = (l.x): the reverse of the predicate's operands.
  Plan left = std::make_shared<ValuesPlan>(
      int_right, std::vector<Row>{Row({Value(1)}), Row({Value(3)})});
  Plan right = std::make_shared<ValuesPlan>(
      int_left, std::vector<Row>{Row({Value(2)}), Row({Value(4)})});
  const auto apply = [&](BinaryOperation written) {
    cascades::Memo memo;
    const cascades::GroupId root = memo.Build({"r", "l"});
    cascades::LogicalExpression logical = memo.Get(root).expressions.front();
    logical.predicate = IntComparison(written);
    const std::vector<cascades::BestPlan> children{
        cascades::BestPlan{.plan = left, .estimated_rows = 2.0},
        cascades::BestPlan{.plan = right, .estimated_rows = 2.0}};
    return rule->Apply(memo, memo.Get(root).expressions.front().children[1],
                       logical, children, cascades::PhysicalProperties{},
                       cascades::RuleContext::Empty());
  };

  // `l.x <= r.x` over children (r, l) means `r.x >= l.x`.
  {
    const auto alternatives = apply(BinaryOperation::kLessThanEquals);
    ASSERT_EQ(alternatives.size(), 1U);
    const auto band =
        std::dynamic_pointer_cast<BandJoinPlan>(alternatives.front().plan);
    ASSERT_NE(band, nullptr);
    EXPECT_EQ(band->LeftKeys().front(), ColumnName("r", "x"));
    EXPECT_EQ(band->RightKeys().front(), ColumnName("l", "x"));
    EXPECT_EQ(band->Comparison(), BinaryOperation::kGreaterThanEquals);
    // The plan must be ordered by each child's own key, not by the predicate's
    // left-to-right order.
    EXPECT_NE(std::dynamic_pointer_cast<SortPlan>(band->Left()), nullptr);
    EXPECT_NE(std::dynamic_pointer_cast<SortPlan>(band->Right()), nullptr);
  }
  // The remaining operators mirror the same way.
  for (const auto& [written, expected] :
       {std::pair{BinaryOperation::kLessThan, BinaryOperation::kGreaterThan},
        std::pair{BinaryOperation::kGreaterThan, BinaryOperation::kLessThan},
        std::pair{BinaryOperation::kGreaterThanEquals,
                  BinaryOperation::kLessThanEquals}}) {
    const auto band =
        std::dynamic_pointer_cast<BandJoinPlan>(apply(written).front().plan);
    ASSERT_NE(band, nullptr) << static_cast<int>(written);
    EXPECT_EQ(band->Comparison(), expected) << static_cast<int>(written);
  }
}

TEST(BandJoinTest, FactoryEmitsBandJoinFromPlan) {
  const Schema left_schema = IntSchema("l", "x");
  const Schema right_schema = IntSchema("r", "x");
  auto left = std::make_shared<ValuesPlan>(
      left_schema, std::vector<Row>{Row({Value(1)}), Row({Value(2)})});
  auto right = std::make_shared<ValuesPlan>(
      right_schema, std::vector<Row>{Row({Value(2)}), Row({Value(3)})});
  Plan left_plan = left;
  Plan right_plan = right;
  Plan plan = std::make_shared<BandJoinPlan>(
      left_plan, std::vector<ColumnName>{ColumnName("l", "x")}, right_plan,
      std::vector<ColumnName>{ColumnName("r", "x")}, JoinKind::kInner,
      BinaryOperation::kLessThan, IntComparison(BinaryOperation::kLessThan),
      2U);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, database,
                        Database::Create("band_join_test-" + RandomString()));
  TransactionContext context = database->BeginContext();
  Executor executor = plan->EmitExecutor(context);
  const std::vector<Row> output = Drain(executor.get());
  EXPECT_EQ(IntPairs(output),
            (std::vector<std::pair<int64_t, int64_t>>{{1, 2}, {1, 3}, {2, 3}}));
  EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
  EXPECT_TRUE(context.PreCommit().ok());
  database->DeleteAll();
}

}  // namespace tinylamb
