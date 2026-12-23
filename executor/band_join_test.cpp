/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Covers ordering, inclusive/strict integer and date bounds, outer/semi
// behavior, batching, error propagation, planning, and unsupported shapes.
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/product_plan.hpp"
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
  const Expression mixed_conjunction = BinaryExpressionExp(
      IntComparison(BinaryOperation::kLessThan), BinaryOperation::kAnd,
      IntComparison(BinaryOperation::kEquals));
  EXPECT_TRUE(apply(int_left, int_right, mixed_conjunction).empty());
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

namespace {

bool EvalOp(BinaryOperation op, int64_t l, int64_t r) {
  switch (op) {
    case BinaryOperation::kLessThan:
      return l < r;
    case BinaryOperation::kLessThanEquals:
      return l <= r;
    case BinaryOperation::kGreaterThan:
      return l > r;
    case BinaryOperation::kGreaterThanEquals:
      return l >= r;
    default:
      return false;
  }
}

std::vector<std::pair<std::optional<int64_t>, std::optional<int64_t>>>
OptIntPairs(const std::vector<Row>& rows, size_t c0, size_t c1) {
  std::vector<std::pair<std::optional<int64_t>, std::optional<int64_t>>> out;
  out.reserve(rows.size());
  for (const Row& r : rows) {
    const std::optional<int64_t> a =
        r[c0].IsNull() ? std::nullopt
                       : std::optional<int64_t>(r[c0].value.int_value);
    const std::optional<int64_t> b =
        r[c1].IsNull() ? std::nullopt
                       : std::optional<int64_t>(r[c1].value.int_value);
    out.emplace_back(a, b);
  }
  std::sort(out.begin(), out.end());
  return out;
}

std::vector<std::optional<int64_t>> OptIntSingle(const std::vector<Row>& rows) {
  std::vector<std::optional<int64_t>> out;
  out.reserve(rows.size());
  for (const Row& r : rows) {
    out.push_back(r[0].IsNull() ? std::nullopt
                                : std::optional<int64_t>(r[0].value.int_value));
  }
  std::sort(out.begin(), out.end());
  return out;
}

struct ScopedAlwaysSpill {
  bool prev{ProcessMemoryBudget::Global().AlwaysSpillEnabled()};
  explicit ScopedAlwaysSpill(bool on) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(on);
  }
  ~ScopedAlwaysSpill() {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev);
  }
};

}  // namespace

TEST(BandJoinTest, IeJoinPlanRuleHandlesTwoAttrBandResidualAndRejectsUnsafe) {
  const Schema lsc(
      "l", {Column("id", ValueType::kInt64), Column("t1", ValueType::kInt64),
            Column("t2", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("id", ValueType::kInt64), Column("s1", ValueType::kInt64),
            Column("s2", ValueType::kInt64), Column("w", ValueType::kInt64)});
  const Plan lp = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan rp = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});

  auto apply_rule = [&](Expression pred, const Plan& left_p,
                        const Plan& right_p) {
    cascades::Memo memo;
    (void)memo.Build({"l", "r"});
    const cascades::GroupId lg = memo.EnsureGroup({"l"});
    const cascades::GroupId rg = memo.EnsureGroup({"r"});
    const cascades::LogicalExpression logical{
        .operation = cascades::LogicalOperator::kJoin,
        .children = {lg, rg},
        .predicate = std::move(pred)};
    const std::vector<cascades::BestPlan> children{
        cascades::BestPlan{.plan = left_p,
                           .cost = 100.0,
                           .estimated_rows = 1000.0,
                           .group = lg},
        cascades::BestPlan{.plan = right_p,
                           .cost = 20.0,
                           .estimated_rows = 100.0,
                           .group = rg}};
    for (const auto& candidate : DefaultImplementationRules().Rules()) {
      if (candidate.Name() == "band_join") {
        return candidate.Apply(memo, lg, logical, children,
                               cascades::PhysicalProperties{},
                               cascades::RuleContext::Empty());
      }
    }
    return std::vector<cascades::PlanAlternative>{};
  };

  // 2-attribute inequality with swapped operands and extra residual.
  const Expression pred_2attr = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp(ColumnName("r", "s1")),
                              BinaryOperation::kLessThanEquals,
                              ColumnValueExp(ColumnName("l", "t1"))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t2")),
                              BinaryOperation::kLessThanEquals,
                              ColumnValueExp(ColumnName("r", "s2")))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "v")),
                          BinaryOperation::kGreaterThan,
                          ColumnValueExp(ColumnName("r", "w"))));
  const auto alts_2attr = apply_rule(pred_2attr, lp, rp);
  ASSERT_EQ(alts_2attr.size(), 1U);
  const auto ie1 = std::dynamic_pointer_cast<BandJoinPlan>(alts_2attr[0].plan);
  ASSERT_NE(ie1, nullptr);
  EXPECT_TRUE(ie1->IsIeJoin());
  EXPECT_EQ(ie1->Comparison(), BinaryOperation::kGreaterThanEquals);
  EXPECT_EQ(ie1->Comparison2(), BinaryOperation::kLessThanEquals);
  EXPECT_NE(ie1->ToString().find("IEJoin"), std::string::npos);

  // Q46 band shape: f.ts >= d.ts AND f.ts <= d.ts + 5.
  const Expression pred_band = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t1")),
                          BinaryOperation::kGreaterThanEquals,
                          ColumnValueExp(ColumnName("r", "s1"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          ColumnValueExp(ColumnName("l", "t1")),
          BinaryOperation::kLessThanEquals,
          BinaryExpressionExp(ColumnValueExp(ColumnName("r", "s1")),
                              BinaryOperation::kAdd,
                              ConstantValueExp(Value(int64_t{5})))));
  const auto alts_band = apply_rule(pred_band, lp, rp);
  ASSERT_EQ(alts_band.size(), 1U);
  const auto ie2 = std::dynamic_pointer_cast<BandJoinPlan>(alts_band[0].plan);
  ASSERT_NE(ie2, nullptr);
  EXPECT_TRUE(ie2->IsIeJoin());
  EXPECT_EQ(ie2->LeftKeys(), (std::vector<ColumnName>{ColumnName("l", "t1")}));
  EXPECT_EQ(ie2->RightKeys(), (std::vector<ColumnName>{ColumnName("r", "s1")}));

  // Reject unsigned INT64 columns.
  Column uns_s1("s1", ValueType::kInt64);
  uns_s1.SetUnsigned(true);
  const Schema usc("r", {uns_s1, Column("s2", ValueType::kInt64)});
  const Plan up = std::make_shared<ValuesPlan>(usc, std::vector<Row>{});
  const Expression pred_uns = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t1")),
                          BinaryOperation::kGreaterThanEquals,
                          ColumnValueExp(ColumnName("r", "s1"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t2")),
                          BinaryOperation::kLessThanEquals,
                          ColumnValueExp(ColumnName("r", "s2"))));
  EXPECT_TRUE(apply_rule(pred_uns, lp, up).empty());

  // INNER join with a 3rd conjunct over the 2-conjunct band shape still yields
  // IEJoin.
  const Expression pred_band_3conj = BinaryExpressionExp(
      pred_band, BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "v")),
                          BinaryOperation::kGreaterThan,
                          ColumnValueExp(ColumnName("r", "w"))));
  const auto alts_band_3 = apply_rule(pred_band_3conj, lp, rp);
  ASSERT_EQ(alts_band_3.size(), 1U);
  const auto ie3 = std::dynamic_pointer_cast<BandJoinPlan>(alts_band_3[0].plan);
  ASSERT_NE(ie3, nullptr);
  EXPECT_TRUE(ie3->IsIeJoin());

  // Non-INNER band_join wiring (#1014): 2-conjunct IEJoin succeeds for
  // LEFT/RIGHT/FULL/SEMI/ANTI, rejects a 3rd conjunct (#942), and rejects
  // kNullAwareAnti.
  {
    cascades::Memo memo;
    (void)memo.Build({"l", "r"});
    const cascades::GroupId lg = memo.EnsureGroup({"l"});
    const cascades::GroupId rg = memo.EnsureGroup({"r"});
    const std::vector<cascades::BestPlan> children{
        cascades::BestPlan{
            .plan = lp, .cost = 100.0, .estimated_rows = 1000.0, .group = lg},
        cascades::BestPlan{
            .plan = rp, .cost = 20.0, .estimated_rows = 100.0, .group = rg}};
    const cascades::ImplementationRule* rule = nullptr;
    for (const auto& candidate : DefaultImplementationRules().Rules()) {
      if (candidate.Name() == "band_join") {
        rule = &candidate;
        break;
      }
    }
    ASSERT_NE(rule, nullptr);
    const auto run = [&](cascades::LogicalOperator op, uint8_t jt,
                         const Expression& pred) {
      return rule->Apply(memo, lg,
                         cascades::LogicalExpression{.operation = op,
                                                     .children = {lg, rg},
                                                     .predicate = pred,
                                                     .join_type = jt},
                         children, cascades::PhysicalProperties{},
                         cascades::RuleContext::Empty());
    };
    // LogicalExpression::join_type for kOuterJoin uses 0=LEFT, 1=RIGHT, 2=FULL.
    for (const auto& [ok, jt] :
         std::vector<std::pair<JoinKind, uint8_t>>{{JoinKind::kLeftOuter, 0},
                                                   {JoinKind::kRightOuter, 1},
                                                   {JoinKind::kFullOuter, 2}}) {
      const auto alts =
          run(cascades::LogicalOperator::kOuterJoin, jt, pred_band);
      ASSERT_EQ(alts.size(), 1U) << "kind=" << static_cast<int>(ok);
      const auto ie = std::dynamic_pointer_cast<BandJoinPlan>(alts[0].plan);
      ASSERT_NE(ie, nullptr);
      EXPECT_TRUE(ie->IsIeJoin());
      EXPECT_EQ(ie->Kind(), ok);
      EXPECT_TRUE(
          run(cascades::LogicalOperator::kOuterJoin, jt, pred_band_3conj)
              .empty());
    }
    ASSERT_EQ(run(cascades::LogicalOperator::kSemiJoin, 0, pred_band).size(),
              1U);
    ASSERT_EQ(run(cascades::LogicalOperator::kAntiJoin,
                  static_cast<uint8_t>(JoinKind::kAnti), pred_band)
                  .size(),
              1U);
    EXPECT_TRUE(
        run(cascades::LogicalOperator::kSemiJoin, 0, pred_band_3conj).empty());
    EXPECT_TRUE(run(cascades::LogicalOperator::kAntiJoin,
                    static_cast<uint8_t>(JoinKind::kAnti), pred_band_3conj)
                    .empty());
    EXPECT_TRUE(run(cascades::LogicalOperator::kAntiJoin,
                    static_cast<uint8_t>(JoinKind::kNullAwareAnti), pred_band)
                    .empty());
  }
}

TEST(BandJoinTest, IeJoinExecutesAllOpsJoinKindsNullsOverflowAndAlwaysSpill) {
  const Schema lsc(
      "l", {Column("id", ValueType::kInt64), Column("t1", ValueType::kInt64),
            Column("t2", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("id", ValueType::kInt64), Column("s1", ValueType::kInt64),
            Column("s2", ValueType::kInt64), Column("w", ValueType::kInt64)});
  struct Rec {
    int64_t id;
    std::optional<int64_t> k1;
    std::optional<int64_t> k2;
    int64_t aux;
  };
  const std::vector<Rec> lrecs = {
      {1, 10, 12, 10}, {2, 10, 15, 20},           {3, 20, 20, 30},
      {4, 30, 35, 40}, {5, std::nullopt, 10, 50}, {6, 15, std::nullopt, 60},
      {7, 5, 8, 70}};
  const std::vector<Rec> rrecs = {
      {101, 10, 14, 15},           {102, 10, 20, 25},
      {103, 25, 25, 35},           {104, 5, 12, 5},
      {105, std::nullopt, 30, 45}, {106, 12, std::nullopt, 55}};
  auto make_rows = [](const std::vector<Rec>& recs) {
    std::vector<Row> rows;
    rows.reserve(recs.size());
    for (const Rec& r : recs) {
      rows.emplace_back(
          std::vector<Value>{Value(r.id), r.k1 ? Value(*r.k1) : Value(),
                             r.k2 ? Value(*r.k2) : Value(), Value(r.aux)});
    }
    return rows;
  };
  const Plan lp = std::make_shared<ValuesPlan>(lsc, make_rows(lrecs));
  const Plan rp = std::make_shared<ValuesPlan>(rsc, make_rows(rrecs));

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("iejoin_test-" + RandomString()));
  TransactionContext ctx = db->BeginContext();

  const std::vector<BinaryOperation> ops = {
      BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals};
  const std::vector<JoinKind> kinds = {
      JoinKind::kInner,     JoinKind::kLeftOuter, JoinKind::kRightOuter,
      JoinKind::kFullOuter, JoinKind::kSemi,      JoinKind::kAnti};

  for (const bool spill : {false, true}) {
    ScopedAlwaysSpill spill_guard(spill);
    for (const BinaryOperation op1 : ops) {
      for (const BinaryOperation op2 : ops) {
        const Expression pred = BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t1")), op1,
                                ColumnValueExp(ColumnName("r", "s1"))),
            BinaryOperation::kAnd,
            BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t2")), op2,
                                ColumnValueExp(ColumnName("r", "s2"))));
        for (const JoinKind kind : kinds) {
          Plan plan = std::make_shared<BandJoinPlan>(
              lp, std::vector<ColumnName>{ColumnName("l", "t1")}, rp,
              std::vector<ColumnName>{ColumnName("r", "s1")}, kind, op1,
              ColumnValueExp(ColumnName("l", "t2")),
              ColumnValueExp(ColumnName("r", "s2")), op2, pred);
          Executor exec = plan->EmitExecutor(ctx);
          const std::vector<Row> actual = Drain(exec.get());
          ASSERT_EQ(exec->GetStatus(), Status::kSuccess)
              << "spill=" << spill << " op1=" << static_cast<int>(op1)
              << " op2=" << static_cast<int>(op2)
              << " kind=" << static_cast<int>(kind);

          std::vector<bool> l_hit(lrecs.size(), false);
          std::vector<bool> r_hit(rrecs.size(), false);
          std::vector<std::pair<std::optional<int64_t>, std::optional<int64_t>>>
              exp_pairs;
          std::vector<std::optional<int64_t>> exp_left;
          for (size_t i = 0; i < lrecs.size(); ++i) {
            for (size_t j = 0; j < rrecs.size(); ++j) {
              if (!lrecs[i].k1 || !lrecs[i].k2 || !rrecs[j].k1 ||
                  !rrecs[j].k2) {
                continue;
              }
              if (EvalOp(op1, *lrecs[i].k1, *rrecs[j].k1) &&
                  EvalOp(op2, *lrecs[i].k2, *rrecs[j].k2)) {
                l_hit[i] = true;
                r_hit[j] = true;
                exp_pairs.emplace_back(lrecs[i].id, rrecs[j].id);
              }
            }
          }
          if (kind == JoinKind::kSemi) {
            for (size_t i = 0; i < lrecs.size(); ++i) {
              if (l_hit[i]) exp_left.push_back(lrecs[i].id);
            }
            std::sort(exp_left.begin(), exp_left.end());
            EXPECT_EQ(OptIntSingle(actual), exp_left);
          } else if (kind == JoinKind::kAnti) {
            for (size_t i = 0; i < lrecs.size(); ++i) {
              if (!l_hit[i]) exp_left.push_back(lrecs[i].id);
            }
            std::sort(exp_left.begin(), exp_left.end());
            EXPECT_EQ(OptIntSingle(actual), exp_left);
          } else {
            if (kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter) {
              for (size_t i = 0; i < lrecs.size(); ++i) {
                if (!l_hit[i])
                  exp_pairs.emplace_back(lrecs[i].id, std::nullopt);
              }
            }
            if (kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter) {
              for (size_t j = 0; j < rrecs.size(); ++j) {
                if (!r_hit[j])
                  exp_pairs.emplace_back(std::nullopt, rrecs[j].id);
              }
            }
            std::sort(exp_pairs.begin(), exp_pairs.end());
            EXPECT_EQ(OptIntPairs(actual, 0, 4), exp_pairs);
          }
        }
      }
    }
  }

  // Lazy secondary-expression overflow: suppressed when op1 is false, raised
  // when op1 is true.
  const Plan lp_low = std::make_shared<ValuesPlan>(
      lsc, std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{1}),
                                 Value(int64_t{1}), Value(int64_t{0})})});
  const Plan lp_high = std::make_shared<ValuesPlan>(
      lsc, std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{100}),
                                 Value(int64_t{1}), Value(int64_t{0})})});
  const Plan rp_ovf = std::make_shared<ValuesPlan>(
      rsc, std::vector<Row>{Row({Value(int64_t{9}), Value(int64_t{10}),
                                 Value(std::numeric_limits<int64_t>::max()),
                                 Value(int64_t{0})})});
  const Expression s2_plus_5 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("r", "s2")), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{5})));
  const Expression ovf_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t1")),
                          BinaryOperation::kGreaterThanEquals,
                          ColumnValueExp(ColumnName("r", "s1"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t2")),
                          BinaryOperation::kLessThanEquals, s2_plus_5));

  Plan suppressed = std::make_shared<BandJoinPlan>(
      lp_low, std::vector<ColumnName>{ColumnName("l", "t1")}, rp_ovf,
      std::vector<ColumnName>{ColumnName("r", "s1")}, JoinKind::kInner,
      BinaryOperation::kGreaterThanEquals,
      ColumnValueExp(ColumnName("l", "t2")), s2_plus_5,
      BinaryOperation::kLessThanEquals, ovf_pred);
  Executor sup_exec = suppressed->EmitExecutor(ctx);
  EXPECT_TRUE(Drain(sup_exec.get()).empty());
  EXPECT_EQ(sup_exec->GetStatus(), Status::kSuccess);

  Plan raised = std::make_shared<BandJoinPlan>(
      lp_high, std::vector<ColumnName>{ColumnName("l", "t1")}, rp_ovf,
      std::vector<ColumnName>{ColumnName("r", "s1")}, JoinKind::kInner,
      BinaryOperation::kGreaterThanEquals,
      ColumnValueExp(ColumnName("l", "t2")), s2_plus_5,
      BinaryOperation::kLessThanEquals, ovf_pred);
  Executor raise_exec = raised->EmitExecutor(ctx);
  (void)Drain(raise_exec.get());
  EXPECT_NE(raise_exec->GetStatus(), Status::kSuccess);

  // NULL-k1/NULL-k2/overflow parity against the BandJoin (key=op1, full
  // residual) oracle: INNER uses EvaluateConjunctsTolerant (NULL k1 rejects
  // and suppresses op2 error), while non-INNER uses ordered AST semantics.
  const Expression t2_plus_5 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "t2")), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{5})));
  const Expression left_ovf_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t1")),
                          BinaryOperation::kGreaterThanEquals,
                          ColumnValueExp(ColumnName("r", "s1"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(t2_plus_5, BinaryOperation::kLessThanEquals,
                          ColumnValueExp(ColumnName("r", "s2"))));
  const Expression left_ovf_rev = BinaryExpressionExp(
      BinaryExpressionExp(t2_plus_5, BinaryOperation::kLessThanEquals,
                          ColumnValueExp(ColumnName("r", "s2"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t1")),
                          BinaryOperation::kGreaterThanEquals,
                          ColumnValueExp(ColumnName("r", "s1"))));
  const Expression right_ovf_rev = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t2")),
                          BinaryOperation::kLessThanEquals, s2_plus_5),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t1")),
                          BinaryOperation::kGreaterThanEquals,
                          ColumnValueExp(ColumnName("r", "s1"))));

  // Randomized differential check across 6 join kinds x {NULL k1, NULL k2,
  // overflowing expr2} on both sides x both conjunct orders vs OocCrossJoin
  // (BatchNestedLoopJoin / EvalJoinPair oracle) with AlwaysSpill off and on.
  std::mt19937 rng(464646);
  const auto pick_val = [&](bool allow_null, bool allow_ovf) {
    const int d = static_cast<int>(rng() % 6);
    if (allow_null && d == 0) return Value();
    if (allow_ovf && d == 1) return Value(std::numeric_limits<int64_t>::max());
    return Value(static_cast<int64_t>((rng() % 4) + 1));
  };
  for (const bool spill : {false, true}) {
    ScopedAlwaysSpill spill_guard(spill);
    for (int trial = 0; trial < 24; ++trial) {
      const bool ovf_left = (trial % 2) == 0;
      const bool rev_order = ((trial / 2) % 2) == 1;
      std::vector<Row> lrows, rrows;
      const size_t nl = static_cast<size_t>((rng() % 3) + 1);
      const size_t nr = static_cast<size_t>((rng() % 3) + 1);
      for (size_t i = 0; i < nl; ++i) {
        lrows.emplace_back(std::vector<Value>{
            Value(static_cast<int64_t>(i + 1)), pick_val(true, false),
            pick_val(true, ovf_left), Value(int64_t{0})});
      }
      for (size_t j = 0; j < nr; ++j) {
        rrows.emplace_back(std::vector<Value>{
            Value(static_cast<int64_t>(100 + j)), pick_val(true, false),
            pick_val(true, !ovf_left), Value(int64_t{0})});
      }
      const Plan l_ie = std::make_shared<ValuesPlan>(lsc, lrows);
      const Plan r_ie = std::make_shared<ValuesPlan>(rsc, rrows);
      const Expression le2 =
          ovf_left ? t2_plus_5 : ColumnValueExp(ColumnName("l", "t2"));
      const Expression re2 =
          ovf_left ? ColumnValueExp(ColumnName("r", "s2")) : s2_plus_5;
      const Expression pred = ovf_left
                                  ? (rev_order ? left_ovf_rev : left_ovf_pred)
                                  : (rev_order ? right_ovf_rev : ovf_pred);
      for (const JoinKind kind : kinds) {
        Plan ie_plan = std::make_shared<BandJoinPlan>(
            l_ie, std::vector<ColumnName>{ColumnName("l", "t1")}, r_ie,
            std::vector<ColumnName>{ColumnName("r", "s1")}, kind,
            BinaryOperation::kGreaterThanEquals, le2, re2,
            BinaryOperation::kLessThanEquals, pred);
        auto cj_plan = std::make_shared<ProductPlan>(l_ie, r_ie, kind);
        cj_plan->SetJoinNotes({}, pred);
        cj_plan->PreferBatchNestedLoop();
        Executor ie_ex = ie_plan->EmitExecutor(ctx);
        Executor cj_ex = cj_plan->EmitExecutor(ctx);
        const std::vector<Row> ie_out = Drain(ie_ex.get());
        const std::vector<Row> cj_out = Drain(cj_ex.get());
        ASSERT_EQ(ie_ex->GetStatus().ok(), cj_ex->GetStatus().ok())
            << "spill=" << spill << " trial=" << trial
            << " ovf_left=" << ovf_left << " rev=" << rev_order
            << " kind=" << static_cast<int>(kind)
            << " ie=" << ie_ex->GetStatus() << " cj=" << cj_ex->GetStatus();
        if (ie_ex->GetStatus().ok()) {
          if (kind == JoinKind::kSemi || kind == JoinKind::kAnti) {
            EXPECT_EQ(OptIntSingle(ie_out), OptIntSingle(cj_out));
          } else {
            EXPECT_EQ(OptIntPairs(ie_out, 0, 4), OptIntPairs(cj_out, 0, 4));
          }
        }
      }
    }
  }

  // Targeted regression: NULL-k2 right row with overflowing left_expr2 (INNER
  // raises since op1 is TRUE and op2 errors), and INNER NULL-k1 suppresses op2
  // error matching BandJoin/cross-join.
  {
    const Plan lp_t = std::make_shared<ValuesPlan>(
        lsc, std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{2}),
                                   Value(std::numeric_limits<int64_t>::max()),
                                   Value(int64_t{0})})});
    const Plan rp_null_k2 = std::make_shared<ValuesPlan>(
        rsc, std::vector<Row>{Row({Value(int64_t{9}), Value(int64_t{1}),
                                   Value(), Value(int64_t{0})})});
    Plan p = std::make_shared<BandJoinPlan>(
        lp_t, std::vector<ColumnName>{ColumnName("l", "t1")}, rp_null_k2,
        std::vector<ColumnName>{ColumnName("r", "s1")}, JoinKind::kInner,
        BinaryOperation::kGreaterThanEquals, t2_plus_5,
        ColumnValueExp(ColumnName("r", "s2")), BinaryOperation::kLessThanEquals,
        left_ovf_pred);
    Executor ex = p->EmitExecutor(ctx);
    (void)Drain(ex.get());
    EXPECT_NE(ex->GetStatus(), Status::kSuccess);
  }
  {
    const Plan lp_null_k1_ovf = std::make_shared<ValuesPlan>(
        lsc, std::vector<Row>{Row({Value(int64_t{2}), Value(),
                                   Value(std::numeric_limits<int64_t>::max()),
                                   Value(int64_t{0})})});
    const Plan rp_nonempty = std::make_shared<ValuesPlan>(
        rsc, std::vector<Row>{Row({Value(int64_t{9}), Value(int64_t{10}),
                                   Value(int64_t{20}), Value(int64_t{0})})});
    Plan inner_sup = std::make_shared<BandJoinPlan>(
        lp_null_k1_ovf, std::vector<ColumnName>{ColumnName("l", "t1")},
        rp_nonempty, std::vector<ColumnName>{ColumnName("r", "s1")},
        JoinKind::kInner, BinaryOperation::kGreaterThanEquals, t2_plus_5,
        ColumnValueExp(ColumnName("r", "s2")), BinaryOperation::kLessThanEquals,
        left_ovf_pred);
    Executor ie_in = inner_sup->EmitExecutor(ctx);
    EXPECT_TRUE(Drain(ie_in.get()).empty());
    EXPECT_EQ(ie_in->GetStatus(), Status::kSuccess);

    Plan left_raise = std::make_shared<BandJoinPlan>(
        lp_null_k1_ovf, std::vector<ColumnName>{ColumnName("l", "t1")},
        rp_nonempty, std::vector<ColumnName>{ColumnName("r", "s1")},
        JoinKind::kLeftOuter, BinaryOperation::kGreaterThanEquals, t2_plus_5,
        ColumnValueExp(ColumnName("r", "s2")), BinaryOperation::kLessThanEquals,
        left_ovf_pred);
    Executor ie_lo = left_raise->EmitExecutor(ctx);
    (void)Drain(ie_lo.get());
    EXPECT_NE(ie_lo->GetStatus(), Status::kSuccess);

    const Plan rp_both = std::make_shared<ValuesPlan>(
        rsc, std::vector<Row>{Row({Value(int64_t{9}), Value(int64_t{5}),
                                   Value(int64_t{1}), Value(int64_t{0})}),
                              Row({Value(int64_t{10}), Value(),
                                   Value(int64_t{1}), Value(int64_t{0})})});
    const Plan lp_zero = std::make_shared<ValuesPlan>(
        lsc, std::vector<Row>{Row({Value(int64_t{3}), Value(int64_t{0}),
                                   Value(std::numeric_limits<int64_t>::max()),
                                   Value(int64_t{0})})});
    Plan mixed_left = std::make_shared<BandJoinPlan>(
        lp_zero, std::vector<ColumnName>{ColumnName("l", "t1")}, rp_both,
        std::vector<ColumnName>{ColumnName("r", "s1")}, JoinKind::kLeftOuter,
        BinaryOperation::kGreaterThanEquals, t2_plus_5,
        ColumnValueExp(ColumnName("r", "s2")), BinaryOperation::kLessThanEquals,
        left_ovf_pred);
    Executor ie_ml = mixed_left->EmitExecutor(ctx);
    (void)Drain(ie_ml.get());
    EXPECT_NE(ie_ml->GetStatus(), Status::kSuccess);
  }

  // INNER differential check with a throwing third conjunct (l.v + r.w > 0)
  // placed last and first, matching OocCrossJoin (EvalJoinPair tolerant INNER).
  {
    const Expression res3 = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "v")),
                            BinaryOperation::kAdd,
                            ColumnValueExp(ColumnName("r", "w"))),
        BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
    const Expression k_conj = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t1")),
                            BinaryOperation::kGreaterThanEquals,
                            ColumnValueExp(ColumnName("r", "s1"))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "t2")),
                            BinaryOperation::kLessThanEquals,
                            ColumnValueExp(ColumnName("r", "s2"))));
    const std::vector<Expression> preds = {
        BinaryExpressionExp(k_conj, BinaryOperation::kAnd, res3),
        BinaryExpressionExp(res3, BinaryOperation::kAnd, k_conj)};
    const Plan l_false = std::make_shared<ValuesPlan>(
        lsc, std::vector<Row>{
                 Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{10}),
                      Value(std::numeric_limits<int64_t>::max())})});
    const Plan l_true = std::make_shared<ValuesPlan>(
        lsc, std::vector<Row>{
                 Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{5}),
                      Value(std::numeric_limits<int64_t>::max())})});
    const Plan r_ovf = std::make_shared<ValuesPlan>(
        rsc, std::vector<Row>{Row({Value(int64_t{9}), Value(int64_t{5}),
                                   Value(int64_t{10}), Value(int64_t{5})})});
    for (const Plan& l_side : {l_false, l_true}) {
      for (const Expression& p : preds) {
        Plan ie_plan = std::make_shared<BandJoinPlan>(
            l_side, std::vector<ColumnName>{ColumnName("l", "t1")}, r_ovf,
            std::vector<ColumnName>{ColumnName("r", "s1")}, JoinKind::kInner,
            BinaryOperation::kGreaterThanEquals,
            ColumnValueExp(ColumnName("l", "t2")),
            ColumnValueExp(ColumnName("r", "s2")),
            BinaryOperation::kLessThanEquals, p);
        auto cj_plan =
            std::make_shared<ProductPlan>(l_side, r_ovf, JoinKind::kInner);
        cj_plan->SetJoinNotes({}, p);
        cj_plan->PreferBatchNestedLoop();
        Executor ie_ex = ie_plan->EmitExecutor(ctx);
        Executor cj_ex = cj_plan->EmitExecutor(ctx);
        const std::vector<Row> ie_out = Drain(ie_ex.get());
        const std::vector<Row> cj_out = Drain(cj_ex.get());
        ASSERT_EQ(ie_ex->GetStatus().ok(), cj_ex->GetStatus().ok())
            << "ie=" << ie_ex->GetStatus() << " cj=" << cj_ex->GetStatus();
        if (ie_ex->GetStatus().ok()) {
          EXPECT_EQ(OptIntPairs(ie_out, 0, 4), OptIntPairs(cj_out, 0, 4));
        }
      }
    }
  }

  EXPECT_TRUE(ctx.PreCommit().ok());
  db->DeleteAll();
}

}  // namespace tinylamb
