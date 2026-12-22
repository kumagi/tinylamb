/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/implementation_rules.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "index/index_schema.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using cascades::BestPlan;
using cascades::GroupId;
using cascades::ImplementationRule;
using cascades::ImplementationRuleSet;
using cascades::LogicalExpression;
using cascades::LogicalOperator;
using cascades::Memo;
using cascades::PhysicalProperties;
using cascades::PlanAlternative;
using cascades::RuleContext;

const ImplementationRule& FindRule(std::string_view name) {
  for (const ImplementationRule& rule : DefaultImplementationRules().Rules()) {
    if (rule.Name() == name) {
      return rule;
    }
  }
  ADD_FAILURE() << "missing implementation rule: " << name;
  return DefaultImplementationRules().Rules().front();
}

Expression MakeEq(std::string_view lt, std::string_view lc, std::string_view rt,
                  std::string_view rc,
                  BinaryOperation op = BinaryOperation::kEquals) {
  return BinaryExpressionExp(
      ColumnValueExp(ColumnName(std::string(lt), std::string(lc))), op,
      ColumnValueExp(ColumnName(std::string(rt), std::string(rc))));
}

Expression MakeExistsSubquery(std::string_view outer_tbl,
                              std::string_view outer_col) {
  Expression sub_pred = MakeEq("s", "k", outer_tbl, outer_col);
  auto sub = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression("1", ConstantValueExp(Value(int64_t{1})))},
      std::vector<std::string>{"s"}, std::move(sub_pred));
  return QueryExpressionExp(std::move(sub), nullptr, /*exists=*/true,
                            /*negated=*/false);
}

class ImplementationRulesTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSIGN_OR_ASSERT_FAIL(
        std::unique_ptr<Database>, db,
        Database::Create("impl_rules_test-" + RandomString()));
    db_ = std::move(db);

    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, dim,
        db_->CreateTable(ctx, Schema("dim", {Column("k", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, fact,
        db_->CreateTable(ctx,
                         Schema("fact", {Column("k", ValueType::kInt64),
                                         Column("v", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, other,
        db_->CreateTable(ctx,
                         Schema("other", {Column("k", ValueType::kInt64),
                                          Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 5; ++i) {
      ASSERT_SUCCESS(
          dim.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
    }
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          fact.Insert(ctx.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
      ASSERT_SUCCESS(
          other.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateIndex(
        ctx, "fact",
        IndexSchema("idx_fact_k", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  void TearDown() override {
    if (db_ != nullptr) {
      db_->DeleteAll();
    }
  }

  static Plan MakeValuesLeaf(std::string_view rel) {
    return std::make_shared<ValuesPlan>(
        Schema(std::string(rel), {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kInt64)}),
        std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                         Row({Value(int64_t{2}), Value(int64_t{20})})});
  }

  std::unique_ptr<Database> db_;
};

TEST_F(ImplementationRulesTest, DefaultRuleSetHas44ConsolidatedRules) {
  const ImplementationRuleSet& rules = DefaultImplementationRules();

  EXPECT_EQ(rules.Rules().size(), 44U);
  for (const std::string_view present :
       {"sort", "outer_hash_join", "outer_merge_join", "nested_loop_join",
        "outer_nested_loop", "semi_nested_loop", "anti_nested_loop",
        "mark_single_join"}) {
    EXPECT_TRUE(rules.Contains(present)) << present;
  }
  for (const std::string_view removed :
       {"sort_external_merge", "batch_nested_loop", "batch_nested_loop_outer",
        "batch_nested_loop_semi", "batch_nested_loop_anti"}) {
    EXPECT_FALSE(rules.Contains(removed)) << removed;
  }
}

TEST_F(ImplementationRulesTest, OuterHashAndOuterMergeAreIndependentRules) {
  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  const std::vector<BestPlan> children{
      BestPlan{.plan = MakeValuesLeaf("l"), .estimated_rows = 10.0},
      BestPlan{.plan = MakeValuesLeaf("r"), .estimated_rows = 20.0}};
  const ImplementationRule& outer_hash = FindRule("outer_hash_join");
  const ImplementationRule& outer_merge = FindRule("outer_merge_join");
  const std::vector<std::pair<uint8_t, JoinKind>> kinds{
      {0, JoinKind::kLeftOuter},
      {1, JoinKind::kRightOuter},
      {2, JoinKind::kFullOuter}};

  for (const auto& [jt, expected_kind] : kinds) {
    SCOPED_TRACE(static_cast<int>(jt));
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kOuterJoin;
    le.join_type = jt;
    le.predicate = MakeEq("l", "k", "r", "k");

    const auto hash_alts = outer_hash.Apply(
        memo, root, le, children, PhysicalProperties{}, RuleContext::Empty());
    const auto merge_alts = outer_merge.Apply(
        memo, root, le, children, PhysicalProperties{}, RuleContext::Empty());

    ASSERT_EQ(hash_alts.size(), 1U);
    const auto prod =
        std::dynamic_pointer_cast<ProductPlan>(hash_alts.front().plan);
    ASSERT_NE(prod, nullptr);
    EXPECT_EQ(prod->Kind(), expected_kind);
    EXPECT_EQ(std::dynamic_pointer_cast<MergeJoinPlan>(hash_alts.front().plan),
              nullptr);

    ASSERT_EQ(merge_alts.size(), 1U);
    const auto merge =
        std::dynamic_pointer_cast<MergeJoinPlan>(merge_alts.front().plan);
    ASSERT_NE(merge, nullptr);
    EXPECT_EQ(merge->Kind(), expected_kind);

    PhysicalProperties need_pos;
    need_pos.require_row_position = true;
    EXPECT_TRUE(
        outer_hash
            .Apply(memo, root, le, children, need_pos, RuleContext::Empty())
            .empty());
    EXPECT_TRUE(
        outer_merge
            .Apply(memo, root, le, children, need_pos, RuleContext::Empty())
            .empty());

    le.predicate =
        MakeEq("l", "k", "r", "k", BinaryOperation::kIsNotDistinctFrom);
    const auto ns_hash = outer_hash.Apply(
        memo, root, le, children, PhysicalProperties{}, RuleContext::Empty());
    const auto ns_merge = outer_merge.Apply(
        memo, root, le, children, PhysicalProperties{}, RuleContext::Empty());
    ASSERT_EQ(ns_hash.size(), 1U);
    const auto ns_prod =
        std::dynamic_pointer_cast<ProductPlan>(ns_hash.front().plan);
    ASSERT_NE(ns_prod, nullptr);
    EXPECT_EQ(ns_prod->KeyNullSafe(), (std::vector<bool>{true}));
    EXPECT_TRUE(ns_merge.empty());
  }
}

TEST_F(ImplementationRulesTest,
       OuterNestedLoopCoversAllOuterKindsAndEquiSubqueryGap) {
  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  const std::vector<BestPlan> children{
      BestPlan{.plan = MakeValuesLeaf("l"), .estimated_rows = 10.0},
      BestPlan{.plan = MakeValuesLeaf("r"), .estimated_rows = 20.0}};
  const ImplementationRule& outer_nl = FindRule("outer_nested_loop");
  const ImplementationRule& outer_hash = FindRule("outer_hash_join");
  const ImplementationRule& outer_merge = FindRule("outer_merge_join");
  ImplementationRuleSet no_outer_hash = DefaultImplementationRules();
  ASSERT_TRUE(no_outer_hash.Remove("outer_hash_join"));
  RuleContext no_hash_ctx;
  no_hash_ctx.implementation_rules = &no_outer_hash;
  const Expression equi = MakeEq("l", "k", "r", "k");
  const Expression non_equi =
      MakeEq("l", "k", "r", "k", BinaryOperation::kLessThan);
  const Expression equi_subq = BinaryExpressionExp(
      equi, BinaryOperation::kAnd, MakeExistsSubquery("r", "k"));
  const std::vector<std::pair<uint8_t, JoinKind>> kinds{
      {0, JoinKind::kLeftOuter},
      {1, JoinKind::kRightOuter},
      {2, JoinKind::kFullOuter}};

  for (const auto& [jt, expected_kind] : kinds) {
    SCOPED_TRACE(static_cast<int>(jt));
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kOuterJoin;
    le.join_type = jt;

    le.predicate = equi;
    EXPECT_TRUE(outer_nl
                    .Apply(memo, root, le, children, PhysicalProperties{},
                           RuleContext::Empty())
                    .empty());
    const auto fb = outer_nl.Apply(memo, root, le, children,
                                   PhysicalProperties{}, no_hash_ctx);
    ASSERT_EQ(fb.size(), 1U);
    const auto fb_prod = std::dynamic_pointer_cast<ProductPlan>(fb[0].plan);
    ASSERT_NE(fb_prod, nullptr);
    EXPECT_EQ(fb_prod->Kind(), expected_kind);
    EXPECT_TRUE(fb_prod->PrefersBatchNestedLoop());

    le.predicate = non_equi;
    const auto ne = outer_nl.Apply(memo, root, le, children,
                                   PhysicalProperties{}, RuleContext::Empty());
    ASSERT_EQ(ne.size(), 1U);
    const auto ne_prod = std::dynamic_pointer_cast<ProductPlan>(ne[0].plan);
    ASSERT_NE(ne_prod, nullptr);
    EXPECT_EQ(ne_prod->Kind(), expected_kind);
    EXPECT_TRUE(ne_prod->PrefersBatchNestedLoop());

    le.predicate = equi_subq;
    EXPECT_TRUE(outer_hash
                    .Apply(memo, root, le, children, PhysicalProperties{},
                           RuleContext::Empty())
                    .empty());
    EXPECT_TRUE(outer_merge
                    .Apply(memo, root, le, children, PhysicalProperties{},
                           RuleContext::Empty())
                    .empty());
    const auto sq = outer_nl.Apply(memo, root, le, children,
                                   PhysicalProperties{}, RuleContext::Empty());
    ASSERT_EQ(sq.size(), 1U);
    const auto sq_prod = std::dynamic_pointer_cast<ProductPlan>(sq[0].plan);
    ASSERT_NE(sq_prod, nullptr);
    EXPECT_EQ(sq_prod->Kind(), expected_kind);
    EXPECT_TRUE(sq_prod->PrefersBatchNestedLoop());
    EXPECT_NE(sq_prod->ResidualNote(), nullptr);
  }

  LogicalExpression bad = memo.Get(root).expressions.front();
  bad.operation = LogicalOperator::kOuterJoin;
  bad.join_type = 3;
  bad.predicate = non_equi;
  EXPECT_TRUE(outer_nl
                  .Apply(memo, root, bad, children, PhysicalProperties{},
                         RuleContext::Empty())
                  .empty());
  bad.join_type = 0;
  bad.predicate = std::nullopt;
  EXPECT_TRUE(outer_nl
                  .Apply(memo, root, bad, children, PhysicalProperties{},
                         RuleContext::Empty())
                  .empty());
}

TEST_F(ImplementationRulesTest,
       SemiAndAntiNestedLoopConsolidationAndNullAwareGuard) {
  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  const std::vector<BestPlan> children{
      BestPlan{.plan = MakeValuesLeaf("l"), .estimated_rows = 10.0},
      BestPlan{.plan = MakeValuesLeaf("r"), .estimated_rows = 20.0}};
  const Expression equi = MakeEq("l", "k", "r", "k");
  const Expression non_equi =
      MakeEq("l", "k", "r", "k", BinaryOperation::kLessThan);
  const Expression equi_subq = BinaryExpressionExp(
      equi, BinaryOperation::kAnd, MakeExistsSubquery("r", "k"));

  struct Case {
    LogicalOperator op;
    JoinKind kind;
    std::string_view nl_name;
    std::string_view hash_name;
    std::string_view merge_name;
  };
  const std::vector<Case> cases{
      {LogicalOperator::kSemiJoin, JoinKind::kSemi, "semi_nested_loop",
       "semi_hash_join", "semi_merge_join"},
      {LogicalOperator::kAntiJoin, JoinKind::kAnti, "anti_nested_loop",
       "anti_hash_join", "anti_merge_join"},
  };

  for (const Case& tc : cases) {
    SCOPED_TRACE(tc.nl_name);
    const ImplementationRule& nl = FindRule(tc.nl_name);
    const ImplementationRule& hj = FindRule(tc.hash_name);
    const ImplementationRule& mj = FindRule(tc.merge_name);
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = tc.op;
    le.join_type = 0;

    le.predicate = equi;
    EXPECT_TRUE(nl.Apply(memo, root, le, children, PhysicalProperties{},
                         RuleContext::Empty())
                    .empty());

    le.predicate = non_equi;
    const auto ne = nl.Apply(memo, root, le, children, PhysicalProperties{},
                             RuleContext::Empty());
    ASSERT_EQ(ne.size(), 1U);
    const auto ne_prod = std::dynamic_pointer_cast<ProductPlan>(ne[0].plan);
    ASSERT_NE(ne_prod, nullptr);
    EXPECT_EQ(ne_prod->Kind(), tc.kind);
    EXPECT_TRUE(ne_prod->PrefersBatchNestedLoop());

    le.predicate = equi_subq;
    EXPECT_TRUE(hj.Apply(memo, root, le, children, PhysicalProperties{},
                         RuleContext::Empty())
                    .empty());
    EXPECT_TRUE(mj.Apply(memo, root, le, children, PhysicalProperties{},
                         RuleContext::Empty())
                    .empty());
    const auto sq = nl.Apply(memo, root, le, children, PhysicalProperties{},
                             RuleContext::Empty());
    ASSERT_EQ(sq.size(), 1U);
    const auto sq_prod = std::dynamic_pointer_cast<ProductPlan>(sq[0].plan);
    ASSERT_NE(sq_prod, nullptr);
    EXPECT_EQ(sq_prod->Kind(), tc.kind);
    EXPECT_TRUE(sq_prod->PrefersBatchNestedLoop());

    le.predicate = ConstantValueExp(Value(false));
    EXPECT_TRUE(nl.Apply(memo, root, le, children, PhysicalProperties{},
                         RuleContext::Empty())
                    .empty());
    le.predicate = ConstantValueExp(Value());
    EXPECT_TRUE(nl.Apply(memo, root, le, children, PhysicalProperties{},
                         RuleContext::Empty())
                    .empty());
  }

  const ImplementationRule& anti_nl = FindRule("anti_nested_loop");
  LogicalExpression naa = memo.Get(root).expressions.front();
  naa.operation = LogicalOperator::kAntiJoin;
  naa.join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti);
  for (const Expression& pred : {non_equi, equi_subq}) {
    naa.predicate = pred;
    EXPECT_TRUE(anti_nl
                    .Apply(memo, root, naa, children, PhysicalProperties{},
                           RuleContext::Empty())
                    .empty());
  }
}

TEST_F(ImplementationRulesTest, NestedLoopJoinMergesPlainCrossAndBatchNonEqui) {
  const ImplementationRule& nl = FindRule("nested_loop_join");
  const Expression equi = MakeEq("l", "k", "r", "k");
  const Expression non_equi =
      MakeEq("l", "k", "r", "k", BinaryOperation::kLessThan);
  const Expression equi_subq = BinaryExpressionExp(
      equi, BinaryOperation::kAnd, MakeExistsSubquery("r", "k"));
  const Plan lp = MakeValuesLeaf("l");
  const Plan rp = MakeValuesLeaf("r");
  const std::vector<BestPlan> children{
      BestPlan{.plan = lp, .estimated_rows = 10.0},
      BestPlan{.plan = rp, .estimated_rows = 20.0}};

  Memo plain_memo;
  const GroupId plain_root = plain_memo.Build({"l", "r"});
  LogicalExpression le = plain_memo.Get(plain_root).expressions.front();
  le.operation = LogicalOperator::kJoin;
  le.join_type = 0;

  le.predicate = non_equi;
  const auto ne = nl.Apply(plain_memo, plain_root, le, children,
                           PhysicalProperties{}, RuleContext::Empty());
  ASSERT_EQ(ne.size(), 1U);
  const auto ne_sel = std::dynamic_pointer_cast<SelectionPlan>(ne[0].plan);
  ASSERT_NE(ne_sel, nullptr);
  const auto ne_prod = std::dynamic_pointer_cast<ProductPlan>(ne_sel->Src());
  ASSERT_NE(ne_prod, nullptr);
  EXPECT_TRUE(ne_prod->PrefersBatchNestedLoop());

  const std::vector<BestPlan> zero_unmeasured{
      BestPlan{.plan = lp, .estimated_rows = 0.0},
      BestPlan{.plan = rp, .estimated_rows = 0.0}};
  const auto zero_ne = nl.Apply(plain_memo, plain_root, le, zero_unmeasured,
                                PhysicalProperties{}, RuleContext::Empty());
  ASSERT_EQ(zero_ne.size(), 1U);
  EXPECT_DOUBLE_EQ(zero_ne[0].local_cost, 0.8);

  const std::vector<BestPlan> empty_left{
      BestPlan{.plan = std::make_shared<EmptyPlan>(lp), .estimated_rows = 0.0},
      BestPlan{.plan = rp, .estimated_rows = 0.0}};
  const auto empty_ne = nl.Apply(plain_memo, plain_root, le, empty_left,
                                 PhysicalProperties{}, RuleContext::Empty());
  ASSERT_EQ(empty_ne.size(), 1U);
  EXPECT_DOUBLE_EQ(empty_ne[0].local_cost, 0.0);

  for (const Expression& pred : {equi, equi_subq}) {
    le.predicate = pred;
    EXPECT_TRUE(nl.Apply(plain_memo, plain_root, le, children,
                         PhysicalProperties{}, RuleContext::Empty())
                    .empty());
  }

  le.predicate = std::nullopt;
  const auto cross = nl.Apply(plain_memo, plain_root, le, children,
                              PhysicalProperties{}, RuleContext::Empty());
  ASSERT_EQ(cross.size(), 1U);
  const auto cross_prod = std::dynamic_pointer_cast<ProductPlan>(cross[0].plan);
  ASSERT_NE(cross_prod, nullptr);
  EXPECT_FALSE(cross_prod->PrefersBatchNestedLoop());

  le.predicate = ConstantValueExp(Value(true));
  const auto on_true = nl.Apply(plain_memo, plain_root, le, children,
                                PhysicalProperties{}, RuleContext::Empty());
  ASSERT_EQ(on_true.size(), 1U);
  const auto on_true_sel =
      std::dynamic_pointer_cast<SelectionPlan>(on_true[0].plan);
  ASSERT_NE(on_true_sel, nullptr);
  const auto on_true_prod =
      std::dynamic_pointer_cast<ProductPlan>(on_true_sel->Src());
  ASSERT_NE(on_true_prod, nullptr);
  EXPECT_FALSE(on_true_prod->PrefersBatchNestedLoop());

  Memo eq_memo;
  const GroupId eq_root = eq_memo.Build({"l", "r"}, {{equi, {"l", "r"}}});
  LogicalExpression eq_le = eq_memo.Get(eq_root).expressions.front();
  eq_le.operation = LogicalOperator::kJoin;
  eq_le.join_type = 0;
  eq_le.predicate = std::nullopt;
  EXPECT_TRUE(nl.Apply(eq_memo, eq_root, eq_le, children, PhysicalProperties{},
                       RuleContext::Empty())
                  .empty());
  eq_le.predicate = ConstantValueExp(Value(true));
  EXPECT_TRUE(nl.Apply(eq_memo, eq_root, eq_le, children, PhysicalProperties{},
                       RuleContext::Empty())
                  .empty());

  for (const JoinKind special : {JoinKind::kMark, JoinKind::kSingle}) {
    le.join_type = static_cast<uint8_t>(special);
    le.predicate = non_equi;
    EXPECT_TRUE(nl.Apply(plain_memo, plain_root, le, children,
                         PhysicalProperties{}, RuleContext::Empty())
                    .empty());
  }
}

TEST_F(ImplementationRulesTest,
       HashJoinEmitsSingleModeCandidateAndModeIndependentLeftBuild) {
  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  const Plan lp = MakeValuesLeaf("l");
  const Plan rp = MakeValuesLeaf("r");
  const Expression equi = MakeEq("l", "k", "r", "k");
  const ImplementationRule& hj = FindRule("hash_join");

  LogicalExpression inner = memo.Get(root).expressions.front();
  inner.operation = LogicalOperator::kJoin;
  inner.predicate = equi;
  const std::vector<BestPlan> inner_children{
      BestPlan{.plan = lp, .estimated_rows = 100.0},
      BestPlan{.plan = rp, .estimated_rows = 100.0}};
  RuleContext fit_ctx;
  fit_ctx.operator_memory_budget_bytes = size_t{1} << 30;
  RuleContext spill_ctx;
  spill_ctx.operator_memory_budget_bytes = 64;

  const auto fit_alts = hj.Apply(memo, root, inner, inner_children,
                                 PhysicalProperties{}, fit_ctx);
  const auto spill_alts = hj.Apply(memo, root, inner, inner_children,
                                   PhysicalProperties{}, spill_ctx);

  ASSERT_EQ(fit_alts.size(), 1U);
  ASSERT_EQ(spill_alts.size(), 1U);
  const auto fit_prod =
      std::dynamic_pointer_cast<ProductPlan>(fit_alts[0].plan);
  const auto spill_prod =
      std::dynamic_pointer_cast<ProductPlan>(spill_alts[0].plan);
  ASSERT_NE(fit_prod, nullptr);
  ASSERT_NE(spill_prod, nullptr);
  EXPECT_EQ(fit_prod->GetHashJoinMode(), HashJoinMode::kInMemory);
  EXPECT_EQ(spill_prod->GetHashJoinMode(), HashJoinMode::kHybrid);
  // 100*1.5 build + 100*1.0 probe + (5000-200)*1.0 excess output emission
  // (stat-less ValuesPlan defaults to 5000 estimated join rows).
  EXPECT_DOUBLE_EQ(fit_alts[0].local_cost, 5050.0);
  EXPECT_GT(spill_alts[0].local_cost, fit_alts[0].local_cost);

  const std::vector<BestPlan> skew_children{
      BestPlan{.plan = lp, .estimated_rows = 10.0},
      BestPlan{.plan = rp, .estimated_rows = 1000.0}};
  RuleContext mid_ctx;
  mid_ctx.operator_memory_budget_bytes = 4096;
  for (const auto& [op, name] :
       std::vector<std::pair<LogicalOperator, std::string_view>>{
           {LogicalOperator::kSemiJoin, "semi_hash_join"},
           {LogicalOperator::kAntiJoin, "anti_hash_join"}}) {
    SCOPED_TRACE(name);
    const ImplementationRule& rule = FindRule(name);
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = op;
    le.join_type = 0;
    le.predicate = equi;

    const auto check_modes = [&](const RuleContext& rctx,
                                 HashJoinMode want_right_mode,
                                 HashJoinMode want_left_mode) {
      const auto alts =
          rule.Apply(memo, root, le, skew_children, PhysicalProperties{}, rctx);
      ASSERT_EQ(alts.size(), 2U);
      const auto rb = std::dynamic_pointer_cast<ProductPlan>(alts[0].plan);
      const auto lb = std::dynamic_pointer_cast<ProductPlan>(alts[1].plan);
      ASSERT_NE(rb, nullptr);
      ASSERT_NE(lb, nullptr);
      EXPECT_FALSE(rb->BuildLeft());
      EXPECT_TRUE(lb->BuildLeft());
      EXPECT_EQ(rb->GetHashJoinMode(), want_right_mode);
      EXPECT_EQ(lb->GetHashJoinMode(), want_left_mode);
    };

    check_modes(fit_ctx, HashJoinMode::kInMemory, HashJoinMode::kInMemory);
    check_modes(mid_ctx, HashJoinMode::kHybrid, HashJoinMode::kInMemory);
    check_modes(spill_ctx, HashJoinMode::kHybrid, HashJoinMode::kHybrid);

    le.predicate =
        MakeEq("l", "k", "r", "k", BinaryOperation::kIsNotDistinctFrom);
    EXPECT_EQ(
        rule.Apply(memo, root, le, skew_children, PhysicalProperties{}, fit_ctx)
            .size(),
        1U);

    le.predicate = BinaryExpressionExp(
        equi, BinaryOperation::kAnd,
        MakeEq("l", "v", "r", "v", BinaryOperation::kLessThan));
    EXPECT_EQ(
        rule.Apply(memo, root, le, skew_children, PhysicalProperties{}, fit_ctx)
            .size(),
        1U);
  }

  LogicalExpression naa = memo.Get(root).expressions.front();
  naa.operation = LogicalOperator::kAntiJoin;
  naa.join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti);
  naa.predicate = equi;
  EXPECT_EQ(
      FindRule("anti_hash_join")
          .Apply(memo, root, naa, skew_children, PhysicalProperties{}, fit_ctx)
          .size(),
      1U);
}

TEST_F(ImplementationRulesTest,
       DynamicFilterProbeEligibilityIsSymmetricWithoutAnnotation) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim_tbl, ctx.GetTable("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl, ctx.GetTable("fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, other_tbl,
                        ctx.GetTable("other"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, dim_st,
                        ctx.GetStats("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fact_st,
                        ctx.GetStats("fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, other_st,
                        ctx.GetStats("other"));
  const Index& fact_idx = fact_tbl->GetIndex(0);

  const Plan dim_scan = std::make_shared<FullScanPlan>(*dim_tbl, *dim_st);
  const Plan fact_scan = std::make_shared<FullScanPlan>(*fact_tbl, *fact_st);
  const Plan other_scan = std::make_shared<FullScanPlan>(*other_tbl, *other_st);
  const Plan fact_idx_scan = std::make_shared<IndexScanPlan>(
      *fact_tbl, fact_idx, *fact_st, std::vector<Value>{}, std::vector<Value>{},
      true, ConstantValueExp(Value(true)));
  const Plan fact_ios = std::make_shared<IndexOnlyScanPlan>(
      *fact_tbl, fact_idx, *fact_st, std::vector<Value>{}, std::vector<Value>{},
      true, ConstantValueExp(Value(true)));
  const Plan fact_proj = std::make_shared<ProjectionPlan>(
      std::make_shared<RelationRenamePlan>(fact_scan, "fact", "fact"),
      std::vector<ColumnName>{ColumnName("fact", "k")});
  const Plan fact_wrapped = std::make_shared<SelectionPlan>(
      fact_proj, ConstantValueExp(Value(true)), fact_proj->GetStats());
  const Plan fact_inner_join = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "k")}, other_scan,
      std::vector<ColumnName>{ColumnName("other", "k")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  const Plan fact_semi_rb = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "k")}, other_scan,
      std::vector<ColumnName>{ColumnName("other", "k")},
      HashJoinMode::kInMemory, JoinKind::kSemi);
  auto fact_semi_lb = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "k")}, other_scan,
      std::vector<ColumnName>{ColumnName("other", "k")},
      HashJoinMode::kInMemory, JoinKind::kSemi);
  fact_semi_lb->PreferBuildLeft();
  const Plan fact_left_outer = std::make_shared<ProductPlan>(
      fact_scan, std::vector<ColumnName>{ColumnName("fact", "k")}, other_scan,
      std::vector<ColumnName>{ColumnName("other", "k")},
      HashJoinMode::kInMemory, JoinKind::kLeftOuter);
  auto fact_shared_cte =
      std::make_shared<RelationRenamePlan>(fact_scan, "fact", "fact");
  fact_shared_cte->SetSharedCte(true);
  const Plan fact_limited = std::make_shared<LimitPlan>(fact_scan, 100, 0);
  const Plan fact_values = MakeValuesLeaf("fact");

  const auto run_df =
      [&](std::string_view rule_name, LogicalOperator op, uint8_t jt,
          const Plan& lp, double lr, const Plan& rp, double rr,
          bool sample_left = false, bool sample_right = false,
          size_t budget = size_t{1} << 30) -> std::optional<bool> {
    Memo memo;
    const GroupId root = memo.Build({"dim", "fact"});
    const GroupId gl = memo.EnsureGroup({"dim"});
    const GroupId gr = memo.EnsureGroup({"fact"});
    memo.Get(gl).sample_barrier = sample_left;
    memo.Get(gr).sample_barrier = sample_right;
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = op;
    le.join_type = jt;
    le.predicate = MakeEq("dim", "k", "fact", "k");
    RuleContext rctx;
    rctx.operator_memory_budget_bytes = budget;
    const std::vector<BestPlan> children{
        BestPlan{.plan = lp, .estimated_rows = lr, .group = gl},
        BestPlan{.plan = rp, .estimated_rows = rr, .group = gr}};
    const auto alts = FindRule(rule_name).Apply(memo, root, le, children,
                                                PhysicalProperties{}, rctx);
    EXPECT_EQ(alts.size(), 1U);
    if (alts.empty()) {
      return std::nullopt;
    }
    const auto prod = std::dynamic_pointer_cast<ProductPlan>(alts[0].plan);
    EXPECT_NE(prod, nullptr);
    if (!prod || !prod->PrefersDynamicFilter()) {
      return std::nullopt;
    }
    return prod->DynamicFilterBuildsLeft();
  };

  for (const Plan& probe : {fact_scan, fact_idx_scan, fact_ios, fact_wrapped,
                            fact_inner_join, fact_semi_rb}) {
    EXPECT_EQ(run_df("hash_join", LogicalOperator::kJoin, 0, dim_scan, 5.0,
                     probe, 40000.0),
              std::optional<bool>(true));
    EXPECT_EQ(run_df("hash_join", LogicalOperator::kJoin, 0, probe, 40000.0,
                     dim_scan, 5.0),
              std::optional<bool>(false));
  }

  for (const Plan& rejected :
       {Plan(fact_semi_lb), fact_left_outer, Plan(fact_shared_cte),
        fact_limited, fact_values}) {
    EXPECT_EQ(run_df("hash_join", LogicalOperator::kJoin, 0, dim_scan, 5.0,
                     rejected, 40000.0),
              std::nullopt);
    EXPECT_EQ(run_df("hash_join", LogicalOperator::kJoin, 0, rejected, 40000.0,
                     dim_scan, 5.0),
              std::nullopt);
  }

  EXPECT_EQ(run_df("hash_join", LogicalOperator::kJoin, 0, dim_scan, 5.0,
                   fact_scan, 40000.0, false, /*sample_right=*/true),
            std::nullopt);
  EXPECT_EQ(run_df("hash_join", LogicalOperator::kJoin, 0, fact_scan, 40000.0,
                   dim_scan, 5.0, /*sample_left=*/true, false),
            std::nullopt);
  EXPECT_EQ(run_df("hash_join", LogicalOperator::kJoin, 0, dim_scan, 5.0,
                   fact_scan, 40000.0, false, false, /*budget=*/64),
            std::nullopt);

  EXPECT_EQ(run_df("semi_hash_join", LogicalOperator::kSemiJoin, 0, fact_scan,
                   40000.0, dim_scan, 5.0),
            std::optional<bool>(false));
  EXPECT_EQ(run_df("outer_hash_join", LogicalOperator::kOuterJoin, 0, dim_scan,
                   5.0, fact_scan, 40000.0),
            std::optional<bool>(true));
  EXPECT_EQ(run_df("outer_hash_join", LogicalOperator::kOuterJoin, 0, fact_scan,
                   40000.0, dim_scan, 5.0),
            std::nullopt);
  EXPECT_EQ(run_df("outer_hash_join", LogicalOperator::kOuterJoin, 1, fact_scan,
                   40000.0, dim_scan, 5.0),
            std::optional<bool>(false));
  EXPECT_EQ(run_df("outer_hash_join", LogicalOperator::kOuterJoin, 1, dim_scan,
                   5.0, fact_scan, 40000.0),
            std::nullopt);

  // The plan-stat build side (fact) is estimated to spill, while the cheap
  // product side fits: the dynamic filter flips the build to the fitting side
  // and the single candidate becomes an in-memory hash join.
  {
    const Plan wide_build = std::make_shared<ProductPlan>(other_scan, dim_scan);
    const ProductPlan undirected(
        fact_scan, std::vector<ColumnName>{ColumnName("fact", "k")}, wide_build,
        std::vector<ColumnName>{ColumnName("other", "k")},
        HashJoinMode::kInMemory, JoinKind::kInner);
    ASSERT_TRUE(undirected.BuildLeft());
    Memo memo;
    const GroupId root = memo.Build({"fact", "other", "dim"});
    const GroupId gl = memo.EnsureGroup({"fact"});
    const GroupId gr = memo.EnsureGroup({"other", "dim"});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.join_type = 0;
    le.predicate = MakeEq("fact", "k", "other", "k");
    RuleContext rctx;
    rctx.operator_memory_budget_bytes = size_t{64} << 10;
    const std::vector<BestPlan> children{
        BestPlan{.plan = fact_scan, .estimated_rows = 40000.0, .group = gl},
        BestPlan{.plan = wide_build, .estimated_rows = 5.0, .group = gr}};

    const auto alts =
        FindRule("hash_join")
            .Apply(memo, root, le, children, PhysicalProperties{}, rctx);

    ASSERT_EQ(alts.size(), 1U);
    const auto prod = std::dynamic_pointer_cast<ProductPlan>(alts[0].plan);
    ASSERT_NE(prod, nullptr);
    EXPECT_TRUE(prod->PrefersDynamicFilter());
    EXPECT_FALSE(prod->DynamicFilterBuildsLeft());
    EXPECT_FALSE(prod->BuildLeft());
    EXPECT_EQ(prod->GetHashJoinMode(), HashJoinMode::kInMemory);
  }

  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest, ScanAndIndexJoinEarlyExitsOnUnindexedInputs) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim_tbl, ctx.GetTable("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl, ctx.GetTable("fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, dim_st,
                        ctx.GetStats("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fact_st,
                        ctx.GetStats("fact"));
  RuleContext rctx;
  rctx.tables = {{"dim", dim_tbl}, {"fact", fact_tbl}};
  rctx.statistics = {{"dim", dim_st}, {"fact", fact_st}};

  Memo memo;
  const GroupId root = memo.Build({"dim", "fact"});
  const GroupId gdim = memo.EnsureGroup({"dim"});
  const GroupId gfact = memo.EnsureGroup({"fact"});
  memo.Get(gdim).filter = BinaryExpressionExp(
      ColumnValueExp(ColumnName("dim", "k")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{1})));
  const LogicalExpression dim_le{.operation = LogicalOperator::kScan,
                                 .table = "dim"};

  EXPECT_TRUE(FindRule("index_scan")
                  .Apply(memo, gdim, dim_le, {}, PhysicalProperties{}, rctx)
                  .empty());
  EXPECT_EQ(FindRule("full_scan")
                .Apply(memo, gdim, dim_le, {}, PhysicalProperties{}, rctx)
                .size(),
            1U);

  const Plan dim_scan = std::make_shared<FullScanPlan>(*dim_tbl, *dim_st);
  const Plan fact_scan = std::make_shared<FullScanPlan>(*fact_tbl, *fact_st);
  const ImplementationRule& idx_join = FindRule("index_join");

  LogicalExpression join_le{.operation = LogicalOperator::kJoin,
                            .children = {gdim, gfact},
                            .predicate = MakeEq("dim", "k", "fact", "k")};
  const std::vector<BestPlan> dim_fact{
      BestPlan{.plan = dim_scan, .estimated_rows = 5.0, .group = gdim},
      BestPlan{.plan = fact_scan, .estimated_rows = 200.0, .group = gfact}};
  EXPECT_FALSE(
      idx_join.Apply(memo, root, join_le, dim_fact, PhysicalProperties{}, rctx)
          .empty());

  join_le.predicate =
      MakeEq("dim", "k", "fact", "k", BinaryOperation::kIsNotDistinctFrom);
  EXPECT_TRUE(
      idx_join.Apply(memo, root, join_le, dim_fact, PhysicalProperties{}, rctx)
          .empty());

  join_le.predicate =
      MakeEq("dim", "k", "fact", "k", BinaryOperation::kLessThan);
  EXPECT_TRUE(
      idx_join.Apply(memo, root, join_le, dim_fact, PhysicalProperties{}, rctx)
          .empty());

  LogicalExpression rev_le{.operation = LogicalOperator::kJoin,
                           .children = {gfact, gdim},
                           .predicate = MakeEq("fact", "k", "dim", "k")};
  const std::vector<BestPlan> fact_dim{
      BestPlan{.plan = fact_scan, .estimated_rows = 200.0, .group = gfact},
      BestPlan{.plan = dim_scan, .estimated_rows = 5.0, .group = gdim}};
  EXPECT_TRUE(
      idx_join.Apply(memo, root, rev_le, fact_dim, PhysicalProperties{}, rctx)
          .empty());

  LogicalExpression non_base_le{.operation = LogicalOperator::kJoin,
                                .children = {gdim, root},
                                .predicate = MakeEq("dim", "k", "fact", "k")};
  EXPECT_TRUE(
      idx_join
          .Apply(memo, root, non_base_le, dim_fact, PhysicalProperties{}, rctx)
          .empty());

  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest, OrResidualDiscountsAlreadyAppliedEnvelopes) {
  TransactionContext w = db_->BeginContext();
  const Schema s1("n1", {Column("n_nationkey", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         Column("n_name", ValueType::kVarChar)});
  const Schema s2("n2", {Column("n_nationkey", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         Column("n_name", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, t1_w, db_->CreateTable(w, s1));
  ASSIGN_OR_ASSERT_FAIL(Table, t2_w, db_->CreateTable(w, s2));
  for (int64_t i = 0; i < 25; ++i) {
    ASSERT_SUCCESS(
        t1_w.Insert(w.txn_, Row({Value(i), Value("N" + std::to_string(i))}))
            .GetStatus());
    ASSERT_SUCCESS(
        t2_w.Insert(w.txn_, Row({Value(i), Value("N" + std::to_string(i))}))
            .GetStatus());
  }
  ASSERT_SUCCESS(db_->RefreshStatistics(w, "n1"));
  ASSERT_SUCCESS(db_->RefreshStatistics(w, "n2"));
  ASSERT_SUCCESS(w.PreCommit());

  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tn1, ctx.GetTable("n1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tn2, ctx.GetTable("n2"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st1,
                        ctx.GetStats("n1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st2,
                        ctx.GetStats("n2"));
  auto n1_scan = std::make_shared<FullScanPlan>(*tn1, *st1);
  auto n2_scan = std::make_shared<FullScanPlan>(*tn2, *st2);
  const auto eq_str = [](const char* rel, const char* col, const char* val) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(rel, col)),
                               BinaryOperation::kEquals,
                               ConstantValueExp(Value(std::string(val))));
  };
  const Expression env1 =
      BinaryExpressionExp(eq_str("n1", "n_name", "N0"), BinaryOperation::kOr,
                          eq_str("n1", "n_name", "N1"));
  const Expression env2 =
      BinaryExpressionExp(eq_str("n2", "n_name", "N0"), BinaryOperation::kOr,
                          eq_str("n2", "n_name", "N1"));
  const Expression or_res = BinaryExpressionExp(
      BinaryExpressionExp(eq_str("n1", "n_name", "N0"), BinaryOperation::kAnd,
                          eq_str("n2", "n_name", "N1")),
      BinaryOperation::kOr,
      BinaryExpressionExp(eq_str("n1", "n_name", "N1"), BinaryOperation::kAnd,
                          eq_str("n2", "n_name", "N0")));
  auto n1_sel = std::make_shared<SelectionPlan>(n1_scan, env1, *st1);
  auto n2_sel = std::make_shared<SelectionPlan>(n2_scan, env2, *st2);

  Memo memo;
  (void)memo.Build({"n1", "n2"});
  memo.SetTableSchemas({{"n1", s1}, {"n2", s2}});
  const GroupId g1 = memo.EnsureGroup({"n1"});
  const GroupId g2 = memo.EnsureGroup({"n2"});
  const GroupId gr = memo.EnsureDerivedGroup({"n1", "n2"}, "q7_or_res");
  memo.AddExpression(
      gr, {.operation = LogicalOperator::kCrossJoin, .children = {g1, g2}});
  const LogicalExpression le{.operation = LogicalOperator::kJoin,
                             .children = {g1, g2},
                             .predicate = or_res};
  const std::vector<BestPlan> kids_filtered{
      BestPlan{.plan = n1_sel,
               .estimated_rows = static_cast<double>(n1_sel->EmitRowCount()),
               .group = g1},
      BestPlan{.plan = n2_sel,
               .estimated_rows = static_cast<double>(n2_sel->EmitRowCount()),
               .group = g2}};
  const RuleContext rctx;
  const auto est_filtered =
      EstimateLogicalJoinCardinality(memo, gr, le, kids_filtered, rctx);
  ASSERT_TRUE(est_filtered.has_value());
  // With both 2/25 envelopes already applied, n1_sel x n2_sel has ~4 rows and
  // the disjoint 2-branch OR selects half of them (~2 rows, never ~0.16).
  EXPECT_GE(est_filtered->rows, 1.5);
  EXPECT_LE(est_filtered->rows, 2.5);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest, WindowRankingLimitLowersWithBoundedCost) {
  Memo memo;
  const GroupId leaf = memo.Build({"t"});
  const GroupId win_g = memo.EnsureDerivedGroup({"t"}, "win_rn");
  const Plan lp = MakeValuesLeaf("t");
  auto win_fn = std::make_shared<WindowFunctionCallExpression>();
  win_fn->function = "ROW_NUMBER";
  win_fn->order_by = {WindowOrderTerm{
      .expression = ColumnValueExp(ColumnName("t", "k")), .ascending = true}};
  const std::vector<NamedExpression> outs{NamedExpression("rn", win_fn)};
  LogicalExpression le{.operation = LogicalOperator::kWindow,
                       .children = {leaf},
                       .target_list = outs};
  LogicalExpression le_k2 = le;
  le_k2.ranking_limit = 2;
  LogicalExpression le_k5 = le;
  le_k5.ranking_limit = 5;
  EXPECT_NE(le.Fingerprint(), le_k2.Fingerprint());
  EXPECT_NE(le_k2.Fingerprint(), le_k5.Fingerprint());
  ASSERT_TRUE(memo.AddExpression(win_g, le));

  const ImplementationRule& rule = FindRule("window");
  const std::vector<BestPlan> children{
      BestPlan{.plan = lp, .estimated_rows = 1000.0}};
  RuleContext ctx;
  ctx.operator_memory_budget_bytes = size_t{1} << 30;

  const auto unbounded =
      rule.Apply(memo, win_g, le, children, PhysicalProperties{}, ctx);
  le.ranking_limit = 2;
  const auto k2 =
      rule.Apply(memo, win_g, le, children, PhysicalProperties{}, ctx);
  le.ranking_limit = 0;
  const auto k0 =
      rule.Apply(memo, win_g, le, children, PhysicalProperties{}, ctx);

  ASSERT_EQ(unbounded.size(), 1U);
  ASSERT_EQ(k2.size(), 1U);
  ASSERT_EQ(k0.size(), 1U);
  EXPECT_EQ(static_cast<const WindowPlan&>(*k2[0].plan).RankingLimit(),
            std::optional<size_t>{2});
  EXPECT_LT(k2[0].local_cost, unbounded[0].local_cost);
  EXPECT_EQ(static_cast<const WindowPlan&>(*k0[0].plan).RankingLimit(),
            std::optional<size_t>{0});
  EXPECT_DOUBLE_EQ(k0[0].local_cost, 0.0);
}

TEST_F(ImplementationRulesTest,
       MarkSingleJoinPrefersHashWithEquiKeysAndCrossOtherwise) {
  const ImplementationRule& rule = FindRule("mark_single_join");
  const Plan lp = MakeValuesLeaf("l");
  const Plan rp = MakeValuesLeaf("r");
  const std::vector<BestPlan> children{
      BestPlan{.plan = lp, .estimated_rows = 10.0},
      BestPlan{.plan = rp, .estimated_rows = 10.0}};
  const Expression equi = MakeEq("l", "k", "r", "k");
  const Expression non_equi =
      MakeEq("l", "k", "r", "k", BinaryOperation::kLessThan);

  for (const JoinKind kind : {JoinKind::kMark, JoinKind::kSingle}) {
    SCOPED_TRACE(static_cast<int>(kind));
    Memo memo;
    const GroupId root = memo.Build({"l", "r"});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.join_type = static_cast<uint8_t>(kind);

    le.predicate = equi;
    const auto hash_alts = rule.Apply(
        memo, root, le, children, PhysicalProperties{}, RuleContext::Empty());
    ASSERT_EQ(hash_alts.size(), 1U);
    const auto hash_prod =
        std::dynamic_pointer_cast<ProductPlan>(hash_alts[0].plan);
    ASSERT_NE(hash_prod, nullptr);
    EXPECT_EQ(hash_prod->Kind(), kind);
    EXPECT_FALSE(hash_prod->LeftKeys().empty());

    le.predicate = non_equi;
    const auto cross_alts = rule.Apply(
        memo, root, le, children, PhysicalProperties{}, RuleContext::Empty());
    ASSERT_EQ(cross_alts.size(), 1U);
    const auto cross_prod =
        std::dynamic_pointer_cast<ProductPlan>(cross_alts[0].plan);
    ASSERT_NE(cross_prod, nullptr);
    EXPECT_EQ(cross_prod->Kind(), kind);
    EXPECT_TRUE(cross_prod->LeftKeys().empty());
  }
}

TEST_F(ImplementationRulesTest, StreamAggregateGuardMatchesLoweringSupport) {
  const ImplementationRule& rule = FindRule("aggregation");
  const Expression kcol = ColumnValueExp(ColumnName("fact", "k"));
  const Expression vcol = ColumnValueExp(ColumnName("fact", "v"));
  const Plan ordered = std::make_shared<BufferedSortPlan>(
      MakeValuesLeaf("fact"),
      std::vector<SortKey>{
          SortKey{.expression = kcol, .ascending = true, .nulls_first = true}});
  Memo memo;
  const GroupId leaf = memo.Build({"fact"});
  const GroupId agg_g = memo.EnsureDerivedGroup({"fact"}, "agg");
  const std::vector<BestPlan> children{
      BestPlan{.plan = ordered, .estimated_rows = 200.0}};

  auto run_agg = [&](std::vector<NamedExpression> targets) {
    LogicalExpression le{.operation = LogicalOperator::kAggregation,
                         .children = {leaf},
                         .target_list = std::move(targets),
                         .partition_by = {kcol}};
    return rule.Apply(memo, agg_g, le, children, PhysicalProperties{},
                      RuleContext::Empty());
  };
  auto has_stream = [](const std::vector<PlanAlternative>& alts) {
    return std::ranges::any_of(alts, [](const PlanAlternative& alt) {
      return alt.plan &&
             alt.plan->ToString().find("StreamAggregate") != std::string::npos;
    });
  };

  EXPECT_TRUE(has_stream(
      run_agg({NamedExpression("k", kcol),
               NamedExpression("total", AggregateExpressionExp(
                                            AggregationType::kSum, vcol))})));
  EXPECT_FALSE(has_stream(
      run_agg({NamedExpression("k", kcol),
               NamedExpression(
                   "cd", AggregateExpressionExp(AggregationType::kCount, vcol,
                                                /*distinct=*/true))})));
  EXPECT_FALSE(has_stream(run_agg(
      {NamedExpression("k", kcol),
       NamedExpression(
           "sa", AggregateExpressionExp(AggregationType::kStringAgg, vcol))})));
  EXPECT_FALSE(has_stream(run_agg(
      {NamedExpression("k", kcol),
       NamedExpression(
           "plus1",
           BinaryExpressionExp(
               AggregateExpressionExp(AggregationType::kSum, vcol),
               BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1}))))})));
}

TEST_F(ImplementationRulesTest,
       DynamicFilterScalesWithDopAndJoinPricesFanoutEmission) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim_tbl, ctx.GetTable("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl, ctx.GetTable("fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, dim_st,
                        ctx.GetStats("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fact_st,
                        ctx.GetStats("fact"));
  const Plan dim_scan = std::make_shared<FullScanPlan>(*dim_tbl, *dim_st);
  const Plan fact_scan = std::make_shared<FullScanPlan>(*fact_tbl, *fact_st);
  const ImplementationRule& rule = FindRule("hash_join");
  Memo memo;
  const GroupId root = memo.Build({"dim", "fact"});
  const GroupId gl = memo.EnsureGroup({"dim"});
  const GroupId gr = memo.EnsureGroup({"fact"});
  LogicalExpression le = memo.Get(root).expressions.front();
  le.operation = LogicalOperator::kJoin;
  le.join_type = 0;
  le.predicate = MakeEq("dim", "k", "fact", "k");
  const std::vector<BestPlan> children{
      BestPlan{.plan = dim_scan, .estimated_rows = 5.0, .group = gl},
      BestPlan{.plan = fact_scan, .estimated_rows = 40'000.0, .group = gr}};

  RuleContext ctx1;
  ctx1.operator_memory_budget_bytes = size_t{1} << 30;
  ctx1.effective_dop = 1;
  RuleContext ctx8 = ctx1;
  ctx8.effective_dop = 8;
  const auto alts1 =
      rule.Apply(memo, root, le, children, PhysicalProperties{}, ctx1);
  const auto alts8 =
      rule.Apply(memo, root, le, children, PhysicalProperties{}, ctx8);
  ASSERT_EQ(alts1.size(), 1U);
  ASSERT_EQ(alts8.size(), 1U);
  const auto prod8 = std::dynamic_pointer_cast<ProductPlan>(alts8[0].plan);
  ASSERT_NE(prod8, nullptr);
  EXPECT_TRUE(prod8->PrefersDynamicFilter());
  EXPECT_GT(alts8[0].local_cost, 0.0);
  EXPECT_LT(alts8[0].local_cost, alts1[0].local_cost);

  RuleContext ctx_small = ctx8;
  ctx_small.cardinality_override = 800.0;
  RuleContext ctx_fanout = ctx8;
  ctx_fanout.cardinality_override = 2'500'000.0;
  const std::vector<BestPlan> fan_children{
      BestPlan{.plan = dim_scan, .estimated_rows = 7'000.0, .group = gl},
      BestPlan{.plan = fact_scan, .estimated_rows = 10'000.0, .group = gr}};
  const auto small_alts =
      rule.Apply(memo, root, le, fan_children, PhysicalProperties{}, ctx_small);
  const auto fanout_alts = rule.Apply(memo, root, le, fan_children,
                                      PhysicalProperties{}, ctx_fanout);
  ASSERT_EQ(small_alts.size(), 1U);
  ASSERT_EQ(fanout_alts.size(), 1U);
  EXPECT_GT(fanout_alts[0].local_cost, small_alts[0].local_cost * 10.0);
}

TEST_F(ImplementationRulesTest, SpillingHashJoinPricesSymmetricallyWithMerge) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl, ctx.GetTable("fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fact_st,
                        ctx.GetStats("fact"));
  const Plan lp = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(*fact_tbl, *fact_st), "a", "fact");
  const Plan rp = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(*fact_tbl, *fact_st), "b", "fact");
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  const GroupId gl = memo.EnsureGroup({"a"});
  const GroupId gr = memo.EnsureGroup({"b"});
  LogicalExpression le = memo.Get(root).expressions.front();
  le.operation = LogicalOperator::kJoin;
  le.join_type = 0;
  le.predicate = MakeEq("a", "k", "b", "k");
  const std::vector<BestPlan> children{
      BestPlan{.plan = lp, .estimated_rows = 500'000.0, .group = gl},
      BestPlan{.plan = rp, .estimated_rows = 500'000.0, .group = gr}};
  RuleContext rctx;
  rctx.operator_memory_budget_bytes = size_t{8} << 20;
  rctx.effective_dop = 8;

  const auto hj_alts =
      FindRule("hash_join")
          .Apply(memo, root, le, children, PhysicalProperties{}, rctx);
  const auto mj_alts =
      FindRule("merge_join")
          .Apply(memo, root, le, children, PhysicalProperties{}, rctx);

  ASSERT_EQ(hj_alts.size(), 1U);
  ASSERT_EQ(mj_alts.size(), 1U);
  const auto hj_prod = std::dynamic_pointer_cast<ProductPlan>(hj_alts[0].plan);
  ASSERT_NE(hj_prod, nullptr);
  EXPECT_EQ(hj_prod->GetHashJoinMode(), HashJoinMode::kHybrid);
  EXPECT_LT(hj_alts[0].local_cost, mj_alts[0].local_cost);
}

TEST_F(ImplementationRulesTest,
       SortCompareWeightAppliedToTopNWindowAndIncSort) {
  const Schema sc(
      "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  const Plan pre_sorted = std::make_shared<SortPlan>(
      leaf, std::vector<SortKey>{
                SortKey{.expression = ColumnValueExp(ColumnName("s", "a")),
                        .ascending = true,
                        .nulls_first = std::nullopt}});
  Memo memo;
  const GroupId g = memo.Build({"s"});
  const std::vector<BestPlan> ch{
      BestPlan{.plan = leaf, .estimated_rows = 1'000'000.0, .group = g}};
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{512} << 20;

  LogicalExpression topn_plain{.operation = LogicalOperator::kTopN,
                               .children = {g},
                               .target_list = {NamedExpression(
                                   "a", ColumnValueExp(ColumnName("s", "a")))},
                               .sort_ascending = {true},
                               .limit_count = size_t{100},
                               .with_ties = false};
  LogicalExpression topn_ties = topn_plain;
  topn_ties.with_ties = true;
  const auto plain_alts = FindRule("topn").Apply(memo, g, topn_plain, ch,
                                                 PhysicalProperties{}, rctx);
  const auto ties_alts = FindRule("topn").Apply(memo, g, topn_ties, ch,
                                                PhysicalProperties{}, rctx);

  auto win_fn = std::make_shared<WindowFunctionCallExpression>();
  win_fn->function = "ROW_NUMBER";
  win_fn->order_by = {WindowOrderTerm{
      .expression = ColumnValueExp(ColumnName("s", "a")), .ascending = true}};
  LogicalExpression win_unbounded{
      .operation = LogicalOperator::kWindow,
      .children = {g},
      .target_list = {NamedExpression("rn", win_fn)}};
  LogicalExpression win_bounded = win_unbounded;
  win_bounded.ranking_limit = size_t{10};
  const auto win_u = FindRule("window").Apply(memo, g, win_unbounded, ch,
                                              PhysicalProperties{}, rctx);
  const auto win_b = FindRule("window").Apply(memo, g, win_bounded, ch,
                                              PhysicalProperties{}, rctx);

  const std::vector<BestPlan> sorted_ch{
      BestPlan{.plan = pre_sorted, .estimated_rows = 100'000.0, .group = g}};
  LogicalExpression sort_le{
      .operation = LogicalOperator::kSort,
      .children = {g},
      .target_list = {
          NamedExpression("a", ColumnValueExp(ColumnName("s", "a"))),
          NamedExpression("b", ColumnValueExp(ColumnName("s", "b")))},
      .sort_ascending = {true, true}};
  const auto full_sort = FindRule("sort").Apply(memo, g, sort_le, sorted_ch,
                                                PhysicalProperties{}, rctx);
  const auto inc_sort =
      FindRule("sort_incremental")
          .Apply(memo, g, sort_le, sorted_ch, PhysicalProperties{}, rctx);

  ASSERT_EQ(plain_alts.size(), 1U);
  ASSERT_EQ(ties_alts.size(), 1U);
  EXPECT_LT(plain_alts[0].local_cost, ties_alts[0].local_cost);
  ASSERT_EQ(win_u.size(), 1U);
  ASSERT_EQ(win_b.size(), 1U);
  EXPECT_LT(win_b[0].local_cost, win_u[0].local_cost);
  ASSERT_EQ(full_sort.size(), 1U);
  ASSERT_EQ(inc_sort.size(), 1U);
  EXPECT_LE(inc_sort[0].local_cost, full_sort[0].local_cost);
}

TEST_F(ImplementationRulesTest, BitmapAndAndOrSumPerIndexRangeRows) {
  const Schema sc(
      "bm_t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
               Column("c", ValueType::kInt64)});
  {
    TransactionContext wtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(wtx, sc));
    for (int64_t i = 0; i < 1000; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(wtx.txn_, Row({Value(i % 5), Value(i % 100), Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateIndex(
        wtx, "bm_t", IndexSchema("bm_a", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateIndex(
        wtx, "bm_t", IndexSchema("bm_b", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  {
    TransactionContext stx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(stx, "bm_t"));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  TransactionContext rtx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable("bm_t"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                        rtx.GetStats("bm_t"));
  const auto find_bm = [](const std::vector<cascades::PlanAlternative>& alts,
                          BitmapCombine want) -> const BitmapScanPlan* {
    for (const auto& alt : alts) {
      const PlanBase* cur = alt.plan.get();
      while (cur != nullptr) {
        if (cur->NodeKind() == PlanKind::kBitmapScan) {
          const auto* bm = static_cast<const BitmapScanPlan*>(cur);
          if (bm->Combine() == want) {
            return bm;
          }
          break;
        }
        if (cur->NodeKind() == PlanKind::kProjection) {
          cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
        } else if (cur->NodeKind() == PlanKind::kSelection) {
          cur = static_cast<const SelectionPlan*>(cur)->Src().get();
        } else if (cur->NodeKind() == PlanKind::kRelationRename) {
          cur = static_cast<const RelationRenamePlan*>(cur)->GetSource().get();
        } else {
          break;
        }
      }
    }
    return nullptr;
  };
  RuleContext rctx;
  rctx.transaction = &rtx;
  rctx.tables["bm_t"] = tbl;
  rctx.statistics["bm_t"] = st;

  Memo and_memo;
  const GroupId and_g = and_memo.Build({"bm_t"});
  and_memo.Get(and_g).filter = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("bm_t", "a")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("bm_t", "b")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{0}))));
  const auto and_alts =
      FindRule("index_scan")
          .Apply(and_memo, and_g, and_memo.Get(and_g).expressions.front(), {},
                 PhysicalProperties{}, rctx);
  const BitmapScanPlan* bm_and = find_bm(and_alts, BitmapCombine::kAnd);

  Memo or_memo;
  const GroupId or_g = or_memo.Build({"bm_t"});
  or_memo.Get(or_g).filter = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("bm_t", "b")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp(ColumnName("bm_t", "b")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{2}))));
  const auto or_alts =
      FindRule("index_scan")
          .Apply(or_memo, or_g, or_memo.Get(or_g).expressions.front(), {},
                 PhysicalProperties{}, rctx);
  const BitmapScanPlan* bm_or = find_bm(or_alts, BitmapCombine::kOr);

  ASSERT_NE(bm_and, nullptr);
  EXPECT_GE(bm_and->AccessRowCount(), 150U);
  ASSERT_NE(bm_or, nullptr);
  EXPECT_LT(bm_or->AccessRowCount(), 200U);
}

TEST_F(ImplementationRulesTest,
       MergeJoinAggregationAndSortDistinctCheckPerKeyCollation) {
  constexpr auto kCiTag = static_cast<uint8_t>(Collation::kCaseInsensitive);
  const auto make_schema = [&](const std::string& rel) {
    Column a("a", ValueType::kVarChar);
    Column b("b", ValueType::kVarChar);
    b.SetCollation(kCiTag);
    return Schema(rel, {a, b});
  };
  const Schema lsc = make_schema("l");
  const Schema rsc = make_schema("r");
  const Plan lleaf = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan rleaf = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const Expression la = ColumnValueExp(ColumnName("l", "a"));
  const Expression lb = ColumnValueExp(ColumnName("l", "b"));
  const Expression ra = ColumnValueExp(ColumnName("r", "a"));
  const Expression rb = ColumnValueExp(ColumnName("r", "b"));

  const Plan l_swapped = std::make_shared<SortPlan>(
      lleaf, std::vector<SortKey>{{la, true, true, Collation::kCaseInsensitive},
                                  {lb, true, true, Collation::kNone}});
  const Plan l_matching = std::make_shared<SortPlan>(
      lleaf,
      std::vector<SortKey>{{la, true, true, Collation::kNone},
                           {lb, true, true, Collation::kCaseInsensitive}});
  const Plan r_matching = std::make_shared<SortPlan>(
      rleaf,
      std::vector<SortKey>{{ra, true, true, Collation::kNone},
                           {rb, true, true, Collation::kCaseInsensitive}});
  const auto bp = [](Plan p) {
    BestPlan b;
    b.plan = std::move(p);
    b.cost = 10.0;
    b.estimated_rows = 100.0;
    return b;
  };
  const RuleContext rctx;

  {
    Memo m;
    const GroupId g = m.Build({"l", "r"});
    const Expression pred =
        BinaryExpressionExp(MakeEq("l", "a", "r", "a"), BinaryOperation::kAnd,
                            MakeEq("l", "b", "r", "b"));
    const LogicalExpression le{.operation = LogicalOperator::kJoin,
                               .children = {0, 1},
                               .predicate = pred};

    const auto bad_alts = FindRule("merge_join")
                              .Apply(m, g, le, {bp(l_swapped), bp(r_matching)},
                                     PhysicalProperties{}, rctx);
    const auto ok_alts = FindRule("merge_join")
                             .Apply(m, g, le, {bp(l_matching), bp(r_matching)},
                                    PhysicalProperties{}, rctx);

    ASSERT_EQ(bad_alts.size(), 1U);
    const auto* bad_mj =
        dynamic_cast<const MergeJoinPlan*>(bad_alts[0].plan.get());
    ASSERT_NE(bad_mj, nullptr);
    EXPECT_NE(bad_mj->Left().get(), l_swapped.get());
    EXPECT_EQ(bad_mj->Left()->OrderCollationAt(0), Collation::kNone);
    EXPECT_EQ(bad_mj->Left()->OrderCollationAt(1), Collation::kCaseInsensitive);
    EXPECT_EQ(bad_mj->Right().get(), r_matching.get());

    ASSERT_EQ(ok_alts.size(), 1U);
    const auto* ok_mj =
        dynamic_cast<const MergeJoinPlan*>(ok_alts[0].plan.get());
    ASSERT_NE(ok_mj, nullptr);
    EXPECT_EQ(ok_mj->Left().get(), l_matching.get());
  }

  {
    Memo m;
    const GroupId gl = m.Build({"l"});
    const GroupId ga = m.EnsureDerivedGroup({"l"}, "agg");
    const LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gl},
        .target_list = {
            NamedExpression("a", la), NamedExpression("b", lb),
            NamedExpression("cnt", AggregateExpressionExp(
                                       AggregationType::kCount,
                                       ConstantValueExp(Value(int64_t{1}))))},
        .grouping_sets = {la, lb}};
    const auto has_stream = [](const std::vector<PlanAlternative>& alts) {
      return std::ranges::any_of(alts, [](const PlanAlternative& a) {
        return dynamic_cast<const StreamAggregatePlan*>(a.plan.get()) !=
               nullptr;
      });
    };

    const auto bad_alts =
        FindRule("aggregation")
            .Apply(m, ga, le, {bp(l_swapped)}, PhysicalProperties{}, rctx);
    const auto ok_alts =
        FindRule("aggregation")
            .Apply(m, ga, le, {bp(l_matching)}, PhysicalProperties{}, rctx);

    EXPECT_FALSE(has_stream(bad_alts));
    EXPECT_TRUE(has_stream(ok_alts));
  }

  {
    Memo m;
    const GroupId gl = m.Build({"l"});
    const GroupId gd = m.EnsureDerivedGroup({"l"}, "dist");
    const LogicalExpression le{.operation = LogicalOperator::kDistinct,
                               .children = {gl}};

    const auto bad_alts =
        FindRule("sort_distinct")
            .Apply(m, gd, le, {bp(l_swapped)}, PhysicalProperties{}, rctx);
    const auto ok_alts =
        FindRule("sort_distinct")
            .Apply(m, gd, le, {bp(l_matching)}, PhysicalProperties{}, rctx);

    ASSERT_EQ(bad_alts.size(), 1U);
    const auto* bad_sd =
        dynamic_cast<const SortDistinctPlan*>(bad_alts[0].plan.get());
    ASSERT_NE(bad_sd, nullptr);
    EXPECT_NE(bad_sd->Child().get(), l_swapped.get());
    EXPECT_EQ(bad_sd->Child()->OrderCollationAt(0), Collation::kNone);
    EXPECT_EQ(bad_sd->Child()->OrderCollationAt(1),
              Collation::kCaseInsensitive);

    ASSERT_EQ(ok_alts.size(), 1U);
    const auto* ok_sd =
        dynamic_cast<const SortDistinctPlan*>(ok_alts[0].plan.get());
    ASSERT_NE(ok_sd, nullptr);
    EXPECT_EQ(ok_sd->Child().get(), l_matching.get());
  }
}

TEST_F(ImplementationRulesTest,
       FullScanPersistsSearchIndexChoiceAndPreservesOnNarrowing) {
  {
    TransactionContext wtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db_->CreateTable(wtx,
                         Schema("si_t", {Column("id", ValueType::kInt64),
                                         Column("a", ValueType::kVarChar),
                                         Column("b", ValueType::kVarChar)})));
    for (int64_t i = 0; i < 4; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(wtx.txn_, Row({Value(i), Value("alpha beta gamma"),
                                    Value("quicksilver needle haystack")}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateIndex(
        wtx, "si_t", IndexSchema("si_a", {1}, {}, IndexMode::kSearchBigram)));
    ASSERT_SUCCESS(db_->CreateIndex(
        wtx, "si_t", IndexSchema("si_b", {2}, {}, IndexMode::kSearchBigram)));
    ASSERT_SUCCESS(wtx.PreCommit());
  }

  const auto find_fs =
      [](const std::vector<PlanAlternative>& alts) -> const FullScanPlan* {
    for (const auto& alt : alts) {
      const PlanBase* cur = alt.plan.get();
      while (cur != nullptr) {
        if (cur->NodeKind() == PlanKind::kFullScan) {
          return static_cast<const FullScanPlan*>(cur);
        }
        if (cur->NodeKind() == PlanKind::kProjection) {
          cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
        } else if (cur->NodeKind() == PlanKind::kSelection) {
          cur = static_cast<const SelectionPlan*>(cur)->Src().get();
        } else if (cur->NodeKind() == PlanKind::kRelationRename) {
          cur = static_cast<const RelationRenamePlan*>(cur)->GetSource().get();
        } else {
          break;
        }
      }
    }
    return nullptr;
  };
  const auto search_call = [](const char* col, Expression q) {
    return std::make_shared<FunctionCallExpression>(
        "SEARCH_SUBSTRING",
        std::vector<Expression>{ColumnValueExp(ColumnName("si_t", col)),
                                std::move(q)});
  };
  // `a` has 1 bigram ("al"), `b` has many bigrams ("quicksilver") so `si_b` is
  // strictly more selective than the first-registered `si_a`.
  const Expression both_filter = BinaryExpressionExp(
      search_call("a", ConstantValueExp(Value("al"))), BinaryOperation::kAnd,
      search_call("b", ConstantValueExp(Value("quicksilver"))));

  // Unmeasured table: picks the more selective index (not the first) and marks
  // the decision; narrowing preserves both choice and decided flag.
  {
    TransactionContext rtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable("si_t"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                          rtx.GetStats("si_t"));
    ASSERT_FALSE(st->IsMeasured());
    RuleContext rctx;
    rctx.transaction = &rtx;
    rctx.tables = {{"si_t", tbl}};
    rctx.statistics = {{"si_t", st}};
    Memo m;
    const GroupId g = m.Build({"si_t"});
    m.Get(g).filter = both_filter;

    const auto alts = FindRule("full_scan")
                          .Apply(m, g, m.Get(g).expressions.front(), {},
                                 PhysicalProperties{}, rctx);
    const FullScanPlan* fs = find_fs(alts);

    ASSERT_NE(fs, nullptr);
    EXPECT_TRUE(fs->SearchIndexDecided());
    ASSERT_TRUE(fs->SearchIndex().has_value());
    EXPECT_EQ(fs->SearchIndex()->index_name, "si_b");
    EXPECT_EQ(fs->SearchIndex()->index_pos, 1U);
    EXPECT_EQ(fs->SearchIndex()->query, "quicksilver");
    EXPECT_TRUE(fs->SearchIndex()->exact);
    EXPECT_NE(fs->ToString().find("search index: si_b"), std::string::npos);

    const FullScanPlan narrowed(*fs, {0, 2});
    EXPECT_TRUE(narrowed.SearchIndexDecided());
    EXPECT_EQ(narrowed.SearchIndex(), fs->SearchIndex());

    // Parameterized filter must not bake a stale query string or mark decided.
    Memo pm;
    const GroupId pg = pm.Build({"si_t"});
    pm.Get(pg).filter = search_call(
        "b", std::make_shared<ParameterSlot>(0, Value("quicksilver")));
    const auto palts = FindRule("full_scan")
                           .Apply(pm, pg, pm.Get(pg).expressions.front(), {},
                                  PhysicalProperties{}, rctx);
    const FullScanPlan* pfs = find_fs(palts);
    ASSERT_NE(pfs, nullptr);
    EXPECT_FALSE(pfs->SearchIndexDecided());
    EXPECT_FALSE(pfs->SearchIndex().has_value());

    // Preceding throwing conjunct blocks hoisting a later search index.
    Memo tm;
    const GroupId tg = tm.Build({"si_t"});
    const Expression div_gt = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                            BinaryOperation::kDivide,
                            ColumnValueExp(ColumnName("si_t", "id"))),
        BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{1})));
    tm.Get(tg).filter = BinaryExpressionExp(
        div_gt, BinaryOperation::kAnd,
        search_call("b", ConstantValueExp(Value("quicksilver"))));
    const auto talts = FindRule("full_scan")
                           .Apply(tm, tg, tm.Get(tg).expressions.front(), {},
                                  PhysicalProperties{}, rctx);
    const FullScanPlan* tfs = find_fs(talts);
    ASSERT_NE(tfs, nullptr);
    EXPECT_TRUE(tfs->SearchIndexDecided());
    EXPECT_FALSE(tfs->SearchIndex().has_value());
  }

  // Measured tiny table (4 rows): full scan beats search index startup cost, so
  // decided=true with nullopt choice.
  {
    TransactionContext stx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(stx, "si_t"));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  {
    TransactionContext rtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable("si_t"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                          rtx.GetStats("si_t"));
    ASSERT_TRUE(st->IsMeasured());
    RuleContext rctx;
    rctx.transaction = &rtx;
    rctx.tables = {{"si_t", tbl}};
    rctx.statistics = {{"si_t", st}};
    Memo m;
    const GroupId g = m.Build({"si_t"});
    m.Get(g).filter = search_call("b", ConstantValueExp(Value("quicksilver")));

    const auto alts = FindRule("full_scan")
                          .Apply(m, g, m.Get(g).expressions.front(), {},
                                 PhysicalProperties{}, rctx);
    const FullScanPlan* fs = find_fs(alts);

    ASSERT_NE(fs, nullptr);
    EXPECT_TRUE(fs->SearchIndexDecided());
    EXPECT_FALSE(fs->SearchIndex().has_value());

    // Measured empty table (0 rows): decided=true with nullopt choice.
    auto empty_st = std::make_shared<TableStatistics>(st->ScaleToRows(0));
    ASSERT_TRUE(empty_st->IsMeasured());
    rctx.statistics = {{"si_t", empty_st}};
    m.Get(g).filter = both_filter;
    const auto ealts = FindRule("full_scan")
                           .Apply(m, g, m.Get(g).expressions.front(), {},
                                  PhysicalProperties{}, rctx);
    const FullScanPlan* efs = find_fs(ealts);
    ASSERT_NE(efs, nullptr);
    EXPECT_TRUE(efs->SearchIndexDecided());
    EXPECT_FALSE(efs->SearchIndex().has_value());

    // Measured large table: picks the cheaper (more selective) search index.
    auto large_st = std::make_shared<TableStatistics>(st->ScaleToRows(100000));
    ASSERT_TRUE(large_st->IsMeasured());
    rctx.statistics = {{"si_t", large_st}};
    const auto lalts = FindRule("full_scan")
                           .Apply(m, g, m.Get(g).expressions.front(), {},
                                  PhysicalProperties{}, rctx);
    const FullScanPlan* lfs = find_fs(lalts);
    ASSERT_NE(lfs, nullptr);
    EXPECT_TRUE(lfs->SearchIndexDecided());
    ASSERT_TRUE(lfs->SearchIndex().has_value());
    EXPECT_EQ(lfs->SearchIndex()->index_name, "si_b");
  }
}

TEST_F(ImplementationRulesTest,
       MergeAndBandJoinStartupCostIncludesInlineSorts) {
  const Schema lsc("l", {Column("k", ValueType::kInt64)});
  const Schema rsc("r", {Column("k", ValueType::kInt64)});
  const Plan l_raw = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan r_raw = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const Expression lk = ColumnValueExp(ColumnName("l", "k"));
  const Expression rk = ColumnValueExp(ColumnName("r", "k"));
  const Plan l_ord = std::make_shared<SortPlan>(
      l_raw, std::vector<SortKey>{{lk, true, std::nullopt, Collation::kNone}});
  const Plan r_ord = std::make_shared<SortPlan>(
      r_raw, std::vector<SortKey>{{rk, true, std::nullopt, Collation::kNone}});
  const BestPlan l_unord_bp{.plan = l_raw,
                            .cost = 2000.0,
                            .estimated_rows = 2000.0,
                            .startup_cost = 16.0};
  const BestPlan r_unord_bp{.plan = r_raw,
                            .cost = 500.0,
                            .estimated_rows = 500.0,
                            .startup_cost = 16.0};
  const BestPlan l_ord_bp{.plan = l_ord,
                          .cost = 2000.0,
                          .estimated_rows = 2000.0,
                          .startup_cost = 16.0};
  const BestPlan r_ord_bp{.plan = r_ord,
                          .cost = 500.0,
                          .estimated_rows = 500.0,
                          .startup_cost = 16.0};
  RuleContext rctx;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  Memo m;
  const GroupId g = m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});
  const LogicalExpression eq_le{
      .operation = LogicalOperator::kJoin,
      .children = {gl, gr},
      .predicate = BinaryExpressionExp(lk, BinaryOperation::kEquals, rk)};
  const LogicalExpression lt_le{
      .operation = LogicalOperator::kJoin,
      .children = {gl, gr},
      .predicate = BinaryExpressionExp(lk, BinaryOperation::kLessThan, rk)};

  const auto mj_unord = FindRule("merge_join")
                            .Apply(m, g, eq_le, {l_unord_bp, r_unord_bp},
                                   PhysicalProperties{}, rctx);
  const auto mj_ord =
      FindRule("merge_join")
          .Apply(m, g, eq_le, {l_ord_bp, r_ord_bp}, PhysicalProperties{}, rctx);
  const auto bj_unord = FindRule("band_join")
                            .Apply(m, g, lt_le, {l_unord_bp, r_unord_bp},
                                   PhysicalProperties{}, rctx);

  ASSERT_EQ(mj_unord.size(), 1U);
  EXPECT_TRUE(mj_unord[0].has_startup_cost);
  EXPECT_GT(mj_unord[0].startup_cost, l_unord_bp.cost + r_unord_bp.cost);
  ASSERT_EQ(mj_ord.size(), 1U);
  EXPECT_TRUE(mj_ord[0].has_startup_cost);
  EXPECT_DOUBLE_EQ(mj_ord[0].startup_cost,
                   l_ord_bp.startup_cost + r_ord_bp.startup_cost);
  ASSERT_EQ(bj_unord.size(), 1U);
  EXPECT_TRUE(bj_unord[0].has_startup_cost);
  EXPECT_GT(bj_unord[0].startup_cost, l_unord_bp.cost + r_unord_bp.cost);
}

TEST_F(ImplementationRulesTest,
       AggregationPricesPartialAggModeAboveColumnarSimpleAgg) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble)});
  const Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  const BestPlan ch{.plan = leaf, .cost = 1000.0, .estimated_rows = 10000.0};
  const Expression k = ColumnValueExp(ColumnName("t", "k"));
  const Expression v = ColumnValueExp(ColumnName("t", "v"));
  auto make_le = [&](GroupId gl, PartialAggMode mode) {
    auto sum =
        std::make_shared<AggregateExpression>(AggregationType::kSum, v, false);
    sum->SetPartialMode(mode);
    sum->SetArrayElementSqlType("FLOAT64");
    return LogicalExpression{
        .operation = LogicalOperator::kAggregation,
        .children = {gl},
        .target_list = {NamedExpression("k", k),
                        NamedExpression("s", std::move(sum))},
        .grouping_sets = {k}};
  };
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  Memo m;
  const GroupId gl = m.Build({"t"});
  const GroupId ga = m.EnsureDerivedGroup({"t"}, "agg");

  const auto plain = FindRule("aggregation")
                         .Apply(m, ga, make_le(gl, PartialAggMode::kNone), {ch},
                                PhysicalProperties{}, rctx);
  const auto partial = FindRule("aggregation")
                           .Apply(m, ga, make_le(gl, PartialAggMode::kPartial),
                                  {ch}, PhysicalProperties{}, rctx);
  const auto fin = FindRule("aggregation")
                       .Apply(m, ga, make_le(gl, PartialAggMode::kFinal), {ch},
                              PhysicalProperties{}, rctx);

  ASSERT_FALSE(plain.empty());
  ASSERT_FALSE(partial.empty());
  ASSERT_FALSE(fin.empty());
  EXPECT_GE(partial[0].local_cost, plain[0].local_cost * 3.0);
  EXPECT_GE(fin[0].local_cost, plain[0].local_cost * 3.0);
}

TEST_F(ImplementationRulesTest,
       SelectionOrdersSafeConjunctsByPredicateRankAndRespectsThrowBarrier) {
  const Schema sc(
      "pr_t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(100);
  for (int64_t i = 0; i < 100; ++i) {
    rows.emplace_back(std::vector<Value>{Value(i), Value(i % 2)});
  }
  const Plan src = std::make_shared<ValuesPlan>(sc, std::move(rows));
  ASSERT_TRUE(src->GetStats().IsMeasured());
  const Expression broad = BinaryExpressionExp(
      ColumnValueExp(ColumnName("pr_t", "b")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{0})));
  const Expression narrow = BinaryExpressionExp(
      ColumnValueExp(ColumnName("pr_t", "a")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{42})));
  const Expression throwing = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                          BinaryOperation::kDivide,
                          ColumnValueExp(ColumnName("pr_t", "b"))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{1})));
  Memo m;
  const GroupId g = m.Build({"pr_t"});
  const BestPlan ch{.plan = src, .cost = 100.0, .estimated_rows = 100.0};

  {
    const LogicalExpression le{
        .operation = LogicalOperator::kSelection,
        .children = {g},
        .predicate = BinaryExpressionExp(broad, BinaryOperation::kAnd, narrow)};
    const auto alts =
        FindRule("selection")
            .Apply(m, g, le, {ch}, PhysicalProperties{}, RuleContext::Empty());

    ASSERT_EQ(alts.size(), 1U);
    const auto* sel = dynamic_cast<const SelectionPlan*>(alts[0].plan.get());
    ASSERT_NE(sel, nullptr);
    const std::string text = sel->Predicate()->ToString();
    const size_t pos_a = text.find("42");
    const size_t pos_b = text.find("= 0");
    ASSERT_NE(pos_a, std::string::npos) << text;
    ASSERT_NE(pos_b, std::string::npos) << text;
    EXPECT_LT(pos_a, pos_b) << text;

    const BestPlan sel_bp{
        .plan = alts[0].plan, .cost = 100.0, .estimated_rows = 1.0};
    const auto dup = FindRule("selection")
                         .Apply(m, g, le, {sel_bp}, PhysicalProperties{},
                                RuleContext::Empty());
    ASSERT_EQ(dup.size(), 1U);
    EXPECT_EQ(dup[0].plan.get(), alts[0].plan.get());
    EXPECT_DOUBLE_EQ(dup[0].local_cost, 0.0);
  }

  {
    const LogicalExpression le{
        .operation = LogicalOperator::kSelection,
        .children = {g},
        .predicate = BinaryExpressionExp(
            BinaryExpressionExp(broad, BinaryOperation::kAnd, throwing),
            BinaryOperation::kAnd, narrow)};
    const auto alts =
        FindRule("selection")
            .Apply(m, g, le, {ch}, PhysicalProperties{}, RuleContext::Empty());

    ASSERT_EQ(alts.size(), 1U);
    const auto* sel = dynamic_cast<const SelectionPlan*>(alts[0].plan.get());
    ASSERT_NE(sel, nullptr);
    const std::string text = sel->Predicate()->ToString();
    const size_t pos_b = text.find("= 0");
    const size_t pos_div = text.find("10 /");
    const size_t pos_a = text.find("42");
    ASSERT_NE(pos_b, std::string::npos) << text;
    ASSERT_NE(pos_div, std::string::npos) << text;
    ASSERT_NE(pos_a, std::string::npos) << text;
    EXPECT_LT(pos_b, pos_div) << text;
    EXPECT_LT(pos_div, pos_a) << text;
  }
}

}  // namespace
}  // namespace tinylamb
