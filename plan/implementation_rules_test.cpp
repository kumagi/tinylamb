/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/implementation_rules.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "index/index_schema.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/derived_input_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/free_join_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/join_ce.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/order_util.hpp"
#include "plan/output_statistics.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/query_data.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/skip_scan_distinct_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/unnest_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/vector_search_plan.hpp"
#include "plan/window_plan.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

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

PlanKind LeafScanKind(const PlanBase* p) {
  while (p != nullptr && p->PlanChildren().size() == 1 &&
         p->NodeKind() != PlanKind::kFullScan &&
         p->NodeKind() != PlanKind::kIndexScan &&
         p->NodeKind() != PlanKind::kIndexOnlyScan &&
         p->NodeKind() != PlanKind::kBitmapScan) {
    p = p->PlanChildren().front();
  }
  return p != nullptr ? p->NodeKind() : PlanKind::kEmpty;
}

std::vector<PlanAlternative> FilterAlts(const std::vector<PlanAlternative>& in,
                                        auto pred) {
  std::vector<PlanAlternative> out;
  for (const PlanAlternative& alt : in) {
    if (alt.plan != nullptr && pred(alt.plan.get())) {
      out.push_back(alt);
    }
  }
  return out;
}

std::vector<PlanAlternative> FullScanAlts(
    const std::vector<PlanAlternative>& in) {
  return FilterAlts(in, [](const PlanBase* p) {
    return LeafScanKind(p) == PlanKind::kFullScan;
  });
}

std::vector<PlanAlternative> IndexScanAlts(
    const std::vector<PlanAlternative>& in) {
  return FilterAlts(in, [](const PlanBase* p) {
    return LeafScanKind(p) != PlanKind::kFullScan;
  });
}

std::vector<PlanAlternative> KindAlts(const std::vector<PlanAlternative>& in,
                                      PlanKind kind) {
  return FilterAlts(
      in, [kind](const PlanBase* p) { return p->NodeKind() == kind; });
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

  EXPECT_EQ(rules.Rules().size(), 27U);
  for (const std::string_view present : {"dummy_scan",
                                         "free_join",
                                         "values",
                                         "derived_plan",
                                         "unnest",
                                         "apply",
                                         "recursive_cte",
                                         "cte",
                                         "scan",
                                         "vector_search",
                                         "selection",
                                         "sample",
                                         "projection",
                                         "aggregation",
                                         "sort",
                                         "window",
                                         "topn",
                                         "empty",
                                         "distinct",
                                         "set_operation",
                                         "limit",
                                         "hash_join",
                                         "merge_join",
                                         "band_join",
                                         "index_join",
                                         "late_materialization_join",
                                         "nested_loop_join"}) {
    EXPECT_TRUE(rules.Contains(present)) << present;
  }
  for (const std::string_view removed : {"index_scan",
                                         "full_scan",
                                         "sort_incremental",
                                         "sort_external_merge",
                                         "sort_distinct",
                                         "skip_scan_distinct",
                                         "union",
                                         "union_all",
                                         "intersect",
                                         "intersect_all",
                                         "except",
                                         "except_all",
                                         "outer_hash_join",
                                         "semi_hash_join",
                                         "anti_hash_join",
                                         "mark_single_join",
                                         "outer_merge_join",
                                         "semi_merge_join",
                                         "anti_merge_join",
                                         "outer_nested_loop",
                                         "semi_nested_loop",
                                         "anti_nested_loop",
                                         "cross_join",
                                         "cte_anchor",
                                         "cte_producer",
                                         "cte_consumer",
                                         "batch_nested_loop",
                                         "batch_nested_loop_outer",
                                         "batch_nested_loop_semi",
                                         "batch_nested_loop_anti"}) {
    EXPECT_FALSE(rules.Contains(removed)) << removed;
  }
}

TEST_F(ImplementationRulesTest, OuterHashAndOuterMergeAreIndependentRules) {
  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  const std::vector<BestPlan> children{
      BestPlan{.plan = MakeValuesLeaf("l"), .estimated_rows = 10.0},
      BestPlan{.plan = MakeValuesLeaf("r"), .estimated_rows = 20.0}};
  const ImplementationRule& outer_hash = FindRule("hash_join");
  const ImplementationRule& outer_merge = FindRule("merge_join");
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
    ASSERT_FALSE(ns_merge.empty());
    const auto ns_mj =
        std::dynamic_pointer_cast<MergeJoinPlan>(ns_merge.front().plan);
    ASSERT_NE(ns_mj, nullptr);
    EXPECT_EQ(ns_mj->KeyNullSafe(), (std::vector<bool>{true}));
  }
}

TEST_F(ImplementationRulesTest,
       OuterNestedLoopCoversAllOuterKindsAndEquiSubqueryGap) {
  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  const std::vector<BestPlan> children{
      BestPlan{.plan = MakeValuesLeaf("l"), .estimated_rows = 10.0},
      BestPlan{.plan = MakeValuesLeaf("r"), .estimated_rows = 20.0}};
  const ImplementationRule& outer_nl = FindRule("nested_loop_join");
  const ImplementationRule& outer_hash = FindRule("hash_join");
  const ImplementationRule& outer_merge = FindRule("merge_join");
  ImplementationRuleSet no_outer_hash = DefaultImplementationRules();
  ASSERT_TRUE(no_outer_hash.Remove("hash_join"));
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
      {LogicalOperator::kSemiJoin, JoinKind::kSemi, "nested_loop_join",
       "hash_join", "merge_join"},
      {LogicalOperator::kAntiJoin, JoinKind::kAnti, "nested_loop_join",
       "hash_join", "merge_join"},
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

  const ImplementationRule& anti_nl = FindRule("nested_loop_join");
  LogicalExpression naa = memo.Get(root).expressions.front();
  naa.operation = LogicalOperator::kAntiJoin;
  naa.join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti);
  naa.predicate = equi;
  EXPECT_TRUE(anti_nl
                  .Apply(memo, root, naa, children, PhysicalProperties{},
                         RuleContext::Empty())
                  .empty());
  for (const Expression& pred :
       {non_equi, equi_subq, ConstantValueExp(Value(false)),
        ConstantValueExp(Value())}) {
    naa.predicate = pred;
    const auto alts = anti_nl.Apply(memo, root, naa, children,
                                    PhysicalProperties{}, RuleContext::Empty());
    ASSERT_EQ(alts.size(), 1U);
    const auto prod = std::dynamic_pointer_cast<ProductPlan>(alts[0].plan);
    ASSERT_NE(prod, nullptr);
    EXPECT_EQ(prod->Kind(), JoinKind::kNullAwareAnti);
    EXPECT_TRUE(prod->PrefersBatchNestedLoop());
  }

  const Plan rd_plan = std::make_shared<ValuesPlan>(
      Schema("r", {Column("k", ValueType::kDouble)}),
      std::vector<Row>{Row({Value(2.0)})});
  const std::vector<BestPlan> mixed_children{
      children[0], BestPlan{.plan = rd_plan, .estimated_rows = 1.0}};
  naa.predicate = equi;
  EXPECT_TRUE(FindRule("hash_join")
                  .Apply(memo, root, naa, mixed_children, PhysicalProperties{},
                         RuleContext::Empty())
                  .empty());
  const auto mixed_alts =
      anti_nl.Apply(memo, root, naa, mixed_children, PhysicalProperties{},
                    RuleContext::Empty());
  ASSERT_EQ(mixed_alts.size(), 1U);
  const auto mixed_prod =
      std::dynamic_pointer_cast<ProductPlan>(mixed_alts[0].plan);
  ASSERT_NE(mixed_prod, nullptr);
  EXPECT_EQ(mixed_prod->Kind(), JoinKind::kNullAwareAnti);
  EXPECT_TRUE(mixed_prod->PrefersBatchNestedLoop());

  auto drain_naa = [&](const Plan& l_in, const Plan& r_in,
                       const Expression& pred) {
    LogicalExpression e = naa;
    e.predicate = pred;
    const std::vector<BestPlan> ch{
        BestPlan{.plan = l_in, .estimated_rows = 4.0},
        BestPlan{.plan = r_in, .estimated_rows = 4.0}};
    const auto alts = anti_nl.Apply(memo, root, e, ch, PhysicalProperties{},
                                    RuleContext::Empty());
    EXPECT_EQ(alts.size(), 1U);
    TransactionContext tx = db_->BeginContext();
    auto exec_or = PipelineLowering::LowerToExecutor(alts[0].plan, tx);
    EXPECT_TRUE(exec_or.HasValue()) << ToString(exec_or.GetStatus());
    std::vector<Row> rows;
    if (exec_or.HasValue()) {
      Row row;
      while (exec_or.Value()->Next(&row, nullptr)) {
        rows.push_back(row);
      }
      EXPECT_SUCCESS(exec_or.Value()->GetStatus());
    }
    EXPECT_SUCCESS(tx.Abort());
    return rows;
  };
  const Plan l_vals = std::make_shared<ValuesPlan>(
      Schema("l", {Column("k", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                       Row({Value(int64_t{3})}), Row({Value()})});
  const Plan r_empty = std::make_shared<ValuesPlan>(
      Schema("r", {Column("k", ValueType::kDouble)}), std::vector<Row>{});
  const Plan r_with_null = std::make_shared<ValuesPlan>(
      Schema("r", {Column("k", ValueType::kDouble)}),
      std::vector<Row>{Row({Value(2.0)}), Row({Value()})});
  const Plan r_int_two = std::make_shared<ValuesPlan>(
      Schema("r", {Column("k", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(int64_t{2})})});
  EXPECT_EQ(drain_naa(l_vals, rd_plan, equi).size(), 2U);
  EXPECT_EQ(drain_naa(l_vals, r_with_null, equi).size(), 0U);
  EXPECT_EQ(drain_naa(l_vals, r_empty, equi).size(), 4U);
  EXPECT_EQ(drain_naa(l_vals, r_int_two, non_equi).size(), 2U);
  EXPECT_EQ(drain_naa(l_vals, r_empty, ConstantValueExp(Value())).size(), 4U);
  EXPECT_EQ(drain_naa(l_vals, rd_plan, ConstantValueExp(Value())).size(), 0U);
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
           {LogicalOperator::kSemiJoin, "hash_join"},
           {LogicalOperator::kAntiJoin, "hash_join"}}) {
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
      FindRule("hash_join")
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

  EXPECT_EQ(run_df("hash_join", LogicalOperator::kSemiJoin, 0, fact_scan,
                   40000.0, dim_scan, 5.0),
            std::optional<bool>(false));
  EXPECT_EQ(run_df("hash_join", LogicalOperator::kOuterJoin, 0, dim_scan, 5.0,
                   fact_scan, 40000.0),
            std::optional<bool>(true));
  EXPECT_EQ(run_df("hash_join", LogicalOperator::kOuterJoin, 0, fact_scan,
                   40000.0, dim_scan, 5.0),
            std::nullopt);
  EXPECT_EQ(run_df("hash_join", LogicalOperator::kOuterJoin, 1, fact_scan,
                   40000.0, dim_scan, 5.0),
            std::optional<bool>(false));
  EXPECT_EQ(run_df("hash_join", LogicalOperator::kOuterJoin, 1, dim_scan, 5.0,
                   fact_scan, 40000.0),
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

  const auto dim_scan_alts = FindRule("scan").Apply(memo, gdim, dim_le, {},
                                                    PhysicalProperties{}, rctx);
  EXPECT_TRUE(IndexScanAlts(dim_scan_alts).empty());
  EXPECT_EQ(FullScanAlts(dim_scan_alts).size(), 1U);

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
      EstimateLogicalOperatorCardinality(memo, gr, le, kids_filtered, rctx);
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
       WindowRankingLimitAppliesL12WithoutPartitionStreamMode) {
  Memo memo;
  const GroupId leaf = memo.Build({"t"});
  const GroupId win_g = memo.EnsureDerivedGroup({"t"}, "win_rn_l12");
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Plan lp = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});

  auto mk_agg = [&](std::vector<NamedExpression> gkeys, bool extra_agg) {
    AggregatePayload pl;
    pl.group_keys = std::move(gkeys);
    pl.aggregates = {NamedExpression(
        "s", AggregateExpressionExp(AggregationType::kSum,
                                    ColumnValueExp(ColumnName("t", "v"))))};
    if (extra_agg) {
      pl.aggregates.push_back(NamedExpression(
          "c", AggregateExpressionExp(AggregationType::kCount,
                                      ColumnValueExp(ColumnName("t", "v")))));
    }
    return std::make_shared<HashAggregatePlan>(lp, std::move(pl));
  };
  // Keep both upstream schemas at 3 INT64 columns so row width and memory
  // policy match identically; only exact_agg satisfies L12 exact-key matching.
  const Plan exact_agg = mk_agg(
      {NamedExpression("k", ColumnValueExp(ColumnName("t", "k")))}, true);
  const Plan wider_agg =
      mk_agg({NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
              NamedExpression("v", ColumnValueExp(ColumnName("t", "v")))},
             false);
  const Plan sorted_agg = std::make_shared<SortPlan>(
      wider_agg, std::vector<SortKey>{
                     SortKey{.expression = ColumnValueExp(ColumnName("t", "k")),
                             .ascending = true,
                             .nulls_first = true}});

  auto win_fn = std::make_shared<WindowFunctionCallExpression>();
  win_fn->function = "ROW_NUMBER";
  win_fn->partition_by = {ColumnValueExp(ColumnName("t", "k"))};
  win_fn->order_by = {WindowOrderTerm{
      .expression = ColumnValueExp(ColumnName("t", "s")), .ascending = true}};
  LogicalExpression le{.operation = LogicalOperator::kWindow,
                       .children = {leaf},
                       .target_list = {NamedExpression("rn", win_fn)},
                       .ranking_limit = size_t{3}};

  RuleContext ctx;
  ctx.operator_memory_budget_bytes = size_t{256} << 10;
  const ImplementationRule& rule = FindRule("window");
  const auto run = [&](const Plan& child) {
    return rule.Apply(memo, win_g, le,
                      {BestPlan{.plan = child, .estimated_rows = 100'000.0}},
                      PhysicalProperties{}, ctx);
  };

  const auto l12_alts = run(exact_agg);
  const auto plain_alts = run(wider_agg);
  const auto sorted_alts = run(sorted_agg);

  ASSERT_EQ(l12_alts.size(), 1U);
  ASSERT_EQ(plain_alts.size(), 1U);
  ASSERT_EQ(sorted_alts.size(), 1U);
  EXPECT_GT(plain_alts[0].cost_breakdown.spill_io, 0.0);
  EXPECT_LT(l12_alts[0].cost_breakdown.spill_io,
            plain_alts[0].cost_breakdown.spill_io);
  EXPECT_LT(l12_alts[0].cost_breakdown.cpu, plain_alts[0].cost_breakdown.cpu);
  EXPECT_LT(l12_alts[0].local_cost, plain_alts[0].local_cost);
  // OocWindowSink::Init disables partition_stream_mode_ when ranking_limit_ is
  // set, so a pre-ordered non-L12 input receives no stream discount.
  EXPECT_DOUBLE_EQ(sorted_alts[0].local_cost, plain_alts[0].local_cost);
}

TEST_F(ImplementationRulesTest,
       MarkSingleJoinPrefersHashWithEquiKeysAndCrossOtherwise) {
  const ImplementationRule& rule = FindRule("hash_join");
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
       SpillingOneToOneHashJoinBeatsMergeJoinWithoutDoubleSpill) {
  const Schema sc_a("a", {Column("id", ValueType::kInt64),
                          Column("hi_key", ValueType::kInt64),
                          Column("val1", ValueType::kInt64)});
  const Schema sc_b("b", {Column("id", ValueType::kInt64),
                          Column("val1", ValueType::kInt64)});
  const Plan lp = std::make_shared<ValuesPlan>(sc_a, std::vector<Row>{});
  const Plan rp = std::make_shared<ValuesPlan>(sc_b, std::vector<Row>{});
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  const GroupId gl = memo.EnsureGroup({"a"});
  const GroupId gr = memo.EnsureGroup({"b"});
  LogicalExpression le = memo.Get(root).expressions.front();
  le.operation = LogicalOperator::kJoin;
  le.join_type = 0;
  le.predicate = MakeEq("a", "id", "b", "id");
  const std::vector<BestPlan> equal_children{
      BestPlan{.plan = lp, .estimated_rows = 500'000.0, .group = gl},
      BestPlan{.plan = rp, .estimated_rows = 500'000.0, .group = gr}};
  const std::vector<BestPlan> wide_probe_children{
      BestPlan{.plan = lp, .estimated_rows = 5'000'000.0, .group = gl},
      BestPlan{.plan = rp, .estimated_rows = 500'000.0, .group = gr}};
  constexpr size_t kBudget = size_t{8} << 20;
  cascades::MemoryBudget sort_mb;
  sort_mb.max_memory_bytes = static_cast<double>(kBudget);
  sort_mb.row_size_bytes = static_cast<double>(
      cascades::EffectiveEstimatedRowBytes(RuleContext::Empty(), sc_b, 64));
  const double one_sort_spill = cascades::EstimateMemorySpillCost(
      cascades::OperatorCostKind::kSort, 500'000.0, sort_mb);

  RuleContext rctx8;
  rctx8.operator_memory_budget_bytes = kBudget;
  rctx8.effective_dop = 8;
  rctx8.cardinality_override = 500'000.0;
  const auto hj8 =
      FindRule("hash_join")
          .Apply(memo, root, le, equal_children, PhysicalProperties{}, rctx8);
  const auto mj8 =
      FindRule("merge_join")
          .Apply(memo, root, le, equal_children, PhysicalProperties{}, rctx8);

  RuleContext rctx1 = rctx8;
  rctx1.effective_dop = 1;
  const auto hj1 =
      FindRule("hash_join")
          .Apply(memo, root, le, equal_children, PhysicalProperties{}, rctx1);
  const auto mj1 =
      FindRule("merge_join")
          .Apply(memo, root, le, equal_children, PhysicalProperties{}, rctx1);
  const auto hj_wide = FindRule("hash_join")
                           .Apply(memo, root, le, wide_probe_children,
                                  PhysicalProperties{}, rctx8);

  ASSERT_EQ(hj8.size(), 1U);
  ASSERT_EQ(mj8.size(), 1U);
  ASSERT_EQ(hj1.size(), 1U);
  ASSERT_EQ(mj1.size(), 1U);
  ASSERT_EQ(hj_wide.size(), 1U);
  const auto* prod8 = dynamic_cast<const ProductPlan*>(hj8[0].plan.get());
  ASSERT_NE(prod8, nullptr);
  EXPECT_EQ(prod8->GetHashJoinMode(), HashJoinMode::kHybrid);
  EXPECT_NEAR(hj8[0].cost_breakdown.spill_io, 2.0 * one_sort_spill,
              one_sort_spill * 0.05);
  EXPECT_LT(hj8[0].local_cost, mj8[0].local_cost);
  EXPECT_LT(hj1[0].local_cost, mj1[0].local_cost);
  EXPECT_GT(hj_wide[0].cost_breakdown.spill_io,
            hj8[0].cost_breakdown.spill_io * 2.0);
}

TEST_F(ImplementationRulesTest, UnmeasuredIndexScanMatchesFullScanRowHint) {
  TransactionContext rtx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl, rtx.GetTable("fact"));
  auto tbl = std::make_shared<Table>(*fact_tbl);
  auto dir = std::make_shared<TablePageDirectory>();
  dir->first_pid = tbl->FirstPageId();
  dir->page_ids = {tbl->FirstPageId(), tbl->FirstPageId() + 1,
                   tbl->FirstPageId() + 2, tbl->FirstPageId() + 3};
  tbl->SetCleanPageDirectory(dir);
  TableStatistics empty_st(tbl->GetSchema());
  ASSERT_FALSE(empty_st.IsMeasured());
  Memo memo;
  const GroupId g = memo.Build({"fact"});
  const LogicalExpression le = memo.Get(g).expressions.front();
  RuleContext rctx;
  rctx.tables["fact"] = tbl;
  rctx.statistics["fact"] = std::make_shared<TableStatistics>(empty_st);
  rctx.scan_projections["fact"] = {NamedExpression(ColumnName("fact", "k")),
                                   NamedExpression(ColumnName("fact", "v"))};

  const auto scan_alts =
      FindRule("scan").Apply(memo, g, le, {}, PhysicalProperties{}, rctx);
  const auto idx_alts = IndexScanAlts(scan_alts);
  const auto fs_alts = FullScanAlts(scan_alts);

  ASSERT_FALSE(idx_alts.empty());
  ASSERT_EQ(fs_alts.size(), 1U);
  EXPECT_GT(idx_alts[0].local_cost, 0.0);
  EXPECT_GT(idx_alts[0].local_cost, fs_alts[0].local_cost);
}

TEST_F(ImplementationRulesTest, HashJoinDeduplicatesKeysEnforcedBelowProj) {
  auto make_leaf = [](const std::string& name, std::vector<Column> cols) {
    return Plan(std::make_shared<ValuesPlan>(Schema(name, std::move(cols)),
                                             std::vector<Row>{}));
  };
  auto and_all = [](std::vector<Expression> parts) {
    Expression acc = std::move(parts.front());
    for (size_t i = 1; i < parts.size(); ++i) {
      acc = BinaryExpressionExp(std::move(acc), BinaryOperation::kAnd,
                                std::move(parts[i]));
    }
    return acc;
  };
  auto hash_keys = [](const Plan& lp, const Plan& rp, Expression pred,
                      const std::string& lr, const std::string& rr) {
    Memo memo;
    const GroupId root = memo.Build({lr, rr});
    const GroupId gl = memo.EnsureGroup({lr});
    const GroupId gr = memo.EnsureGroup({rr});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.join_type = 0;
    le.predicate = std::move(pred);
    const std::vector<BestPlan> ch{
        BestPlan{.plan = lp, .estimated_rows = 100.0, .group = gl},
        BestPlan{.plan = rp, .estimated_rows = 100.0, .group = gr}};
    const auto alts = FindRule("hash_join")
                          .Apply(memo, root, le, ch, PhysicalProperties{},
                                 RuleContext::Empty());
    if (alts.empty()) {
      return size_t{0};
    }
    const auto* prod = dynamic_cast<const ProductPlan*>(alts[0].plan.get());
    return prod == nullptr ? size_t{0} : prod->LeftKeys().size();
  };

  const Plan l = make_leaf(
      "l", {Column("p", ValueType::kInt64), Column("s", ValueType::kInt64)});
  const Plan p = make_leaf("p", {Column("pk", ValueType::kInt64)});
  const Plan ps = make_leaf(
      "ps", {Column("pk", ValueType::kInt64), Column("sk", ValueType::kInt64),
             Column("cost", ValueType::kInt64)});
  const Plan s = make_leaf(
      "s", {Column("sk", ValueType::kInt64), Column("nk", ValueType::kInt64)});
  const Plan n = make_leaf("n", {Column("nk", ValueType::kInt64)});

  const Plan ps_p = std::make_shared<ProductPlan>(
      ps, std::vector<ColumnName>{ColumnName("ps", "pk")}, p,
      std::vector<ColumnName>{ColumnName("p", "pk")});
  const Plan proj_ps_p = std::make_shared<ProjectionPlan>(
      ps_p, std::vector<ColumnName>{
                ColumnName("p", "pk"), ColumnName("ps", "pk"),
                ColumnName("ps", "sk"), ColumnName("ps", "cost")});
  const Plan s_psp = std::make_shared<ProductPlan>(
      s, std::vector<ColumnName>{ColumnName("s", "sk")}, proj_ps_p,
      std::vector<ColumnName>{ColumnName("ps", "sk")});
  const Plan proj_s_psp = std::make_shared<ProjectionPlan>(
      s_psp,
      std::vector<ColumnName>{ColumnName("p", "pk"), ColumnName("ps", "pk"),
                              ColumnName("ps", "sk"), ColumnName("s", "nk"),
                              ColumnName("s", "sk")});
  const Plan n_spsp = std::make_shared<ProductPlan>(
      n, std::vector<ColumnName>{ColumnName("n", "nk")}, proj_s_psp,
      std::vector<ColumnName>{ColumnName("s", "nk")});
  const Plan right_proj = std::make_shared<ProjectionPlan>(
      n_spsp,
      std::vector<ColumnName>{ColumnName("p", "pk"), ColumnName("ps", "pk"),
                              ColumnName("ps", "sk"), ColumnName("s", "sk")});

  const Plan computed = std::make_shared<ProjectionPlan>(
      ps_p, std::vector<NamedExpression>{
                NamedExpression("a", BinaryExpressionExp(
                                         ColumnValueExp(ColumnName("p", "pk")),
                                         BinaryOperation::kAdd,
                                         ConstantValueExp(Value(int64_t{0})))),
                NamedExpression("b", ColumnValueExp(ColumnName("ps", "pk")))});
  const Plan dup_col = std::make_shared<ProjectionPlan>(
      p, std::vector<NamedExpression>{
             NamedExpression("a", ColumnValueExp(ColumnName("p", "pk"))),
             NamedExpression("b", ColumnValueExp(ColumnName("p", "pk")))});
  const Plan outer_inner = std::make_shared<ProductPlan>(
      ps, std::vector<ColumnName>{ColumnName("ps", "pk")}, p,
      std::vector<ColumnName>{ColumnName("p", "pk")}, HashJoinMode::kInMemory,
      JoinKind::kLeftOuter);
  const Plan outer_proj = std::make_shared<ProjectionPlan>(
      outer_inner,
      std::vector<ColumnName>{ColumnName("p", "pk"), ColumnName("ps", "pk")});

  const Plan aliased = std::make_shared<ProjectionPlan>(
      ps_p, std::vector<NamedExpression>{
                NamedExpression("a", ColumnValueExp(ColumnName("p", "pk"))),
                NamedExpression("b", ColumnValueExp(ColumnName("ps", "pk")))});
  const Plan aliased_renamed =
      std::make_shared<RelationRenamePlan>(aliased, "sub", "");

  Column lb("k", ValueType::kVarChar);
  Column aci("k", ValueType::kVarChar);
  Column bci("k", ValueType::kVarChar);
  aci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  bci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Plan l_str = make_leaf("ls", {lb});
  const Plan a_str = make_leaf("as", {aci});
  const Plan b_str = make_leaf("bs", {bci});
  const Plan ci_join = std::make_shared<ProductPlan>(
      a_str, std::vector<ColumnName>{ColumnName("as", "k")}, b_str,
      std::vector<ColumnName>{ColumnName("bs", "k")});
  const Plan ci_proj = std::make_shared<ProjectionPlan>(
      ci_join,
      std::vector<ColumnName>{ColumnName("as", "k"), ColumnName("bs", "k")});

  const Expression q9_pred =
      and_all({MakeEq("l", "p", "p", "pk"), MakeEq("l", "p", "ps", "pk"),
               MakeEq("l", "s", "ps", "sk"), MakeEq("l", "s", "s", "sk")});
  EXPECT_EQ(hash_keys(l, right_proj, q9_pred, "l", "r"), 2U);
  EXPECT_EQ(hash_keys(l, aliased_renamed,
                      and_all({MakeEq("l", "p", "sub", "a"),
                               MakeEq("l", "p", "sub", "b")}),
                      "l", "sub"),
            1U);
  EXPECT_EQ(
      hash_keys(l, computed,
                and_all({MakeEq("l", "p", "", "a"), MakeEq("l", "p", "", "b")}),
                "l", "r"),
      2U);
  EXPECT_EQ(
      hash_keys(l, dup_col,
                and_all({MakeEq("l", "p", "", "a"), MakeEq("l", "p", "", "b")}),
                "l", "r"),
      2U);
  EXPECT_EQ(hash_keys(l, outer_proj,
                      and_all({MakeEq("l", "p", "p", "pk"),
                               MakeEq("l", "p", "ps", "pk")}),
                      "l", "r"),
            2U);
  EXPECT_EQ(hash_keys(l_str, ci_proj,
                      and_all({MakeEq("ls", "k", "as", "k"),
                               MakeEq("ls", "k", "bs", "k")}),
                      "ls", "r"),
            2U);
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
  const auto all_sort = FindRule("sort").Apply(memo, g, sort_le, sorted_ch,
                                               PhysicalProperties{}, rctx);
  const auto inc_sort = KindAlts(all_sort, PlanKind::kIncrementalSort);
  const auto full_sort = FilterAlts(all_sort, [](const PlanBase* p) {
    return p->NodeKind() != PlanKind::kIncrementalSort;
  });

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
  const auto and_alts = FindRule("scan").Apply(
      and_memo, and_g, and_memo.Get(and_g).expressions.front(), {},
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
  const auto or_alts = FindRule("scan").Apply(
      or_memo, or_g, or_memo.Get(or_g).expressions.front(), {},
      PhysicalProperties{}, rctx);
  const BitmapScanPlan* bm_or = find_bm(or_alts, BitmapCombine::kOr);

  ASSERT_NE(bm_and, nullptr);
  EXPECT_GE(bm_and->AccessRowCount(), 150U);
  ASSERT_NE(bm_or, nullptr);
  EXPECT_LT(bm_or->AccessRowCount(), 200U);

  Memo param_memo;
  const GroupId param_g = param_memo.Build({"bm_t"});
  param_memo.Get(param_g).filter = BinaryExpressionExp(
      and_memo.Get(and_g).filter, BinaryOperation::kAnd,
      BinaryExpressionExp(
          ColumnValueExp(ColumnName("bm_t", "a")), BinaryOperation::kEquals,
          std::make_shared<ParameterSlot>(0, Value(int64_t{0}))));
  const auto param_alts = FindRule("scan").Apply(
      param_memo, param_g, param_memo.Get(param_g).expressions.front(), {},
      PhysicalProperties{}, rctx);
  EXPECT_EQ(find_bm(param_alts, BitmapCombine::kAnd), nullptr);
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

    // AdjacentDistinctOp rejects case-insensitive columns; sort_distinct must
    // decline them rather than silently downgrading to OocDistinct.
    EXPECT_TRUE(KindAlts(FindRule("distinct")
                             .Apply(m, gd, le, {bp(l_swapped)},
                                    PhysicalProperties{}, rctx),
                         PlanKind::kSortDistinct)
                    .empty());
    EXPECT_TRUE(KindAlts(FindRule("distinct")
                             .Apply(m, gd, le, {bp(l_matching)},
                                    PhysicalProperties{}, rctx),
                         PlanKind::kSortDistinct)
                    .empty());

    const Schema bin_sc("l", {Column("a", ValueType::kVarChar),
                              Column("b", ValueType::kVarChar)});
    const Plan bin_leaf =
        std::make_shared<ValuesPlan>(bin_sc, std::vector<Row>{});
    const Plan bin_ci_sorted = std::make_shared<SortPlan>(
        bin_leaf,
        std::vector<SortKey>{{la, true, true, Collation::kNone},
                             {lb, true, true, Collation::kCaseInsensitive}});
    const Plan bin_ok_sorted = std::make_shared<SortPlan>(
        bin_leaf, std::vector<SortKey>{{la, true, true, Collation::kNone},
                                       {lb, true, true, Collation::kNone}});

    const auto bad_alts = KindAlts(
        FindRule("distinct")
            .Apply(m, gd, le, {bp(bin_ci_sorted)}, PhysicalProperties{}, rctx),
        PlanKind::kSortDistinct);
    const auto ok_alts = KindAlts(
        FindRule("distinct")
            .Apply(m, gd, le, {bp(bin_ok_sorted)}, PhysicalProperties{}, rctx),
        PlanKind::kSortDistinct);

    ASSERT_EQ(bad_alts.size(), 1U);
    const auto* bad_sd =
        dynamic_cast<const SortDistinctPlan*>(bad_alts[0].plan.get());
    ASSERT_NE(bad_sd, nullptr);
    EXPECT_NE(bad_sd->Child().get(), bin_ci_sorted.get());
    EXPECT_EQ(bad_sd->Child()->OrderCollationAt(0), Collation::kNone);
    EXPECT_EQ(bad_sd->Child()->OrderCollationAt(1), Collation::kNone);

    ASSERT_EQ(ok_alts.size(), 1U);
    const auto* ok_sd =
        dynamic_cast<const SortDistinctPlan*>(ok_alts[0].plan.get());
    ASSERT_NE(ok_sd, nullptr);
    EXPECT_EQ(ok_sd->Child().get(), bin_ok_sorted.get());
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

    const auto alts = FindRule("scan").Apply(m, g, m.Get(g).expressions.front(),
                                             {}, PhysicalProperties{}, rctx);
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
    const auto palts = FindRule("scan").Apply(
        pm, pg, pm.Get(pg).expressions.front(), {}, PhysicalProperties{}, rctx);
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
    const auto talts = FindRule("scan").Apply(
        tm, tg, tm.Get(tg).expressions.front(), {}, PhysicalProperties{}, rctx);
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

    const auto alts = FindRule("scan").Apply(m, g, m.Get(g).expressions.front(),
                                             {}, PhysicalProperties{}, rctx);
    const FullScanPlan* fs = find_fs(alts);

    ASSERT_NE(fs, nullptr);
    EXPECT_TRUE(fs->SearchIndexDecided());
    EXPECT_FALSE(fs->SearchIndex().has_value());

    // Measured empty table (0 rows): decided=true with nullopt choice.
    auto empty_st = std::make_shared<TableStatistics>(st->ScaleToRows(0));
    ASSERT_TRUE(empty_st->IsMeasured());
    rctx.statistics = {{"si_t", empty_st}};
    m.Get(g).filter = both_filter;
    const auto ealts = FindRule("scan").Apply(
        m, g, m.Get(g).expressions.front(), {}, PhysicalProperties{}, rctx);
    const FullScanPlan* efs = find_fs(ealts);
    ASSERT_NE(efs, nullptr);
    EXPECT_TRUE(efs->SearchIndexDecided());
    EXPECT_FALSE(efs->SearchIndex().has_value());

    // Measured large table: picks the cheaper (more selective) search index.
    auto large_st = std::make_shared<TableStatistics>(st->ScaleToRows(100000));
    ASSERT_TRUE(large_st->IsMeasured());
    rctx.statistics = {{"si_t", large_st}};
    const auto lalts = FindRule("scan").Apply(
        m, g, m.Get(g).expressions.front(), {}, PhysicalProperties{}, rctx);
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
  auto make_le = [&](GroupId gl, PartialAggMode mode,
                     const std::string& elem_type = "FLOAT64") {
    auto sum =
        std::make_shared<AggregateExpression>(AggregationType::kSum, v, false);
    sum->SetPartialMode(mode);
    sum->SetArrayElementSqlType(elem_type);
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
  const auto combine = FindRule("aggregation")
                           .Apply(m, ga, make_le(gl, PartialAggMode::kCombine),
                                  {ch}, PhysicalProperties{}, rctx);
  const auto fin = FindRule("aggregation")
                       .Apply(m, ga, make_le(gl, PartialAggMode::kFinal), {ch},
                              PhysicalProperties{}, rctx);
  const auto bignum =
      FindRule("aggregation")
          .Apply(m, ga, make_le(gl, PartialAggMode::kPartial, "BIGNUMERIC"),
                 {ch}, PhysicalProperties{}, rctx);

  ASSERT_FALSE(plain.empty());
  ASSERT_FALSE(partial.empty());
  ASSERT_FALSE(combine.empty());
  ASSERT_FALSE(fin.empty());
  ASSERT_FALSE(bignum.empty());
  // Compact PartialAggMode executes natively on CompactState without a 4x
  // penalty, retaining only small codec/decode overhead above plain kNone.
  EXPECT_GE(partial[0].local_cost, plain[0].local_cost);
  EXPECT_LT(partial[0].local_cost, plain[0].local_cost * 1.25);
  EXPECT_GE(combine[0].local_cost, partial[0].local_cost);
  EXPECT_LT(combine[0].local_cost, plain[0].local_cost * 1.25);
  EXPECT_GE(fin[0].local_cost, plain[0].local_cost);
  EXPECT_LT(fin[0].local_cost, plain[0].local_cost * 1.25);
  // Non-compact PartialAggMode (e.g. BIGNUMERIC) still pays fallback pricing.
  EXPECT_GE(bignum[0].local_cost, plain[0].local_cost * 3.0);
}

TEST_F(ImplementationRulesTest,
       EagerAggWinsForSumAndAvgOn300xReducingPkFkStarJoin) {
  auto make_stats = [](const Schema& sc, size_t rows,
                       const std::vector<size_t>& ndvs) {
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const ValueType vt = sc.GetColumn(i).Type();
      cols.push_back(
          ColumnStats::FromRawParts(vt, rows, 0, ndvs[i], {}, {}, {}, {}, 0.0));
    }
    ts.Assign(rows, std::move(cols));
    return std::make_shared<TableStatistics>(std::move(ts));
  };

  auto optimize_star = [&](AggregationType agg_type, size_t fact_rows,
                           size_t dim_rows, size_t fact_fk_ndv) -> Plan {
    const std::string suffix = RandomString();
    TransactionContext tx = db_->BeginContext();
    const Schema fact_sc(
        "fact_" + suffix,
        {Column("dim_id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("val", ValueType::kDouble, Constraint(Constraint::kNotNull))});
    const Schema dim_sc(
        "dim_" + suffix,
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("cat", ValueType::kInt64, Constraint(Constraint::kNotNull))});
    auto ft = db_->CreateTable(tx, fact_sc);
    auto dt = db_->CreateTable(tx, dim_sc);
    EXPECT_SUCCESS(ft.GetStatus());
    EXPECT_SUCCESS(dt.GetStatus());
    EXPECT_SUCCESS(tx.PreCommit());

    auto fact_tbl = std::make_shared<Table>(ft.Value());
    auto dim_tbl = std::make_shared<Table>(dt.Value());
    auto fact_st = make_stats(fact_sc, fact_rows, {fact_fk_ndv, fact_rows});
    auto dim_st = make_stats(dim_sc, dim_rows,
                             {dim_rows, std::min<size_t>(dim_rows, 10)});

    const Expression join_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("f", "dim_id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("d", "id")));
    Memo memo;
    const GroupId gj = memo.Build({"f", "d"}, {{join_pred, {"f", "d"}}});
    memo.SetTableSchemas({{"f", fact_sc}, {"d", dim_sc}});
    memo.SetTableUniqueKeys({{"d", {{"d.id"}}}});
    const GroupId root = memo.EnsureDerivedGroup({"f", "d"}, "agg");
    auto agg_expr = std::make_shared<AggregateExpression>(
        agg_type, ColumnValueExp(ColumnName("f", "val")), /*distinct=*/false);
    memo.AddExpression(
        root,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gj},
            .target_list = {
                NamedExpression("cat", ColumnValueExp(ColumnName("d", "cat"))),
                NamedExpression("m", std::move(agg_expr))},
            .grouping_sets = {ColumnValueExp(ColumnName("d", "cat"))}});

    RuleContext rctx;
    rctx.tables = {{"f", fact_tbl}, {"d", dim_tbl}};
    rctx.statistics = {{"f", fact_st}, {"d", dim_st}};
    rctx.effective_dop = 4;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;

    const auto rules = cascades::RuleSet::Default();
    const auto impl_rules = DefaultImplementationRules();
    cascades::SearchEngine search(std::move(memo), rules);
    auto best = search.Optimize(root, PhysicalProperties{}, impl_rules, rctx);
    EXPECT_TRUE(best.has_value());
    return best.has_value() ? best->plan : nullptr;
  };

  auto contains_partial_and_final = [](const Plan& plan) {
    if (!plan) return false;
    std::ostringstream oss;
    plan->Dump(oss, 0);
    const std::string text = oss.str();
    return text.find("PARTIAL") != std::string::npos &&
           text.find("FINAL") != std::string::npos;
  };

  // 300x-reducing PK-FK star join (300,000 fact rows -> 1,000 dim PKs):
  // EagerAgg(SUM) and EagerAgg(AVG) must both win!
  const Plan sum_300x =
      optimize_star(AggregationType::kSum, 300000, 1000, 1000);
  const Plan avg_300x =
      optimize_star(AggregationType::kAvg, 300000, 1000, 1000);
  ASSERT_NE(sum_300x, nullptr);
  ASSERT_NE(avg_300x, nullptr);
  EXPECT_TRUE(contains_partial_and_final(sum_300x)) << [&] {
    std::ostringstream oss;
    sum_300x->Dump(oss, 0);
    return oss.str();
  }();
  EXPECT_TRUE(contains_partial_and_final(avg_300x)) << [&] {
    std::ostringstream oss;
    avg_300x->Dump(oss, 0);
    return oss.str();
  }();

  // Non-reducing 1:1 join (10,000 fact rows -> 10,000 distinct dim PKs):
  // EagerAgg must NOT trigger spuriously.
  const Plan sum_1x = optimize_star(AggregationType::kSum, 10000, 10000, 10000);
  ASSERT_NE(sum_1x, nullptr);
  EXPECT_FALSE(contains_partial_and_final(sum_1x)) << [&] {
    std::ostringstream oss;
    sum_1x->Dump(oss, 0);
    return oss.str();
  }();
}

TEST_F(ImplementationRulesTest, SelectionPreservesStricterOuterCollation) {
  SqlEngine engine(*db_);
  for (const char* sql : {"CREATE TABLE ts (s VARCHAR)",
                          "INSERT INTO ts VALUES ('abc'), ('ABC'), ('def')"}) {
    auto tx = db_->BeginContext();
    auto setup = engine.Execute(tx, sql);
    ASSERT_SUCCESS(setup.GetStatus());
    setup.Value().ForEach([](const Row&) {});
    ASSERT_SUCCESS(setup.Value().GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }

  auto tx = db_->BeginContext();
  auto result = engine.Execute(tx, R"sql(
    SELECT s, z FROM (
      SELECT s, 1 / (CASE WHEN s = 'bad' THEN 0 ELSE 1 END) AS z
      FROM ts WHERE s = COLLATE('abc', 'und:ci')
    ) WHERE s = 'abc'
  )sql");
  ASSERT_SUCCESS(result.GetStatus());
  std::vector<Row> rows;
  result.Value().ForEach([&](const Row& row) { rows.push_back(row); });

  ASSERT_SUCCESS(result.Value().GetStatus());
  ASSERT_SUCCESS(tx.PreCommit());
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value("abc"));
  EXPECT_EQ(rows[0][1], Value(int64_t{1}));
}

TEST_F(ImplementationRulesTest, SelectionRequiresStructuralFilterEquality) {
  const Schema sc("t", {Column("k", ValueType::kInt64)});
  const Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  Memo m;
  const GroupId g = m.Build({"t"});
  const auto elided = [&](const Expression& inner, const Expression& outer) {
    const Plan child = std::make_shared<SelectionPlan>(
        leaf, inner, leaf->GetStats(), SelectionPlan::PrecomputedStatsTag{});
    const LogicalExpression le{.operation = LogicalOperator::kSelection,
                               .children = {g},
                               .predicate = outer};
    const auto alts = FindRule("selection")
                          .Apply(m, g, le, {BestPlan{.plan = child}}, {},
                                 RuleContext::Empty());
    EXPECT_EQ(alts.size(), 1U);
    return !alts.empty() && alts[0].plan == child;
  };
  const auto eq = [](const Value& v) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName("t", "k")),
                               BinaryOperation::kEquals, ConstantValueExp(v));
  };
  const Value one(int64_t{1});
  const Value abc("abc");
  const Value nan(std::bit_cast<double>(UINT64_C(0x7ff8000000000001)));
  const Value other_nan(std::bit_cast<double>(UINT64_C(0x7ff8000000000002)));
  const auto nested = [](const Value& v) {
    return Value::Struct({{"a", Value::Array({v}, "DOUBLE")}});
  };
  const auto both = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd,
                               std::move(b));
  };
  Expression deep = eq(one);
  for (int i = 0; i < 513; ++i) {
    deep = UnaryExpressionExp(deep, UnaryOperation::kIsNotNull);
  }

  EXPECT_TRUE(elided(eq(one), eq(one)));
  EXPECT_FALSE(elided(eq(abc.WithCollation(2)), eq(abc)));
  EXPECT_FALSE(elided(eq(one.WithUnsigned()), eq(one)));
  EXPECT_FALSE(elided(eq(one.WithCollation(4)), eq(one)));  // STRUCT BOOL
  EXPECT_FALSE(elided(eq(abc.WithJson()), eq(abc)));
  EXPECT_FALSE(elided(eq(Value(-0.0)), eq(Value(+0.0))));
  EXPECT_TRUE(elided(eq(nan), eq(nan)));
  EXPECT_FALSE(elided(eq(nan), eq(other_nan)));
  EXPECT_FALSE(elided(eq(nested(nan)), eq(nested(other_nan))));
  EXPECT_FALSE(elided(eq(Value::Numeric(Numeric128::FromInt64(1, 2))),
                      eq(Value::Numeric(Numeric128::FromInt64(1, 3)))));
  EXPECT_TRUE(elided(both(eq(one), eq(Value(int64_t{2}))),
                     both(eq(Value(int64_t{2})), eq(one))));
  EXPECT_FALSE(elided(both(eq(one.WithUnsigned()), eq(Value(int64_t{2}))),
                      both(eq(Value(int64_t{2})), eq(one))));
  EXPECT_FALSE(elided(deep, deep));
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

TEST_F(ImplementationRulesTest,
       EstimateSortPlanCostScalesCpuAndMemBwByDopButNotSpillIo) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  cascades::MemoryBudget budget;
  budget.max_memory_bytes = 64.0 * 1024.0;
  budget.row_size_bytes = 64.0;
  RuleContext ctx1;
  ctx1.effective_dop = 1;
  RuleContext ctx8;
  ctx8.effective_dop = 8;

  const cost_model::PlanCost c1 =
      cascades::EstimateSortPlanCost(10000.0, sc, ctx1, budget);
  const cost_model::PlanCost c8 =
      cascades::EstimateSortPlanCost(10000.0, sc, ctx8, budget);

  EXPECT_TRUE(c1.IsFinite());
  EXPECT_TRUE(c8.IsFinite());
  EXPECT_GT(c1.spill_io, 0.0);
  EXPECT_DOUBLE_EQ(c1.spill_io, c8.spill_io);
  EXPECT_LT(c8.cpu, c1.cpu);
  EXPECT_LT(c8.mem_bw, c1.mem_bw);
  EXPECT_DOUBLE_EQ(c1.total, c1.cpu + c1.mem_bw + c1.spill_io);
  EXPECT_DOUBLE_EQ(c8.total, c8.cpu + c8.mem_bw + c8.spill_io);
}

TEST_F(ImplementationRulesTest,
       SortDistinctStreamsWhenPresortedAndBlocksWhenInsertingSort) {
  const Plan unord = MakeValuesLeaf("t");
  const std::vector<SortKey> keys{
      SortKey{ColumnValueExp(ColumnName("t", "k")), true, std::nullopt},
      SortKey{ColumnValueExp(ColumnName("t", "v")), true, std::nullopt}};
  const Plan ord = MakeSortPlan(unord, keys, 1000.0, SortMemoryPolicy{});
  Memo m;
  const GroupId g = m.Build({"t"});
  const LogicalExpression le{.operation = LogicalOperator::kDistinct,
                             .children = {g}};
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  const BestPlan unord_bp{.plan = unord,
                          .cost = 100.0,
                          .estimated_rows = 1000.0,
                          .startup_cost = 5.0};
  const BestPlan ord_bp{.plan = ord,
                        .cost = 100.0,
                        .estimated_rows = 1000.0,
                        .startup_cost = 5.0};

  const auto unord_alts =
      KindAlts(FindRule("distinct")
                   .Apply(m, g, le, {unord_bp}, PhysicalProperties{}, rctx),
               PlanKind::kSortDistinct);
  const auto ord_alts =
      KindAlts(FindRule("distinct")
                   .Apply(m, g, le, {ord_bp}, PhysicalProperties{}, rctx),
               PlanKind::kSortDistinct);

  ASSERT_EQ(unord_alts.size(), 1U);
  ASSERT_EQ(ord_alts.size(), 1U);
  EXPECT_TRUE(unord_alts[0].has_startup_cost);
  EXPECT_GT(unord_alts[0].startup_cost, unord_bp.cost);
  EXPECT_TRUE(ord_alts[0].has_startup_cost);
  EXPECT_DOUBLE_EQ(ord_alts[0].startup_cost, ord_bp.startup_cost);
}

TEST_F(ImplementationRulesTest,
       MergeJoinSkipsUnknownSortFloorForMeasuredEmptyInput) {
  const Schema sc("empty_mj", {Column("k", ValueType::kInt64),
                               Column("v", ValueType::kInt64)});
  {
    TransactionContext w = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t, db_->CreateTable(w, sc));
    (void)t;
    ASSERT_SUCCESS(db_->RefreshStatistics(w, "empty_mj"));
    ASSERT_SUCCESS(w.PreCommit());
  }
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("empty_mj"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, meas_st,
                        ctx.GetStats("empty_mj"));
  const TableStatistics unmeas_st(sc);
  ASSERT_TRUE(meas_st->IsMeasured());
  ASSERT_FALSE(unmeas_st.IsMeasured());
  const Plan meas_plan = std::make_shared<FullScanPlan>(*tbl, *meas_st);
  const Plan unmeas_plan = std::make_shared<FullScanPlan>(*tbl, unmeas_st);
  const Plan rhs = MakeValuesLeaf("r");
  Memo m;
  const GroupId root = m.Build({"empty_mj", "r"});
  const GroupId gl = m.EnsureGroup({"empty_mj"});
  const GroupId gr = m.EnsureGroup({"r"});
  const LogicalExpression le{.operation = LogicalOperator::kJoin,
                             .children = {gl, gr},
                             .predicate = MakeEq("empty_mj", "k", "r", "k")};
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  const BestPlan r_bp{.plan = rhs, .cost = 10.0, .estimated_rows = 10.0};

  const auto meas_alts =
      FindRule("merge_join")
          .Apply(m, root, le,
                 {BestPlan{.plan = meas_plan, .estimated_rows = 0.0}, r_bp},
                 PhysicalProperties{}, rctx);
  const auto unmeas_alts =
      FindRule("merge_join")
          .Apply(m, root, le,
                 {BestPlan{.plan = unmeas_plan, .estimated_rows = 0.0}, r_bp},
                 PhysicalProperties{}, rctx);

  ASSERT_EQ(meas_alts.size(), 1U);
  ASSERT_EQ(unmeas_alts.size(), 1U);
  EXPECT_LT(meas_alts[0].local_cost, unmeas_alts[0].local_cost);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest,
       HashJoinPricesProbeSpillRightSemiDopRightAntiStartupAndSemiLeftDf) {
  const Plan lp = MakeValuesLeaf("l");
  const Plan rp = MakeValuesLeaf("r");
  Memo m;
  const GroupId root = m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});
  const Expression eq = MakeEq("l", "k", "r", "k");

  {
    const LogicalExpression le{.operation = LogicalOperator::kJoin,
                               .children = {gl, gr},
                               .predicate = eq};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = 64 * 1024;
    const BestPlan build_bp{
        .plan = rp, .cost = 100.0, .estimated_rows = 2000.0};
    const auto small_probe =
        FindRule("hash_join")
            .Apply(
                m, root, le,
                {BestPlan{.plan = lp, .cost = 100.0, .estimated_rows = 2000.0},
                 build_bp},
                PhysicalProperties{}, rctx);
    const auto large_probe =
        FindRule("hash_join")
            .Apply(
                m, root, le,
                {BestPlan{.plan = lp, .cost = 100.0, .estimated_rows = 20000.0},
                 build_bp},
                PhysicalProperties{}, rctx);

    ASSERT_FALSE(small_probe.empty());
    ASSERT_FALSE(large_probe.empty());
    EXPECT_GT(small_probe[0].cost_breakdown.spill_io, 0.0);
    EXPECT_GT(large_probe[0].cost_breakdown.spill_io,
              small_probe[0].cost_breakdown.spill_io);
  }

  const auto find_left_build =
      [](const std::vector<PlanAlternative>& alts) -> const PlanAlternative* {
    for (const auto& alt : alts) {
      const auto* pp = dynamic_cast<const ProductPlan*>(alt.plan.get());
      if (pp != nullptr && pp->BuildLeft()) {
        return &alt;
      }
    }
    return nullptr;
  };
  {
    const BestPlan l_bp{
        .plan = lp, .cost = 50.0, .estimated_rows = 50.0, .startup_cost = 0.0};
    const BestPlan r_bp{.plan = rp,
                        .cost = 4000.0,
                        .estimated_rows = 4000.0,
                        .startup_cost = 0.0};
    RuleContext ctx1;
    ctx1.effective_dop = 1;
    ctx1.operator_memory_budget_bytes = size_t{64} << 20;
    RuleContext ctx8 = ctx1;
    ctx8.effective_dop = 8;
    const LogicalExpression semi_le{.operation = LogicalOperator::kSemiJoin,
                                    .children = {gl, gr},
                                    .predicate = eq};
    const LogicalExpression anti_le{.operation = LogicalOperator::kAntiJoin,
                                    .children = {gl, gr},
                                    .predicate = eq};

    const auto semi1 =
        FindRule("hash_join")
            .Apply(m, root, semi_le, {l_bp, r_bp}, PhysicalProperties{}, ctx1);
    const auto semi8 =
        FindRule("hash_join")
            .Apply(m, root, semi_le, {l_bp, r_bp}, PhysicalProperties{}, ctx8);
    const auto anti1 =
        FindRule("hash_join")
            .Apply(m, root, anti_le, {l_bp, r_bp}, PhysicalProperties{}, ctx1);

    const PlanAlternative* s1 = find_left_build(semi1);
    const PlanAlternative* s8 = find_left_build(semi8);
    const PlanAlternative* a1 = find_left_build(anti1);
    ASSERT_NE(s1, nullptr);
    ASSERT_NE(s8, nullptr);
    ASSERT_NE(a1, nullptr);
    EXPECT_LT(s8->local_cost, s1->local_cost);
    EXPECT_TRUE(s1->has_startup_cost);
    EXPECT_LT(s1->startup_cost, l_bp.cost + r_bp.cost + s1->local_cost);
    EXPECT_TRUE(a1->has_startup_cost);
    EXPECT_DOUBLE_EQ(a1->startup_cost, l_bp.cost + r_bp.cost + a1->local_cost);
  }

  {
    {
      TransactionContext w = db_->BeginContext();
      ASSERT_SUCCESS(db_->RefreshStatistics(w, "dim"));
      ASSERT_SUCCESS(db_->RefreshStatistics(w, "fact"));
      ASSERT_SUCCESS(w.PreCommit());
    }
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim_t, ctx.GetTable("dim"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_t, ctx.GetTable("fact"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, dim_st,
                          ctx.GetStats("dim"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fact_st,
                          ctx.GetStats("fact"));
    Memo sm;
    const GroupId sroot = sm.Build({"dim", "fact"});
    const GroupId gd = sm.EnsureGroup({"dim"});
    const GroupId gf = sm.EnsureGroup({"fact"});
    const LogicalExpression semi_le{
        .operation = LogicalOperator::kSemiJoin,
        .children = {gd, gf},
        .predicate = MakeEq("dim", "k", "fact", "k")};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    rctx.tables = {{"dim", dim_t}, {"fact", fact_t}};
    rctx.statistics = {{"dim", dim_st}, {"fact", fact_st}};
    const BestPlan d_bp{.plan = std::make_shared<FullScanPlan>(*dim_t, *dim_st),
                        .cost = 5.0,
                        .estimated_rows = 5.0,
                        .group = gd};
    const BestPlan f_bp{
        .plan = std::make_shared<FullScanPlan>(*fact_t, *fact_st),
        .cost = 1000.0,
        .estimated_rows = 1000.0,
        .group = gf};

    const auto alts = FindRule("hash_join")
                          .Apply(sm, sroot, semi_le, {d_bp, f_bp},
                                 PhysicalProperties{}, rctx);

    bool saw_left_df = false;
    for (const auto& alt : alts) {
      const auto* pp = dynamic_cast<const ProductPlan*>(alt.plan.get());
      if (pp != nullptr && pp->BuildLeft() && pp->PrefersDynamicFilter() &&
          pp->DynamicFilterBuildsLeft()) {
        saw_left_df = true;
      }
    }
    EXPECT_TRUE(saw_left_df);
    ASSERT_SUCCESS(ctx.Abort());
  }
}

TEST_F(ImplementationRulesTest,
       IndexJoinAdoptedTrailingRangeNeverExceedsUnadoptedCost) {
  {
    TransactionContext w = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, ru,
        db_->CreateTable(w, Schema("rng_u", {Column("k", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(ru.Insert(w.txn_, Row({Value(i), Value((i * 37) % 200)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateIndex(
        w, "rng_u",
        IndexSchema("idx_rng_u_kv", {0, 1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->RefreshStatistics(w, "dim"));
    ASSERT_SUCCESS(db_->RefreshStatistics(w, "rng_u"));
    ASSERT_SUCCESS(w.PreCommit());
  }
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim_t, ctx.GetTable("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ru_t, ctx.GetTable("rng_u"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, dim_st,
                        ctx.GetStats("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ru_st,
                        ctx.GetStats("rng_u"));
  Memo m;
  const GroupId root = m.Build({"dim", "rng_u"});
  const GroupId gd = m.EnsureGroup({"dim"});
  const GroupId gr = m.EnsureGroup({"rng_u"});
  RuleContext rctx;
  rctx.tables = {{"dim", dim_t}, {"rng_u", ru_t}};
  rctx.statistics = {{"dim", dim_st}, {"rng_u", ru_st}};
  const std::vector<BestPlan> kids{
      BestPlan{.plan = std::make_shared<FullScanPlan>(*dim_t, *dim_st),
               .cost = 5.0,
               .estimated_rows = 5.0,
               .group = gd},
      BestPlan{.plan = std::make_shared<FullScanPlan>(*ru_t, *ru_st),
               .cost = 200.0,
               .estimated_rows = 200.0,
               .group = gr}};
  const Expression eq = MakeEq("dim", "k", "rng_u", "k");
  const Expression eq_and_rng = BinaryExpressionExp(
      eq, BinaryOperation::kAnd,
      MakeEq("dim", "v", "rng_u", "v", BinaryOperation::kLessThan));

  const auto plain =
      FindRule("index_join")
          .Apply(m, root,
                 LogicalExpression{.operation = LogicalOperator::kJoin,
                                   .children = {gd, gr},
                                   .predicate = eq},
                 kids, PhysicalProperties{}, rctx);
  const auto ranged =
      FindRule("index_join")
          .Apply(m, root,
                 LogicalExpression{.operation = LogicalOperator::kJoin,
                                   .children = {gd, gr},
                                   .predicate = eq_and_rng},
                 kids, PhysicalProperties{}, rctx);

  ASSERT_EQ(plain.size(), 1U);
  ASSERT_EQ(ranged.size(), 1U);
  EXPECT_LE(ranged[0].local_cost, plain[0].local_cost);
  EXPECT_GT(ranged[0].cost_breakdown.cpu, 0.0);
  EXPECT_GT(ranged[0].cost_breakdown.rand_io, 0.0);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest,
       LateMaterializationUsesFullHeapPayloadRatioAndFloorsZeroRowFilter) {
  {
    TransactionContext w = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, wide,
        db_->CreateTable(w,
                         Schema("wide_h", {Column("k", ValueType::kInt64),
                                           Column("c1", ValueType::kInt64),
                                           Column("c2", ValueType::kInt64),
                                           Column("c3", ValueType::kInt64),
                                           Column("c4", ValueType::kInt64),
                                           Column("c5", ValueType::kInt64)})));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(wide.Insert(w.txn_, Row({Value(i), Value(i), Value(i),
                                              Value(i), Value(i), Value(i)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateIndex(
        w, "wide_h",
        IndexSchema("idx_wide_h_k", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->RefreshStatistics(w, "dim"));
    ASSERT_SUCCESS(db_->RefreshStatistics(w, "wide_h"));
    ASSERT_SUCCESS(w.PreCommit());
  }
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim_t, ctx.GetTable("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, wide_t, ctx.GetTable("wide_h"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, dim_st,
                        ctx.GetStats("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, wide_st,
                        ctx.GetStats("wide_h"));
  ASSERT_EQ(wide_t->GetBackingTlcsStore(), nullptr);
  auto wide_full = std::make_shared<FullScanPlan>(*wide_t, *wide_st);
  auto wide_narrow =
      std::make_shared<FullScanPlan>(*wide_full, std::vector<slot_t>{0, 1});
  Memo m;
  const GroupId root = m.Build({"dim", "wide_h"});
  const GroupId gd = m.EnsureGroup({"dim"});
  const GroupId gw = m.EnsureGroup({"wide_h"});
  RuleContext rctx;
  rctx.tables = {{"dim", dim_t}, {"wide_h", wide_t}};
  rctx.statistics = {{"dim", dim_st}, {"wide_h", wide_st}};
  const Schema join_sc = dim_t->GetSchema() + wide_t->GetSchema();
  const ScopedActiveRewriteSchema schema_guard(&join_sc);
  const BestPlan d_bp{.plan = std::make_shared<FullScanPlan>(*dim_t, *dim_st),
                      .cost = 5.0,
                      .estimated_rows = 5.0,
                      .group = gd};
  const LogicalExpression le{.operation = LogicalOperator::kJoin,
                             .children = {gd, gw},
                             .predicate = MakeEq("dim", "k", "wide_h", "k")};

  const auto full_alts = FindRule("late_materialization_join")
                             .Apply(m, root, le,
                                    {d_bp, BestPlan{.plan = wide_full,
                                                    .cost = 200.0,
                                                    .estimated_rows = 200.0,
                                                    .group = gw}},
                                    PhysicalProperties{}, rctx);
  const auto narrow_alts = FindRule("late_materialization_join")
                               .Apply(m, root, le,
                                      {d_bp, BestPlan{.plan = wide_narrow,
                                                      .cost = 200.0,
                                                      .estimated_rows = 200.0,
                                                      .group = gw}},
                                      PhysicalProperties{}, rctx);

  ASSERT_EQ(full_alts.size(), 1U);
  ASSERT_EQ(narrow_alts.size(), 1U);
  EXPECT_DOUBLE_EQ(narrow_alts[0].cost_breakdown.rand_io,
                   full_alts[0].cost_breakdown.rand_io);
  EXPECT_DOUBLE_EQ(narrow_alts[0].local_cost, full_alts[0].local_cost);

  m.Get(gw).filter = BinaryExpressionExp(
      ColumnValueExp(ColumnName("wide_h", "c1")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{999999})));
  const BestPlan d50_bp{
      .plan = d_bp.plan, .cost = 50.0, .estimated_rows = 50.0, .group = gd};
  const auto zero_alts = FindRule("late_materialization_join")
                             .Apply(m, root, le,
                                    {d50_bp, BestPlan{.plan = wide_full,
                                                      .cost = 200.0,
                                                      .estimated_rows = 0.0,
                                                      .group = gw}},
                                    PhysicalProperties{}, rctx);

  ASSERT_EQ(zero_alts.size(), 1U);
  EXPECT_GE(zero_alts[0].cost_breakdown.rand_io,
            50.0 * cost_model::kDefaultWeights.random_heap_fetch);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(
    ImplementationRulesTest,
    SkipScanDistinctOverridesChildCostAndDerivedPlanPreservesCumulativeCost) {
  {
    TransactionContext w = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, ss,
        db_->CreateTable(w, Schema("ss_t", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          ss.Insert(w.txn_, Row({Value(i % 4), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateIndex(
        w, "ss_t", IndexSchema("idx_ss_k", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->RefreshStatistics(w, "ss_t"));
    ASSERT_SUCCESS(w.PreCommit());
  }
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ss_t, ctx.GetTable("ss_t"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ss_st,
                        ctx.GetStats("ss_t"));
  const Plan ios = std::make_shared<IndexOnlyScanPlan>(
      *ss_t, ss_t->GetIndex(0), *ss_st, std::vector<Value>{},
      std::vector<Value>{}, true, nullptr);
  Memo m;
  const GroupId g = m.Build({"ss_t"});
  const LogicalExpression dle{.operation = LogicalOperator::kDistinct,
                              .children = {g}};

  const auto ss_alts = KindAlts(
      FindRule("distinct")
          .Apply(
              m, g, dle,
              {BestPlan{.plan = ios, .cost = 104.0, .estimated_rows = 200.0}},
              PhysicalProperties{}, RuleContext::Empty()),
      PlanKind::kSkipScanDistinct);

  ASSERT_EQ(ss_alts.size(), 1U);
  ASSERT_TRUE(ss_alts[0].child_cost_override.has_value());
  EXPECT_DOUBLE_EQ(*ss_alts[0].child_cost_override, 0.0);
  EXPECT_GT(ss_alts[0].local_cost, ss_alts[0].estimated_rows);
  EXPECT_LT(ss_alts[0].local_cost, 104.0);
  EXPECT_DOUBLE_EQ(ss_alts[0].cost_breakdown.rand_io, ss_alts[0].local_cost);

  Plan dp = MakeValuesLeaf("dp");
  PlanExplainInfo info;
  info.cumulative_cost = 432.5;
  dp->SetExplainInfo(info);
  const auto dp_ok =
      FindRule("derived_plan")
          .Apply(m, g,
                 LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                   .derived_plan = dp},
                 {}, PhysicalProperties{}, RuleContext::Empty());
  info.cumulative_cost = std::numeric_limits<double>::quiet_NaN();
  dp->SetExplainInfo(info);
  const auto dp_nan =
      FindRule("derived_plan")
          .Apply(m, g,
                 LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                   .derived_plan = dp},
                 {}, PhysicalProperties{}, RuleContext::Empty());
  info.cumulative_cost = -5.0;
  dp->SetExplainInfo(info);
  const auto dp_neg =
      FindRule("derived_plan")
          .Apply(m, g,
                 LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                   .derived_plan = dp},
                 {}, PhysicalProperties{}, RuleContext::Empty());

  ASSERT_EQ(dp_ok.size(), 1U);
  ASSERT_EQ(dp_nan.size(), 1U);
  ASSERT_EQ(dp_neg.size(), 1U);
  EXPECT_DOUBLE_EQ(dp_ok[0].local_cost, 432.5);
  EXPECT_DOUBLE_EQ(dp_nan[0].local_cost, 2.0);
  EXPECT_DOUBLE_EQ(dp_neg[0].local_cost, 2.0);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest,
       SelectionAndProjectionPriceExpressionsAndSearchPropagatesPlanCost) {
  const Plan leaf = MakeValuesLeaf("t");
  const BestPlan ch{.plan = leaf, .cost = 100.0, .estimated_rows = 1000.0};
  Memo m;
  const GroupId g = m.Build({"t"});
  const Expression k = ColumnValueExp(ColumnName("t", "k"));
  const Expression v = ColumnValueExp(ColumnName("t", "v"));
  const Expression cheap_pred = BinaryExpressionExp(
      k, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
  const Expression heavy_pred = BinaryExpressionExp(
      BinaryExpressionExp(k, BinaryOperation::kDivide,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryOperation::kEquals,
      BinaryExpressionExp(v, BinaryOperation::kModulo,
                          ConstantValueExp(Value(int64_t{5}))));

  const auto sel_cheap =
      FindRule("selection")
          .Apply(m, g,
                 LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {g},
                                   .predicate = cheap_pred},
                 {ch}, PhysicalProperties{}, RuleContext::Empty());
  const auto sel_heavy =
      FindRule("selection")
          .Apply(m, g,
                 LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {g},
                                   .predicate = heavy_pred},
                 {ch}, PhysicalProperties{}, RuleContext::Empty());
  const auto proj_id =
      FindRule("projection")
          .Apply(m, g,
                 LogicalExpression{.operation = LogicalOperator::kProjection,
                                   .children = {g},
                                   .target_list = {NamedExpression("", k),
                                                   NamedExpression("", v)}},
                 {ch}, PhysicalProperties{}, RuleContext::Empty());
  const auto proj_expr =
      FindRule("projection")
          .Apply(m, g,
                 LogicalExpression{
                     .operation = LogicalOperator::kProjection,
                     .children = {g},
                     .target_list = {NamedExpression(
                         "q", BinaryExpressionExp(
                                  k, BinaryOperation::kDivide,
                                  ConstantValueExp(Value(int64_t{2}))))}},
                 {ch}, PhysicalProperties{}, RuleContext::Empty());

  ASSERT_EQ(sel_cheap.size(), 1U);
  ASSERT_EQ(sel_heavy.size(), 1U);
  EXPECT_DOUBLE_EQ(sel_cheap[0].local_cost,
                   1000.0 * cost_model::kDefaultWeights.expr_eval_unit);
  EXPECT_GT(sel_heavy[0].local_cost, sel_cheap[0].local_cost);
  EXPECT_DOUBLE_EQ(sel_heavy[0].cost_breakdown.cpu, sel_heavy[0].local_cost);
  ASSERT_EQ(proj_id.size(), 1U);
  EXPECT_EQ(proj_id[0].plan.get(), leaf.get());
  EXPECT_DOUBLE_EQ(proj_id[0].local_cost, 0.0);
  ASSERT_EQ(proj_expr.size(), 1U);
  EXPECT_GT(proj_expr[0].local_cost, 0.0);
  EXPECT_DOUBLE_EQ(proj_expr[0].cost_breakdown.cpu, proj_expr[0].local_cost);

  {
    TransactionContext w = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(w, "other"));
    ASSERT_SUCCESS(w.PreCommit());
  }
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ot, ctx.GetTable("other"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ost,
                        ctx.GetStats("other"));
  Memo sm;
  const GroupId go = sm.Build({"other"});
  const GroupId gs = sm.EnsureDerivedGroup({"other"}, "sel_sort");
  ASSERT_TRUE(sm.AddExpression(
      gs, LogicalExpression{.operation = LogicalOperator::kSort,
                            .children = {go},
                            .target_list = {NamedExpression(
                                "k", ColumnValueExp(ColumnName("other", "k")))},
                            .sort_ascending = {true}}));
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  rctx.tables = {{"other", ot}};
  rctx.statistics = {{"other", ost}};
  cascades::RuleSet no_rules;
  cascades::SearchEngine engine(std::move(sm), no_rules);

  const auto best = engine.Optimize(gs, PhysicalProperties{},
                                    DefaultImplementationRules(), rctx);

  ASSERT_TRUE(best.has_value());
  EXPECT_TRUE(best->cost_breakdown.IsFinite());
  EXPECT_DOUBLE_EQ(best->cost_breakdown.total, best->cost);
  EXPECT_GT(best->cost_breakdown.seq_io, 0.0);
  EXPECT_GT(best->cost_breakdown.cpu, 0.0);
  EXPECT_GT(best->cost_breakdown.mem_bw, 0.0);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest,
       LoweringAdmissionRejectsUnlowerableSortDistinctAndIncrementalSort) {
  Memo m;
  const GroupId g = m.Build({"t"});
  const LogicalExpression dle{.operation = LogicalOperator::kDistinct,
                              .children = {g}};
  const Schema arr_sc("t", {Column("a", ValueType::kArray)});
  const Plan arr_leaf =
      std::make_shared<ValuesPlan>(arr_sc, std::vector<Row>{});

  std::vector<Column> wide_cols;
  std::vector<SortKey> wide_keys;
  for (size_t i = 0; i < 17; ++i) {
    const std::string name = "c" + std::to_string(i);
    wide_cols.emplace_back(name, ValueType::kInt64);
    wide_keys.push_back(
        SortKey{ColumnValueExp(ColumnName("t", name)), true, std::nullopt});
  }
  const Schema wide_sc("t", std::move(wide_cols));
  const Plan wide_unord =
      std::make_shared<ValuesPlan>(wide_sc, std::vector<Row>{});
  const Plan wide_ord =
      MakeSortPlan(wide_unord, wide_keys, 100.0, SortMemoryPolicy{});

  const Plan kv_leaf = MakeValuesLeaf("t");
  const Expression kp1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "k")), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{1})));
  const Expression v = ColumnValueExp(ColumnName("t", "v"));
  const Plan expr_sorted = MakeSortPlan(
      kv_leaf, {SortKey{kp1, true, std::nullopt}}, 100.0, SortMemoryPolicy{});
  const LogicalExpression sle{
      .operation = LogicalOperator::kSort,
      .children = {g},
      .target_list = {NamedExpression("kp1", kp1), NamedExpression("v", v)},
      .sort_ascending = {true, true}};

  const auto arr_alts =
      KindAlts(FindRule("distinct")
                   .Apply(m, g, dle,
                          {BestPlan{.plan = arr_leaf, .estimated_rows = 100.0}},
                          PhysicalProperties{}, RuleContext::Empty()),
               PlanKind::kSortDistinct);
  const auto wide_unord_alts = KindAlts(
      FindRule("distinct")
          .Apply(m, g, dle,
                 {BestPlan{.plan = wide_unord, .estimated_rows = 100.0}},
                 PhysicalProperties{}, RuleContext::Empty()),
      PlanKind::kSortDistinct);
  const auto wide_ord_alts =
      KindAlts(FindRule("distinct")
                   .Apply(m, g, dle,
                          {BestPlan{.plan = wide_ord, .estimated_rows = 100.0}},
                          PhysicalProperties{}, RuleContext::Empty()),
               PlanKind::kSortDistinct);
  const auto inc_alts = KindAlts(
      FindRule("sort").Apply(
          m, g, sle, {BestPlan{.plan = expr_sorted, .estimated_rows = 100.0}},
          PhysicalProperties{}, RuleContext::Empty()),
      PlanKind::kIncrementalSort);

  EXPECT_TRUE(arr_alts.empty());
  EXPECT_EQ(wide_unord_alts.size(), 1U);
  EXPECT_TRUE(wide_ord_alts.empty());
  EXPECT_TRUE(inc_alts.empty());
}

TEST_F(ImplementationRulesTest, CrossComparisonsAfterEmptyAnalyzeUseFallbacks) {
  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  const Schema rsc = lsc.WithName("r");
  Table lt(lsc, 1), rt(rsc, 2);
  TableStatistics lst(lsc), rst(rsc);
  lst.Assign(30, {plan_detail::MakeUniformIntRangeStats(1, 30, 30, 0),
                  ColumnStats::FromRawParts(ValueType::kVarChar, 30, 0, 30, {},
                                            {}, {}, {}, 0.0)});
  rst.Assign(0, {ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0, {}, {},
                                           {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kVarChar, 0, 0, 0, {}, {},
                                           {}, {}, 0.0)});
  EXPECT_TRUE(plan_detail::HasUsableMeasuredColumns(rst));
  rst.SetModificationCount(10);
  EXPECT_FALSE(plan_detail::HasUsableMeasuredColumns(rst));
  Memo memo;
  const GroupId g = memo.Build({"l", "r"});
  const GroupId gl = memo.FindGroup({"l"});
  const GroupId gr = memo.FindGroup({"r"});
  const std::vector<BestPlan> children{
      {.plan = std::make_shared<FullScanPlan>(lt, lst),
       .estimated_rows = 30,
       .group = gl},
      {.plan = std::make_shared<FullScanPlan>(rt, rst),
       .estimated_rows = 10,
       .group = gr}};
  const auto estimate = [&](const Expression& pred) {
    const LogicalExpression le{.operation = LogicalOperator::kJoin,
                               .children = {gl, gr},
                               .predicate = pred};
    const auto est = EstimateLogicalOperatorCardinality(memo, g, le, children,
                                                        RuleContext::Empty());
    return est ? est->rows : -1.0;
  };
  const Expression lt_key =
      MakeEq("l", "k", "r", "k", BinaryOperation::kLessThan);
  const Expression lower = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k")),
                          BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{5}))),
      BinaryOperation::kGreaterThanEquals,
      ColumnValueExp(ColumnName("r", "k")));

  EXPECT_DOUBLE_EQ(estimate(lt_key), 100.0);
  EXPECT_DOUBLE_EQ(
      estimate(BinaryExpressionExp(lt_key, BinaryOperation::kAnd, lower)),
      30.0);
  EXPECT_DOUBLE_EQ(
      estimate(MakeEq("r", "s", "l", "s", BinaryOperation::kLessThan)), 100.0);
  EXPECT_DOUBLE_EQ(
      estimate(MakeEq("l", "k", "r", "k", BinaryOperation::kNotEquals)), 270.0);
  EXPECT_DOUBLE_EQ(estimate(MakeEq("l", "k", "r", "k")), 10.0);
}

TEST_F(ImplementationRulesTest, BandJoinAndNullAwareAntiAndUnmeasuredCe) {
  // Q46-style band join: f.ts >= d.ts AND f.ts <= d.ts + 5 on [1, 10000].
  const Schema fsc("f", {Column("ts", ValueType::kInt64)});
  const Schema dsc("d", {Column("ts", ValueType::kInt64)});
  Table ft(fsc, 1), dt(dsc, 2);
  TableStatistics fst(fsc), dst(dsc);
  const ColumnStats ts_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 10000, 0, 10000,
      {HistogramBucket{Value(int64_t{1}), Value(int64_t{10000}), 10000, 10000,
                       1}},
      {ValueFrequency{Value(int64_t{1}), 1, false}},
      {ValueFrequency{Value(int64_t{10000}), 1, false}}, {}, 0.0, 0.0, 0.0, 8.0,
      0, false, true);
  fst.Assign(10000, {ts_cs}, 0, true);
  dst.Assign(10000, {ts_cs}, 0, true);
  const Plan fp = std::make_shared<FullScanPlan>(ft, fst);
  const Plan dp = std::make_shared<FullScanPlan>(dt, dst);
  const Expression f_ts = ColumnValueExp(ColumnName("f", "ts"));
  const Expression d_ts = ColumnValueExp(ColumnName("d", "ts"));
  const Expression band_pred = BinaryExpressionExp(
      BinaryExpressionExp(f_ts, BinaryOperation::kGreaterThanEquals, d_ts),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          f_ts, BinaryOperation::kLessThanEquals,
          BinaryExpressionExp(d_ts, BinaryOperation::kAdd,
                              ConstantValueExp(Value(int64_t{5})))));
  Memo memo;
  (void)memo.Build({"f", "d"});
  const GroupId gf = memo.EnsureGroup({"f"});
  const GroupId gd = memo.EnsureGroup({"d"});
  const GroupId gj = memo.EnsureDerivedGroup({"f", "d"}, "band");
  const LogicalExpression band_le{.operation = LogicalOperator::kJoin,
                                  .children = {gf, gd},
                                  .predicate = band_pred};
  const std::vector<BestPlan> band_kids{
      BestPlan{.plan = fp, .estimated_rows = 10000.0, .group = gf},
      BestPlan{.plan = dp, .estimated_rows = 10000.0, .group = gd}};
  const auto band_est = EstimateLogicalOperatorCardinality(
      memo, gj, band_le, band_kids, RuleContext::Empty());
  ASSERT_TRUE(band_est.has_value());
  // Exact pair count is 59,985 (~6/10000 * 10^8), not 0.1 * 10^8.
  EXPECT_NEAR(band_est->rows, 59985.0, 500.0);

  // kNullAwareAnti subtracts LHS NULLs when RHS is non-empty and NULL-free.
  TableStatistics l_naa_st(fsc), r_naa_st(dsc);
  l_naa_st.Assign(
      100,
      {ColumnStats::FromRawParts(
          ValueType::kInt64, 70, 30, 70,
          {HistogramBucket{Value(int64_t{1}), Value(int64_t{70}), 70, 70, 1}},
          {ValueFrequency{Value(int64_t{1}), 1, false}},
          {ValueFrequency{Value(int64_t{70}), 1, false}}, {}, 0.0, 0.0, 0.0,
          8.0, 0, false, true)},
      0, true);
  r_naa_st.Assign(
      20,
      {ColumnStats::FromRawParts(
          ValueType::kInt64, 20, 0, 20,
          {HistogramBucket{Value(int64_t{1}), Value(int64_t{20}), 20, 20, 1}},
          {ValueFrequency{Value(int64_t{1}), 1, false}},
          {ValueFrequency{Value(int64_t{20}), 1, false}}, {}, 0.0, 0.0, 0.0,
          8.0, 0, false, true)},
      0, true);
  const Plan l_naa = std::make_shared<FullScanPlan>(ft, l_naa_st);
  const Plan r_naa = std::make_shared<FullScanPlan>(dt, r_naa_st);
  const LogicalExpression naa_le{
      .operation = LogicalOperator::kAntiJoin,
      .children = {gf, gd},
      .predicate = BinaryExpressionExp(f_ts, BinaryOperation::kEquals, d_ts),
      .join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti)};
  const auto naa_est = EstimateLogicalOperatorCardinality(
      memo, gj, naa_le,
      {BestPlan{.plan = l_naa, .estimated_rows = 100.0, .group = gf},
       BestPlan{.plan = r_naa, .estimated_rows = 20.0, .group = gd}},
      RuleContext::Empty());
  ASSERT_TRUE(naa_est.has_value());
  EXPECT_LE(naa_est->rows, 55.0);
  EXPECT_GE(naa_est->rows, 45.0);

  // One-side unmeasured table: parent ProductPlan sees the 10000-row hint (so
  // it builds the smaller 100-row right side), while measured-empty stays 0 (so
  // it builds the empty left side); EstimateLogicalLeafCardinality returns
  // >= 1.
  TableStatistics unmeas_st(dsc);
  const Plan r_unmeas = std::make_shared<FullScanPlan>(dt, unmeas_st);
  const Plan inner_one_unmeas = std::make_shared<ProductPlan>(
      fp, std::vector<ColumnName>{ColumnName("f", "ts")}, r_unmeas,
      std::vector<ColumnName>{ColumnName("d", "ts")});
  const Plan empty_meas = std::make_shared<ValuesPlan>(fsc, std::vector<Row>{});
  const Plan inner_meas_empty = std::make_shared<ProductPlan>(
      empty_meas, std::vector<ColumnName>{ColumnName("f", "ts")}, r_unmeas,
      std::vector<ColumnName>{ColumnName("d", "ts")});
  const Schema ssc("s", {Column("ts", ValueType::kInt64)});
  Table stbl(ssc, 3);
  TableStatistics sst(ssc);
  sst.Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true)},
      0, true);
  const Plan small_r = std::make_shared<FullScanPlan>(stbl, sst);
  const ProductPlan parent_unmeas(
      inner_one_unmeas, std::vector<ColumnName>{ColumnName("f", "ts")}, small_r,
      std::vector<ColumnName>{ColumnName("s", "ts")});
  const ProductPlan parent_empty(
      inner_meas_empty, std::vector<ColumnName>{ColumnName("f", "ts")}, small_r,
      std::vector<ColumnName>{ColumnName("s", "ts")});
  EXPECT_FALSE(parent_unmeas.BuildLeft());
  EXPECT_TRUE(parent_empty.BuildLeft());
  RuleContext uctx;
  uctx.tables["d"] = std::make_shared<Table>(dsc, 2);
  uctx.statistics["d"] = std::make_shared<TableStatistics>(unmeas_st);
  const auto leaf_est = EstimateLogicalLeafCardinality(
      memo, gd,
      LogicalExpression{.operation = LogicalOperator::kScan, .table = "d"},
      uctx);
  ASSERT_TRUE(leaf_est.has_value());
  EXPECT_GE(leaf_est->rows, 1.0);
}

TEST_F(ImplementationRulesTest, FkJoinSharedRangeInAndHotMcvNotCrushed) {
  const Schema dsc("dim", {Column("id", ValueType::kInt64,
                                  Constraint(Constraint::kPrimaryKey))});
  const Schema fsc("fact", {Column("dim_id", ValueType::kInt64)});
  Table dt(dsc, 1), ft(fsc, 2);
  ft.SetForeignKeys({TableForeignKey{.name = {},
                                     .child_columns = {"dim_id"},
                                     .parent_table = "dim",
                                     .parent_columns = {"id"},
                                     .enforced = true}});
  TableStatistics dst(dsc), fst(fsc);
  dst.Assign(1000,
             {ColumnStats::FromRawParts(
                 ValueType::kInt64, 1000, 0, 1000,
                 {HistogramBucket{Value(int64_t{1}), Value(int64_t{1000}), 1000,
                                  1000, 1}},
                 {ValueFrequency{Value(int64_t{1}), 1, false}},
                 {ValueFrequency{Value(int64_t{1000}), 1, false}}, {}, 0.0, 0.0,
                 0.0, 8.0, 0, false, true, false, /*base_domain_ndv=*/1000)},
             0, true);
  fst.Assign(10000,
             {ColumnStats::FromRawParts(
                 ValueType::kInt64, 10000, 0, 1000,
                 {HistogramBucket{Value(int64_t{1}), Value(int64_t{1000}),
                                  10000, 1000, 10}},
                 {ValueFrequency{Value(int64_t{1}), 10, false}},
                 {ValueFrequency{Value(int64_t{1000}), 10, false}}, {}, 0.0,
                 0.0, 0.0, 8.0, 0, false, true, false,
                 /*base_domain_ndv=*/1000)},
             0, true);
  const Plan d_base = std::make_shared<FullScanPlan>(dt, dst);
  const Plan f_base = std::make_shared<FullScanPlan>(ft, fst);
  const Expression d_id = ColumnValueExp(ColumnName("dim", "id"));
  const Expression f_id = ColumnValueExp(ColumnName("fact", "dim_id"));
  const auto mk_between = [](const Expression& c, int64_t lo, int64_t hi) {
    return BinaryExpressionExp(
        BinaryExpressionExp(c, BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(lo))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(c, BinaryOperation::kLessThanEquals,
                            ConstantValueExp(Value(hi))));
  };
  const Plan d_rng =
      std::make_shared<SelectionPlan>(d_base, mk_between(d_id, 10, 19), dst);
  const Plan f_rng =
      std::make_shared<SelectionPlan>(f_base, mk_between(f_id, 10, 19), fst);

  Memo memo;
  (void)memo.Build({"fact", "dim"});
  memo.SetTableSchemas({{"fact", fsc}, {"dim", dsc}});
  const GroupId gf = memo.EnsureGroup({"fact"});
  const GroupId gd = memo.EnsureGroup({"dim"});
  const GroupId gj = memo.EnsureDerivedGroup({"fact", "dim"}, "fk");
  const LogicalExpression jle{
      .operation = LogicalOperator::kJoin,
      .children = {gf, gd},
      .predicate = BinaryExpressionExp(f_id, BinaryOperation::kEquals, d_id)};
  const auto rng_est = EstimateLogicalOperatorCardinality(
      memo, gj, jle,
      {BestPlan{.plan = f_rng,
                .estimated_rows = static_cast<double>(f_rng->EmitRowCount()),
                .group = gf},
       BestPlan{.plan = d_rng,
                .estimated_rows = static_cast<double>(d_rng->EmitRowCount()),
                .group = gd}},
      RuleContext::Empty());
  ASSERT_TRUE(rng_est.has_value());
  // Shared [10, 19] keeps ~100 fact rows (not 100 * 10 / 1000 = 1).
  EXPECT_GE(rng_est->rows, 50.0);
  EXPECT_LE(rng_est->rows, 150.0);

  // Shared IN (1, 2, 3) keeps ~30 fact rows (not 30 * 3 / 1000 = 0).
  const auto mk_in = [](const Expression& c) {
    return std::make_shared<InExpression>(
        c, std::vector<Expression>{ConstantValueExp(Value(int64_t{1})),
                                   ConstantValueExp(Value(int64_t{2})),
                                   ConstantValueExp(Value(int64_t{3}))});
  };
  const Plan d_in = std::make_shared<SelectionPlan>(d_base, mk_in(d_id), dst);
  const Plan f_in = std::make_shared<SelectionPlan>(f_base, mk_in(f_id), fst);
  const auto in_est = EstimateLogicalOperatorCardinality(
      memo, gj, jle,
      {BestPlan{.plan = f_in,
                .estimated_rows = static_cast<double>(f_in->EmitRowCount()),
                .group = gf},
       BestPlan{.plan = d_in,
                .estimated_rows = static_cast<double>(d_in->EmitRowCount()),
                .group = gd}},
      RuleContext::Empty());
  ASSERT_TRUE(in_est.has_value());
  EXPECT_GE(in_est->rows, 15.0);
  EXPECT_LE(in_est->rows, 45.0);

  // Hot-MCV: dim.id = 42 (no non-key filter) against unfiltered fact with 5000
  // rows at dim_id = 42 must stay ~5000 (not crushed to 10000 / 1000 = 10).
  TableStatistics f_hot_st(fsc);
  f_hot_st.Assign(
      10000,
      {ColumnStats::FromRawParts(
          ValueType::kInt64, 10000, 0, 1000,
          {HistogramBucket{Value(int64_t{1}), Value(int64_t{1000}), 5000, 999,
                           5}},
          {ValueFrequency{Value(int64_t{1}), 5, false}},
          {ValueFrequency{Value(int64_t{1000}), 5, false}},
          {ValueFrequency{Value(int64_t{42}), 5000, false}}, 0.0, 0.0, 0.0, 8.0,
          0, false, true, false, /*base_domain_ndv=*/1000)},
      0, true);
  const Plan f_hot = std::make_shared<FullScanPlan>(ft, f_hot_st);
  const Plan d_42 = std::make_shared<SelectionPlan>(
      d_base,
      BinaryExpressionExp(d_id, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{42}))),
      dst);
  const auto hot_est = EstimateLogicalOperatorCardinality(
      memo, gj, jle,
      {BestPlan{.plan = f_hot, .estimated_rows = 10000.0, .group = gf},
       BestPlan{.plan = d_42, .estimated_rows = 1.0, .group = gd}},
      RuleContext::Empty());
  ASSERT_TRUE(hot_est.has_value());
  EXPECT_GE(hot_est->rows, 4000.0);
}

TEST_F(ImplementationRulesTest,
       EstimateLogicalOperatorCardinalityCoversAllOps) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(20);
  for (int64_t i = 0; i < 20; ++i) {
    rows.emplace_back(Row({Value(i % 4), Value(i)}));
  }
  const Plan leaf = std::make_shared<ValuesPlan>(sc, std::move(rows));
  const Plan empty = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  const Expression k = ColumnValueExp(ColumnName("t", "k"));
  const Expression v = ColumnValueExp(ColumnName("t", "v"));
  const Expression eq0 = BinaryExpressionExp(
      k, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0})));
  const Plan sel_leaf =
      std::make_shared<SelectionPlan>(leaf, eq0, leaf->GetStats());
  Memo memo;
  const GroupId g0 = memo.Build({"t"});
  const GroupId g1 = memo.EnsureDerivedGroup({"t"}, "op");
  const BestPlan bp{.plan = leaf, .estimated_rows = 20.0, .group = g0};
  const BestPlan bp_sel{
      .plan = sel_leaf,
      .estimated_rows = static_cast<double>(sel_leaf->EmitRowCount()),
      .group = g0};
  const BestPlan bp_empty{.plan = empty, .estimated_rows = 0.0, .group = g0};
  const auto est = [&](const LogicalExpression& le,
                       const std::vector<BestPlan>& kids) {
    return EstimateLogicalOperatorCardinality(memo, g1, le, kids,
                                              RuleContext::Empty());
  };

  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kEmpty}, {})->rows, 0.0);
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kDummyScan}, {})->rows,
                   1.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kValues, .output_schema = sc}, {})
          ->rows,
      0.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kDerivedPlan, .derived_plan = leaf},
          {})
          ->rows,
      20.0);
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kProjection}, {bp})->rows,
                   20.0);
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kSort}, {bp})->rows,
                   20.0);
  // Redundant selection matching SameFilterIgnoringQualifier is not discounted.
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kSelection, .predicate = eq0},
          {bp_sel})
          ->rows,
      bp_sel.estimated_rows);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kAggregation, .partition_by = {k}},
          {bp})
          ->rows,
      4.0);
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kDistinct,
                        .target_list = {NamedExpression("k", k)}},
                       {bp})
                       ->rows,
                   4.0);
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kLimit,
                        .limit_count = 5,
                        .limit_offset = 2},
                       {bp})
                       ->rows,
                   5.0);
  // TopN WITH TIES: 20 rows / 4 distinct k -> group size 5; limit 6 -> 10 rows.
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kTopN,
                        .target_list = {NamedExpression("k", k)},
                        .limit_count = 6,
                        .with_ties = true},
                       {bp})
                       ->rows,
                   10.0);
  auto rn = std::make_shared<WindowFunctionCallExpression>();
  rn->function = "ROW_NUMBER";
  rn->order_by = {WindowOrderTerm{.expression = v, .ascending = true}};
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kWindow,
                        .target_list = {NamedExpression("rn", rn)},
                        .ranking_limit = 3},
                       {bp})
                       ->rows,
                   3.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kUnionAll}, {bp, bp})->rows, 40.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kUnion}, {bp, bp_empty})->rows, 20.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kIntersect}, {bp, bp_empty})->rows,
      0.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kIntersectAll}, {bp, bp_empty})->rows,
      0.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kExcept}, {bp, bp_empty})->rows, 20.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kExceptAll}, {bp, bp_empty})->rows,
      20.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kUnnest,
           .predicate = std::make_shared<ArrayExpression>(
               std::vector<Expression>{ConstantValueExp(Value(int64_t{1})),
                                       ConstantValueExp(Value(int64_t{2}))},
               "INT64")},
          {bp})
          ->rows,
      40.0);
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kCteAnchor, .cte_id = 0},
                       {bp_empty, bp})
                       ->rows,
                   20.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kCteProducer, .cte_id = 0}, {bp})
          ->rows,
      20.0);
  EXPECT_DOUBLE_EQ(
      est({.operation = LogicalOperator::kCteConsumer, .cte_id = 0}, {bp})
          ->rows,
      20.0);
  {
    std::unordered_map<plan_ir::CteId, cascades::ActiveCteState> active;
    active.emplace(0, cascades::ActiveCteState{.producer_plan = leaf,
                                               .producer_rows = 20.0});
    RuleContext cte_ctx = RuleContext::Empty();
    cte_ctx.active_ctes = &active;
    const auto shared_est = EstimateLogicalOperatorCardinality(
        memo, g1, {.operation = LogicalOperator::kCteConsumer, .cte_id = 0}, {},
        cte_ctx);
    ASSERT_TRUE(shared_est.has_value());
    EXPECT_DOUBLE_EQ(shared_est->rows, 20.0);
  }
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kRecursiveCte,
                        .depth_spec = RecursiveDepthSpec{
                            .column = "d", .lower = 0, .upper = 2}},
                       {bp})
                       ->rows,
                   60.0);
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kApply,
                        .join_type = static_cast<uint8_t>(JoinKind::kSemi)},
                       {bp, bp_empty})
                       ->rows,
                   0.0);
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kSample,
                        .sample_method = TableSampleMethod::kBernoulli,
                        .sample_size = ConstantValueExp(Value(25.0))},
                       {bp})
                       ->rows,
                   5.0);
  auto vs_spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
      cascades::VectorSearchLogicalSpec{
          .table = "t",
          .index_name = "v_idx",
          .vector_column = "v",
          .vector_col_idx = 0,
          .top_k = 7,
          .ef_search = 16,
      });
  EXPECT_DOUBLE_EQ(est({.operation = LogicalOperator::kVectorSearch,
                        .vector_search = std::move(vs_spec)},
                       {})
                       ->rows,
                   7.0);
}

TEST_F(ImplementationRulesTest,
       StatsV9ConsumedForBigramIndexPrefixBloatAndArr) {
  TransactionContext ctx = db_->BeginContext();
  // 1. Search index uses BigramDfStats instead of a hardcoded 1024 domain.
  const Schema text_sc("docs", {Column("id", ValueType::kInt64),
                                Column("body", ValueType::kVarChar)});
  ASSERT_SUCCESS(db_->CreateTable(ctx, text_sc).GetStatus());
  ASSERT_SUCCESS(db_->CreateIndex(
      ctx, "docs", IndexSchema("idx_body", {1}, {}, IndexMode::kSearchBigram)));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, text_tbl, ctx.GetTable("docs"));
  auto rare_bd = std::make_shared<BigramDfStats>();
  rare_bd->doc_count = 10000;
  rare_bd->total_gram_docs = 10000;
  rare_bd->top = {BigramDfEntry{.gram = "ab", .df = 1}};
  auto hot_bd = std::make_shared<BigramDfStats>();
  hot_bd->doc_count = 10000;
  hot_bd->total_gram_docs = 100000;
  hot_bd->top = {BigramDfEntry{.gram = "ab", .df = 9000}};
  ColumnStats rare_cs =
      ColumnStats::FromRawParts(ValueType::kVarChar, 10000, 0, 10000, {}, {},
                                {}, {}, 0.0, 0.0, 0.0, 64.0, 0, false, true);
  rare_cs.SetBigramDf(rare_bd);
  ColumnStats hot_cs =
      ColumnStats::FromRawParts(ValueType::kVarChar, 10000, 0, 10000, {}, {},
                                {}, {}, 0.0, 0.0, 0.0, 64.0, 0, false, true);
  hot_cs.SetBigramDf(hot_bd);
  const ColumnStats id_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10000, {}, {}, {},
                                {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  TableStatistics rare_st(text_sc);
  rare_st.Assign(10000, {id_cs, rare_cs}, 0, true);
  TableStatistics hot_st(text_sc);
  hot_st.Assign(10000, {id_cs, hot_cs}, 0, true);
  Memo memo;
  const GroupId gd = memo.Build({"docs"});
  const Expression like_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("docs", "body")), BinaryOperation::kLike,
      ConstantValueExp(Value(std::string("%ab%"))));
  memo.MergeScanFilter(gd, like_pred);
  RuleContext rctx;
  rctx.tables["docs"] = text_tbl;
  rctx.scan_projections["docs"] = {NamedExpression(ColumnName("docs", "id"))};

  rctx.statistics["docs"] = std::make_shared<TableStatistics>(rare_st);
  const auto rare_alts =
      FindRule("scan").Apply(memo, gd, memo.Get(gd).expressions.front(), {},
                             PhysicalProperties{}, rctx);
  rctx.statistics["docs"] = std::make_shared<TableStatistics>(hot_st);
  const auto hot_alts =
      FindRule("scan").Apply(memo, gd, memo.Get(gd).expressions.front(), {},
                             PhysicalProperties{}, rctx);

  const auto unwrap_fs =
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
  ASSERT_EQ(rare_alts.size(), 1U);
  ASSERT_EQ(hot_alts.size(), 1U);
  const FullScanPlan* rare_fs = unwrap_fs(rare_alts);
  const FullScanPlan* hot_fs = unwrap_fs(hot_alts);
  ASSERT_NE(rare_fs, nullptr);
  ASSERT_NE(hot_fs, nullptr);
  EXPECT_TRUE(rare_fs->SearchIndex().has_value());
  EXPECT_FALSE(hot_fs->SearchIndex().has_value());

  // 2. IndexStats::BloatRatio scales unfiltered index scan cost.
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl, ctx.GetTable("fact"));
  const Index& fidx = fact_tbl->GetIndex(0);
  const ColumnStats fact_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 200, {}, {}, {}, {},
                                0.0, 0.0, 0.0, 8.0, 0, false, true);
  TableStatistics base_fact_st(fact_tbl->GetSchema());
  base_fact_st.Assign(200, {fact_cs, fact_cs}, 0, true);
  IndexStats clean_is;
  clean_is.index_name = fidx.sc_.name_;
  clean_is.root_pid = static_cast<uint64_t>(fidx.Root());
  clean_is.entry_count = 200;
  clean_is.live_entries = 200;
  TableStatistics clean_st = base_fact_st;
  clean_st.SetIndexStats({clean_is});
  IndexStats bloated_is = clean_is;
  bloated_is.entry_count = 800;
  TableStatistics bloated_st = base_fact_st;
  bloated_st.SetIndexStats({bloated_is});
  Memo fmemo;
  const GroupId fg = fmemo.Build({"fact"});
  RuleContext fctx;
  fctx.tables["fact"] = fact_tbl;
  fctx.scan_projections["fact"] = {NamedExpression(ColumnName("fact", "k")),
                                   NamedExpression(ColumnName("fact", "v"))};

  fctx.statistics["fact"] = std::make_shared<TableStatistics>(clean_st);
  const auto clean_alts = IndexScanAlts(
      FindRule("scan").Apply(fmemo, fg, fmemo.Get(fg).expressions.front(), {},
                             PhysicalProperties{}, fctx));
  fctx.statistics["fact"] = std::make_shared<TableStatistics>(bloated_st);
  const auto bloated_alts = IndexScanAlts(
      FindRule("scan").Apply(fmemo, fg, fmemo.Get(fg).expressions.front(), {},
                             PhysicalProperties{}, fctx));

  ASSERT_FALSE(clean_alts.empty());
  ASSERT_FALSE(bloated_alts.empty());
  EXPECT_GT(bloated_alts[0].local_cost, clean_alts[0].local_cost * 3.0);

  // 2b. IndexStats::prefix_ndv prevents independence collapse on disjunctive
  // composite equality prefixes.
  const Schema pair_sc("pair_t", {Column("id", ValueType::kInt64),
                                  Column("a", ValueType::kInt64),
                                  Column("b", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(ctx, pair_sc).GetStatus());
  ASSERT_SUCCESS(
      db_->CreateIndex(ctx, "pair_t", IndexSchema("idx_ab", {1, 2})));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pair_tbl,
                        ctx.GetTable("pair_t"));
  const ColumnStats p_id_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10000, {}, {}, {},
                                {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  const ColumnStats p_ab_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 100, {}, {}, {},
                                {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  TableStatistics indep_st(pair_sc);
  indep_st.Assign(10000, {p_id_cs, p_ab_cs, p_ab_cs}, 0, true);
  TableStatistics corr_st = indep_st;
  IndexStats corr_is;
  corr_is.index_name = "idx_ab";
  corr_is.root_pid = static_cast<uint64_t>(pair_tbl->GetIndex(0).Root());
  corr_is.prefix_ndv = {100, 100};
  corr_st.SetIndexStats({corr_is});
  Memo pmemo;
  const GroupId pg = pmemo.Build({"pair_t"});
  const auto eq_col = [](const char* col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName("pair_t", col)),
                               BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };
  pmemo.MergeScanFilter(
      pg, BinaryExpressionExp(
              BinaryExpressionExp(eq_col("a", 1), BinaryOperation::kAnd,
                                  eq_col("b", 1)),
              BinaryOperation::kOr,
              BinaryExpressionExp(eq_col("a", 2), BinaryOperation::kAnd,
                                  eq_col("b", 2))));
  RuleContext pctx;
  pctx.tables["pair_t"] = pair_tbl;
  pctx.scan_projections["pair_t"] = {
      NamedExpression(ColumnName("pair_t", "id"))};

  pctx.statistics["pair_t"] = std::make_shared<TableStatistics>(indep_st);
  const auto indep_alts = IndexScanAlts(
      FindRule("scan").Apply(pmemo, pg, pmemo.Get(pg).expressions.front(), {},
                             PhysicalProperties{}, pctx));
  pctx.statistics["pair_t"] = std::make_shared<TableStatistics>(corr_st);
  const auto corr_alts = IndexScanAlts(
      FindRule("scan").Apply(pmemo, pg, pmemo.Get(pg).expressions.front(), {},
                             PhysicalProperties{}, pctx));

  const auto min_cost = [](const std::vector<PlanAlternative>& alts) {
    double best = std::numeric_limits<double>::infinity();
    for (const auto& alt : alts) {
      best = std::min(best, alt.local_cost);
    }
    return best;
  };
  ASSERT_FALSE(indep_alts.empty());
  ASSERT_FALSE(corr_alts.empty());
  EXPECT_GT(min_cost(corr_alts), min_cost(indep_alts) * 10.0);

  // 3. UnnestPlan consumes ArrayColumnStats when RowSampleData is absent.
  const Schema asc("arr_t", {Column("tags", ValueType::kArray)});
  ColumnStats arr_cs =
      ColumnStats::FromRawParts(ValueType::kArray, 80, 20, 1, {}, {}, {}, {},
                                0.0, 0.0, 0.0, 16.0, 0, false, true);
  ArrayColumnStats acs;
  acs.empty_count = 40;
  acs.avg_len = 3.0;  // 240 total elems across 80 non-null => 6.0 per non-empty
  arr_cs.SetCompositeStats(std::make_shared<CompositeColumnStats>(
      CompositeColumnStats{.data = std::move(acs)}));
  TableStatistics ast(asc);
  ast.Assign(100, {arr_cs}, 0, true);
  Table arr_tbl(asc, 11);
  const Plan scan_arr = std::make_shared<FullScanPlan>(arr_tbl, ast);
  const Schema out_arr("tag", {Column("tags", ValueType::kArray),
                               Column("tag", ValueType::kInt64)});
  const UnnestPlan unnest(scan_arr, ColumnValueExp(ColumnName("arr_t", "tags")),
                          "tag", "", out_arr, false);
  EXPECT_EQ(unnest.EmitRowCount(), 240U);
}

TEST_F(ImplementationRulesTest,
       TwoPhaseDistinctAggregateAlternativesAndEndToEndParity) {
  auto drain = [](const Plan& plan, TransactionContext& tx) {
    auto exec_or = PipelineLowering::LowerToExecutor(plan, tx);
    EXPECT_TRUE(exec_or.HasValue()) << ToString(exec_or.GetStatus());
    std::vector<Row> out;
    if (!exec_or.HasValue()) {
      return out;
    }
    Executor exec = exec_or.MoveValue();
    DataChunk chunk;
    while (exec->NextBatch(&chunk, 128)) {
      for (size_t i = 0; i < chunk.Size(); ++i) {
        out.push_back(chunk.RowAt(i));
      }
    }
    return out;
  };
  auto is_two_phase = [](const Plan& p) {
    const auto* agg = dynamic_cast<const AggregationPlan*>(p.get());
    return agg != nullptr &&
           dynamic_cast<const DistinctPlan*>(agg->Child().get()) != nullptr;
  };

  TransactionContext setup = db_->BeginContext();
  Column s_ci("s", ValueType::kVarChar);
  s_ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sc(
      "cd_t", {Column("g", ValueType::kInt64), Column("x", ValueType::kInt64),
               Column("d", ValueType::kDouble), std::move(s_ci)});
  ASSERT_SUCCESS(db_->CreateTable(setup, sc).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, setup.GetTable("cd_t"));
  const std::vector<Row> input_rows = {
      Row({Value(int64_t{1}), Value(int64_t{10}), Value(0.0), Value("a")}),
      Row({Value(int64_t{1}), Value(int64_t{10}), Value(-0.0), Value("A")}),
      Row({Value(int64_t{1}), Value(int64_t{20}),
           Value(std::numeric_limits<double>::quiet_NaN()), Value("b")}),
      Row({Value(int64_t{1}), Value(),
           Value(std::numeric_limits<double>::quiet_NaN()), Value()}),
      Row({Value(int64_t{2}), Value(), Value(), Value()}),
      Row({Value(int64_t{2}), Value(), Value(), Value()}),
      Row({Value(), Value(int64_t{30}), Value(1.5), Value("c")}),
      Row({Value(), Value(int64_t{30}), Value(1.5), Value("c")}),
  };
  for (const Row& r : input_rows) {
    ASSERT_SUCCESS(tbl->Insert(setup.txn_, r).GetStatus());
  }
  ASSERT_SUCCESS(db_->RefreshStatistics(setup, "cd_t"));
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext tx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                        tx.GetStats("cd_t"));
  Memo memo;
  const GroupId g0 = memo.Build({"cd_t"});
  RuleContext rctx;
  rctx.transaction = &tx;
  rctx.tables["cd_t"] = tbl;
  rctx.statistics["cd_t"] = st;
  const Plan scan = std::make_shared<FullScanPlan>(*tbl, *st);
  BestPlan child_bp;
  child_bp.plan = scan;
  child_bp.estimated_rows = 10000.0;

  // 1. Grouped COUNT/SUM/AVG(DISTINCT x) emits both single-phase and two-phase
  //    with identical schemas and identical execution rows (including NULL-only
  //    group g=2 and NULL group key g=NULL).
  const LogicalExpression grouped_le{
      .operation = LogicalOperator::kAggregation,
      .children = {g0},
      .target_list = {NamedExpression("cnt", AggregateExpressionExp(
                                                 AggregationType::kCount,
                                                 ColumnValueExp("cd_t.x"),
                                                 /*distinct=*/true)),
                      NamedExpression("tot", AggregateExpressionExp(
                                                 AggregationType::kSum,
                                                 ColumnValueExp("cd_t.x"),
                                                 /*distinct=*/true)),
                      NamedExpression("avgv", AggregateExpressionExp(
                                                  AggregationType::kAvg,
                                                  ColumnValueExp("cd_t.x"),
                                                  /*distinct=*/true))},
      .grouping_sets = {ColumnValueExp("cd_t.g")}};
  const auto grouped_alts =
      FindRule("aggregation")
          .Apply(memo, g0, grouped_le, {child_bp}, PhysicalProperties{}, rctx);

  const PlanAlternative* sp = nullptr;
  const PlanAlternative* tp = nullptr;
  for (const auto& alt : grouped_alts) {
    if (is_two_phase(alt.plan)) {
      tp = &alt;
    } else if (dynamic_cast<const HashAggregatePlan*>(alt.plan.get()) !=
               nullptr) {
      sp = &alt;
    }
  }
  ASSERT_NE(sp, nullptr);
  ASSERT_NE(tp, nullptr);
  EXPECT_LT(tp->local_cost, sp->local_cost);
  EXPECT_EQ(tp->plan->GetSchema().ColumnCount(),
            sp->plan->GetSchema().ColumnCount());
  for (size_t i = 0; i < sp->plan->GetSchema().ColumnCount(); ++i) {
    EXPECT_EQ(tp->plan->GetSchema().GetColumn(i).Name(),
              sp->plan->GetSchema().GetColumn(i).Name());
    EXPECT_EQ(tp->plan->GetSchema().GetColumn(i).Type(),
              sp->plan->GetSchema().GetColumn(i).Type());
  }
  auto sort_rows = [](std::vector<Row> rows) {
    std::ranges::sort(rows, [](const Row& a, const Row& b) {
      return a.ToString() < b.ToString();
    });
    return rows;
  };
  const auto sp_rows = sort_rows(drain(sp->plan, tx));
  const auto tp_rows = sort_rows(drain(tp->plan, tx));
  ASSERT_EQ(tp_rows.size(), 3U);
  EXPECT_EQ(tp_rows, sp_rows);

  // 2. Global COUNT(DISTINCT d) (with -0.0/+0.0/NaN/NULL) emits two-phase
  //    StreamAggregatePlan(DistinctPlan) matching single-phase exactly.
  const LogicalExpression global_le{
      .operation = LogicalOperator::kAggregation,
      .children = {g0},
      .target_list = {
          NamedExpression("cd", AggregateExpressionExp(AggregationType::kCount,
                                                       ColumnValueExp("cd_t.d"),
                                                       /*distinct=*/true))}};
  const auto global_alts =
      FindRule("aggregation")
          .Apply(memo, g0, global_le, {child_bp}, PhysicalProperties{}, rctx);
  const PlanAlternative* g_sp = nullptr;
  const PlanAlternative* g_tp = nullptr;
  for (const auto& alt : global_alts) {
    if (is_two_phase(alt.plan)) {
      g_tp = &alt;
    } else if (dynamic_cast<const HashAggregatePlan*>(alt.plan.get()) !=
               nullptr) {
      g_sp = &alt;
    }
  }
  ASSERT_NE(g_sp, nullptr);
  ASSERT_NE(g_tp, nullptr);
  EXPECT_NE(dynamic_cast<const StreamAggregatePlan*>(g_tp->plan.get()),
            nullptr);
  EXPECT_EQ(drain(g_tp->plan, tx), drain(g_sp->plan, tx));

  // 2b. Empty table: global COUNT(DISTINCT x) must still emit 1 row {0}.
  const Plan empty_scan = std::make_shared<EmptyPlan>(scan);
  BestPlan empty_bp;
  empty_bp.plan = empty_scan;
  empty_bp.estimated_rows = 1000.0;
  const auto empty_alts =
      FindRule("aggregation")
          .Apply(memo, g0, global_le, {empty_bp}, PhysicalProperties{}, rctx);
  const PlanAlternative* emp_tp = nullptr;
  for (const auto& alt : empty_alts) {
    if (is_two_phase(alt.plan)) {
      emp_tp = &alt;
      break;
    }
  }
  ASSERT_NE(emp_tp, nullptr);
  const auto emp_rows = drain(emp_tp->plan, tx);
  ASSERT_EQ(emp_rows.size(), 1U);
  EXPECT_EQ(emp_rows[0][0], Value(int64_t{0}));

  // 3. Negative guards: und:ci column and mixed COUNT(*) + COUNT(DISTINCT x)
  //    must NOT emit two-phase alternatives.
  const LogicalExpression ci_le{
      .operation = LogicalOperator::kAggregation,
      .children = {g0},
      .target_list = {
          NamedExpression("cs", AggregateExpressionExp(AggregationType::kCount,
                                                       ColumnValueExp("cd_t.s"),
                                                       /*distinct=*/true))}};
  const auto ci_alts =
      FindRule("aggregation")
          .Apply(memo, g0, ci_le, {child_bp}, PhysicalProperties{}, rctx);
  EXPECT_TRUE(std::ranges::none_of(
      ci_alts, [&](const PlanAlternative& a) { return is_two_phase(a.plan); }));

  const LogicalExpression mixed_le{
      .operation = LogicalOperator::kAggregation,
      .children = {g0},
      .target_list = {
          NamedExpression("cstar", AggregateExpressionExp(
                                       AggregationType::kCount, nullptr)),
          NamedExpression("cx", AggregateExpressionExp(AggregationType::kCount,
                                                       ColumnValueExp("cd_t.x"),
                                                       /*distinct=*/true))}};
  const auto mixed_alts =
      FindRule("aggregation")
          .Apply(memo, g0, mixed_le, {child_bp}, PhysicalProperties{}, rctx);
  EXPECT_TRUE(std::ranges::none_of(mixed_alts, [&](const PlanAlternative& a) {
    return is_two_phase(a.plan);
  }));

  const LogicalExpression expr_ci_key_le{
      .operation = LogicalOperator::kAggregation,
      .children = {g0},
      .target_list = {
          NamedExpression("cx", AggregateExpressionExp(AggregationType::kCount,
                                                       ColumnValueExp("cd_t.x"),
                                                       /*distinct=*/true))},
      .grouping_sets = {FunctionCallExp(
          "coalesce",
          {ColumnValueExp("cd_t.s"), ConstantValueExp(Value("x"))})}};
  const auto expr_ci_alts = FindRule("aggregation")
                                .Apply(memo, g0, expr_ci_key_le, {child_bp},
                                       PhysicalProperties{}, rctx);
  EXPECT_TRUE(std::ranges::none_of(expr_ci_alts, [&](const PlanAlternative& a) {
    return is_two_phase(a.plan);
  }));

  // 4. Tiny and fractional inputs stay single-phase with finite costs.
  for (const double tiny_rows : {3.0, 0.5}) {
    BestPlan tiny_bp;
    tiny_bp.plan = scan;
    tiny_bp.estimated_rows = tiny_rows;
    const auto tiny_alts =
        FindRule("aggregation")
            .Apply(memo, g0, global_le, {tiny_bp}, PhysicalProperties{}, rctx);
    const PlanAlternative* tiny_sp = nullptr;
    const PlanAlternative* tiny_tp = nullptr;
    for (const auto& alt : tiny_alts) {
      if (is_two_phase(alt.plan)) {
        tiny_tp = &alt;
      } else if (dynamic_cast<const StreamAggregatePlan*>(alt.plan.get()) !=
                 nullptr) {
        tiny_sp = &alt;
      }
    }
    ASSERT_NE(tiny_sp, nullptr);
    ASSERT_NE(tiny_tp, nullptr);
    EXPECT_TRUE(std::isfinite(tiny_tp->local_cost));
    EXPECT_LT(tiny_sp->local_cost, tiny_tp->local_cost);
  }

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       InnerJoinWithResidualReusesGroupRowsAndKeepsStatsLazy) {
  class CountingLeaf final : public PlanBase {
   public:
    CountingLeaf(std::string rel, size_t rows)
        : schema_(rel, {Column("k", ValueType::kInt64),
                        Column("v", ValueType::kInt64)}),
          stats_(schema_),
          rows_(rows) {
      stats_.Assign(rows,
                    {ColumnStats::FromRawParts(
                         ValueType::kInt64, rows, 0, rows / 2, {}, {}, {}, {},
                         1.0, 10.0, 4.0, 8.0, 0, true, true, false),
                     ColumnStats::FromRawParts(
                         ValueType::kInt64, rows, 0, rows / 2, {}, {}, {}, {},
                         1.0, 10.0, 4.0, 8.0, 0, true, true, false)},
                    /*layout_generation=*/1, /*is_measured=*/true);
    }
    [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
    [[nodiscard]] const TableStatistics& GetStats() const override {
      ++calls_;
      return stats_;
    }
    [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
    [[nodiscard]] size_t AccessRowCount() const override { return rows_; }
    [[nodiscard]] size_t EmitRowCount() const override { return rows_; }
    void Dump(std::ostream& out, int) const override {
      out << "CountingLeaf\n";
    }
    [[nodiscard]] std::string ToString() const override {
      return "CountingLeaf";
    }
    [[nodiscard]] size_t calls() const { return calls_; }

   private:
    Schema schema_;
    TableStatistics stats_;
    size_t rows_{0};
    mutable size_t calls_{0};
  };

  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  auto left = std::make_shared<CountingLeaf>("l", 100);
  auto right = std::make_shared<CountingLeaf>("r", 80);
  const std::vector<BestPlan> children{
      BestPlan{.plan = left, .estimated_rows = 100.0},
      BestPlan{.plan = right, .estimated_rows = 80.0}};
  RuleContext ctx;
  ctx.group_rows = 42.0;

  LogicalExpression nl_le = memo.Get(root).expressions.front();
  nl_le.operation = LogicalOperator::kJoin;
  nl_le.join_type = 0;
  nl_le.predicate = MakeEq("l", "v", "r", "v", BinaryOperation::kLessThan);
  const auto nl_alts =
      FindRule("nested_loop_join")
          .Apply(memo, root, nl_le, children, PhysicalProperties{}, ctx);

  ASSERT_EQ(nl_alts.size(), 1U);
  EXPECT_DOUBLE_EQ(nl_alts[0].estimated_rows, 42.0);
  EXPECT_EQ(left->calls(), 0U);
  EXPECT_EQ(right->calls(), 0U);

  auto mj_left = std::make_shared<CountingLeaf>("l", 100);
  auto mj_right = std::make_shared<CountingLeaf>("r", 80);
  const std::vector<BestPlan> mj_children{
      BestPlan{.plan = mj_left, .estimated_rows = 100.0},
      BestPlan{.plan = mj_right, .estimated_rows = 80.0}};
  LogicalExpression eq_le = nl_le;
  eq_le.predicate = BinaryExpressionExp(
      MakeEq("l", "k", "r", "k"), BinaryOperation::kAnd,
      MakeEq("l", "v", "r", "v", BinaryOperation::kLessThan));
  const auto mj_alts =
      FindRule("merge_join")
          .Apply(memo, root, eq_le, mj_children, PhysicalProperties{}, ctx);

  ASSERT_EQ(mj_alts.size(), 1U);
  EXPECT_DOUBLE_EQ(mj_alts[0].estimated_rows, 42.0);
  const size_t calls_before = mj_left->calls();
  EXPECT_GT(mj_alts[0].plan->GetStats().Rows(), 0U);
  EXPECT_GT(mj_left->calls(), calls_before);

  const auto hj_alts =
      FindRule("hash_join")
          .Apply(memo, root, eq_le, mj_children, PhysicalProperties{}, ctx);

  ASSERT_GE(hj_alts.size(), 1U);
  EXPECT_DOUBLE_EQ(hj_alts[0].estimated_rows, 42.0);
}

TEST_F(ImplementationRulesTest,
       UnboundedIndexScanAndSemiReductionScaleWithRowWidth) {
  std::vector<Column> wide_cols{Column("k", ValueType::kInt64),
                                Column("v", ValueType::kInt64)};
  for (int i = 0; i < 16; ++i) {
    wide_cols.emplace_back("s" + std::to_string(i), ValueType::kVarChar);
  }
  {
    TransactionContext w = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, small,
        db_->CreateTable(w,
                         Schema("sr_small", {Column("k", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(Table, wide,
                          db_->CreateTable(w, Schema("sr_wide", wide_cols)));
    for (int64_t i = 0; i < 200; ++i) {
      std::vector<Value> vals{Value(i), Value(i)};
      for (int c = 0; c < 16; ++c) {
        vals.emplace_back(std::string(40, static_cast<char>('a' + c)));
      }
      ASSERT_SUCCESS(wide.Insert(w.txn_, Row(vals)).GetStatus());
    }
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(
          small.Insert(w.txn_, Row({Value(i), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateIndex(
        w, "sr_wide",
        IndexSchema("idx_sr_wide_k", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(db_->RefreshStatistics(w, "sr_small"));
    ASSERT_SUCCESS(db_->RefreshStatistics(w, "sr_wide"));
    ASSERT_SUCCESS(w.PreCommit());
  }
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, small_t,
                        ctx.GetTable("sr_small"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, wide_t,
                        ctx.GetTable("sr_wide"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, small_st,
                        ctx.GetStats("sr_small"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, wide_st,
                        ctx.GetStats("sr_wide"));
  Memo memo;
  (void)memo.Build({"sr_small", "sr_wide"});
  const GroupId gw = memo.EnsureGroup({"sr_wide"});
  const LogicalExpression scan_le{.operation = LogicalOperator::kScan,
                                  .table = "sr_wide"};
  RuleContext rctx;
  rctx.transaction = &ctx;
  rctx.tables = {{"sr_small", small_t}, {"sr_wide", wide_t}};
  rctx.statistics = {{"sr_small", small_st}, {"sr_wide", wide_st}};

  const auto scan_alts =
      FindRule("scan").Apply(memo, gw, scan_le, {}, PhysicalProperties{}, rctx);
  const PlanAlternative* fs_alt = nullptr;
  const PlanAlternative* is_alt = nullptr;
  for (const auto& alt : scan_alts) {
    if (LeafScanKind(alt.plan.get()) == PlanKind::kFullScan) {
      fs_alt = &alt;
    } else if (LeafScanKind(alt.plan.get()) == PlanKind::kIndexScan) {
      is_alt = &alt;
    }
  }

  ASSERT_NE(fs_alt, nullptr);
  ASSERT_NE(is_alt, nullptr);
  EXPECT_GT(is_alt->local_cost,
            200.0 * cost_model::kDefaultWeights.random_heap_fetch);
  EXPECT_LT(fs_alt->local_cost, is_alt->local_cost);

  const GroupId gs = memo.EnsureGroup({"sr_small"});
  const GroupId gj = memo.EnsureDerivedGroup({"sr_small", "sr_wide"}, "sj");
  const LogicalExpression semi_le{
      .operation = LogicalOperator::kSemiJoin,
      .children = {gs, gw},
      .predicate = BinaryExpressionExp(MakeEq("sr_small", "k", "sr_wide", "k"),
                                       BinaryOperation::kAnd,
                                       MakeEq("sr_small", "v", "sr_wide", "v",
                                              BinaryOperation::kNotEquals))};
  const Plan ps = std::make_shared<FullScanPlan>(*small_t, *small_st);
  const Plan pw = std::make_shared<FullScanPlan>(*wide_t, *wide_st);
  const auto find_sr = [](const std::vector<PlanAlternative>& alts) {
    for (const auto& alt : alts) {
      if (const auto* pp = dynamic_cast<const ProductPlan*>(alt.plan.get());
          pp != nullptr && !pp->BuildLeft()) {
        return alt.local_cost;
      }
    }
    return std::numeric_limits<double>::infinity();
  };

  ASSERT_TRUE(SemiReductionProfitable(ps, {ColumnName("sr_small", "k")}, pw,
                                      {ColumnName("sr_wide", "k")}));

  const double tiny_left_cost = find_sr(
      FindRule("hash_join")
          .Apply(memo, gj, semi_le,
                 {BestPlan{.plan = ps, .estimated_rows = 10.0, .group = gs},
                  BestPlan{.plan = pw, .estimated_rows = 200.0, .group = gw}},
                 PhysicalProperties{}, rctx));
  const auto full_st = small_st->ScaleCardinality(200);
  const Plan pf = std::make_shared<FullScanPlan>(*small_t, full_st);
  const double full_left_cost = find_sr(
      FindRule("hash_join")
          .Apply(memo, gj, semi_le,
                 {BestPlan{.plan = pf, .estimated_rows = 200.0, .group = gs},
                  BestPlan{.plan = pw, .estimated_rows = 200.0, .group = gw}},
                 PhysicalProperties{}, rctx));

  EXPECT_TRUE(std::isfinite(tiny_left_cost));
  EXPECT_LT(tiny_left_cost * 3.0, full_left_cost);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest,
       ConditionalLpResidualFailsClosedOnRangeOrTruncatedBucket) {
  const std::string path = "cond_lp_fc_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("a", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("b", {Column("k", ValueType::kInt64),
                                          Column("cat", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(ctx, "a"));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(ctx, "b"));
    for (int64_t i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(ta.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
      ASSERT_SUCCESS(
          tb.Insert(ctx.txn_, Row({Value(i), Value(i % 5)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "a"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "b"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, ctx.GetTable("a"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ctx.GetTable("b"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sa,
                        ctx.GetStats("a"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sb,
                        ctx.GetStats("b"));
  auto check_case = [&](uint8_t extra_kind, uint8_t extra_flags,
                        double expect_min_ub) {
    TableStatistics mod_b = *sb;
    ConditionalLpNorms lp;
    lp.cond_col = 1;
    lp.buckets = {
        ConditionalLpBucket{
            .cond_kind = extra_kind,
            .bucket_flags = extra_flags,
            .exact_flags = 0x03U,
            .val_lo = Value(int64_t{1}),
            .val_hi = extra_kind == 1 ? Value(int64_t{2}) : Value{},
            .l1 = 50.0,
            .l2 = 10.0,
            .l4 = 5.0,
            .linf = 2.0},
        ConditionalLpBucket{.cond_kind = 2,
                            .bucket_flags = 0,
                            .exact_flags = 0x03U,
                            .val_lo = {},
                            .val_hi = {},
                            .l1 = 0.0,
                            .l2 = 0.0,
                            .l4 = 0.0,
                            .linf = 0.0},
    };
    std::vector<ExtendedStatEntry> exts{
        ExtendedStatEntry{.user_declared = false,
                          .is_sampled = false,
                          .stat_name = {},
                          .cols = {0},
                          .payload = std::move(lp)}};
    mod_b.SetExtendedStats(std::move(exts));
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp("a.k"), BinaryOperation::kEquals, ColumnValueExp("b.k"));
    const Expression filt =
        BinaryExpressionExp(ColumnValueExp("b.cat"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{2})));
    cascades::Memo memo;
    ASSERT_SUCCESS(memo.TryBuild({"a", "b"}, {{eq, {"a", "b"}}, {filt, {"b"}}})
                       .GetStatus());
    cascades::RuleContext rctx;
    rctx.tables = {{"a", ta}, {"b", tb}};
    rctx.statistics = {{"a", sa},
                       {"b", std::make_shared<TableStatistics>(mod_b)}};
    const auto snap = BuildLpBoundSnapshot(memo, {"a", "b"}, {eq}, rctx);
    ASSERT_TRUE(snap.has_value());
    const auto ub = EvalLpBoundSnapshotSubset(*snap, memo.RelBits({"a", "b"}));
    ASSERT_TRUE(ub.has_value());
    EXPECT_GE(*ub, expect_min_ub);
  };
  // Range bucket (cond_kind=1) and truncated eq bucket (bucket_flags=0x04)
  // must suppress the residual=0 fallback (fail closed to base bound ~100).
  check_case(/*extra_kind=*/1, /*extra_flags=*/0, /*expect_min_ub=*/99.0);
  check_case(/*extra_kind=*/0, /*extra_flags=*/0x04U, /*expect_min_ub=*/99.0);
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest,
       BuildLpBoundSnapshotRelaxesWithMinkowskiDeltaAndFailsClosed) {
  const std::string path = "lp_snap_delta_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema sc_a("a", {Column("k", ValueType::kInt64)});
  const Schema sc_b("b", {Column("k", ValueType::kInt64)});
  RowPosition pos_update;
  RowPosition pos_delete;
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->CreateTable(ctx, sc_a));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->CreateTable(ctx, sc_b));
    for (int64_t i = 0; i < 100; ++i) {
      // Skewed key k = 0 appears 20 times on both sides; keys 1..80 once each.
      const int64_t k = (i < 20) ? 0 : (i - 19);
      ASSIGN_OR_ASSERT_FAIL(RowPosition, pa,
                            ta.Insert(ctx.txn_, Row({Value(k)})));
      ASSERT_SUCCESS(tb.Insert(ctx.txn_, Row({Value(k)})).GetStatus());
      if (i == 20) pos_update = pa;
      if (i == 21) pos_delete = pa;
    }
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "a"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "b"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  const auto eval_snap = [&](TransactionContext& ctx,
                             std::shared_ptr<TableStatistics> override_sa =
                                 nullptr) {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, ctx.GetTable("a"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ctx.GetTable("b"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sa,
                          ctx.GetStats("a"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sb,
                          ctx.GetStats("b"));
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp("a.k"), BinaryOperation::kEquals, ColumnValueExp("b.k"));
    cascades::Memo memo;
    EXPECT_SUCCESS(memo.TryBuild({"a", "b"}, {{eq, {"a", "b"}}}).GetStatus());
    cascades::RuleContext rctx;
    rctx.tables = {{"a", ta}, {"b", tb}};
    rctx.statistics = {{"a", override_sa ? override_sa : sa}, {"b", sb}};
    const auto snap = BuildLpBoundSnapshot(memo, {"a", "b"}, {eq}, rctx);
    EXPECT_TRUE(snap.has_value());
    std::pair<std::optional<double>, std::optional<double>> out;
    if (snap.has_value() && !snap->rels.empty() && snap->rels[0].valid) {
      out.first = snap->rels[0].base_rows;
    }
    if (snap.has_value()) {
      out.second = EvalLpBoundSnapshotSubset(*snap, memo.RelBits({"a", "b"}));
    }
    return out;
  };

  // Fresh snapshot: actual = 20*20 + 80*1 = 480; cross = 10,000.
  double fresh_ub = 0.0;
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    const auto [base_a, ub] = eval_snap(ro);
    ASSERT_TRUE(base_a.has_value());
    ASSERT_TRUE(ub.has_value());
    EXPECT_DOUBLE_EQ(*base_a, 100.0);
    EXPECT_GE(*ub, 480.0);
    EXPECT_LT(*ub, 10000.0);
    fresh_ub = *ub;
    ASSERT_SUCCESS(ro.PreCommit());
  }

  // Apply UPDATE (to heavy key k = 0), DELETE, and 3 INSERTs (all on k = 0)
  // without re-ANALYZE. Actual join size becomes (20 + 1 + 3)*20 + 78*1 = 558.
  {
    TransactionContext dml = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, dml.GetTable("a"));
    ASSERT_SUCCESS(
        ta->Update(dml.txn_, pos_update, Row({Value(int64_t{0})})).GetStatus());
    ASSERT_SUCCESS(ta->Delete(dml.txn_, pos_delete));
    for (int i = 0; i < 3; ++i) {
      ASSERT_SUCCESS(
          ta->Insert(dml.txn_, Row({Value(int64_t{0})})).GetStatus());
    }
    ASSERT_SUCCESS(dml.PreCommit());
  }
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    const auto [base_a, ub] = eval_snap(ro);
    ASSERT_TRUE(base_a.has_value());
    ASSERT_TRUE(ub.has_value());
    EXPECT_GT(*base_a, 100.0);
    EXPECT_GE(*ub, 558.0);
    EXPECT_GT(*ub, fresh_ub);
    EXPECT_LT(*ub, 10000.0);

    // Unanchored LayoutGeneration must fail closed (no valid rel / no bound).
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sa,
                          ro.GetStats("a"));
    TableStatistics unanchored = *sa;
    unanchored.Assign(sa->Rows(), {sa->Column(0)}, 999999ULL,
                      /*is_measured=*/true);
    const auto [bad_base, bad_ub] =
        eval_snap(ro, std::make_shared<TableStatistics>(unanchored));
    EXPECT_FALSE(bad_base.has_value());
    EXPECT_FALSE(bad_ub.has_value());
    ASSERT_SUCCESS(ro.PreCommit());
  }
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest, FreeJoinLpCacheAndCyclicityMemo) {
  auto make_snap = [](bool cyclic) {
    LpBoundSnapshot snap;
    for (uint8_t i = 0; i < 3; ++i) {
      LpBoundRelSnap r;
      r.rel_bit = i;
      r.base_rows = 100.0;
      r.valid = true;
      r.cols.push_back(
          {.slot = 0, .l1 = 100.0, .linf = 10.0, .linf_exact_upper = true});
      r.cols.push_back(
          {.slot = 1, .l1 = 100.0, .linf = 10.0, .linf_exact_upper = true});
      snap.rels.push_back(std::move(r));
    }
    snap.eqs.push_back({.r1 = 0, .c1 = 1, .r2 = 1, .c2 = 0});
    snap.eqs.push_back({.r1 = 1, .c1 = 1, .r2 = 2, .c2 = 0});
    if (cyclic) {
      snap.eqs.push_back({.r1 = 2, .c1 = 1, .r2 = 0, .c2 = 0});
    }
    return std::make_shared<LpBoundSnapshot>(std::move(snap));
  };
  plan_ir::RelBitSet all3;
  all3.Set(0);
  all3.Set(1);
  all3.Set(2);

  auto acyclic_cache = std::make_shared<JoinCeCache>();
  acyclic_cache->primed = true;
  acyclic_cache->lp_snap = make_snap(/*cyclic=*/false);
  EXPECT_FALSE(EvalCachedLpSnapshotMayBeCyclic(acyclic_cache, all3));
  EXPECT_EQ(acyclic_cache->lp_cyclic_cache.size(), 1U);
  EXPECT_TRUE(acyclic_cache->lp_cache.empty());

  auto cyclic_cache = std::make_shared<JoinCeCache>();
  cyclic_cache->primed = true;
  cyclic_cache->lp_snap = make_snap(/*cyclic=*/true);
  EXPECT_TRUE(EvalCachedLpSnapshotMayBeCyclic(cyclic_cache, all3));
  const auto ub1 = EvalCachedLpBoundSubset(cyclic_cache, all3);
  const auto ub2 = EvalCachedLpBoundSubset(cyclic_cache, all3);
  ASSERT_TRUE(ub1.has_value());
  ASSERT_TRUE(ub2.has_value());
  EXPECT_DOUBLE_EQ(*ub1, *ub2);
  EXPECT_EQ(cyclic_cache->lp_cache.size(), 1U);
}

TEST_F(ImplementationRulesTest, JoinCeCs2IbjsFactorJoinPrecedenceAndCache) {
  const std::string path = "join_ce_4c2b_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    // 1. CS2 indexed pair: r(k, cat) has cat=1 -> k in 100..119 (20 rows),
    //    cat=2 -> k in 0..19 (20 rows); s(k) has k in 0..9 (2 rows each) +
    //    k in 100..109 (2 rows each) + k in 200..219 (1 row each).
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("cr", {Column("k", ValueType::kInt64),
                                           Column("cat", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "cr", IndexSchema("idx_cr_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, cr, db->GetTable(ctx, "cr"));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          cr.Insert(ctx.txn_, Row({Value(100 + i), Value(int64_t{1})}))
              .GetStatus());
      ASSERT_SUCCESS(
          cr.Insert(ctx.txn_, Row({Value(i), Value(int64_t{2})})).GetStatus());
      ASSERT_SUCCESS(
          cr.Insert(ctx.txn_, Row({Value(500 + i), Value(int64_t{3})}))
              .GetStatus());
    }
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("cs", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "cs", IndexSchema("idx_cs_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, cs, db->GetTable(ctx, "cs"));
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(cs.Insert(ctx.txn_, Row({Value(100 + i)})).GetStatus());
      ASSERT_SUCCESS(cs.Insert(ctx.txn_, Row({Value(100 + i)})).GetStatus());
    }

    // 2. FactorJoin unindexed 3-way: d1(k1, c1), f(k1, k2) with k1 == k2,
    //    d2(k2, c2). c1=1 -> 0..19, c2=2 -> 50..69 -> disjoint!
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("fd1", {Column("k1", ValueType::kInt64),
                                            Column("c1", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("ff", {Column("k1", ValueType::kInt64),
                                           Column("k2", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("fd2", {Column("k2", ValueType::kInt64),
                                            Column("c2", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, fd1, db->GetTable(ctx, "fd1"));
    ASSIGN_OR_ASSERT_FAIL(Table, ff, db->GetTable(ctx, "ff"));
    ASSIGN_OR_ASSERT_FAIL(Table, fd2, db->GetTable(ctx, "fd2"));
    for (int64_t i = 0; i < 100; ++i) {
      const int64_t c1 = (i < 20) ? 1 : 2;
      const int64_t c2 = (i >= 50 && i < 70) ? 2 : 1;
      ASSERT_SUCCESS(
          fd1.Insert(ctx.txn_, Row({Value(i), Value(c1)})).GetStatus());
      ASSERT_SUCCESS(
          ff.Insert(ctx.txn_, Row({Value(i), Value(i)})).GetStatus());
      ASSERT_SUCCESS(
          fd2.Insert(ctx.txn_, Row({Value(i), Value(c2)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    for (const char* tn : {"cr", "cs", "fd1", "ff", "fd2"}) {
      ASSERT_SUCCESS(db->RefreshStatistics(ctx, tn));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, cr, ctx.GetTable("cr"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, cs, ctx.GetTable("cs"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, scr,
                        ctx.GetStats("cr"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, scs,
                        ctx.GetStats("cs"));

  // CS2 exact full-sample (cat=1 overlaps 10 keys x 2 = 20; cat=3 disjoint =
  // 0).
  {
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("cr.k"), BinaryOperation::kEquals,
                            ColumnValueExp("cs.k"));
    const Expression f1 =
        BinaryExpressionExp(ColumnValueExp("cr.cat"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    cascades::Memo m1;
    ASSERT_SUCCESS(m1.TryBuild({"cr", "cs"}, {{eq, {"cr", "cs"}}, {f1, {"cr"}}})
                       .GetStatus());
    cascades::RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {{"cr", cr}, {"cs", cs}};
    rctx.statistics = {{"cr", scr}, {"cs", scs}};
    auto cache = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*cache, m1, {"cr", "cs"}, {eq}, rctx, true));
    EXPECT_EQ(cache->lp_build_count, 1U);
    const JoinCeOutcome o1 = EvalCachedJoinCeAndLpBound(
        *cache, m1.RelBits({"cr", "cs"}), true, true);
    EXPECT_EQ(o1.ce.source, JoinCeSource::kCs2);
    EXPECT_DOUBLE_EQ(o1.ce.rows, 20.0);
    // Repeated prime/eval does not rebuild LpBoundSnapshot (#878 nit 2).
    ASSERT_TRUE(PrimeJoinCeCache(*cache, m1, {"cr", "cs"}, {eq}, rctx, true));
    EXPECT_EQ(cache->lp_build_count, 1U);
  }
  {
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("cr.k"), BinaryOperation::kEquals,
                            ColumnValueExp("cs.k"));
    const Expression f3 =
        BinaryExpressionExp(ColumnValueExp("cr.cat"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{3})));
    cascades::Memo m3;
    ASSERT_SUCCESS(m3.TryBuild({"cr", "cs"}, {{eq, {"cr", "cs"}}, {f3, {"cr"}}})
                       .GetStatus());
    cascades::RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {{"cr", cr}, {"cs", cs}};
    rctx.statistics = {{"cr", scr}, {"cs", scs}};
    auto cache = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*cache, m3, {"cr", "cs"}, {eq}, rctx, true));
    const JoinCeOutcome o3 = EvalCachedJoinCeAndLpBound(
        *cache, m3.RelBits({"cr", "cs"}), true, true);
    EXPECT_EQ(o3.ce.source, JoinCeSource::kCs2);
    EXPECT_DOUBLE_EQ(o3.ce.rows, 0.0);
  }

  // IBJS fallback when CS2 is stripped from outer stats.
  {
    TableStatistics no_cs2 = *scr;
    no_cs2.SetExtendedStats({});
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("cr.k"), BinaryOperation::kEquals,
                            ColumnValueExp("cs.k"));
    const Expression f1 =
        BinaryExpressionExp(ColumnValueExp("cr.cat"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    cascades::Memo mi;
    ASSERT_SUCCESS(mi.TryBuild({"cr", "cs"}, {{eq, {"cr", "cs"}}, {f1, {"cr"}}})
                       .GetStatus());
    cascades::RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {{"cr", cr}, {"cs", cs}};
    rctx.statistics = {{"cr", std::make_shared<TableStatistics>(no_cs2)},
                       {"cs", scs}};
    auto cache = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*cache, mi, {"cr", "cs"}, {eq}, rctx, true));
    const JoinCeOutcome oi = EvalCachedJoinCeAndLpBound(
        *cache, mi.RelBits({"cr", "cs"}), true, true);
    EXPECT_EQ(oi.ce.source, JoinCeSource::kIbjs);
    EXPECT_GT(cache->ibjs_probes_used, 0U);
    EXPECT_LE(cache->ibjs_probes_used, plan_detail::kMaxIbjsKeysPerJoin);
    EXPECT_NEAR(oi.ce.rows, 20.0, 2.0);
  }

  // FactorJoin 3-way correlation (unindexed -> no CS2/IBJS) and determinism.
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fd1, ctx.GetTable("fd1"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ff, ctx.GetTable("ff"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fd2, ctx.GetTable("fd2"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sd1,
                          ctx.GetStats("fd1"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sf,
                          ctx.GetStats("ff"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sd2,
                          ctx.GetStats("fd2"));
    const Expression e1 =
        BinaryExpressionExp(ColumnValueExp("fd1.k1"), BinaryOperation::kEquals,
                            ColumnValueExp("ff.k1"));
    const Expression e2 =
        BinaryExpressionExp(ColumnValueExp("ff.k2"), BinaryOperation::kEquals,
                            ColumnValueExp("fd2.k2"));
    const Expression f1 =
        BinaryExpressionExp(ColumnValueExp("fd1.c1"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    const Expression f2 =
        BinaryExpressionExp(ColumnValueExp("fd2.c2"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{2})));
    cascades::Memo mf;
    ASSERT_SUCCESS(mf.TryBuild({"fd1", "ff", "fd2"}, {{e1, {"fd1", "ff"}},
                                                      {e2, {"ff", "fd2"}},
                                                      {f1, {"fd1"}},
                                                      {f2, {"fd2"}}})
                       .GetStatus());
    cascades::RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {{"fd1", fd1}, {"ff", ff}, {"fd2", fd2}};
    rctx.statistics = {{"fd1", sd1}, {"ff", sf}, {"fd2", sd2}};
    auto c1 = MakeJoinCeCache();
    auto c2 = MakeJoinCeCache();
    ASSERT_TRUE(
        PrimeJoinCeCache(*c1, mf, {"fd1", "ff", "fd2"}, {e1, e2}, rctx, true));
    ASSERT_TRUE(
        PrimeJoinCeCache(*c2, mf, {"fd1", "ff", "fd2"}, {e1, e2}, rctx, true));
    const auto all_bits = mf.RelBits({"fd1", "ff", "fd2"});
    const JoinCeOutcome o1 =
        EvalCachedJoinCeAndLpBound(*c1, all_bits, true, true);
    const JoinCeOutcome o2 =
        EvalCachedJoinCeAndLpBound(*c2, all_bits, true, true);
    EXPECT_EQ(o1.ce.source, JoinCeSource::kFactorJoin);
    EXPECT_LE(o1.ce.rows, 1.0);
    EXPECT_DOUBLE_EQ(o1.ce.rows, o2.ce.rows);
  }
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest,
       FactorJoinIgnoresRedundantTransitiveSameEcEdge) {
  const std::string path = "fj_trans_ec_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("td", {Column("k", ValueType::kInt64),
                                           Column("flag", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("tf1", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("tf2", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, td, db->GetTable(ctx, "td"));
    ASSIGN_OR_ASSERT_FAIL(Table, tf1, db->GetTable(ctx, "tf1"));
    ASSIGN_OR_ASSERT_FAIL(Table, tf2, db->GetTable(ctx, "tf2"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          td.Insert(ctx.txn_, Row({Value(i), Value(i < 10 ? int64_t{1} : 0)}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 2000; ++i) {
      ASSERT_SUCCESS(tf1.Insert(ctx.txn_, Row({Value(i % 200)})).GetStatus());
      ASSERT_SUCCESS(tf2.Insert(ctx.txn_, Row({Value(i % 200)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext st = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(st, "td"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "tf1"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "tf2"));
    ASSERT_SUCCESS(st.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, td, ctx.GetTable("td"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tf1, ctx.GetTable("tf1"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tf2, ctx.GetTable("tf2"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, raw_sd,
                          ctx.GetStats("td"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, raw_s1,
                          ctx.GetStats("tf1"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, raw_s2,
                          ctx.GetStats("tf2"));
    // Strip extended stats (CS2) so FactorJoin handles the 3-way join.
    TableStatistics sd = *raw_sd;
    TableStatistics s1 = *raw_s1;
    TableStatistics s2 = *raw_s2;
    sd.SetExtendedStats({});
    s1.SetExtendedStats({});
    s2.SetExtendedStats({});
    const Expression e1 =
        BinaryExpressionExp(ColumnValueExp("tf1.k"), BinaryOperation::kEquals,
                            ColumnValueExp("td.k"));
    const Expression e2 =
        BinaryExpressionExp(ColumnValueExp("tf2.k"), BinaryOperation::kEquals,
                            ColumnValueExp("td.k"));
    const Expression e3 =
        BinaryExpressionExp(ColumnValueExp("tf1.k"), BinaryOperation::kEquals,
                            ColumnValueExp("tf2.k"));
    const Expression f =
        BinaryExpressionExp(ColumnValueExp("td.flag"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    cascades::Memo m_tree;
    ASSERT_SUCCESS(
        m_tree
            .TryBuild({"td", "tf1", "tf2"},
                      {{e1, {"tf1", "td"}}, {e2, {"tf2", "td"}}, {f, {"td"}}})
            .GetStatus());
    cascades::Memo m_tri;
    ASSERT_SUCCESS(m_tri
                       .TryBuild({"td", "tf1", "tf2"}, {{e1, {"tf1", "td"}},
                                                        {e2, {"tf2", "td"}},
                                                        {e3, {"tf1", "tf2"}},
                                                        {f, {"td"}}})
                       .GetStatus());
    cascades::RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {{"td", td}, {"tf1", tf1}, {"tf2", tf2}};
    rctx.statistics = {{"td", std::make_shared<TableStatistics>(sd)},
                       {"tf1", std::make_shared<TableStatistics>(s1)},
                       {"tf2", std::make_shared<TableStatistics>(s2)}};
    auto c_tree = MakeJoinCeCache();
    auto c_tri = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*c_tree, m_tree, {"td", "tf1", "tf2"},
                                 {e1, e2}, rctx, false));
    ASSERT_TRUE(PrimeJoinCeCache(*c_tri, m_tri, {"td", "tf1", "tf2"},
                                 {e1, e2, e3}, rctx, false));
    const JoinCeOutcome o_tree = EvalCachedJoinCeAndLpBound(
        *c_tree, m_tree.RelBits({"td", "tf1", "tf2"}), true, false);
    const JoinCeOutcome o_tri = EvalCachedJoinCeAndLpBound(
        *c_tri, m_tri.RelBits({"td", "tf1", "tf2"}), true, false);

    EXPECT_EQ(o_tree.ce.source, JoinCeSource::kFactorJoin);
    EXPECT_EQ(o_tri.ce.source, JoinCeSource::kFactorJoin);
    EXPECT_GT(o_tri.ce.rows, 500.0);
    EXPECT_NEAR(o_tri.ce.rows, o_tree.ce.rows, 1e-6);
  }
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest,
       FactorJoinDetectsImpliedSameEcTriangleOnlyWhenMatched) {
  const std::string path = "fj_implied_ec_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("ci_cust", {Column("c_id", ValueType::kInt64),
                                           Column("c_seg", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("ci_ord", {Column("o_id", ValueType::kInt64),
                                          Column("o_cust", ValueType::kInt64),
                                          Column("o_stat", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("ci_line_eq", {Column("l_ord", ValueType::kInt64),
                                         Column("l_cust", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("ci_line_ind", {Column("l_ord", ValueType::kInt64),
                                          Column("l_cust", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tc, db->GetTable(ctx, "ci_cust"));
    ASSIGN_OR_ASSERT_FAIL(Table, to, db->GetTable(ctx, "ci_ord"));
    ASSIGN_OR_ASSERT_FAIL(Table, teq, db->GetTable(ctx, "ci_line_eq"));
    ASSIGN_OR_ASSERT_FAIL(Table, tind, db->GetTable(ctx, "ci_line_ind"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tc.Insert(ctx.txn_, Row({Value(i), Value(i % 2)})).GetStatus());
    }
    for (int64_t i = 0; i < 400; ++i) {
      const int64_t oc = i % 200;
      ASSERT_SUCCESS(
          to.Insert(ctx.txn_, Row({Value(i), Value(oc), Value(i % 2)}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 800; ++i) {
      const int64_t oid = i % 400;
      const int64_t oc = oid % 200;
      ASSERT_SUCCESS(
          teq.Insert(ctx.txn_, Row({Value(oid), Value(oc)})).GetStatus());
      ASSERT_SUCCESS(
          tind.Insert(ctx.txn_,
                      Row({Value(oid), Value((oc + 1 + (i / 400)) % 200)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext st = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(st, "ci_cust"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "ci_ord"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "ci_line_eq"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "ci_line_ind"));
    ASSERT_SUCCESS(st.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc, ctx.GetTable("ci_cust"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, to, ctx.GetTable("ci_ord"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, teq,
                          ctx.GetTable("ci_line_eq"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tind,
                          ctx.GetTable("ci_line_ind"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, rsc,
                          ctx.GetStats("ci_cust"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, rso,
                          ctx.GetStats("ci_ord"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, rseq,
                          ctx.GetStats("ci_line_eq"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, rsind,
                          ctx.GetStats("ci_line_ind"));
    auto strip = [](const TableStatistics& in) {
      auto out = std::make_shared<TableStatistics>(in);
      out->SetExtendedStats({});
      return out;
    };
    const auto sc = strip(*rsc);
    const auto so = strip(*rso);
    const auto seq = strip(*rseq);
    const auto sind = strip(*rsind);

    const auto eval_tri = [&](const std::string& lrel,
                              const std::shared_ptr<Table>& ltbl,
                              const std::shared_ptr<TableStatistics>& lst) {
      const Expression e_lo = BinaryExpressionExp(
          ColumnValueExp(lrel + ".l_ord"), BinaryOperation::kEquals,
          ColumnValueExp("ci_ord.o_id"));
      const Expression e_oc = BinaryExpressionExp(
          ColumnValueExp("ci_ord.o_cust"), BinaryOperation::kEquals,
          ColumnValueExp("ci_cust.c_id"));
      const Expression e_lc = BinaryExpressionExp(
          ColumnValueExp(lrel + ".l_cust"), BinaryOperation::kEquals,
          ColumnValueExp("ci_cust.c_id"));
      cascades::Memo m;
      EXPECT_TRUE(m.TryBuild({lrel, "ci_ord", "ci_cust"},
                             {{e_lo, {lrel, "ci_ord"}},
                              {e_oc, {"ci_ord", "ci_cust"}},
                              {e_lc, {lrel, "ci_cust"}}})
                      .HasValue());
      cascades::RuleContext rctx;
      rctx.transaction = &ctx;
      rctx.tables = {{lrel, ltbl}, {"ci_ord", to}, {"ci_cust", tc}};
      rctx.statistics = {{lrel, lst}, {"ci_ord", so}, {"ci_cust", sc}};
      auto cache = MakeJoinCeCache();
      EXPECT_TRUE(PrimeJoinCeCache(*cache, m, {lrel, "ci_ord", "ci_cust"},
                                   {e_lo, e_oc, e_lc}, rctx, false));
      return EvalCachedJoinCeAndLpBound(
          *cache, m.RelBits({lrel, "ci_ord", "ci_cust"}), true, false);
    };

    const JoinCeOutcome o_eq = eval_tri("ci_line_eq", teq, seq);
    const JoinCeOutcome o_ind = eval_tri("ci_line_ind", tind, sind);

    EXPECT_EQ(o_eq.ce.source, JoinCeSource::kFactorJoin);
    EXPECT_EQ(o_ind.ce.source, JoinCeSource::kFactorJoin);
    EXPECT_GT(o_eq.ce.rows, 400.0);
    EXPECT_LT(o_ind.ce.rows, 50.0);
  }
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest,
       CoveringInListUsesIndexOnlyScanAndNonLeadingUsesSkipScan) {
  const std::string path = "in_skip_4c3a_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("pts", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pts",
        IndexSchema("idx_pts_kv", {0}, {1}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tp, db->GetTable(ctx, "pts"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tp.Insert(ctx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
    }

    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("sk", {Column("id", ValueType::kInt64),
                                           Column("a", ValueType::kInt64),
                                           Column("b", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "sk",
        IndexSchema("idx_sk_ab", {1, 2}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, ts, db->GetTable(ctx, "sk"));
    for (int64_t i = 0; i < 1000; ++i) {
      ASSERT_SUCCESS(ts.Insert(ctx.txn_, Row({Value(i), Value(i % 5),
                                              Value((i / 5) % 100)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "pts"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "sk"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tp, ctx.GetTable("pts"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sp,
                        ctx.GetStats("pts"));
  {
    const Expression in_pred = InExpressionExp(
        ColumnValueExp("pts.k"), {ConstantValueExp(Value(int64_t{3})),
                                  ConstantValueExp(Value(int64_t{10})),
                                  ConstantValueExp(Value(int64_t{42}))});
    cascades::Memo memo;
    ASSERT_SUCCESS(memo.TryBuild({"pts"}, {{in_pred, {"pts"}}}).GetStatus());
    const cascades::GroupId g = memo.FindGroup({"pts"});
    cascades::RuleContext rctx;
    rctx.tables = {{"pts", tp}};
    rctx.statistics = {{"pts", sp}};
    rctx.scan_projections["pts"] = {
        NamedExpression("k", ColumnValueExp("pts.k")),
        NamedExpression("v", ColumnValueExp("pts.v"))};
    const auto alts =
        FindRule("scan").Apply(memo, g, memo.Get(g).expressions.front(), {},
                               PhysicalProperties{}, rctx);
    bool saw_covering_pts = false;
    for (const auto& alt : alts) {
      if (alt.plan && alt.plan->NodeKind() == PlanKind::kIndexOnlyScan) {
        const auto* ios = static_cast<const IndexOnlyScanPlan*>(alt.plan.get());
        if (ios->PointRanges().size() == 3U) {
          saw_covering_pts = true;
        }
      }
    }
    EXPECT_TRUE(saw_covering_pts);
  }

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ts, ctx.GetTable("sk"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ss,
                        ctx.GetStats("sk"));
  {
    const Expression eq_b =
        BinaryExpressionExp(ColumnValueExp("sk.b"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{42})));
    cascades::Memo memo;
    ASSERT_SUCCESS(memo.TryBuild({"sk"}, {{eq_b, {"sk"}}}).GetStatus());
    const cascades::GroupId g = memo.FindGroup({"sk"});
    cascades::RuleContext rctx;
    rctx.tables = {{"sk", ts}};
    rctx.statistics = {{"sk", ss}};
    const auto alts =
        FindRule("scan").Apply(memo, g, memo.Get(g).expressions.front(), {},
                               PhysicalProperties{}, rctx);
    double skip_cost = std::numeric_limits<double>::infinity();
    double full_cost = std::numeric_limits<double>::infinity();
    for (const auto& alt : alts) {
      if (!alt.plan) {
        continue;
      }
      if (alt.plan->NodeKind() == PlanKind::kIndexScan &&
          static_cast<const IndexScanPlan*>(alt.plan.get())->SkipPrefixCols() ==
              1U) {
        skip_cost = std::min(skip_cost, alt.local_cost);
      } else if (alt.plan->NodeKind() == PlanKind::kFullScan) {
        full_cost = std::min(full_cost, alt.local_cost);
      }
    }
    EXPECT_TRUE(std::isfinite(skip_cost));
    EXPECT_LT(skip_cost, full_cost);
  }
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest, IbjsDoesNotDoubleCountInnerKeyOnlyPredicates) {
  const std::string path = "ibjs_key_pred_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("idim", {Column("id", ValueType::kInt64),
                                             Column("cat", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "idim", IndexSchema("pk_idim", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("ifact", {Column("id", ValueType::kInt64),
                                              Column("d_id", ValueType::kInt64),
                                              Column("v", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ifact",
        IndexSchema("idx_ifact_did", {1}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, idim, db->GetTable(ctx, "idim"));
    ASSIGN_OR_ASSERT_FAIL(Table, ifact, db->GetTable(ctx, "ifact"));
    for (int64_t i = 1; i <= 100; ++i) {
      ASSERT_SUCCESS(
          idim.Insert(ctx.txn_, Row({Value(i), Value(i % 5)})).GetStatus());
    }
    int64_t fid = 1;
    for (int64_t j = 0; j < 200; ++j) {
      ASSERT_SUCCESS(ifact
                         .Insert(ctx.txn_, Row({Value(fid++), Value(int64_t{1}),
                                                Value(j)}))
                         .GetStatus());
    }
    for (int64_t d = 2; d <= 100; ++d) {
      for (int64_t j = 0; j < 4; ++j) {
        ASSERT_SUCCESS(
            ifact.Insert(ctx.txn_, Row({Value(fid++), Value(d), Value(j)}))
                .GetStatus());
      }
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "idim"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ifact"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, idim, ctx.GetTable("idim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ifact, ctx.GetTable("ifact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sdim,
                        ctx.GetStats("idim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sfct,
                        ctx.GetStats("ifact"));
  // Strip CS2 sketches so all three cases exercise EstimatePairIbjs directly.
  TableStatistics sdim_no_cs2 = *sdim;
  sdim_no_cs2.SetExtendedStats({});
  TableStatistics sfct_no_cs2 = *sfct;
  sfct_no_cs2.SetExtendedStats({});
  auto sdim_p = std::make_shared<TableStatistics>(std::move(sdim_no_cs2));
  auto sfct_p = std::make_shared<TableStatistics>(std::move(sfct_no_cs2));
  const Expression eq =
      BinaryExpressionExp(ColumnValueExp("ifact.d_id"),
                          BinaryOperation::kEquals, ColumnValueExp("idim.id"));

  // Both sides pinned to hot MCV key id=1 (200 rows in ifact, 1 in idim).
  {
    const Expression fd =
        BinaryExpressionExp(ColumnValueExp("idim.id"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    const Expression ff = BinaryExpressionExp(
        ColumnValueExp("ifact.d_id"), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    cascades::Memo m;
    ASSERT_SUCCESS(
        m.TryBuild({"idim", "ifact"},
                   {{eq, {"idim", "ifact"}}, {fd, {"idim"}}, {ff, {"ifact"}}})
            .GetStatus());
    cascades::RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {{"idim", idim}, {"ifact", ifact}};
    rctx.statistics = {{"idim", sdim_p}, {"ifact", sfct_p}};
    auto cache = MakeJoinCeCache();
    ASSERT_TRUE(
        PrimeJoinCeCache(*cache, m, {"idim", "ifact"}, {eq}, rctx, true));
    const JoinCeOutcome o = EvalCachedJoinCeAndLpBound(
        *cache, m.RelBits({"idim", "ifact"}), true, true);
    EXPECT_EQ(o.ce.source, JoinCeSource::kIbjs);
    EXPECT_NEAR(o.ce.rows, 200.0, 20.0);
  }

  // Pinned PK id=1 + non-key filter v >= 100 on fact (100 rows actual).
  {
    const Expression fd =
        BinaryExpressionExp(ColumnValueExp("idim.id"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    const Expression ff = BinaryExpressionExp(
        ColumnValueExp("ifact.d_id"), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    const Expression fv = BinaryExpressionExp(
        ColumnValueExp("ifact.v"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{100})));
    cascades::Memo m;
    ASSERT_SUCCESS(m.TryBuild({"idim", "ifact"}, {{eq, {"idim", "ifact"}},
                                                  {fd, {"idim"}},
                                                  {ff, {"ifact"}},
                                                  {fv, {"ifact"}}})
                       .GetStatus());
    cascades::RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {{"idim", idim}, {"ifact", ifact}};
    rctx.statistics = {{"idim", sdim_p}, {"ifact", sfct_p}};
    auto cache = MakeJoinCeCache();
    ASSERT_TRUE(
        PrimeJoinCeCache(*cache, m, {"idim", "ifact"}, {eq}, rctx, true));
    const JoinCeOutcome o = EvalCachedJoinCeAndLpBound(
        *cache, m.RelBits({"idim", "ifact"}), true, true);
    EXPECT_EQ(o.ce.source, JoinCeSource::kIbjs);
    // 200 matching key rows * table-wide Sel(v >= 100) = 100 / 596 = 33.56
    // (without double-counting d_id = 1, which would collapse to ~11.26).
    EXPECT_NEAR(o.ce.rows, 200.0 * (100.0 / 596.0), 1.5);
  }

  // Unfiltered fact joining key-only filtered dim (id=1 -> 200 rows actual).
  {
    const Expression fd =
        BinaryExpressionExp(ColumnValueExp("idim.id"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    cascades::Memo m;
    ASSERT_SUCCESS(
        m.TryBuild({"idim", "ifact"}, {{eq, {"idim", "ifact"}}, {fd, {"idim"}}})
            .GetStatus());
    cascades::RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {{"idim", idim}, {"ifact", ifact}};
    rctx.statistics = {{"idim", sdim_p}, {"ifact", sfct_p}};
    auto cache = MakeJoinCeCache();
    ASSERT_TRUE(
        PrimeJoinCeCache(*cache, m, {"idim", "ifact"}, {eq}, rctx, true));
    const JoinCeOutcome o = EvalCachedJoinCeAndLpBound(
        *cache, m.RelBits({"idim", "ifact"}), true, true);
    EXPECT_EQ(o.ce.source, JoinCeSource::kIbjs);
    EXPECT_NEAR(o.ce.rows, 200.0, 20.0);
  }

  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest, MergeJoinRuleSupportsDescAndIsNotDistinctFrom) {
  const Schema lsc(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Plan l_raw = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan r_raw = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const Expression la = ColumnValueExp(ColumnName("l", "a"));
  const Expression lb = ColumnValueExp(ColumnName("l", "b"));
  const Expression ra = ColumnValueExp(ColumnName("r", "a"));
  const Expression rb = ColumnValueExp(ColumnName("r", "b"));
  const Plan l_desc = std::make_shared<SortPlan>(
      l_raw, std::vector<SortKey>{{la, false, false}, {lb, false, false}});
  const Plan r_desc = std::make_shared<SortPlan>(
      r_raw, std::vector<SortKey>{{ra, false, false}, {rb, false, false}});
  const auto bp = [](const Plan& p) {
    BestPlan b;
    b.plan = p;
    b.cost = 10.0;
    b.estimated_rows = 100.0;
    return b;
  };
  const auto find_merge_rule = []() -> const ImplementationRule& {
    for (const auto& rule : DefaultImplementationRules().Rules()) {
      if (rule.Name() == "merge_join") return rule;
    }
    ADD_FAILURE() << "merge_join rule not found";
    std::abort();
  };
  Memo m;
  const GroupId g = m.Build({"l", "r"});
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(la, BinaryOperation::kEquals, ra),
      BinaryOperation::kAnd,
      BinaryExpressionExp(lb, BinaryOperation::kIsNotDistinctFrom, rb));
  const LogicalExpression le{.operation = LogicalOperator::kJoin,
                             .children = {0, 1},
                             .predicate = pred};
  PhysicalProperties req;
  req.ordering = {ColumnName("l", "a"), ColumnName("l", "b")};
  req.sort_ascending = {false, false};
  req.sort_nulls_first = {false, false};

  const auto alts = find_merge_rule().Apply(m, g, le, {bp(l_desc), bp(r_desc)},
                                            req, RuleContext::Empty());

  bool found_desc_no_extra_sort = false;
  for (const auto& alt : alts) {
    const auto* mj = dynamic_cast<const MergeJoinPlan*>(alt.plan.get());
    if (mj == nullptr) continue;
    if (mj->KeyAscending() == (std::vector<bool>{false, false}) &&
        mj->KeyNullSafe() == (std::vector<bool>{false, true}) &&
        mj->Left().get() == l_desc.get() && mj->Right().get() == r_desc.get()) {
      found_desc_no_extra_sort = true;
    }
  }
  EXPECT_TRUE(found_desc_no_extra_sort);

  // Explicit DESC request over unsorted inputs still emits a DESC MergeJoin.
  const auto req_alts = find_merge_rule().Apply(
      m, g, le, {bp(l_raw), bp(r_raw)}, req, RuleContext::Empty());
  bool found_requested_desc = false;
  for (const auto& alt : req_alts) {
    const auto* mj = dynamic_cast<const MergeJoinPlan*>(alt.plan.get());
    if (mj != nullptr &&
        mj->KeyAscending() == (std::vector<bool>{false, false}) &&
        mj->KeyNullSafe() == (std::vector<bool>{false, true})) {
      found_requested_desc = true;
    }
  }
  EXPECT_TRUE(found_requested_desc);
}

TEST_F(ImplementationRulesTest, SetOpRuleEmitsSortedMergeForPreOrderedInputs) {
  const Schema lsc(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Plan l_raw = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan r_raw = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const Plan l_desc = std::make_shared<SortPlan>(
      l_raw, std::vector<SortKey>{
                 {ColumnValueExp(ColumnName("l", "a")), false, false},
                 {ColumnValueExp(ColumnName("l", "b")), false, false}});
  const Plan r_desc = std::make_shared<SortPlan>(
      r_raw, std::vector<SortKey>{
                 {ColumnValueExp(ColumnName("r", "a")), false, false},
                 {ColumnValueExp(ColumnName("r", "b")), false, false}});
  const auto bp = [](const Plan& p) {
    BestPlan b;
    b.plan = p;
    b.cost = 10.0;
    b.estimated_rows = 100.0;
    return b;
  };
  const auto find_rule =
      [](std::string_view name) -> const ImplementationRule& {
    for (const auto& rule : DefaultImplementationRules().Rules()) {
      if (rule.Name() == name) return rule;
    }
    ADD_FAILURE() << "rule not found: " << name;
    std::abort();
  };
  Memo m;
  const GroupId g = m.Build({"l", "r"});
  const LogicalExpression le{.operation = LogicalOperator::kIntersect,
                             .children = {0, 1}};
  const auto alts = find_rule("set_operation")
                        .Apply(m, g, le, {bp(l_desc), bp(r_desc)},
                               PhysicalProperties{}, RuleContext::Empty());
  bool found_merge = false;
  for (const auto& alt : alts) {
    const auto* sp = dynamic_cast<const SetOperationPlan*>(alt.plan.get());
    if (sp != nullptr && sp->OrderKeys().size() == 2U &&
        !sp->OrderKeys()[0].ascending && !sp->OrderKeys()[1].ascending) {
      EXPECT_EQ(sp->ToString(), "MergeIntersect");
      found_merge = true;
    }
  }
  EXPECT_TRUE(found_merge);

  const auto unsorted_alts =
      find_rule("set_operation")
          .Apply(m, g, le, {bp(l_raw), bp(r_raw)}, PhysicalProperties{},
                 RuleContext::Empty());
  for (const auto& alt : unsorted_alts) {
    const auto* sp = dynamic_cast<const SetOperationPlan*>(alt.plan.get());
    if (sp != nullptr) {
      EXPECT_TRUE(sp->OrderKeys().empty());
    }
  }
}

// A derived table reaches an existence join as a projection of plain names,
// while the predicate still qualifies them. That must not cost the hash join.
TEST_F(ImplementationRulesTest, ExistenceJoinsHashOverDerivedTables) {
  const Column key("k", ValueType::kInt64);
  const Plan left = std::make_shared<ValuesPlan>(
      Schema("", {Column(ColumnName("l", "k"), ValueType::kInt64)}),
      std::vector<Row>{Row({Value(1)})});
  const auto input = [](std::vector<Column> columns) {
    const Row row(std::vector<Value>(columns.size(), Value(1)));
    return BestPlan{.plan = std::make_shared<ValuesPlan>(
                        Schema("", std::move(columns)), std::vector<Row>{row}),
                    .cost = 1.0,
                    .estimated_rows = 100.0};
  };
  Memo m;
  const GroupId g = m.Build({"l", "d"});
  const auto alternatives = [&](const char* rule, LogicalOperator op,
                                const BestPlan& right,
                                const Expression& predicate) {
    const LogicalExpression le{
        .operation = op, .children = {0, 1}, .predicate = predicate};
    return FindRule(rule).Apply(
        m, g, le,
        {BestPlan{.plan = left, .cost = 1.0, .estimated_rows = 100.0}, right},
        PhysicalProperties{}, RuleContext::Empty());
  };
  const auto keys = [&](LogicalOperator op, const BestPlan& right,
                        const Expression& predicate) {
    size_t most = 0;
    for (const PlanAlternative& alt :
         alternatives("hash_join", op, right, predicate)) {
      if (const auto* join = dynamic_cast<const ProductPlan*>(alt.plan.get())) {
        most = std::max(most, join->LeftKeys().size());
      }
    }
    return most;
  };
  const Expression equal = MakeEq("l", "k", "d", "k");
  const BestPlan derived = input({Column("one", ValueType::kInt64), key});
  const BestPlan ambiguous = input({key, key});

  for (const LogicalOperator op :
       {LogicalOperator::kSemiJoin, LogicalOperator::kAntiJoin}) {
    EXPECT_EQ(keys(op, derived, equal), 1U);
    EXPECT_TRUE(alternatives("nested_loop_join", op, derived, equal).empty());
    // Two candidates, or names of two relations, leave it to the nested loop.
    EXPECT_EQ(keys(op, ambiguous, equal), 0U);
    EXPECT_FALSE(
        alternatives("nested_loop_join", op, ambiguous, equal).empty());
    EXPECT_FALSE(
        alternatives("nested_loop_join", op, derived,
                     BinaryExpressionExp(equal, BinaryOperation::kAnd,
                                         MakeEq("l", "k", "other", "one")))
            .empty());
  }
  // NOT EXISTS below an aggregate is a mark join.
  const LogicalExpression mark{
      .operation = LogicalOperator::kJoin,
      .children = {0, 1},
      .predicate = equal,
      .join_type = static_cast<uint8_t>(JoinKind::kMark),
      .mark_column = ColumnName("", "m")};
  const auto marks =
      FindRule("hash_join")
          .Apply(m, g, mark,
                 {BestPlan{.plan = left, .cost = 1.0, .estimated_rows = 100.0},
                  derived},
                 PhysicalProperties{}, RuleContext::Empty());
  EXPECT_TRUE(std::ranges::any_of(marks, [](const PlanAlternative& alt) {
    const auto* join = dynamic_cast<const ProductPlan*>(alt.plan.get());
    return join != nullptr && join->LeftKeys().size() == 1;
  }));
}

// A byte-ordered index cannot be sought with a key that may turn out und:ci, so
// every plan that can hide one below its declared type has to be seen through.
// The same plans over plain text keep the lookup.
TEST_F(ImplementationRulesTest, IndexJoinTracesCaseInsensitiveProbeKeys) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("idx_join_ci_" + RandomString()));
  Column ci_key("k", ValueType::kVarChar);
  ci_key.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Column plain_key("k", ValueType::kVarChar);
  const Column id("id", ValueType::kInt64);
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("ci", {id, ci_key})).GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("plain", {id, plain_key})).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(ctx, Schema("r", {plain_key})).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "r", IndexSchema("idx_rk", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  TransactionContext ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rtbl, ctx.GetTable("r"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, rstats,
                        ctx.GetStats("r"));
  RuleContext rctx;
  rctx.tables = {{"r", rtbl}};
  rctx.statistics = {{"r", rstats}};
  Memo m;
  const GroupId g = m.Build({"l", "r"});
  const LogicalExpression le{.operation = LogicalOperator::kSemiJoin,
                             .children = {0, 1},
                             .predicate = MakeEq("l", "k", "r", "k")};
  const auto uses_lookup = [&](const Plan& source) {
    const Plan left = std::make_shared<RelationRenamePlan>(source, "l", "");
    const Plan right = std::make_shared<FullScanPlan>(*rtbl, *rstats);
    const std::vector<BestPlan> ch{
        BestPlan{.plan = left, .cost = 10.0, .estimated_rows = 5.0},
        BestPlan{.plan = right, .cost = 10.0, .estimated_rows = 50.0}};
    const auto alts =
        FindRule("index_join").Apply(m, g, le, ch, PhysicalProperties{}, rctx);
    return std::ranges::any_of(alts, [](const PlanAlternative& alt) {
      const auto* join = dynamic_cast<const ProductPlan*>(alt.plan.get());
      return join != nullptr && join->RightIndex() != nullptr;
    });
  };
  using Named = std::vector<NamedExpression>;
  const Expression k = ColumnValueExp("k");
  const Expression maybe =
      FunctionCallExp("coalesce", {k, ConstantValueExp(Value("x"))});

  for (const bool ci : {true, false}) {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl,
                          ctx.GetTable(ci ? "ci" : "plain"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats(ci ? "ci" : "plain"));
    const Plan scan = std::make_shared<FullScanPlan>(*tbl, *stats);
    const Plan mixed = std::make_shared<ProjectionPlan>(
        scan, Named{NamedExpression("id"), NamedExpression("k", maybe)});
    const Schema text("v", {Column("k", ValueType::kVarChar)});
    const Value literal = ci ? Value("a").WithCollation(2) : Value("a");
    const Plan values =
        std::make_shared<ValuesPlan>(text, std::vector<Row>{Row({literal})});
    const auto aggregate = [&](AggregationType type) -> Plan {
      return std::make_shared<AggregationPlan>(
          scan,
          AggregatePayload{
              .group_keys = {NamedExpression("id")},
              .aggregates = {NamedExpression(
                  "k", AggregateExpressionExp(type, maybe, false))}},
          AggregationStrategy::kHash);
    };
    auto row_number = std::make_shared<WindowFunctionCallExpression>();
    row_number->function = "ROW_NUMBER";
    const std::vector<std::pair<const char*, Plan>> plans = {
        {"scan", scan},
        {"projection", mixed},
        {"values", values},
        {"min", aggregate(AggregationType::kMin)},
        {"max", aggregate(AggregationType::kMax)},
        {"any_value", aggregate(AggregationType::kAnyValue)},
        {"group key",
         std::make_shared<AggregationPlan>(
             scan,
             AggregatePayload{.group_keys = {NamedExpression("k", maybe)}},
             AggregationStrategy::kHash)},
        {"window input", std::make_shared<WindowPlan>(
                             mixed, Named{NamedExpression("n", row_number)})},
        {"distinct", std::make_shared<DistinctPlan>(mixed)},
        {"limit", std::make_shared<LimitPlan>(mixed, 3, 0)},
        {"union",
         std::make_shared<SetOperationPlan>(
             std::vector<Plan>{std::make_shared<ValuesPlan>(
                                   text, std::vector<Row>{Row({Value("b")})}),
                               values},
             SetOperationKind::kUnionAll)},
        {"unnest", std::make_shared<UnnestPlan>(
                       std::make_shared<ProjectionPlan>(
                           scan, Named{NamedExpression("id")}),
                       ConstantValueExp(Value::Array({literal}, "STRING")), "k",
                       "", Schema("k", {Column("k", ValueType::kVarChar)}))}};

    for (const auto& [name, plan] : plans) {
      EXPECT_EQ(uses_lookup(plan), !ci) << name;
    }
  }

  // Nothing is known about a relation bound outside the memo.
  const auto imported = [](Column key) {
    const Schema schema("l", {std::move(key)});
    return std::make_shared<DerivedInputPlan>(
        nullptr, DerivedInputPlan::Properties{
                     .schema = schema, .stats = TableStatistics(schema)});
  };
  Column binary_key("k", ValueType::kVarChar);
  binary_key.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  EXPECT_FALSE(uses_lookup(imported(plain_key)));
  EXPECT_TRUE(uses_lookup(imported(binary_key)));
}

TEST_F(ImplementationRulesTest,
       IndexJoinRuleSupportsLeftSemiAndAntiAndRejectsRightFull) {
  const std::string path = "idx_join_kinds_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  Column rk("k", ValueType::kInt64);
  rk.SetNotNull(true);
  rk = rk.WithConstraint(Constraint(Constraint::kPrimaryKey));
  Column rw("w", ValueType::kInt64);
  rw.SetNotNull(true);
  const Schema rsc("r", {rk, rw});
  {
    auto ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, lsc).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(ctx, rsc).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    auto ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "r", IndexSchema("idx_rk", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  auto ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ltbl, ctx.GetTable("l"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rtbl, ctx.GetTable("r"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, lstats,
                        ctx.GetStats("l"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, rstats,
                        ctx.GetStats("r"));
  const Plan lplan = std::make_shared<FullScanPlan>(*ltbl, *lstats);
  const Plan rplan = std::make_shared<FullScanPlan>(*rtbl, *rstats);
  const std::vector<BestPlan> ch{
      BestPlan{.plan = lplan, .cost = 10.0, .estimated_rows = 50.0},
      BestPlan{.plan = rplan, .cost = 10.0, .estimated_rows = 50.0}};
  RuleContext rctx;
  rctx.tables = {{"l", ltbl}, {"r", rtbl}};
  rctx.statistics = {{"l", lstats}, {"r", rstats}};
  const ImplementationRule& rule = FindRule("index_join");
  Memo m;
  const GroupId g = m.Build({"l", "r"});
  const Expression pred = BinaryExpressionExp(
      MakeEq("l", "k", "r", "k"), BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "v")),
                          BinaryOperation::kGreaterThan,
                          ColumnValueExp(ColumnName("r", "w"))));

  for (const auto& [op, jt, want_kind] :
       std::vector<std::tuple<LogicalOperator, uint8_t, JoinKind>>{
           {LogicalOperator::kOuterJoin, 0, JoinKind::kLeftOuter},
           {LogicalOperator::kSemiJoin, 0, JoinKind::kSemi},
           {LogicalOperator::kAntiJoin, 0, JoinKind::kAnti}}) {
    const LogicalExpression le{.operation = op,
                               .children = {0, 1},
                               .predicate = pred,
                               .join_type = jt};
    const auto alts = rule.Apply(m, g, le, ch, PhysicalProperties{}, rctx);
    ASSERT_FALSE(alts.empty()) << static_cast<int>(want_kind);
    const auto prod = std::dynamic_pointer_cast<ProductPlan>(alts.front().plan);
    ASSERT_NE(prod, nullptr) << "non-INNER LookupJoin must not wrap Selection";
    EXPECT_EQ(prod->Kind(), want_kind);
    EXPECT_NE(prod->RightIndex(), nullptr);
    EXPECT_NE(prod->ResidualNote(), nullptr);
    if (want_kind == JoinKind::kLeftOuter) {
      ASSERT_EQ(prod->GetSchema().ColumnCount(), 4U);
      EXPECT_FALSE(prod->GetSchema().GetColumn(2).IsNotNull());
      EXPECT_FALSE(prod->GetSchema().GetColumn(3).IsNotNull());
    } else {
      EXPECT_EQ(prod->GetSchema().ColumnCount(), 2U);
    }
  }

  for (const auto& [op, jt] : std::vector<std::pair<LogicalOperator, uint8_t>>{
           {LogicalOperator::kOuterJoin, 1},
           {LogicalOperator::kOuterJoin, 2},
           {LogicalOperator::kAntiJoin,
            static_cast<uint8_t>(JoinKind::kNullAwareAnti)}}) {
    const LogicalExpression le{.operation = op,
                               .children = {0, 1},
                               .predicate = pred,
                               .join_type = jt};
    EXPECT_TRUE(rule.Apply(m, g, le, ch, PhysicalProperties{}, rctx).empty());
  }
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest, HashJoinAllowBuildSideFlipContract) {
  auto s_l = Schema(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto s_r = Schema(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto mk_best = [](const Schema& sc, double rows) {
    return BestPlan{.plan = std::make_shared<EmptyPlan>(sc),
                    .cost = rows,
                    .estimated_rows = rows};
  };
  Memo m;
  const GroupId g = m.Build({"l", "r"});
  RuleContext rctx;
  auto rules = DefaultImplementationRules();
  const ImplementationRule* hj = nullptr;
  for (const auto& r : rules.Rules()) {
    if (r.Name() == "hash_join") {
      hj = &r;
      break;
    }
  }
  ASSERT_NE(hj, nullptr);
  const std::vector<BestPlan> ch = {mk_best(s_l, 100.0), mk_best(s_r, 120.0)};
  const Expression eq = BinaryExpressionExp(
      ColumnValueExp("l.k"), BinaryOperation::kEquals, ColumnValueExp("r.k"));
  const Expression ns_eq = BinaryExpressionExp(
      ColumnValueExp("l.k"), BinaryOperation::kIsNotDistinctFrom,
      ColumnValueExp("r.k"));

  const auto inner_alts =
      hj->Apply(m, g,
                LogicalExpression{.operation = LogicalOperator::kJoin,
                                  .children = {0, 1},
                                  .predicate = eq,
                                  .join_type = 0},
                ch, PhysicalProperties{}, rctx);
  ASSERT_FALSE(inner_alts.empty());
  const auto* inner_pp =
      dynamic_cast<const ProductPlan*>(inner_alts.front().plan.get());
  ASSERT_NE(inner_pp, nullptr);
  EXPECT_TRUE(inner_pp->AllowBuildSideFlip());

  const auto ns_alts =
      hj->Apply(m, g,
                LogicalExpression{.operation = LogicalOperator::kJoin,
                                  .children = {0, 1},
                                  .predicate = ns_eq,
                                  .join_type = 0},
                ch, PhysicalProperties{}, rctx);
  ASSERT_FALSE(ns_alts.empty());
  const auto* ns_pp =
      dynamic_cast<const ProductPlan*>(ns_alts.front().plan.get());
  ASSERT_NE(ns_pp, nullptr);
  EXPECT_FALSE(ns_pp->AllowBuildSideFlip());

  for (const auto& [op, jt] : std::vector<std::pair<LogicalOperator, uint8_t>>{
           {LogicalOperator::kOuterJoin, 0},
           {LogicalOperator::kOuterJoin, 1},
           {LogicalOperator::kSemiJoin, 0},
           {LogicalOperator::kAntiJoin, 0}}) {
    const auto alts = hj->Apply(m, g,
                                LogicalExpression{.operation = op,
                                                  .children = {0, 1},
                                                  .predicate = eq,
                                                  .join_type = jt},
                                ch, PhysicalProperties{}, rctx);
    for (const auto& alt : alts) {
      if (const auto* pp = dynamic_cast<const ProductPlan*>(alt.plan.get())) {
        EXPECT_FALSE(pp->AllowBuildSideFlip());
      }
    }
  }

  // DF inner equi-join without residual permits L1a build-side flip (stale RF
  // bindings are detached on flip); with a residual predicate, it stays false.
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim_tbl, ctx.GetTable("dim"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl,
                          ctx.GetTable("fact"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, dim_st,
                          ctx.GetStats("dim"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fact_st,
                          ctx.GetStats("fact"));
    const Plan dim_scan = std::make_shared<FullScanPlan>(*dim_tbl, *dim_st);
    const Plan fact_scan = std::make_shared<FullScanPlan>(*fact_tbl, *fact_st);
    Memo df_memo;
    const GroupId df_root = df_memo.Build({"dim", "fact"});
    const GroupId gl = df_memo.EnsureGroup({"dim"});
    const GroupId gr = df_memo.EnsureGroup({"fact"});
    const std::vector<BestPlan> df_ch{
        BestPlan{.plan = dim_scan, .estimated_rows = 5.0, .group = gl},
        BestPlan{.plan = fact_scan, .estimated_rows = 40'000.0, .group = gr}};
    RuleContext df_ctx;
    df_ctx.operator_memory_budget_bytes = size_t{1} << 30;
    const Expression df_eq =
        BinaryExpressionExp(ColumnValueExp("dim.k"), BinaryOperation::kEquals,
                            ColumnValueExp("fact.k"));
    const auto df_alts =
        hj->Apply(df_memo, df_root,
                  LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {gl, gr},
                                    .predicate = df_eq,
                                    .join_type = 0},
                  df_ch, PhysicalProperties{}, df_ctx);
    ASSERT_FALSE(df_alts.empty());
    const auto* df_pp =
        dynamic_cast<const ProductPlan*>(df_alts.front().plan.get());
    ASSERT_NE(df_pp, nullptr);
    EXPECT_TRUE(df_pp->PrefersDynamicFilter());
    EXPECT_TRUE(df_pp->AllowBuildSideFlip());

    const Expression df_eq_res = BinaryExpressionExp(
        df_eq, BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp("dim.k"), BinaryOperation::kLessThan,
                            ColumnValueExp("fact.k")));
    const auto df_res_alts =
        hj->Apply(df_memo, df_root,
                  LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {gl, gr},
                                    .predicate = df_eq_res,
                                    .join_type = 0},
                  df_ch, PhysicalProperties{}, df_ctx);
    ASSERT_FALSE(df_res_alts.empty());
    const PlanBase* res_node = df_res_alts.front().plan.get();
    if (const auto* sel = dynamic_cast<const SelectionPlan*>(res_node)) {
      res_node = sel->Src().get();
    }
    const auto* df_res_pp = dynamic_cast<const ProductPlan*>(res_node);
    ASSERT_NE(df_res_pp, nullptr);
    EXPECT_TRUE(df_res_pp->PrefersDynamicFilter());
    EXPECT_FALSE(df_res_pp->AllowBuildSideFlip());
    ASSERT_SUCCESS(ctx.Abort());
  }
}

TEST_F(ImplementationRulesTest,
       FreeJoinSelectsSkewedCyclicAndRejectsUnsafeOrAcyclic) {
  struct StatsStubPlan final : public PlanBase {
    Schema sc;
    TableStatistics ts;
    StatsStubPlan(Schema s, TableStatistics t)
        : sc(std::move(s)), ts(std::move(t)) {}
    PlanKind NodeKind() const noexcept override { return PlanKind::kValues; }
    const Table* ScanSource() const override { return nullptr; }
    const Schema& GetSchema() const override { return sc; }
    const TableStatistics& GetStats() const override { return ts; }
    size_t AccessRowCount() const override { return ts.Rows(); }
    size_t EmitRowCount() const override { return ts.Rows(); }
    void Dump(std::ostream& o, int) const override { o << sc.Name(); }
    std::string ToString() const override { return std::string(sc.Name()); }
  };
  auto make_edge = [](const char* alias, size_t rows, size_t ndv, size_t linf,
                      ValueType vt = ValueType::kInt64,
                      bool is_unsigned = false,
                      Collation coll = Collation::kBinary) {
    Column src("src", vt);
    Column dst("dst", vt);
    Column w("w", ValueType::kInt64);
    src.SetUnsigned(is_unsigned);
    dst.SetUnsigned(is_unsigned);
    if (vt == ValueType::kVarChar) {
      src.SetCollation(static_cast<uint8_t>(coll));
      dst.SetCollation(static_cast<uint8_t>(coll));
    }
    Schema sc(alias, {src, dst, w});
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    cols.push_back(ColumnStats::FromRawParts(
        vt, rows, 0, ndv, {}, {}, {}, {}, 0.0, 0.0, static_cast<double>(linf),
        8.0, static_cast<uint8_t>(coll), /*norms_exact_upper=*/true));
    cols.push_back(ColumnStats::FromRawParts(
        vt, rows, 0, ndv, {}, {}, {}, {}, 0.0, 0.0, static_cast<double>(linf),
        8.0, static_cast<uint8_t>(coll), /*norms_exact_upper=*/true));
    cols.emplace_back(ValueType::kInt64);
    ts.Assign(rows, std::move(cols), /*layout_generation=*/1,
              /*is_measured=*/true);
    return Plan(std::make_shared<StatsStubPlan>(sc, std::move(ts)));
  };

  // 1. Skewed-hub directed triangle (|E|=730, linf=210 -> binary pair UB 153K
  //    >> triangle AGM 19.7K).
  const Plan e1 = make_edge("e1", 730, 311, 210);
  const Plan e2 = make_edge("e2", 730, 311, 210);
  const Plan e3 = make_edge("e3", 730, 311, 210);
  const auto e12 = std::make_shared<ProductPlan>(
      e1, std::vector<ColumnName>{ColumnName("e1", "dst")}, e2,
      std::vector<ColumnName>{ColumnName("e2", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  e12->ApplyJoinCardinality(1713, std::nullopt, std::nullopt, false, false);
  const Expression tri_root_pred = BinaryExpressionExp(
      MakeEq("e2", "dst", "e3", "src"), BinaryOperation::kAnd,
      MakeEq("e3", "dst", "e1", "src"));
  const auto tri = TryBuildFreeJoinPlan(e12, e3, tri_root_pred, 330.0,
                                        /*external_full_lp_ub=*/19724.0);
  ASSERT_TRUE(tri.has_value());
  const auto* tri_fj = dynamic_cast<const FreeJoinPlan*>(tri->plan.get());
  ASSERT_NE(tri_fj, nullptr);
  EXPECT_EQ(tri_fj->NodeKind(), PlanKind::kFreeJoin);
  EXPECT_EQ(tri_fj->Atoms().size(), 3U);
  EXPECT_EQ(tri_fj->NumVars(), 3U);
  EXPECT_EQ(tri_fj->Levels().size(), 3U);
  EXPECT_EQ(tri_fj->OutputMap().size(), 9U);
  EXPECT_EQ(tri_fj->Residual(), nullptr);
  EXPECT_LT(tri->free_join_cost, tri->binary_inter_cost);
  EXPECT_EQ(tri_fj->ToString().find("FreeJoin"), 0U);
  // Every atom's key_vars must follow global level binding order.
  std::vector<size_t> level_pos(tri_fj->NumVars(), 0);
  for (size_t li = 0; li < tri_fj->Levels().size(); ++li) {
    for (size_t v : tri_fj->Levels()[li].vars) level_pos[v] = li;
  }
  for (const FreeJoinAtom& a : tri_fj->Atoms()) {
    ASSERT_EQ(a.key_vars.size(), a.key_cols.size());
    ASSERT_EQ(a.key_vars.size(), a.key_types.size());
    ASSERT_EQ(a.key_vars.size(), a.key_is_unsigned.size());
    for (size_t k = 1; k < a.key_vars.size(); ++k) {
      EXPECT_LT(level_pos[a.key_vars[k - 1]], level_pos[a.key_vars[k]]);
    }
  }

  // 2. Skewed-hub 4-clique collapses all 6 atoms into one 4-var FreeJoin.
  const Plan c12 = make_edge("e12", 390, 200, 65);
  const Plan c13 = make_edge("e13", 390, 200, 65);
  const Plan c14 = make_edge("e14", 390, 200, 65);
  const Plan c23 = make_edge("e23", 390, 200, 65);
  const Plan c24 = make_edge("e24", 390, 200, 65);
  const Plan c34 = make_edge("e34", 390, 200, 65);
  const Plan j12_13 = std::make_shared<ProductPlan>(
      c12, std::vector<ColumnName>{ColumnName("e12", "src")}, c13,
      std::vector<ColumnName>{ColumnName("e13", "src")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  const Plan j1234 = std::make_shared<ProductPlan>(
      j12_13, std::vector<ColumnName>{ColumnName("e12", "src")}, c14,
      std::vector<ColumnName>{ColumnName("e14", "src")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  const Plan j5 = std::make_shared<ProductPlan>(
      j1234,
      std::vector<ColumnName>{ColumnName("e12", "dst"),
                              ColumnName("e13", "dst")},
      c23,
      std::vector<ColumnName>{ColumnName("e23", "src"),
                              ColumnName("e23", "dst")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  const Plan j6 = std::make_shared<ProductPlan>(
      j5,
      std::vector<ColumnName>{ColumnName("e12", "dst"),
                              ColumnName("e14", "dst")},
      c24,
      std::vector<ColumnName>{ColumnName("e24", "src"),
                              ColumnName("e24", "dst")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  const Expression k4_pred = BinaryExpressionExp(
      MakeEq("e13", "dst", "e34", "src"), BinaryOperation::kAnd,
      MakeEq("e14", "dst", "e34", "dst"));
  const auto k4 = TryBuildFreeJoinPlan(j6, c34, k4_pred, 45.0,
                                       /*external_full_lp_ub=*/152100.0,
                                       /*external_binary_inter_ub=*/1647750.0);
  ASSERT_TRUE(k4.has_value());
  const auto* k4_fj = dynamic_cast<const FreeJoinPlan*>(k4->plan.get());
  ASSERT_NE(k4_fj, nullptr);
  EXPECT_EQ(k4_fj->Atoms().size(), 6U);
  EXPECT_EQ(k4_fj->NumVars(), 4U);
  EXPECT_EQ(k4_fj->Levels().size(), 4U);

  // 3. Acyclic chain (3 atoms, 2 vars) rejected by GYO cyclicity check.
  EXPECT_FALSE(
      TryBuildFreeJoinPlan(e12, e3, MakeEq("e2", "dst", "e3", "src"), 100.0)
          .has_value());

  // 4. Safety guards: DOUBLE, und:ci, signed/unsigned mismatch, volatile.
  EXPECT_FALSE(IsFreeJoinHashableKeyType(ValueType::kDouble, Collation::kNone));
  EXPECT_FALSE(IsFreeJoinHashableKeyType(ValueType::kVarChar,
                                         Collation::kCaseInsensitive));
  EXPECT_TRUE(
      IsFreeJoinHashableKeyType(ValueType::kVarChar, Collation::kBinary));
  const Plan u1 = make_edge("u1", 730, 311, 210, ValueType::kInt64, true);
  const Plan u12 = std::make_shared<ProductPlan>(
      u1, std::vector<ColumnName>{ColumnName("u1", "dst")}, e2,
      std::vector<ColumnName>{ColumnName("e2", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  EXPECT_FALSE(TryBuildFreeJoinPlan(u12, e3, tri_root_pred, 330.0).has_value());
  const Expression volatile_pred = BinaryExpressionExp(
      tri_root_pred, BinaryOperation::kAnd,
      BinaryExpressionExp(std::make_shared<FunctionCallExpression>(
                              "RAND", std::vector<Expression>{}),
                          BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0.0))));
  EXPECT_FALSE(TryBuildFreeJoinPlan(e12, e3, volatile_pred, 330.0).has_value());

  // 5. Non-skewed uniform triangle (linf=1 -> binary pair UB 730) is either
  //    pruned by the sanity gate or priced strictly above the binary join so
  //    Cascades stays on binary joins.
  const Plan s1 = make_edge("s1", 730, 730, 1);
  const Plan s2 = make_edge("s2", 730, 730, 1);
  const Plan s3 = make_edge("s3", 730, 730, 1);
  const auto s12 = std::make_shared<ProductPlan>(
      s1, std::vector<ColumnName>{ColumnName("s1", "dst")}, s2,
      std::vector<ColumnName>{ColumnName("s2", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  s12->ApplyJoinCardinality(730, std::nullopt, std::nullopt, true, true);
  const Expression s_pred = BinaryExpressionExp(
      MakeEq("s2", "dst", "s3", "src"), BinaryOperation::kAnd,
      MakeEq("s3", "dst", "s1", "src"));
  const auto uni = TryBuildFreeJoinPlan(s12, s3, s_pred, 100.0);
  EXPECT_TRUE(!uni.has_value() || uni->free_join_cost > uni->binary_inter_cost);

  // 6. ProductPlan::ResidualNote() is preserved on FreeJoinPlan::Residual().
  const auto e12_res = std::make_shared<ProductPlan>(
      e1, std::vector<ColumnName>{ColumnName("e1", "dst")}, e2,
      std::vector<ColumnName>{ColumnName("e2", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  e12_res->ApplyJoinCardinality(1713, std::nullopt, std::nullopt, false, false);
  const Expression res_note = BinaryExpressionExp(
      ColumnValueExp(ColumnName("e1", "w")), BinaryOperation::kGreaterThan,
      ColumnValueExp(ColumnName("e2", "w")));
  e12_res->SetJoinNotes({false}, res_note);
  const auto tri_res = TryBuildFreeJoinPlan(e12_res, e3, tri_root_pred, 330.0,
                                            /*external_full_lp_ub=*/19724.0);
  ASSERT_TRUE(tri_res.has_value());
  ASSERT_NE(dynamic_cast<const FreeJoinPlan*>(tri_res->plan.get())->Residual(),
            nullptr);

  // 7. Disconnected 4th atom joined only by non-equi / cross predicate
  // rejected.
  const Plan e4 = make_edge("e4", 730, 311, 210);
  const Expression non_equi = BinaryExpressionExp(
      ColumnValueExp(ColumnName("e1", "w")), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("e4", "w")));
  EXPECT_FALSE(
      TryBuildFreeJoinPlan(tri->plan, e4, non_equi, 100.0).has_value());

  // 8. Duplicate/ambiguous column name inside an atom schema is rejected.
  {
    Column d1("src", ValueType::kInt64);
    Column d2("src", ValueType::kInt64);
    Column dw("w", ValueType::kInt64);
    Schema dup_sc("d1", {d1, d2, dw});
    TableStatistics dup_ts(dup_sc);
    dup_ts.Assign(
        730,
        {ColumnStats::FromRawParts(ValueType::kInt64, 730, 0, 311, {}, {}, {},
                                   {}, 0.0, 0.0, 210.0, 8.0, 1, true),
         ColumnStats::FromRawParts(ValueType::kInt64, 730, 0, 311, {}, {}, {},
                                   {}, 0.0, 0.0, 210.0, 8.0, 1, true),
         ColumnStats(ValueType::kInt64)},
        1, true);
    const Plan d_plan = std::make_shared<StatsStubPlan>(dup_sc, dup_ts);
    const auto d12 = std::make_shared<ProductPlan>(
        d_plan, std::vector<ColumnName>{ColumnName("d1", "src")}, e2,
        std::vector<ColumnName>{ColumnName("e2", "src")},
        HashJoinMode::kInMemory, JoinKind::kInner);
    EXPECT_FALSE(
        TryBuildFreeJoinPlan(d12, e3, tri_root_pred, 330.0).has_value());
  }

  // 9. JOIN-08: Unanalyzed uniform triangle must NOT fall back to ri*rj
  //    Cartesian blowup, and PreferDynamicFilter() on a child join must not
  //    block FreeJoin decomposition.
  {
    auto make_unanalyzed = [](const char* alias, size_t rows) {
      Schema sc(alias, {Column("src", ValueType::kInt64),
                        Column("dst", ValueType::kInt64),
                        Column("w", ValueType::kInt64)});
      TableStatistics ts(sc);
      ts.Assign(rows,
                {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64),
                 ColumnStats(ValueType::kInt64)},
                1, false);
      return Plan(std::make_shared<StatsStubPlan>(sc, std::move(ts)));
    };
    const Plan n1 = make_unanalyzed("n1", 730);
    const Plan n2 = make_unanalyzed("n2", 730);
    const Plan n3 = make_unanalyzed("n3", 730);
    const auto n12 = std::make_shared<ProductPlan>(
        n1, std::vector<ColumnName>{ColumnName("n1", "dst")}, n2,
        std::vector<ColumnName>{ColumnName("n2", "src")},
        HashJoinMode::kInMemory, JoinKind::kInner);
    n12->ApplyJoinCardinality(730, std::nullopt, std::nullopt, false, false);
    const Expression n_pred = BinaryExpressionExp(
        MakeEq("n2", "dst", "n3", "src"), BinaryOperation::kAnd,
        MakeEq("n3", "dst", "n1", "src"));
    EXPECT_FALSE(TryBuildFreeJoinPlan(n12, n3, n_pred, 100.0).has_value());

    const auto e12_df = std::make_shared<ProductPlan>(
        e1, std::vector<ColumnName>{ColumnName("e1", "dst")}, e2,
        std::vector<ColumnName>{ColumnName("e2", "src")},
        HashJoinMode::kInMemory, JoinKind::kInner);
    e12_df->ApplyJoinCardinality(1713, std::nullopt, std::nullopt, false,
                                 false);
    e12_df->PreferDynamicFilter(/*build_left=*/false);
    EXPECT_TRUE(e12_df->HasExplicitBuildSide());
    EXPECT_FALSE(e12_df->HasPinnedBuildSide());
    EXPECT_TRUE(TryBuildFreeJoinPlan(e12_df, e3, tri_root_pred, 330.0, 19724.0)
                    .has_value());

    // Duplicate-key triangle (low NDV product) without external AGM bound
    // does not assume linf=1.
    const Plan dup1 = make_edge("dup1", 730, 5, 210);
    const Plan dup2 = make_edge("dup2", 730, 5, 210);
    const Plan dup3 = make_edge("dup3", 730, 5, 210);
    const auto dup12 = std::make_shared<ProductPlan>(
        dup1, std::vector<ColumnName>{ColumnName("dup1", "dst")}, dup2,
        std::vector<ColumnName>{ColumnName("dup2", "src")},
        HashJoinMode::kInMemory, JoinKind::kInner);
    dup12->ApplyJoinCardinality(1713, std::nullopt, std::nullopt, false, false);
    const Expression dup_pred = BinaryExpressionExp(
        MakeEq("dup2", "dst", "dup3", "src"), BinaryOperation::kAnd,
        MakeEq("dup3", "dst", "dup1", "src"));
    EXPECT_FALSE(
        TryBuildFreeJoinPlan(dup12, dup3, dup_pred, 330.0).has_value());
    // Parallel OocFreeJoinSource scales alongside binary HashJoin when resident
    // tries fit the memory grant.
    const auto tri_par =
        TryBuildFreeJoinPlan(e12, e3, tri_root_pred, 330.0, 19724.0,
                             std::nullopt, /*binary_dop_factor=*/0.1);
    ASSERT_TRUE(tri_par.has_value());
    EXPECT_LT(tri_par->free_join_cost, tri->free_join_cost);
  }
}

TEST_F(ImplementationRulesTest,
       GroupedDynamicFilterAcceptsSubsetKeysAndScalesFilteredBuild) {
  auto make_stats = [](const Schema& sc, size_t rows,
                       std::vector<size_t> ndvs) {
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(ndvs.size());
    for (size_t ndv : ndvs) {
      cols.push_back(ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, ndv,
                                               {}, {}, {}, {}, 0.0, 0.0, 10.0,
                                               8.0, 1, true));
    }
    ts.Assign(rows, std::move(cols), 1, true);
    return ts;
  };
  const Schema dim_sc("dim", {Column("k1", ValueType::kInt64)});
  const Schema fact_sc("fact", {Column("k1", ValueType::kInt64),
                                Column("k2", ValueType::kInt64)});
  // Build stats remain at base rows (1000) while EmitRowCount = 60 (filtered).
  struct FilteredStubPlan final : public PlanBase {
    Schema sc;
    TableStatistics ts;
    size_t access_rows;
    size_t emit_rows;
    FilteredStubPlan(Schema s, TableStatistics t, size_t acc, size_t em)
        : sc(std::move(s)), ts(std::move(t)), access_rows(acc), emit_rows(em) {}
    PlanKind NodeKind() const noexcept override { return PlanKind::kFullScan; }
    const Table* ScanSource() const override { return nullptr; }
    const Schema& GetSchema() const override { return sc; }
    const TableStatistics& GetStats() const override { return ts; }
    size_t AccessRowCount() const override { return access_rows; }
    size_t EmitRowCount() const override { return emit_rows; }
    void Dump(std::ostream& o, int) const override { o << sc.Name(); }
    std::string ToString() const override { return std::string(sc.Name()); }
  };
  const Plan dim = std::make_shared<FilteredStubPlan>(
      dim_sc, make_stats(dim_sc, 1000, {500}), 1000, 60);
  const Plan fact = std::make_shared<FilteredStubPlan>(
      fact_sc, make_stats(fact_sc, 10000, {100, 20}), 10000, 10000);
  AggregatePayload payload;
  payload.group_keys = {
      NamedExpression("k1", ColumnValueExp(ColumnName("fact", "k1"))),
      NamedExpression("k2", ColumnValueExp(ColumnName("fact", "k2")))};
  payload.estimated_groups = 2000.0;
  const Plan agg =
      std::make_shared<HashAggregatePlan>(fact, std::move(payload));

  Memo memo;
  const GroupId root = memo.Build({"dim", "fact"});
  const GroupId gl = memo.EnsureGroup({"dim"});
  const GroupId gr = memo.EnsureGroup({"fact"});
  LogicalExpression le = memo.Get(root).expressions.front();
  le.operation = LogicalOperator::kJoin;
  le.join_type = 0;
  le.predicate = MakeEq("dim", "k1", "fact", "k1");
  RuleContext rctx;
  rctx.operator_memory_budget_bytes = size_t{1} << 30;
  const std::vector<BestPlan> children{
      BestPlan{.plan = dim, .estimated_rows = 60.0, .group = gl},
      BestPlan{.plan = agg, .estimated_rows = 2000.0, .group = gr}};
  const auto alts =
      FindRule("hash_join")
          .Apply(memo, root, le, children, PhysicalProperties{}, rctx);
  ASSERT_FALSE(alts.empty());
  const auto prod = std::dynamic_pointer_cast<ProductPlan>(alts[0].plan);
  ASSERT_NE(prod, nullptr);
  EXPECT_TRUE(prod->PrefersDynamicFilter());
  EXPECT_TRUE(prod->DynamicFilterBuildsLeft());
}

TEST_F(ImplementationRulesTest,
       JoinAlternativesComparesBothDfSidesAndPricesIeJoinSpill) {
  struct ScanStubPlan final : public PlanBase {
    Schema sc;
    TableStatistics ts;
    ScanStubPlan(Schema s, TableStatistics t)
        : sc(std::move(s)), ts(std::move(t)) {}
    PlanKind NodeKind() const noexcept override { return PlanKind::kFullScan; }
    const Table* ScanSource() const override { return nullptr; }
    const Schema& GetSchema() const override { return sc; }
    const TableStatistics& GetStats() const override { return ts; }
    size_t AccessRowCount() const override { return ts.Rows(); }
    size_t EmitRowCount() const override { return ts.Rows(); }
    void Dump(std::ostream& o, int) const override { o << sc.Name(); }
    std::string ToString() const override { return std::string(sc.Name()); }
  };
  auto make_tbl = [](const char* alias, size_t rows, size_t ndv) {
    Schema sc(alias,
              {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64),
               Column("b", ValueType::kInt64)});
    TableStatistics ts(sc);
    ts.Assign(
        rows,
        {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, ndv, {}, {}, {},
                                   {}, 0.0, 0.0, 10.0, 8.0, 1, true),
         ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64)},
        1, true);
    return Plan(std::make_shared<ScanStubPlan>(sc, std::move(ts)));
  };
  // Semi-join where left (1000 rows, ndv=1000) vs right (200 rows, ndv=5):
  // both sides pass CanAcceptDynamicFilterProbe; building DF on the smaller,
  // much more selective right side must beat building DF on left.
  const Plan lp = make_tbl("dim", 1000, 1000);
  const Plan rp = make_tbl("fact", 200, 5);
  {
    Memo memo;
    const GroupId root = memo.Build({"dim", "fact"});
    const GroupId gl = memo.EnsureGroup({"dim"});
    const GroupId gr = memo.EnsureGroup({"fact"});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kSemiJoin;
    le.join_type = 0;
    le.predicate = MakeEq("dim", "k", "fact", "k");
    RuleContext rctx;
    rctx.operator_memory_budget_bytes = size_t{1} << 30;
    const std::vector<BestPlan> children{
        BestPlan{.plan = lp, .estimated_rows = 1000.0, .group = gl},
        BestPlan{.plan = rp, .estimated_rows = 200.0, .group = gr}};
    const auto alts =
        FindRule("hash_join")
            .Apply(memo, root, le, children, PhysicalProperties{}, rctx);
    ASSERT_FALSE(alts.empty());
    const auto prod = std::dynamic_pointer_cast<ProductPlan>(alts[0].plan);
    ASSERT_NE(prod, nullptr);
    EXPECT_TRUE(prod->PrefersDynamicFilter());
    EXPECT_FALSE(prod->DynamicFilterBuildsLeft());
  }

  // IEJoin multi-block spill cost increases sharply when memory budget shrinks.
  const Plan il = make_tbl("il", 10000, 1000);
  const Plan ir = make_tbl("ir", 10000, 1000);
  const Expression ie_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("il", "a")),
                          BinaryOperation::kLessThan,
                          ColumnValueExp(ColumnName("ir", "a"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("il", "b")),
                          BinaryOperation::kGreaterThan,
                          ColumnValueExp(ColumnName("ir", "b"))));
  auto run_ie = [&](size_t budget) {
    Memo memo;
    const GroupId root = memo.Build({"il", "ir"});
    const GroupId gl = memo.EnsureGroup({"il"});
    const GroupId gr = memo.EnsureGroup({"ir"});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.join_type = 0;
    le.predicate = ie_pred;
    RuleContext rctx;
    rctx.operator_memory_budget_bytes = budget;
    const std::vector<BestPlan> children{
        BestPlan{.plan = il, .estimated_rows = 10000.0, .group = gl},
        BestPlan{.plan = ir, .estimated_rows = 10000.0, .group = gr}};
    return FindRule("band_join")
        .Apply(memo, root, le, children, PhysicalProperties{}, rctx);
  };
  const auto ie_big = run_ie(size_t{1} << 30);
  const auto ie_small = run_ie(size_t{64} << 10);
  ASSERT_EQ(ie_big.size(), 1U);
  ASSERT_EQ(ie_small.size(), 1U);
  EXPECT_DOUBLE_EQ(ie_big[0].cost_breakdown.spill_io, 0.0);
  EXPECT_GT(ie_small[0].cost_breakdown.spill_io, 0.0);
  EXPECT_GT(ie_small[0].local_cost, ie_big[0].local_cost);
}

TEST_F(ImplementationRulesTest,
       NonInnerResidualKeepsIsNotNullGuardWhenSiblingMayThrow) {
  const Schema lsc("l", {Column("k", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Plan lp = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan rp = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  Memo memo;
  memo.RegisterBaseRelation("l");
  memo.RegisterBaseRelation("r");
  ASSIGN_OR_ASSERT_FAIL(GroupId, lg, memo.TryEnsureGroup({"l"}));
  ASSIGN_OR_ASSERT_FAIL(GroupId, rg, memo.TryEnsureGroup({"r"}));
  const Expression equi = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("r", "k")));
  const Expression not_null = UnaryExpressionExp(
      ColumnValueExp(ColumnName("l", "k")), UnaryOperation::kIsNotNull);
  const Expression may_throw = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide,
                          ColumnValueExp(ColumnName("r", "v"))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
  const LogicalExpression loj_throwing{
      .operation = LogicalOperator::kOuterJoin,
      .children = {lg, rg},
      .predicate = BinaryExpressionExp(
          BinaryExpressionExp(equi, BinaryOperation::kAnd, not_null),
          BinaryOperation::kAnd, may_throw),
      .join_type = 0};
  const LogicalExpression loj_safe{
      .operation = LogicalOperator::kOuterJoin,
      .children = {lg, rg},
      .predicate = BinaryExpressionExp(equi, BinaryOperation::kAnd, not_null),
      .join_type = 0};
  ASSIGN_OR_ASSERT_FAIL(GroupId, root, memo.TryEnsureGroup({"l", "r"}));
  const std::vector<BestPlan> children{
      BestPlan{.plan = lp, .estimated_rows = 4.0},
      BestPlan{.plan = rp, .estimated_rows = 4.0}};
  const ImplementationRule& hj = FindRule("hash_join");

  const auto throwing_alts =
      hj.Apply(memo, root, loj_throwing, children, PhysicalProperties{},
               RuleContext::Empty());
  ASSERT_FALSE(throwing_alts.empty());
  const auto throwing_prod =
      std::dynamic_pointer_cast<ProductPlan>(throwing_alts[0].plan);
  ASSERT_NE(throwing_prod, nullptr);
  ASSERT_NE(throwing_prod->ResidualNote(), nullptr);
  EXPECT_NE(throwing_prod->ResidualNote()->ToString().find("IS NOT NULL"),
            std::string::npos);

  const auto safe_alts = hj.Apply(memo, root, loj_safe, children,
                                  PhysicalProperties{}, RuleContext::Empty());
  ASSERT_FALSE(safe_alts.empty());
  const auto safe_prod =
      std::dynamic_pointer_cast<ProductPlan>(safe_alts[0].plan);
  ASSERT_NE(safe_prod, nullptr);
  EXPECT_EQ(safe_prod->ResidualNote(), nullptr);
}

TEST_F(ImplementationRulesTest,
       StatsFilterCacheMatchesUncachedAndRespectsCollationAndSamples) {
  const std::string path = "stats_fcache_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("sfc_t", {Column("id", ValueType::kInt64),
                                         Column("tag", ValueType::kVarChar),
                                         Column("x", ValueType::kInt64),
                                         Column("y", ValueType::kInt64)}))
            .GetStatus());
    Column ci_tag("tag", ValueType::kVarChar);
    ci_tag.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("sfc_ci", {Column("id", ValueType::kInt64), ci_tag,
                                     Column("x", ValueType::kInt64),
                                     Column("y", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "sfc_t"));
    ASSIGN_OR_ASSERT_FAIL(Table, ci_tbl, db->GetTable(ctx, "sfc_ci"));
    for (int64_t i = 0; i < 120; ++i) {
      const Row r({Value(i), Value(i % 2 == 0 ? "Abc" : "abc"), Value(i % 10),
                   Value(i)});
      ASSERT_SUCCESS(tbl.Insert(ctx.txn_, r).GetStatus());
      ASSERT_SUCCESS(ci_tbl.Insert(ctx.txn_, r).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext st = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(st, "sfc_t"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "sfc_ci"));
    ASSERT_SUCCESS(st.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("sfc_t"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ci_tbl,
                          ctx.GetTable("sfc_ci"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats("sfc_t"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ci_stats,
                          ctx.GetStats("sfc_ci"));
    ASSERT_NE(stats->RowSampleDataPtr(), nullptr);

    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp("sfc_t.x"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{3}))),
        BinaryOperation::kAnd,
        UnaryExpressionExp(ColumnValueExp("sfc_t.id"),
                           UnaryOperation::kIsNotNull));
    const Expression ci_pred =
        BinaryExpressionExp(ColumnValueExp("tag"), BinaryOperation::kEquals,
                            ConstantValueExp(Value("abc")));

    cascades::Memo memo;
    ASSERT_SUCCESS(memo.TryBuild({"sfc_t"}, {{pred, {"sfc_t"}}}).GetStatus());
    const GroupId g = memo.FindGroup({"sfc_t"});
    ASSERT_NE(g, cascades::kInvalidGroup);

    cascades::RuleContext cached_ctx;
    cached_ctx.transaction = &ctx;
    cached_ctx.tables = {{"sfc_t", tbl}, {"sfc_ci", ci_tbl}};
    cached_ctx.statistics = {{"sfc_t", stats}, {"sfc_ci", ci_stats}};
    cached_ctx.scan_projections = {
        {"sfc_t", {NamedExpression("sfc_t.id"), NamedExpression("sfc_t.x")}}};
    cached_ctx.stats_filter_cache = MakeStatsFilterCache();

    cascades::RuleContext uncached_ctx = cached_ctx;
    uncached_ctx.stats_filter_cache.reset();

    const ImplementationRule& fs_rule = FindRule("scan");
    const auto& le = memo.Get(g).expressions[0];
    const auto c_alts =
        fs_rule.Apply(memo, g, le, {}, PhysicalProperties{}, cached_ctx);
    const auto u_alts =
        fs_rule.Apply(memo, g, le, {}, PhysicalProperties{}, uncached_ctx);
    ASSERT_FALSE(c_alts.empty());
    ASSERT_FALSE(u_alts.empty());
    EXPECT_EQ(c_alts[0].plan->EmitRowCount(), u_alts[0].plan->EmitRowCount());
    EXPECT_EQ(c_alts[0].plan->GetStats().Rows(),
              u_alts[0].plan->GetStats().Rows());
    EXPECT_EQ(c_alts[0].plan->GetStats().Columns(),
              u_alts[0].plan->GetStats().Columns());

    // Ensure binary vs und:ci schemas do not collide in StatsFilterCache.
    cascades::Memo m_bin;
    ASSERT_SUCCESS(
        m_bin.TryBuild({"sfc_t"}, {{ci_pred, {"sfc_t"}}}).GetStatus());
    const GroupId gb = m_bin.FindGroup({"sfc_t"});
    cascades::Memo m_ci;
    ASSERT_SUCCESS(
        m_ci.TryBuild({"sfc_ci"}, {{ci_pred, {"sfc_ci"}}}).GetStatus());
    const GroupId gc = m_ci.FindGroup({"sfc_ci"});
    const auto bin_leaf = EstimateLogicalLeafCardinality(
        m_bin, gb, m_bin.Get(gb).expressions[0], cached_ctx);
    const auto ci_leaf = EstimateLogicalLeafCardinality(
        m_ci, gc, m_ci.Get(gc).expressions[0], cached_ctx);
    ASSERT_TRUE(bin_leaf.has_value());
    ASSERT_TRUE(ci_leaf.has_value());
    EXPECT_LT(bin_leaf->rows, ci_leaf->rows);
    EXPECT_DOUBLE_EQ(
        bin_leaf->rows,
        static_cast<double>(stats->Filter(tbl->GetSchema(), ci_pred).Rows()));
    EXPECT_DOUBLE_EQ(
        ci_leaf->rows,
        static_cast<double>(
            ci_stats->Filter(ci_tbl->GetSchema(), ci_pred).Rows()));
    // Ensure distinct parameterless EXISTS subqueries never compare equal.
    const Expression ex1 = MakeExistsSubquery("sfc_t", "id");
    const Expression ex2 = MakeExistsSubquery("sfc_t", "x");
    EXPECT_EQ(ex1->ToString(), ex2->ToString());
    EXPECT_FALSE(cascades::ExprStructEquals(ex1, ex2));
    EXPECT_TRUE(cascades::ExprStructEquals(ex1, ex1));
    EXPECT_FALSE(cascades::ColumnStructEquals(
        tbl->GetSchema().GetColumn(1), ci_tbl->GetSchema().GetColumn(1)));
  }
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest,
       JoinCeCacheSurvivesMemoRevisionBumpAndFiltersSimplePredsAccurately) {
  const std::string path = "jce_rev_sample_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    Column ci_tag("tag", ValueType::kVarChar);
    ci_tag.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("jr_a", {Column("k", ValueType::kInt64),
                                   Column("opt", ValueType::kInt64), ci_tag,
                                   Column("btag", ValueType::kVarChar),
                                   Column("st", ValueType::kStruct)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("jr_b", {Column("k", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("jr_blo", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("jr_sib", {Column("k", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(ctx, "jr_a"));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(ctx, "jr_b"));
    ASSIGN_OR_ASSERT_FAIL(Table, tblo, db->GetTable(ctx, "jr_blo"));
    ASSIGN_OR_ASSERT_FAIL(Table, ts, db->GetTable(ctx, "jr_sib"));
    for (int64_t i = 0; i < 200; ++i) {
      const Value opt = (i % 4 == 0) ? Value() : Value(i % 10);
      const Value tag = (i % 2 == 0) ? Value("Hit") : Value("hit");
      const Value btag = (i < 100) ? Value("Hit") : Value("miss");
      const Value st =
          (i < 100) ? Value::Struct({{"a", Value(int64_t{1})}, {"b", Value()}})
                    : Value::Struct(
                          {{"a", Value(int64_t{2})}, {"b", Value(int64_t{3})}});
      ASSERT_SUCCESS(
          ta.Insert(ctx.txn_, Row({Value(i), opt, tag, btag, st})).GetStatus());
      ASSERT_SUCCESS(
          tb.Insert(ctx.txn_, Row({Value(i), Value(i % 5)})).GetStatus());
      if (i < 100) {
        ASSERT_SUCCESS(tblo.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
      }
      ASSERT_SUCCESS(ts.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext st = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(st, "jr_a"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "jr_b"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "jr_blo"));
    ASSERT_SUCCESS(db->RefreshStatistics(st, "jr_sib"));
    ASSERT_SUCCESS(st.PreCommit());
  }
  TransactionContext ctx = db->BeginContext();
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, ctx.GetTable("jr_a"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ctx.GetTable("jr_b"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tblo, ctx.GetTable("jr_blo"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ts, ctx.GetTable("jr_sib"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, raw_sa,
                          ctx.GetStats("jr_a"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, raw_sb,
                          ctx.GetStats("jr_b"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, raw_sblo,
                          ctx.GetStats("jr_blo"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, raw_ss,
                          ctx.GetStats("jr_sib"));
    auto sa = std::make_shared<TableStatistics>(*raw_sa);
    auto sb = std::make_shared<TableStatistics>(*raw_sb);
    auto sblo = std::make_shared<TableStatistics>(*raw_sblo);
    auto ss = std::make_shared<TableStatistics>(*raw_ss);
    sa->SetExtendedStats({});
    sb->SetExtendedStats({});
    sblo->SetExtendedStats({});
    ss->SetExtendedStats({});

    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("jr_a.k"), BinaryOperation::kEquals,
                            ColumnValueExp("jr_b.k"));
    const Expression f_nn = UnaryExpressionExp(ColumnValueExp("jr_a.opt"),
                                               UnaryOperation::kIsNotNull);
    const Expression f_rng = BinaryExpressionExp(
        ColumnValueExp("jr_a.opt"), BinaryOperation::kLessThan,
        ConstantValueExp(Value(int64_t{5})));
    const Expression f_ci = BinaryExpressionExp(ColumnValueExp("jr_a.tag"),
                                                BinaryOperation::kEquals,
                                                ConstantValueExp(Value("HIT")));
    // Explicit und:ci literal on binary column must not use column collation.
    const Value ci_lit =
        ApplyCollation(Value("HIT"), Collation::kCaseInsensitive);
    const Expression f_btag_ci =
        BinaryExpressionExp(ColumnValueExp("jr_a.btag"),
                            BinaryOperation::kEquals, ConstantValueExp(ci_lit));
    const Expression f_btag_plain = BinaryExpressionExp(
        ColumnValueExp("jr_a.btag"), BinaryOperation::kEquals,
        ConstantValueExp(Value("HIT")));
    EXPECT_FALSE(cascades::ExprStructEquals(f_btag_ci, f_btag_plain));
    const Expression f_k_hi = BinaryExpressionExp(
        ColumnValueExp("jr_a.k"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{100})));
    // STRUCT containing NULL must follow 3VL (UNKNOWN/false), not OrderBy eq.
    const Expression f_st_eq = BinaryExpressionExp(
        ColumnValueExp("jr_a.st"), BinaryOperation::kEquals,
        ConstantValueExp(
            Value::Struct({{"a", Value(int64_t{1})}, {"b", Value()}})));
    const Expression f_st_or =
        BinaryExpressionExp(f_st_eq, BinaryOperation::kOr, f_k_hi);
    const Expression f_btag_ci_or =
        BinaryExpressionExp(f_btag_ci, BinaryOperation::kOr, f_k_hi);
    const Expression f_btag_plain_or =
        BinaryExpressionExp(f_btag_plain, BinaryOperation::kOr, f_k_hi);
    const Expression eq_lo =
        BinaryExpressionExp(ColumnValueExp("jr_a.k"), BinaryOperation::kEquals,
                            ColumnValueExp("jr_blo.k"));

    cascades::Memo m;
    ASSERT_SUCCESS(
        m.TryBuild({"jr_a", "jr_b", "jr_sib"}, {{eq, {"jr_a", "jr_b"}},
                                                {f_nn, {"jr_a"}},
                                                {f_rng, {"jr_a"}},
                                                {f_ci, {"jr_a"}}})
            .GetStatus());
    // Pre-flag sibling base group before PrimeJoinCeCache (B6).
    const GroupId sib_g = m.FindGroup({"jr_sib"});
    ASSERT_NE(sib_g, cascades::kInvalidGroup);
    m.Get(sib_g).sample_barrier = true;

    cascades::RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {
        {"jr_a", ta}, {"jr_b", tb}, {"jr_blo", tblo}, {"jr_sib", ts}};
    rctx.statistics = {
        {"jr_a", sa}, {"jr_b", sb}, {"jr_blo", sblo}, {"jr_sib", ss}};
    auto cache = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*cache, m, {"jr_a", "jr_b", "jr_sib"}, {eq},
                                 rctx, true));
    EXPECT_EQ(cache->lp_build_count, 1U);

    // Unrelated Memo revision bump + pre-flagged sibling must reuse cache.
    const GroupId root = m.FindGroup({"jr_a", "jr_b", "jr_sib"});
    ASSERT_NE(root, cascades::kInvalidGroup);
    LogicalExpression extra = m.Get(root).expressions[0];
    ASSERT_EQ(extra.children.size(), 2U);
    std::swap(extra.children[0], extra.children[1]);
    ASSERT_TRUE(m.TryAddExpression(root, std::move(extra)).HasValue());
    const JoinCeOutcome o = TryEvalCachedOrLocalJoinCeAndLpBound(
        cache, m, {"jr_a", "jr_b"}, {eq}, m.RelBits({"jr_a", "jr_b"}),
        /*untagged=*/true, /*want_ce=*/true, /*want_lp=*/true, rctx);
    EXPECT_EQ(cache->lp_build_count, 1U);
    EXPECT_EQ(o.ce.source, JoinCeSource::kFactorJoin);
    EXPECT_GT(o.ce.rows, 40.0);
    EXPECT_LT(o.ce.rows, 140.0);

    // Refresh triggered with want_lp=false must not downgrade want_lp=true.
    ++m.Get(m.FindGroup({"jr_a"})).filter_version;
    (void)TryEvalCachedOrLocalJoinCeAndLpBound(
        cache, m, {"jr_a", "jr_b"}, {eq}, m.RelBits({"jr_a", "jr_b"}),
        /*untagged=*/true, /*want_ce=*/true, /*want_lp=*/false, rctx);
    EXPECT_TRUE(cache->want_lp);
    EXPECT_NE(cache->lp_snap, nullptr);
    EXPECT_EQ(cache->lp_build_count, 2U);

    // Explicit und:ci vs plain literal on binary btag must not collide in
    // FilteredSampleCache or SimpleBinPred; jr_blo contains k in [0, 99].
    auto shared_lo_cache = MakeJoinCeCache();
    uint64_t lo_fv = 1;
    auto run_lo_filter = [&](const Expression& pred) {
      cascades::Memo ml;
      EXPECT_SUCCESS(
          ml.TryBuild({"jr_a", "jr_blo"},
                      {{eq_lo, {"jr_a", "jr_blo"}}, {pred, {"jr_a"}}})
              .GetStatus());
      // Distinct Memos share `shared_lo_cache`, so mimic per-Memo filter
      // invalidation so PrimeJoinCeCache refreshes `ce_snap` while reusing
      // `FilteredSampleCache`.
      ml.Get(ml.FindGroup({"jr_a"})).filter_version = lo_fv++;
      EXPECT_TRUE(PrimeJoinCeCache(*shared_lo_cache, ml, {"jr_a", "jr_blo"},
                                   {eq_lo}, rctx, false));
      return EvalCachedJoinCeAndLpBound(
          *shared_lo_cache, ml.RelBits({"jr_a", "jr_blo"}), true, false);
    };
    const JoinCeOutcome o_btag_ci = run_lo_filter(f_btag_ci_or);
    const JoinCeOutcome o_btag_plain = run_lo_filter(f_btag_plain_or);
    const JoinCeOutcome o_btag_ci_reused = run_lo_filter(f_btag_ci_or);
    EXPECT_GT(o_btag_ci.ce.rows, 50.0);
    EXPECT_LT(o_btag_plain.ce.rows, 5.0);
    EXPECT_DOUBLE_EQ(o_btag_ci_reused.ce.rows, o_btag_ci.ce.rows);

    // STRUCT with NULL must not match via SimpleBinPred OrderBy fallback.
    const JoinCeOutcome o_st = run_lo_filter(f_st_or);
    EXPECT_LT(o_st.ce.rows, 5.0);
  }
  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest,
       NonInnerJoinDoesNotExtractEquiKeysPastThrowingConjunct) {
  const Plan lp = MakeValuesLeaf("l");
  const Plan rp = MakeValuesLeaf("r");
  const std::vector<BestPlan> children{
      BestPlan{.plan = lp, .estimated_rows = 100.0},
      BestPlan{.plan = rp, .estimated_rows = 100.0}};
  const Expression throwing = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
  const Expression eq = MakeEq("l", "k", "r", "k");
  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  LogicalExpression le = memo.Get(root).expressions.front();
  le.operation = LogicalOperator::kOuterJoin;
  le.join_type = 0;  // LEFT OUTER

  le.predicate = BinaryExpressionExp(throwing, BinaryOperation::kAnd, eq);
  const auto blocked = FindRule("hash_join")
                           .Apply(memo, root, le, children,
                                  PhysicalProperties{}, RuleContext::Empty());
  const auto blocked_merge =
      FindRule("merge_join")
          .Apply(memo, root, le, children, PhysicalProperties{},
                 RuleContext::Empty());
  const auto bnl_fallback =
      FindRule("nested_loop_join")
          .Apply(memo, root, le, children, PhysicalProperties{},
                 RuleContext::Empty());
  le.predicate = BinaryExpressionExp(eq, BinaryOperation::kAnd, throwing);
  const auto allowed = FindRule("hash_join")
                           .Apply(memo, root, le, children,
                                  PhysicalProperties{}, RuleContext::Empty());

  EXPECT_TRUE(blocked.empty());
  EXPECT_TRUE(blocked_merge.empty());
  EXPECT_FALSE(bnl_fallback.empty());
  ASSERT_EQ(allowed.size(), 1U);
  const auto* prod = dynamic_cast<const ProductPlan*>(allowed[0].plan.get());
  ASSERT_NE(prod, nullptr);
  EXPECT_EQ(prod->LeftKeys().size(), 1U);
  EXPECT_NE(prod->ResidualNote(), nullptr);
}

TEST_F(ImplementationRulesTest,
       NullAwareAntiIneligibleForHashFallsBackToNestedLoop) {
  auto make_two_col = [](const std::string& rel) {
    return std::make_shared<ValuesPlan>(
        Schema(rel, {Column(ColumnName(rel, "a"), ValueType::kInt64),
                     Column(ColumnName(rel, "b"), ValueType::kInt64)}),
        std::vector<Row>{});
  };
  const Plan lp = make_two_col("l");
  const Plan rp = make_two_col("r");
  const std::vector<BestPlan> children{
      BestPlan{.plan = lp, .estimated_rows = 100.0},
      BestPlan{.plan = rp, .estimated_rows = 100.0}};
  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  LogicalExpression le = memo.Get(root).expressions.front();
  le.operation = LogicalOperator::kAntiJoin;
  le.join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti);

  const Expression eq_a = MakeEq("l", "a", "r", "a");
  const Expression eq_b = MakeEq("l", "b", "r", "b");
  const Expression lt_b = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "b")), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("r", "b")));
  const Expression ns_a = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "a")), BinaryOperation::kIsNotDistinctFrom,
      ColumnValueExp(ColumnName("r", "a")));
  for (const Expression& bad_pred :
       {BinaryExpressionExp(eq_a, BinaryOperation::kAnd, lt_b),
        BinaryExpressionExp(eq_a, BinaryOperation::kAnd, eq_b), ns_a}) {
    le.predicate = bad_pred;
    EXPECT_TRUE(FindRule("hash_join")
                    .Apply(memo, root, le, children, PhysicalProperties{},
                           RuleContext::Empty())
                    .empty());
    EXPECT_FALSE(FindRule("nested_loop_join")
                     .Apply(memo, root, le, children, PhysicalProperties{},
                            RuleContext::Empty())
                     .empty());
  }

  le.predicate = eq_a;
  EXPECT_FALSE(FindRule("hash_join")
                   .Apply(memo, root, le, children, PhysicalProperties{},
                          RuleContext::Empty())
                   .empty());
  EXPECT_TRUE(FindRule("nested_loop_join")
                  .Apply(memo, root, le, children, PhysicalProperties{},
                         RuleContext::Empty())
                  .empty());
}

TEST_F(ImplementationRulesTest,
       LeftBuildTwoValuedMarkAllowsDynamicFilterAndFullStartupCost) {
  TransactionContext ctx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dim_tbl, ctx.GetTable("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl, ctx.GetTable("fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, dim_st,
                        ctx.GetStats("dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fact_st,
                        ctx.GetStats("fact"));
  const Plan dim_scan = std::make_shared<FullScanPlan>(*dim_tbl, *dim_st);
  const Plan fact_scan = std::make_shared<FullScanPlan>(*fact_tbl, *fact_st);
  Memo memo;
  const GroupId root = memo.Build({"dim", "fact"});
  const GroupId gl = memo.EnsureGroup({"dim"});
  const GroupId gr = memo.EnsureGroup({"fact"});
  LogicalExpression le = memo.Get(root).expressions.front();
  le.operation = LogicalOperator::kJoin;
  le.join_type = static_cast<uint8_t>(JoinKind::kMark);
  le.mark_column = ColumnName("", "__mk");
  le.mark_null_aware = false;
  le.predicate = MakeEq("dim", "k", "fact", "k");
  RuleContext rctx;
  rctx.operator_memory_budget_bytes = size_t{1} << 30;
  const std::vector<BestPlan> ch{
      BestPlan{.plan = dim_scan, .estimated_rows = 5.0, .group = gl},
      BestPlan{.plan = fact_scan, .estimated_rows = 40'000.0, .group = gr}};

  const auto alts = FindRule("hash_join")
                        .Apply(memo, root, le, ch, PhysicalProperties{}, rctx);
  const auto left_alt = std::ranges::find_if(alts, [](const auto& alt) {
    const auto* p = dynamic_cast<const ProductPlan*>(alt.plan.get());
    return p != nullptr && p->BuildLeft();
  });

  ASSERT_NE(left_alt, alts.end());
  const auto* prod = static_cast<const ProductPlan*>(left_alt->plan.get());
  EXPECT_TRUE(prod->PrefersDynamicFilter());
  EXPECT_TRUE(prod->DynamicFilterBuildsLeft());
  ASSERT_TRUE(left_alt->has_startup_cost);
  EXPECT_DOUBLE_EQ(left_alt->startup_cost,
                   ch[0].cost + ch[1].cost + left_alt->local_cost);

  // Null-aware 3VL kMark must never offer left-build DF.
  le.mark_null_aware = true;
  const auto na_alts =
      FindRule("hash_join")
          .Apply(memo, root, le, ch, PhysicalProperties{}, rctx);
  for (const auto& alt : na_alts) {
    const auto* p = dynamic_cast<const ProductPlan*>(alt.plan.get());
    ASSERT_NE(p, nullptr);
    EXPECT_FALSE(p->PrefersDynamicFilter() && p->DynamicFilterBuildsLeft());
  }
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest,
       FreeJoinStartupCostParallelDopSpillAndPropagatedStats) {
  struct StatsStubPlan final : public PlanBase {
    Schema sc;
    TableStatistics ts;
    StatsStubPlan(Schema s, TableStatistics t)
        : sc(std::move(s)), ts(std::move(t)) {}
    PlanKind NodeKind() const noexcept override { return PlanKind::kValues; }
    const Table* ScanSource() const override { return nullptr; }
    const Schema& GetSchema() const override { return sc; }
    const TableStatistics& GetStats() const override { return ts; }
    size_t AccessRowCount() const override { return ts.Rows(); }
    size_t EmitRowCount() const override { return ts.Rows(); }
    void Dump(std::ostream& o, int) const override { o << sc.Name(); }
    std::string ToString() const override { return std::string(sc.Name()); }
  };

  auto make_edge = [](const char* alias, size_t rows, size_t nulls, size_t ndv,
                      size_t linf, int64_t lo, int64_t hi, bool with_fd) {
    Schema sc(alias, {Column("src", ValueType::kInt64),
                      Column("dst", ValueType::kInt64),
                      Column("w", ValueType::kInt64)});
    TableStatistics ts(sc);
    const size_t nn = rows - nulls;
    std::vector<ValueFrequency> lo_vf{{.value = Value(lo), .count = 1}};
    std::vector<ValueFrequency> hi_vf{{.value = Value(hi), .count = 1}};
    std::vector<ColumnStats> cols;
    cols.push_back(ColumnStats::FromRawParts(
        ValueType::kInt64, nn, nulls, ndv, {}, lo_vf, hi_vf, {}, 0.0, 0.0,
        static_cast<double>(linf), 8.0, 0, /*norms_exact_upper=*/true,
        /*is_measured=*/true));
    cols.push_back(ColumnStats::FromRawParts(
        ValueType::kInt64, nn, nulls, ndv, {}, lo_vf, hi_vf, {}, 0.0, 0.0,
        static_cast<double>(linf), 8.0, 0, /*norms_exact_upper=*/true,
        /*is_measured=*/true));
    cols.push_back(ColumnStats::FromRawParts(
        ValueType::kInt64, rows, 0, 50, {}, {}, {}, {}, 0.0, 0.0, 0.0, 16.0, 0,
        /*norms_exact_upper=*/false, /*is_measured=*/true));
    std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>> fds;
    if (with_fd) {
      fds = std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
          std::vector<stats::FunctionalDependencyStat>{
              {.determinant_cols = {0},
               .dependent_col = 2,
               .degree = 1.0,
               .support_rows = static_cast<uint32_t>(rows),
               .exact_full_scan = true}});
    }
    ts.Assign(rows, std::move(cols), /*layout_generation=*/1,
              /*is_measured=*/true, /*row_sample=*/nullptr, std::move(fds));
    auto p = std::make_shared<StatsStubPlan>(sc, std::move(ts));
    PlanExplainInfo ei;
    ei.cumulative_cost = 100.0;
    p->SetExplainInfo(std::move(ei));
    return Plan(std::move(p));
  };

  const Plan e1 = make_edge("e1", 730, 30, 300, 210, 0, 500, /*with_fd=*/true);
  const Plan e2 = make_edge("e2", 730, 20, 120, 210, 50, 400, false);
  const Plan e3 = make_edge("e3", 730, 10, 200, 210, 10, 300, false);
  const auto e12 = std::make_shared<ProductPlan>(
      e1, std::vector<ColumnName>{ColumnName("e1", "dst")}, e2,
      std::vector<ColumnName>{ColumnName("e2", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  e12->ApplyJoinCardinality(1713, std::nullopt, std::nullopt, false, false);
  const Expression tri_root_pred = BinaryExpressionExp(
      MakeEq("e2", "dst", "e3", "src"), BinaryOperation::kAnd,
      MakeEq("e3", "dst", "e1", "src"));

  // 1. Parallel DOP parity: scaling binary HashJoin by DOP=8 must NOT
  //    artificially reject FreeJoin due to a stale dop=1 handicap.
  const double dop8_dfac = 1.0 / cost_model::ParallelSpeedup(8, 0.88);
  const auto tri_dop1 = TryBuildFreeJoinPlan(
      e12, e3, tri_root_pred, 330.0, /*external_full_lp_ub=*/19724.0,
      std::nullopt, /*binary_dop_factor=*/1.0, false, std::nullopt, nullptr,
      /*operator_memory_budget_bytes=*/static_cast<double>(size_t{64} << 20));
  const auto tri_dop8 = TryBuildFreeJoinPlan(
      e12, e3, tri_root_pred, 330.0, /*external_full_lp_ub=*/19724.0,
      std::nullopt, /*binary_dop_factor=*/dop8_dfac, false, std::nullopt,
      nullptr,
      /*operator_memory_budget_bytes=*/static_cast<double>(size_t{64} << 20));
  ASSERT_TRUE(tri_dop1.has_value());
  ASSERT_TRUE(tri_dop8.has_value());
  EXPECT_LT(tri_dop8->free_join_cost, tri_dop1->free_join_cost);
  EXPECT_DOUBLE_EQ(tri_dop8->mem_bw_cost, tri_dop1->mem_bw_cost);
  EXPECT_DOUBLE_EQ(tri_dop8->spill_io_cost, 0.0);

  // 2. Grant overflow fallback: a tiny budget forces spill fallback penalty so
  //    FreeJoin rejects instead of claiming cheap resident tries.
  const auto tri_tiny_budget = TryBuildFreeJoinPlan(
      e12, e3, tri_root_pred, 330.0, /*external_full_lp_ub=*/19724.0,
      std::nullopt, /*binary_dop_factor=*/dop8_dfac, false, std::nullopt,
      nullptr, /*operator_memory_budget_bytes=*/1024.0);
  EXPECT_FALSE(tri_tiny_budget.has_value());

  // 3. Propagated output column stats (not unmeasured MakeSchemaStats).
  const TableStatistics& fjs = tri_dop8->plan->GetStats();
  EXPECT_TRUE(fjs.IsMeasured());
  EXPECT_EQ(fjs.Rows(), 330U);
  ASSERT_EQ(fjs.Columns(), 9U);
  // Join keys: NULLs cleared, NDV tightened to min participating NDV, and
  // [min, max] bounds intersected across participating atoms.
  EXPECT_EQ(fjs.Column(1).NullCount(), 0U);
  EXPECT_EQ(fjs.Column(1).NonNullCount(), 330U);
  EXPECT_LE(fjs.Column(1).Distinct(), 120U);
  ASSERT_FALSE(fjs.Column(1).LowestValues().empty());
  ASSERT_FALSE(fjs.Column(1).HighestValues().empty());
  EXPECT_EQ(fjs.Column(1).LowestValues().front().value, Value(int64_t{50}));
  EXPECT_EQ(fjs.Column(1).HighestValues().back().value, Value(int64_t{400}));
  // Non-key column preserves measured AvgWidthBytes.
  EXPECT_TRUE(fjs.Column(2).IsMeasured());
  EXPECT_DOUBLE_EQ(fjs.Column(2).AvgWidthBytes(), 16.0);
  // Intra-atom functional dependency (e1.src -> e1.w) remaps into output.
  ASSERT_NE(fjs.FunctionalDeps(), nullptr);
  ASSERT_EQ(fjs.FunctionalDeps()->size(), 1U);
  EXPECT_EQ((*fjs.FunctionalDeps())[0].determinant_cols,
            (std::vector<size_t>{0}));
  EXPECT_EQ((*fjs.FunctionalDeps())[0].dependent_col, 2U);

  // 4. Blocking startup_cost and cost_breakdown on the `free_join` rule.
  Memo memo;
  const GroupId root = memo.Build({"e1", "e2", "e3"});
  const GroupId g12 = memo.EnsureGroup({"e1", "e2"});
  const GroupId g3 = memo.EnsureGroup({"e3"});
  LogicalExpression le;
  le.operation = LogicalOperator::kJoin;
  le.join_type = 0;
  le.children = {g12, g3};
  le.predicate = tri_root_pred;
  RuleContext rctx;
  rctx.effective_dop = 4;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  const std::vector<BestPlan> ch{
      BestPlan{
          .plan = e12, .cost = 250.0, .estimated_rows = 1713.0, .group = g12},
      BestPlan{
          .plan = e3, .cost = 100.0, .estimated_rows = 730.0, .group = g3}};
  const auto alts = FindRule("free_join")
                        .Apply(memo, root, le, ch, PhysicalProperties{}, rctx);
  ASSERT_EQ(alts.size(), 1U);
  EXPECT_TRUE(alts[0].has_startup_cost);
  ASSERT_TRUE(alts[0].child_cost_override.has_value());
  const double expected_total =
      *alts[0].child_cost_override + alts[0].local_cost;
  EXPECT_DOUBLE_EQ(alts[0].startup_cost, expected_total);
  EXPECT_GT(alts[0].cost_breakdown.cpu, 0.0);
  EXPECT_DOUBLE_EQ(alts[0].cost_breakdown.total, alts[0].local_cost);
  const cost_model::PlanCost fj_pc{.startup = alts[0].startup_cost,
                                   .total = expected_total};
  EXPECT_DOUBLE_EQ(fj_pc.ScoreForLimit(0.01), expected_total);
}

TEST_F(ImplementationRulesTest,
       CalibratedCostsForBitmapMultiIndexLimitStreamAggAndHashDistinct) {
  // 1. BitmapScan calibrated heap fetch (selective vs high-selectivity,
  //    index bloat, ExternalSorter spill) and MultiIndexCoveringScan inversion
  //    fix (must cost more than a single IndexOnlyScan on the same rows).
  const Schema bm_sc(
      "cal_bm", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
                 Column("c", ValueType::kInt64)});
  {
    TransactionContext wtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(wtx, bm_sc));
    for (int64_t i = 0; i < 4000; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(wtx.txn_, Row({Value(i % 100), Value(i % 40), Value(i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateIndex(
        wtx, "cal_bm",
        IndexSchema("cal_bm_a", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateIndex(
        wtx, "cal_bm",
        IndexSchema("cal_bm_b", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  {
    TransactionContext stx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(stx, "cal_bm"));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  {
    TransactionContext rtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable("cal_bm"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, base_st,
                          rtx.GetStats("cal_bm"));

    auto run_scan =
        [&](const Expression& pred, const std::vector<NamedExpression>& proj,
            const std::shared_ptr<TableStatistics>& st, size_t budget_bytes) {
          Memo memo;
          const GroupId g = memo.Build({"cal_bm"}, {{pred, {"cal_bm"}}});
          const LogicalExpression& le = memo.Get(g).expressions.front();
          RuleContext rctx;
          rctx.transaction = &rtx;
          rctx.tables = {{"cal_bm", tbl}};
          rctx.statistics = {{"cal_bm", st}};
          rctx.effective_dop = 1;
          rctx.operator_memory_budget_bytes = budget_bytes;
          if (!proj.empty()) {
            rctx.scan_projections = {{"cal_bm", proj}};
          }
          return FindRule("scan").Apply(memo, g, le, {}, PhysicalProperties{},
                                        rctx);
        };
    const auto find_kind = [](const std::vector<PlanAlternative>& alts,
                              PlanKind kind) -> const PlanAlternative* {
      for (const auto& alt : alts) {
        const PlanBase* cur = alt.plan.get();
        while (cur != nullptr) {
          if (cur->NodeKind() == kind) {
            return &alt;
          }
          const auto kids = cur->PlanChildren();
          cur = kids.size() == 1 ? kids[0] : nullptr;
        }
      }
      return nullptr;
    };

    const Expression sel_and = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("cal_bm", "a")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1}))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("cal_bm", "b")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1}))));
    const Expression wide_or = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("cal_bm", "a")),
                            BinaryOperation::kLessThan,
                            ConstantValueExp(Value(int64_t{60}))),
        BinaryOperation::kOr,
        BinaryExpressionExp(ColumnValueExp(ColumnName("cal_bm", "b")),
                            BinaryOperation::kLessThan,
                            ConstantValueExp(Value(int64_t{25}))));
    const std::vector<NamedExpression> cover_ab{
        NamedExpression("a", ColumnValueExp(ColumnName("cal_bm", "a"))),
        NamedExpression("b", ColumnValueExp(ColumnName("cal_bm", "b")))};

    const auto sel_alts = run_scan(sel_and, {}, base_st, size_t{64} << 20);
    const auto* sel_bm = find_kind(sel_alts, PlanKind::kBitmapScan);
    const auto* sel_fs = find_kind(sel_alts, PlanKind::kFullScan);
    ASSERT_NE(sel_bm, nullptr);
    ASSERT_NE(sel_fs, nullptr);
    EXPECT_LT(sel_bm->local_cost, sel_fs->local_cost);
    EXPECT_TRUE(sel_bm->cost_breakdown.IsFinite());
    EXPECT_GT(sel_bm->cost_breakdown.rand_io, 0.0);

    const auto wide_alts = run_scan(wide_or, {}, base_st, size_t{64} << 20);
    const auto* wide_bm = find_kind(wide_alts, PlanKind::kBitmapScan);
    const auto* wide_fs = find_kind(wide_alts, PlanKind::kFullScan);
    ASSERT_NE(wide_bm, nullptr);
    ASSERT_NE(wide_fs, nullptr);
    EXPECT_GT(wide_bm->local_cost, wide_fs->local_cost);

    auto make_idx_stat = [](std::string name, uint64_t root_pid,
                            uint64_t entries, uint64_t live) {
      IndexStats s;
      s.index_name = std::move(name);
      s.root_pid = root_pid;
      s.entry_count = entries;
      s.live_entries = live;
      s.tombstone_count = entries - live;
      return s;
    };
    auto bloated_st = std::make_shared<TableStatistics>(*base_st);
    bloated_st->SetIndexStats(
        {make_idx_stat("cal_bm_a",
                       static_cast<uint64_t>(tbl->GetIndex(0).Root()), 16000,
                       4000),
         make_idx_stat("cal_bm_b",
                       static_cast<uint64_t>(tbl->GetIndex(1).Root()), 16000,
                       4000)});
    const auto bloat_alts = run_scan(sel_and, {}, bloated_st, size_t{64} << 20);
    const auto* bloat_bm = find_kind(bloat_alts, PlanKind::kBitmapScan);
    ASSERT_NE(bloat_bm, nullptr);
    EXPECT_GT(bloat_bm->local_cost, sel_bm->local_cost);

    const auto spill_alts = run_scan(wide_or, {}, base_st, size_t{2048});
    const auto* spill_bm = find_kind(spill_alts, PlanKind::kBitmapScan);
    ASSERT_NE(spill_bm, nullptr);
    EXPECT_GT(spill_bm->cost_breakdown.spill_io, 0.0);
    EXPECT_GT(spill_bm->local_cost, wide_bm->local_cost);

    const auto cov_alts =
        run_scan(sel_and, cover_ab, base_st, size_t{64} << 20);
    const auto* cov = find_kind(cov_alts, PlanKind::kMultiIndexCoveringScan);
    ASSERT_NE(cov, nullptr);
    const double single_ios_floor =
        static_cast<double>(cov->plan->AccessRowCount()) * 0.5;
    EXPECT_GT(cov->local_cost, single_ios_floor * 0.5);
    EXPECT_GT(cov->cost_breakdown.seq_io, 0.0);
    EXPECT_GT(cov->cost_breakdown.cpu, 0.0);
    const auto cov_tight = run_scan(sel_and, cover_ab, base_st, size_t{256});
    const auto* cov_sp =
        find_kind(cov_tight, PlanKind::kMultiIndexCoveringScan);
    ASSERT_NE(cov_sp, nullptr);
    EXPECT_GT(cov_sp->cost_breakdown.spill_io, 0.0);
    EXPECT_GT(cov_sp->local_cost, cov->local_cost);

    // Wide range leg paired with a selective equality leg must be costed by
    // EstimateBitmapRangeRows(b < 35) (~3500 rows), not whole-filter live*fsel
    // (~35 rows).
    const Expression eq_and_wide_range = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("cal_bm", "a")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1}))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("cal_bm", "b")),
                            BinaryOperation::kLessThan,
                            ConstantValueExp(Value(int64_t{35}))));
    const auto cov_range_alts =
        run_scan(eq_and_wide_range, cover_ab, base_st, size_t{64} << 20);
    const auto* cov_range =
        find_kind(cov_range_alts, PlanKind::kMultiIndexCoveringScan);
    ASSERT_NE(cov_range, nullptr);
    EXPECT_GT(cov_range->plan->AccessRowCount(), 1000U);
    EXPECT_GT(cov_range->local_cost, cov->local_cost);

    ASSERT_SUCCESS(rtx.Abort());
  }

  // 2. LimitPlan pass-through cost (~0.01/row, cheaper than Selection
  // 0.05/row).
  {
    const Schema sc("lim_t", {Column("a", ValueType::kInt64)});
    const Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    Memo memo;
    const GroupId g = memo.Build({"lim_t"});
    LogicalExpression lim_le{.operation = LogicalOperator::kLimit,
                             .children = {g},
                             .limit_count = size_t{1000}};
    LogicalExpression sel_le{.operation = LogicalOperator::kSelection,
                             .children = {g},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("lim_t", "a")),
                                 BinaryOperation::kGreaterThan,
                                 ConstantValueExp(Value(int64_t{0})))};
    const std::vector<BestPlan> ch{
        BestPlan{.plan = leaf, .cost = 1000.0, .estimated_rows = 10000.0}};
    const auto lim_alts = FindRule("limit").Apply(
        memo, g, lim_le, ch, PhysicalProperties{}, RuleContext::Empty());
    const auto sel_alts = FindRule("selection")
                              .Apply(memo, g, sel_le, ch, PhysicalProperties{},
                                     RuleContext::Empty());

    ASSERT_EQ(lim_alts.size(), 1U);
    ASSERT_EQ(sel_alts.size(), 1U);
    EXPECT_NEAR(lim_alts[0].local_cost,
                1000.0 * cost_model::kDefaultWeights.limit_pass_through, 1e-6);
    EXPECT_LT(lim_alts[0].local_cost, sel_alts[0].local_cost);
    EXPECT_DOUBLE_EQ(lim_alts[0].cost_breakdown.cpu, lim_alts[0].local_cost);
  }

  // 3. Grouped StreamAggregatePlan runs serially (`OocStreamGroupAggSource`):
  //    it beats HashAgg at DOP=1 on pre-ordered input, stays invariant across
  //    DOP, and loses to parallel in-memory HashAgg at DOP=8. Ungrouped global
  //    StreamAggregatePlan lowers to parallel `OocGroupAggSink`, so it scales
  //    with DOP and beats HashAgg at both DOP=1 and DOP=8; HashDistinct scales
  //    with DOP.
  {
    const Schema sc("agg_t", {Column("k", ValueType::kInt64),
                              Column("v", ValueType::kInt64)});
    const Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    const Plan ordered = std::make_shared<SortPlan>(
        leaf, std::vector<SortKey>{SortKey{
                  .expression = ColumnValueExp(ColumnName("agg_t", "k")),
                  .ascending = true,
                  .nulls_first = true}});
    Memo memo;
    const GroupId g = memo.Build({"agg_t"});
    const Expression gk = ColumnValueExp(ColumnName("agg_t", "k"));
    LogicalExpression agg_le{
        .operation = LogicalOperator::kAggregation,
        .children = {g},
        .target_list = {NamedExpression("k", gk),
                        NamedExpression("s", AggregateExpressionExp(
                                                 AggregationType::kSum,
                                                 ColumnValueExp(ColumnName(
                                                     "agg_t", "v"))))},
        .grouping_sets = {gk}};
    const std::vector<BestPlan> ch{
        BestPlan{.plan = ordered, .estimated_rows = 100'000.0, .group = g}};
    RuleContext rctx;
    rctx.effective_dop = 8;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    RuleContext rctx1 = rctx;
    rctx1.effective_dop = 1;

    const auto find_agg = [](const std::vector<PlanAlternative>& alts,
                             AggregationStrategy strat) {
      for (const auto& alt : alts) {
        const auto* ap = dynamic_cast<const AggregationPlan*>(alt.plan.get());
        if (ap != nullptr && ap->Strategy() == strat) return &alt;
      }
      return static_cast<const PlanAlternative*>(nullptr);
    };
    const auto agg_alts1 =
        FindRule("aggregation")
            .Apply(memo, g, agg_le, ch, PhysicalProperties{}, rctx1);
    const auto agg_alts8 =
        FindRule("aggregation")
            .Apply(memo, g, agg_le, ch, PhysicalProperties{}, rctx);
    const PlanAlternative* hash_alt1 =
        find_agg(agg_alts1, AggregationStrategy::kHash);
    const PlanAlternative* stream_alt1 =
        find_agg(agg_alts1, AggregationStrategy::kStream);
    const PlanAlternative* hash_alt8 =
        find_agg(agg_alts8, AggregationStrategy::kHash);
    const PlanAlternative* stream_alt8 =
        find_agg(agg_alts8, AggregationStrategy::kStream);
    ASSERT_NE(hash_alt1, nullptr);
    ASSERT_NE(stream_alt1, nullptr);
    ASSERT_NE(hash_alt8, nullptr);
    ASSERT_NE(stream_alt8, nullptr);
    EXPECT_LT(stream_alt1->local_cost, hash_alt1->local_cost);
    EXPECT_DOUBLE_EQ(stream_alt8->local_cost, stream_alt1->local_cost);
    EXPECT_LT(hash_alt8->local_cost, stream_alt8->local_cost);
    EXPECT_GT(stream_alt8->cost_breakdown.cpu, 0.0);

    LogicalExpression global_agg_le{
        .operation = LogicalOperator::kAggregation,
        .children = {g},
        .target_list = {NamedExpression(
            "s",
            AggregateExpressionExp(AggregationType::kSum,
                                   ColumnValueExp(ColumnName("agg_t", "v"))))}};
    const std::vector<BestPlan> raw_ch{
        BestPlan{.plan = leaf, .estimated_rows = 100'000.0, .group = g}};
    const auto g_alts1 =
        FindRule("aggregation")
            .Apply(memo, g, global_agg_le, raw_ch, PhysicalProperties{}, rctx1);
    const auto g_alts8 =
        FindRule("aggregation")
            .Apply(memo, g, global_agg_le, raw_ch, PhysicalProperties{}, rctx);
    const PlanAlternative* g_hash1 =
        find_agg(g_alts1, AggregationStrategy::kHash);
    const PlanAlternative* g_stream1 =
        find_agg(g_alts1, AggregationStrategy::kStream);
    const PlanAlternative* g_hash8 =
        find_agg(g_alts8, AggregationStrategy::kHash);
    const PlanAlternative* g_stream8 =
        find_agg(g_alts8, AggregationStrategy::kStream);
    ASSERT_NE(g_hash1, nullptr);
    ASSERT_NE(g_stream1, nullptr);
    ASSERT_NE(g_hash8, nullptr);
    ASSERT_NE(g_stream8, nullptr);
    EXPECT_LT(g_stream1->local_cost, g_hash1->local_cost);
    EXPECT_LT(g_stream8->local_cost, g_stream1->local_cost);
    EXPECT_LT(g_stream8->local_cost, g_hash8->local_cost);
    EXPECT_DOUBLE_EQ(g_stream8->cost_breakdown.spill_io, 0.0);
    EXPECT_DOUBLE_EQ(g_stream8->cost_breakdown.startup,
                     g_stream8->cost_breakdown.total);
    EXPECT_NEAR(g_stream8->local_cost / g_stream1->local_cost,
                g_hash8->local_cost / g_hash1->local_cost, 1e-9);

    // Spilling ungrouped global COUNT(DISTINCT v) must charge agg_spill on
    // single-phase StreamAggregatePlan (same OocGroupAggSink as HashAggregate),
    // so two-phase StreamAggregatePlan(DistinctPlan) wins; grouped
    // StreamAggregatePlan stays spill_io == 0.0 and startup == 0.0.
    {
      const Schema cd_sc("cd_t", {Column("v", ValueType::kInt64)});
      Table cd_tbl(cd_sc, 1);
      TableStatistics cd_st(cd_sc);
      cd_st.Assign(
          1'000'000,
          {ColumnStats::FromRawParts(ValueType::kInt64, 1'000'000, 0, 1'000'000,
                                     {}, {}, {}, {}, 0.0, 0.0, 0.0, 8.0)},
          0, true);
      const Plan cd_leaf = std::make_shared<FullScanPlan>(cd_tbl, cd_st);
      const Plan cd_ordered = std::make_shared<SortPlan>(
          cd_leaf, std::vector<SortKey>{SortKey{
                       .expression = ColumnValueExp(ColumnName("cd_t", "v")),
                       .ascending = true,
                       .nulls_first = true}});
      Memo cd_memo;
      const GroupId cd_g = cd_memo.Build({"cd_t"});
      RuleContext cd_rctx;
      cd_rctx.effective_dop = 8;
      cd_rctx.operator_memory_budget_bytes = size_t{32} << 20;

      LogicalExpression cd_le{
          .operation = LogicalOperator::kAggregation,
          .children = {cd_g},
          .target_list = {NamedExpression(
              "cd",
              AggregateExpressionExp(AggregationType::kCount,
                                     ColumnValueExp(ColumnName("cd_t", "v")),
                                     /*distinct=*/true))}};
      const std::vector<BestPlan> cd_ch{BestPlan{
          .plan = cd_leaf, .estimated_rows = 1'000'000.0, .group = cd_g}};
      const auto cd_alts = FindRule("aggregation")
                               .Apply(cd_memo, cd_g, cd_le, cd_ch,
                                      PhysicalProperties{}, cd_rctx);
      const PlanAlternative* cd_hash = nullptr;
      const PlanAlternative* cd_stream_single = nullptr;
      const PlanAlternative* cd_stream_twophase = nullptr;
      for (const auto& alt : cd_alts) {
        const auto* ap = dynamic_cast<const AggregationPlan*>(alt.plan.get());
        if (ap == nullptr) continue;
        if (ap->Strategy() == AggregationStrategy::kHash) {
          cd_hash = &alt;
        } else if (ap->Strategy() == AggregationStrategy::kStream) {
          if (ap->Child() && ap->Child()->NodeKind() == PlanKind::kDistinct) {
            cd_stream_twophase = &alt;
          } else {
            cd_stream_single = &alt;
          }
        }
      }
      ASSERT_NE(cd_hash, nullptr);
      ASSERT_NE(cd_stream_single, nullptr);
      ASSERT_NE(cd_stream_twophase, nullptr);
      EXPECT_GT(cd_hash->cost_breakdown.spill_io, 0.0);
      EXPECT_DOUBLE_EQ(cd_stream_single->cost_breakdown.spill_io,
                       cd_hash->cost_breakdown.spill_io);
      EXPECT_DOUBLE_EQ(cd_stream_single->cost_breakdown.startup,
                       cd_stream_single->local_cost);
      EXPECT_DOUBLE_EQ(cd_stream_single->cost_breakdown.total,
                       cd_stream_single->local_cost);
      EXPECT_DOUBLE_EQ(cd_stream_single->local_cost,
                       cd_stream_single->cost_breakdown.cpu +
                           cd_stream_single->cost_breakdown.spill_io);
      EXPECT_LT(cd_stream_twophase->local_cost, cd_stream_single->local_cost);
      EXPECT_LT(cd_stream_twophase->local_cost, cd_hash->local_cost);

      const Expression cd_gk = ColumnValueExp(ColumnName("cd_t", "v"));
      LogicalExpression grp_spill_le{
          .operation = LogicalOperator::kAggregation,
          .children = {cd_g},
          .target_list = {
              NamedExpression("v", cd_gk),
              NamedExpression(
                  "c", AggregateExpressionExp(AggregationType::kCount, cd_gk))},
          .grouping_sets = {cd_gk}};
      const std::vector<BestPlan> cd_ord_ch{BestPlan{
          .plan = cd_ordered, .estimated_rows = 1'000'000.0, .group = cd_g}};
      const auto grp_alts = FindRule("aggregation")
                                .Apply(cd_memo, cd_g, grp_spill_le, cd_ord_ch,
                                       PhysicalProperties{}, cd_rctx);
      const PlanAlternative* grp_hash =
          find_agg(grp_alts, AggregationStrategy::kHash);
      const PlanAlternative* grp_stream =
          find_agg(grp_alts, AggregationStrategy::kStream);
      ASSERT_NE(grp_hash, nullptr);
      ASSERT_NE(grp_stream, nullptr);
      EXPECT_GT(grp_hash->cost_breakdown.spill_io, 0.0);
      EXPECT_DOUBLE_EQ(grp_stream->cost_breakdown.spill_io, 0.0);
      EXPECT_DOUBLE_EQ(grp_stream->cost_breakdown.startup, 0.0);
    }

    LogicalExpression dist_le{.operation = LogicalOperator::kDistinct,
                              .children = {g}};
    RuleContext ctx1 = rctx;
    ctx1.effective_dop = 1;
    const auto d1 =
        FindRule("distinct").Apply(memo, g, dist_le, raw_ch, {}, ctx1);
    const auto d8 =
        FindRule("distinct").Apply(memo, g, dist_le, raw_ch, {}, rctx);
    const auto find_hd = [](const std::vector<PlanAlternative>& alts) {
      for (const auto& alt : alts) {
        if (alt.plan->NodeKind() == PlanKind::kDistinct) return &alt;
      }
      return static_cast<const PlanAlternative*>(nullptr);
    };
    ASSERT_NE(find_hd(d1), nullptr);
    ASSERT_NE(find_hd(d8), nullptr);
    EXPECT_LT(find_hd(d8)->local_cost, find_hd(d1)->local_cost);
    EXPECT_GT(find_hd(d8)->cost_breakdown.cpu, 0.0);
  }
}

TEST_F(ImplementationRulesTest,
       CalibratedHashJoinWidthSpillFullScanWindowTopNAndIndexBloat) {
  // 1. HashJoin row-width unification: narrow rows triggering kHybrid must
  //    always incur spill_io > 0 (no 128B vs 64B mismatch).
  {
    const Schema lsc("hjl", {Column("k", ValueType::kInt64)});
    const Schema rsc("hjr", {Column("k", ValueType::kInt64)});
    const Plan lp = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
    const Plan rp = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
    Memo memo;
    const GroupId root = memo.Build({"hjl", "hjr"});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.join_type = 0;
    le.predicate = MakeEq("hjl", "k", "hjr", "k");
    const std::vector<BestPlan> ch{
        BestPlan{.plan = lp, .estimated_rows = 2000.0},
        BestPlan{.plan = rp, .estimated_rows = 2000.0}};
    // 2000 * 64B = 128 KiB, while 2000 * 128B = 256 KiB.
    // With 180 KiB budget, unified 64B keeps kInMemory; with 100 KiB budget,
    // kHybrid is selected AND spill_io > 0.
    RuleContext ctx_fit;
    ctx_fit.operator_memory_budget_bytes = 180'000;
    ctx_fit.effective_dop = 1;
    RuleContext ctx_spill = ctx_fit;
    ctx_spill.operator_memory_budget_bytes = 100'000;

    const auto fit_alts =
        FindRule("hash_join")
            .Apply(memo, root, le, ch, PhysicalProperties{}, ctx_fit);
    const auto sp_alts =
        FindRule("hash_join")
            .Apply(memo, root, le, ch, PhysicalProperties{}, ctx_spill);
    ASSERT_FALSE(fit_alts.empty());
    ASSERT_FALSE(sp_alts.empty());
    const auto* fit_p =
        dynamic_cast<const ProductPlan*>(fit_alts[0].plan.get());
    const auto* sp_p = dynamic_cast<const ProductPlan*>(sp_alts[0].plan.get());
    ASSERT_NE(fit_p, nullptr);
    ASSERT_NE(sp_p, nullptr);
    EXPECT_EQ(fit_p->GetHashJoinMode(), HashJoinMode::kInMemory);
    EXPECT_DOUBLE_EQ(fit_alts[0].cost_breakdown.spill_io, 0.0);
    EXPECT_EQ(sp_p->GetHashJoinMode(), HashJoinMode::kHybrid);
    EXPECT_GT(sp_alts[0].cost_breakdown.spill_io, 0.0);
  }

  // 2. FullScan: AvgWidthBytes sensitivity, resident LSTableStore speedup,
  //    and TLCS ZoneMap pruning on kVarChar (LIKE / =) and kTime.
  {
    const Schema s_short("fs_short", {Column("id", ValueType::kInt64),
                                      Column("s", ValueType::kVarChar)});
    const Schema s_long("fs_long", {Column("id", ValueType::kInt64),
                                    Column("s", ValueType::kVarChar)});
    const Schema s_zm("fs_zm", {Column("t", ValueType::kTime),
                                Column("tag", ValueType::kVarChar),
                                Column("pad", ValueType::kVarChar)});
    {
      TransactionContext wtx = db_->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, ts, db_->CreateTable(wtx, s_short));
      ASSIGN_OR_ASSERT_FAIL(Table, tl, db_->CreateTable(wtx, s_long));
      ASSIGN_OR_ASSERT_FAIL(Table, tz, db_->CreateTable(wtx, s_zm));
      const std::string long_str(400, 'x');
      for (int64_t i = 0; i < 400; ++i) {
        ASSERT_SUCCESS(
            ts.Insert(wtx.txn_, Row({Value(i), Value("ab")})).GetStatus());
        ASSERT_SUCCESS(
            tl.Insert(wtx.txn_, Row({Value(i), Value(std::string(long_str))}))
                .GetStatus());
      }
      for (int64_t i = 0; i < 6000; ++i) {
        char buf[16];
        std::snprintf(buf, sizeof(buf), "k%05lld", static_cast<long long>(i));
        ASSERT_SUCCESS(
            tz.Insert(
                  wtx.txn_,
                  Row({Value::TimeFromNanos((i + 1) * 1'000'000LL),
                       Value(std::string(buf)), Value(std::string(40, 'p'))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(wtx.PreCommit());
    }
    {
      TransactionContext stx = db_->BeginContext();
      ASSERT_SUCCESS(db_->RefreshStatistics(stx, "fs_short"));
      ASSERT_SUCCESS(db_->RefreshStatistics(stx, "fs_long"));
      ASSERT_SUCCESS(db_->CompactTableToTlcs(stx, "fs_zm", false, true, false));
      ASSERT_SUCCESS(stx.PreCommit());
    }
    TransactionContext rtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ts, rtx.GetTable("fs_short"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, rtx.GetTable("fs_long"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tz, rtx.GetTable("fs_zm"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sts,
                          rtx.GetStats("fs_short"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stl,
                          rtx.GetStats("fs_long"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stz,
                          rtx.GetStats("fs_zm"));

    auto scan_cost = [&](const std::string& rel,
                         const std::shared_ptr<Table>& tbl,
                         const std::shared_ptr<TableStatistics>& st,
                         const Expression& pred = nullptr) {
      Memo memo;
      const GroupId g =
          pred ? memo.Build({rel}, {{pred, {rel}}}) : memo.Build({rel});
      const LogicalExpression& le = memo.Get(g).expressions.front();
      RuleContext rctx;
      rctx.transaction = &rtx;
      rctx.tables = {{rel, tbl}};
      rctx.statistics = {{rel, st}};
      rctx.effective_dop = 1;
      const auto alts =
          FindRule("scan").Apply(memo, g, le, {}, PhysicalProperties{}, rctx);
      EXPECT_FALSE(alts.empty());
      return alts[0].local_cost;
    };

    const double short_with_ls = scan_cost("fs_short", ts, sts);
    const double long_with_ls = scan_cost("fs_long", tl, stl);
    EXPECT_GT(long_with_ls, short_with_ls);

    // Dropping the cached LSTableStore reverts to slower heap scan costing.
    ts->SetLSTableStore(nullptr);
    ts->SetProjectedLSTableStore(nullptr);
    const double short_heap_only = scan_cost("fs_short", ts, sts);
    EXPECT_LT(short_with_ls, short_heap_only);

    // TLCS ZoneMap pruning for kTime and kVarChar LIKE prefix / equality.
    ASSERT_NE(tz->GetBackingTlcsStore(), nullptr);
    const double zm_unfiltered = scan_cost("fs_zm", tz, stz);
    const Expression time_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("fs_zm", "t")), BinaryOperation::kLessThan,
        ConstantValueExp(Value::TimeFromNanos(500'000LL)));
    const Expression like_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("fs_zm", "tag")), BinaryOperation::kLike,
        ConstantValueExp(Value("z%")));
    const double zm_time = scan_cost("fs_zm", tz, stz, time_pred);
    const double zm_like = scan_cost("fs_zm", tz, stz, like_pred);
    EXPECT_LT(zm_time, zm_unfiltered);
    EXPECT_LT(zm_like, zm_unfiltered);
    ASSERT_SUCCESS(rtx.Abort());
  }

  // 3. Window multi-partition sort cost + TopN (non-TIES) & IncrementalSort
  //    mem_bw / wscale / spill_io.
  {
    const Schema sc_narrow(
        "wt_n", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
                 Column("c", ValueType::kInt64)});
    std::vector<Column> wide_cols{Column("a", ValueType::kInt64),
                                  Column("b", ValueType::kInt64),
                                  Column("c", ValueType::kInt64)};
    for (int i = 0; i < 30; ++i) {
      wide_cols.emplace_back("p" + std::to_string(i), ValueType::kInt64);
    }
    const Schema sc_wide("wt_w", std::move(wide_cols));
    const Plan leaf_n =
        std::make_shared<ValuesPlan>(sc_narrow, std::vector<Row>{});
    const Plan leaf_w =
        std::make_shared<ValuesPlan>(sc_wide, std::vector<Row>{});
    Memo memo_n;
    Memo memo_w;
    const GroupId gn = memo_n.Build({"wt_n"});
    const GroupId gw = memo_w.Build({"wt_w"});
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;

    auto make_win = [](const char* pcol, const char* ocol) {
      auto fn = std::make_shared<WindowFunctionCallExpression>();
      fn->function = "ROW_NUMBER";
      fn->partition_by = {ColumnValueExp(ColumnName("wt_n", pcol))};
      fn->order_by = {WindowOrderTerm{
          .expression = ColumnValueExp(ColumnName("wt_n", ocol)),
          .ascending = true}};
      return fn;
    };
    const std::vector<BestPlan> ch_n{
        BestPlan{.plan = leaf_n, .estimated_rows = 50'000.0, .group = gn}};
    LogicalExpression w1{
        .operation = LogicalOperator::kWindow,
        .children = {gn},
        .target_list = {NamedExpression("r1", make_win("a", "b"))}};
    LogicalExpression w2{
        .operation = LogicalOperator::kWindow,
        .children = {gn},
        .target_list = {NamedExpression("r1", make_win("a", "b")),
                        NamedExpression("r2", make_win("b", "c"))}};
    const auto w1_alts =
        FindRule("window").Apply(memo_n, gn, w1, ch_n, {}, rctx);
    const auto w2_alts =
        FindRule("window").Apply(memo_n, gn, w2, ch_n, {}, rctx);
    ASSERT_EQ(w1_alts.size(), 1U);
    ASSERT_EQ(w2_alts.size(), 1U);
    EXPECT_GT(w2_alts[0].local_cost, w1_alts[0].local_cost * 1.5);
    EXPECT_GT(w2_alts[0].cost_breakdown.mem_bw, 0.0);

    // TopN non-TIES: mem_bw > 0, wide > narrow, tight budget triggers spill_io.
    LogicalExpression tn_n{.operation = LogicalOperator::kTopN,
                           .children = {gn},
                           .target_list = {NamedExpression(
                               "a", ColumnValueExp(ColumnName("wt_n", "a")))},
                           .sort_ascending = {true},
                           .limit_count = size_t{500}};
    LogicalExpression tn_w = tn_n;
    tn_w.children = {gw};
    tn_w.target_list = {
        NamedExpression("a", ColumnValueExp(ColumnName("wt_w", "a")))};
    const std::vector<BestPlan> ch_w{
        BestPlan{.plan = leaf_w, .estimated_rows = 50'000.0, .group = gw}};
    RuleContext tight = rctx;
    tight.operator_memory_budget_bytes = size_t{8192};

    const auto t_n = FindRule("topn").Apply(memo_n, gn, tn_n, ch_n, {}, rctx);
    const auto t_w = FindRule("topn").Apply(memo_w, gw, tn_w, ch_w, {}, rctx);
    const auto t_sp = FindRule("topn").Apply(memo_n, gn, tn_n, ch_n, {}, tight);
    ASSERT_EQ(t_n.size(), 1U);
    ASSERT_EQ(t_w.size(), 1U);
    ASSERT_EQ(t_sp.size(), 1U);
    EXPECT_GT(t_n[0].cost_breakdown.mem_bw, 0.0);
    EXPECT_GT(t_w[0].local_cost, t_n[0].local_cost);
    EXPECT_GT(t_sp[0].cost_breakdown.spill_io, 0.0);
    EXPECT_GT(t_sp[0].local_cost, t_n[0].local_cost);

    // IncrementalSort: mem_bw > 0 and tight budget charges spill_io.
    const Plan sorted_n = std::make_shared<SortPlan>(
        leaf_n, std::vector<SortKey>{SortKey{
                    .expression = ColumnValueExp(ColumnName("wt_n", "a")),
                    .ascending = true}});
    const std::vector<BestPlan> ch_sn{
        BestPlan{.plan = sorted_n, .estimated_rows = 50'000.0, .group = gn}};
    LogicalExpression sort_ab{
        .operation = LogicalOperator::kSort,
        .children = {gn},
        .target_list = {
            NamedExpression("a", ColumnValueExp(ColumnName("wt_n", "a"))),
            NamedExpression("b", ColumnValueExp(ColumnName("wt_n", "b")))},
        .sort_ascending = {true, true}};
    const auto is_fit =
        KindAlts(FindRule("sort").Apply(memo_n, gn, sort_ab, ch_sn, {}, rctx),
                 PlanKind::kIncrementalSort);
    const auto is_sp =
        KindAlts(FindRule("sort").Apply(memo_n, gn, sort_ab, ch_sn, {}, tight),
                 PlanKind::kIncrementalSort);
    ASSERT_EQ(is_fit.size(), 1U);
    ASSERT_EQ(is_sp.size(), 1U);
    EXPECT_GT(is_fit[0].cost_breakdown.mem_bw, 0.0);
    EXPECT_GT(is_sp[0].cost_breakdown.spill_io, 0.0);
    EXPECT_GT(is_sp[0].local_cost, is_fit[0].local_cost);
  }

  // 4. IndexBloatFactor on IndexScan(IN), IndexJoin, LateMaterializationJoin,
  //    and SkipScanDistinct.
  {
    const Schema bl_sc(
        "bl_r",
        {Column("k", ValueType::kInt64), Column("v1", ValueType::kInt64),
         Column("v2", ValueType::kInt64), Column("v3", ValueType::kInt64),
         Column("v4", ValueType::kInt64), Column("v5", ValueType::kInt64),
         Column("v6", ValueType::kInt64)});
    const Schema bl_l("bl_l", {Column("k", ValueType::kInt64)});
    {
      TransactionContext wtx = db_->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tl, db_->CreateTable(wtx, bl_l));
      ASSIGN_OR_ASSERT_FAIL(Table, tr, db_->CreateTable(wtx, bl_sc));
      for (int64_t i = 0; i < 20; ++i) {
        ASSERT_SUCCESS(tl.Insert(wtx.txn_, Row({Value(i)})).GetStatus());
      }
      for (int64_t i = 0; i < 500; ++i) {
        ASSERT_SUCCESS(
            tr.Insert(wtx.txn_, Row({Value(i), Value(i), Value(i), Value(i),
                                     Value(i), Value(i), Value(i)}))
                .GetStatus());
      }
      ASSERT_SUCCESS(db_->CreateIndex(
          wtx, "bl_r", IndexSchema("bl_r_k", {0}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(wtx.PreCommit());
    }
    {
      TransactionContext stx = db_->BeginContext();
      ASSERT_SUCCESS(db_->RefreshStatistics(stx, "bl_l"));
      ASSERT_SUCCESS(db_->RefreshStatistics(stx, "bl_r"));
      ASSERT_SUCCESS(stx.PreCommit());
    }
    TransactionContext rtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, rtx.GetTable("bl_l"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, rtx.GetTable("bl_r"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stl,
                          rtx.GetStats("bl_l"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, str_clean,
                          rtx.GetStats("bl_r"));
    auto str_bloated = std::make_shared<TableStatistics>(*str_clean);
    {
      IndexStats s;
      s.index_name = "bl_r_k";
      s.root_pid = static_cast<uint64_t>(tr->GetIndex(0).Root());
      s.entry_count = 2000;
      s.live_entries = 500;
      s.tombstone_count = 1500;
      str_bloated->SetIndexStats({std::move(s)});
    }

    // IndexScan(IN)
    const Expression in_pred = std::make_shared<InExpression>(
        ColumnValueExp(ColumnName("bl_r", "k")),
        std::vector<Expression>{ConstantValueExp(Value(int64_t{1})),
                                ConstantValueExp(Value(int64_t{2})),
                                ConstantValueExp(Value(int64_t{3}))});
    auto run_in = [&](const std::shared_ptr<TableStatistics>& st) {
      Memo memo;
      const GroupId g = memo.Build({"bl_r"}, {{in_pred, {"bl_r"}}});
      const LogicalExpression& le = memo.Get(g).expressions.front();
      RuleContext rctx;
      rctx.transaction = &rtx;
      rctx.tables = {{"bl_r", tr}};
      rctx.statistics = {{"bl_r", st}};
      const auto alts =
          FindRule("scan").Apply(memo, g, le, {}, PhysicalProperties{}, rctx);
      for (const auto& alt : alts) {
        if (alt.plan->NodeKind() == PlanKind::kIndexScan) return alt.local_cost;
      }
      return -1.0;
    };
    EXPECT_GT(run_in(str_bloated), run_in(str_clean));

    // IndexJoin & LateMaterializationJoin
    auto run_join = [&](const std::string& rule_name,
                        const std::shared_ptr<TableStatistics>& st) {
      Memo memo;
      const GroupId root = memo.Build({"bl_l", "bl_r"});
      LogicalExpression le = memo.Get(root).expressions.front();
      le.operation = LogicalOperator::kJoin;
      le.join_type = 0;
      le.predicate = MakeEq("bl_l", "k", "bl_r", "k");
      RuleContext rctx;
      rctx.transaction = &rtx;
      rctx.tables = {{"bl_l", tl}, {"bl_r", tr}};
      rctx.statistics = {{"bl_l", stl}, {"bl_r", st}};
      const std::vector<BestPlan> ch{
          BestPlan{.plan = std::make_shared<FullScanPlan>(*tl, *stl),
                   .estimated_rows = 20.0},
          BestPlan{.plan = std::make_shared<FullScanPlan>(*tr, *st),
                   .estimated_rows = 500.0}};
      const Schema joined_sc = tl->GetSchema() + tr->GetSchema();
      const ScopedActiveRewriteSchema active(&joined_sc);
      const auto alts = FindRule(rule_name).Apply(memo, root, le, ch, {}, rctx);
      EXPECT_FALSE(alts.empty()) << rule_name;
      return alts.empty() ? -1.0 : alts[0].local_cost;
    };
    EXPECT_GT(run_join("index_join", str_bloated),
              run_join("index_join", str_clean));
    EXPECT_GT(run_join("late_materialization_join", str_bloated),
              run_join("late_materialization_join", str_clean));

    // SkipScanDistinct
    auto run_skip = [&](const std::shared_ptr<TableStatistics>& st) {
      Memo memo;
      const GroupId g = memo.Build({"bl_r"});
      LogicalExpression le{.operation = LogicalOperator::kDistinct,
                           .children = {g}};
      const Plan ios = std::make_shared<IndexOnlyScanPlan>(
          *tr, tr->GetIndex(0), *st, std::vector<Value>{}, std::vector<Value>{},
          true, nullptr);
      const Plan proj = std::make_shared<ProjectionPlan>(
          ios, std::vector<NamedExpression>{NamedExpression(
                   "k", ColumnValueExp(ColumnName("bl_r", "k")))});
      const std::vector<BestPlan> ch{
          BestPlan{.plan = proj, .estimated_rows = 500.0, .group = g}};
      RuleContext rctx;
      rctx.tables = {{"bl_r", tr}};
      rctx.statistics = {{"bl_r", st}};
      const auto alts = FindRule("distinct").Apply(memo, g, le, ch, {}, rctx);
      for (const auto& alt : alts) {
        if (alt.plan->NodeKind() == PlanKind::kSkipScanDistinct) {
          return alt.local_cost;
        }
      }
      return -1.0;
    };
    EXPECT_GT(run_skip(str_bloated), run_skip(str_clean));
    ASSERT_SUCCESS(rtx.Abort());
  }
}

TEST_F(ImplementationRulesTest,
       OrderDfsaExploitsConstantsEquivalenceAndFdsAcrossAllNineRules) {
  const Schema tsc(
      "t",
      {Column("pk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("c", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Plan base_leaf = std::make_shared<ValuesPlan>(tsc, std::vector<Row>{});
  const Plan sorted_a = std::make_shared<SortPlan>(
      base_leaf, std::vector<SortKey>{
                     SortKey{.expression = ColumnValueExp(ColumnName("t", "a")),
                             .ascending = true,
                             .nulls_first = true}});
  const Plan sorted_a_desc = std::make_shared<SortPlan>(
      base_leaf, std::vector<SortKey>{
                     SortKey{.expression = ColumnValueExp(ColumnName("t", "a")),
                             .ascending = false,
                             .nulls_first = false}});
  const Plan sorted_pk = std::make_shared<SortPlan>(
      base_leaf, std::vector<SortKey>{SortKey{
                     .expression = ColumnValueExp(ColumnName("t", "pk")),
                     .ascending = true,
                     .nulls_first = true}});

  // Single-table Memo with c = 5 (constant), a = b (EC), and pk -> all cols
  // (FD).
  const Expression pred_c5 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "c")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{5})));
  const Expression pred_ab = MakeEq("t", "a", "t", "b");
  Memo memo;
  memo.SetTableSchemas({{"t", tsc}});
  memo.SetTableUniqueKeys({{"t", {{"pk"}}}});
  const GroupId gt = memo.Build({"t"}, {{pred_c5, {"t"}}, {pred_ab, {"t"}}});
  memo.EnsureLogicalProperties(gt);

  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;

  // 1. Sort: constant elision, EC elision, FD elision.
  {
    const auto apply_sort = [&](const Plan& child,
                                const std::vector<std::string>& cols) {
      LogicalExpression le{.operation = LogicalOperator::kSort,
                           .children = {gt}};
      for (const std::string& col : cols) {
        le.target_list.emplace_back(col, ColumnValueExp(ColumnName("t", col)));
        le.sort_ascending.push_back(true);
        le.sort_nulls_first.push_back(true);
      }
      const std::vector<BestPlan> ch{
          BestPlan{.plan = child, .estimated_rows = 1000.0, .group = gt}};
      return FindRule("sort").Apply(memo, gt, le, ch, PhysicalProperties{},
                                    rctx);
    };
    const auto const_alts = apply_sort(base_leaf, {"c"});
    ASSERT_EQ(const_alts.size(), 1U);
    EXPECT_EQ(const_alts[0].plan.get(), base_leaf.get());
    EXPECT_DOUBLE_EQ(const_alts[0].local_cost, 0.0);

    const auto ec_alts = apply_sort(sorted_a, {"b"});
    ASSERT_EQ(ec_alts.size(), 1U);
    EXPECT_EQ(ec_alts[0].plan.get(), sorted_a.get());

    const auto fd_alts = apply_sort(sorted_pk, {"pk", "v"});
    ASSERT_EQ(fd_alts.size(), 1U);
    EXPECT_EQ(fd_alts[0].plan.get(), sorted_pk.get());
  }

  // 2. IncrementalSort: EC prefix, constant+ordered prefix, FD prefix, and
  //    rejection of pure-constant prefix over an unordered child.
  {
    const auto apply_sort = [&](const Plan& child,
                                const std::vector<std::string>& cols) {
      LogicalExpression le{.operation = LogicalOperator::kSort,
                           .children = {gt}};
      for (const std::string& col : cols) {
        le.target_list.emplace_back(col, ColumnValueExp(ColumnName("t", col)));
        le.sort_ascending.push_back(true);
        le.sort_nulls_first.push_back(true);
      }
      const std::vector<BestPlan> ch{
          BestPlan{.plan = child, .estimated_rows = 5000.0, .group = gt}};
      return KindAlts(
          FindRule("sort").Apply(memo, gt, le, ch, PhysicalProperties{}, rctx),
          PlanKind::kIncrementalSort);
    };
    const auto ec_inc = apply_sort(sorted_a, {"b", "v"});
    ASSERT_EQ(ec_inc.size(), 1U);
    EXPECT_EQ(static_cast<const IncrementalSortPlan*>(ec_inc[0].plan.get())
                  ->PrefixKeys()
                  .size(),
              1U);
    EXPECT_TRUE(static_cast<const IncrementalSortPlan*>(ec_inc[0].plan.get())
                    ->PrefixOrderProvenByPlanner());

    const auto direct_inc = apply_sort(sorted_a, {"a", "v"});
    ASSERT_EQ(direct_inc.size(), 1U);
    EXPECT_FALSE(
        static_cast<const IncrementalSortPlan*>(direct_inc[0].plan.get())
            ->PrefixOrderProvenByPlanner());

    const auto const_ord_inc = apply_sort(sorted_a, {"c", "b", "v"});
    ASSERT_EQ(const_ord_inc.size(), 1U);
    EXPECT_EQ(
        static_cast<const IncrementalSortPlan*>(const_ord_inc[0].plan.get())
            ->PrefixKeys()
            .size(),
        2U);

    // Since `pk` is a primary key of `t`, `pk` determines every column of `t`,
    // so `ORDER BY pk, v, a` is completely elided (no IncrementalSort needed).
    const auto fd_full_elided = FindRule("sort").Apply(
        memo, gt,
        LogicalExpression{
            .operation = LogicalOperator::kSort,
            .children = {gt},
            .target_list = {
                NamedExpression("pk", ColumnValueExp(ColumnName("t", "pk"))),
                NamedExpression("v", ColumnValueExp(ColumnName("t", "v"))),
                NamedExpression("a", ColumnValueExp(ColumnName("t", "a")))},
            .sort_ascending = {true, true, true},
            .sort_nulls_first = {true, true, true}},
        {BestPlan{.plan = sorted_pk, .estimated_rows = 5000.0, .group = gt}},
        PhysicalProperties{}, rctx);
    ASSERT_EQ(fd_full_elided.size(), 1U);
    EXPECT_EQ(fd_full_elided[0].plan.get(), sorted_pk.get());

    // Partial FD (`a -> v`, where `a` does NOT determine `pk`) builds
    // IncrementalSort(prefix=[a, v], suffix=[pk]) over `sorted_a`.
    {
      Memo fd_memo;
      fd_memo.SetTableSchemas({{"t", tsc}});
      const GroupId gfd = fd_memo.Build({"t"});
      fd_memo.EnsureLogicalProperties(gfd);
      const auto a_id = fd_memo.ResolveColumnId(ColumnName("t", "a"));
      const auto v_id = fd_memo.ResolveColumnId(ColumnName("t", "v"));
      ASSERT_TRUE(a_id.has_value());
      ASSERT_TRUE(v_id.has_value());
      fd_memo.Get(gfd).logical_properties.functional_dependencies.push_back(
          cascades::FunctionalDependency{.determinant = {"t.a"},
                                         .dependent = {"t.v"},
                                         .determinant_ids = {*a_id},
                                         .dependent_ids = {*v_id}});
      const LogicalExpression le{
          .operation = LogicalOperator::kSort,
          .children = {gfd},
          .target_list = {
              NamedExpression("a", ColumnValueExp(ColumnName("t", "a"))),
              NamedExpression("v", ColumnValueExp(ColumnName("t", "v"))),
              NamedExpression("pk", ColumnValueExp(ColumnName("t", "pk")))},
          .sort_ascending = {true, true, true},
          .sort_nulls_first = {true, true, true}};
      const auto fd_inc = KindAlts(
          FindRule("sort").Apply(
              fd_memo, gfd, le,
              {BestPlan{
                  .plan = sorted_a, .estimated_rows = 5000.0, .group = gfd}},
              PhysicalProperties{}, rctx),
          PlanKind::kIncrementalSort);
      ASSERT_EQ(fd_inc.size(), 1U);
      EXPECT_EQ(static_cast<const IncrementalSortPlan*>(fd_inc[0].plan.get())
                    ->PrefixKeys()
                    .size(),
                2U);
    }

    const auto pure_const_inc = apply_sort(base_leaf, {"c", "v"});
    EXPECT_TRUE(pure_const_inc.empty());
  }

  // 3. TopN: EC elides TopN to Limit, and EC prefix builds Limit(IncSort).
  {
    const std::vector<BestPlan> ch{
        BestPlan{.plan = sorted_a, .estimated_rows = 5000.0, .group = gt}};
    LogicalExpression tn_elide{.operation = LogicalOperator::kTopN,
                               .children = {gt},
                               .target_list = {NamedExpression(
                                   "b", ColumnValueExp(ColumnName("t", "b")))},
                               .sort_ascending = {true},
                               .sort_nulls_first = {true},
                               .limit_count = size_t{5}};
    const auto elided =
        FindRule("topn").Apply(memo, gt, tn_elide, ch, {}, rctx);
    ASSERT_EQ(elided.size(), 1U);
    EXPECT_EQ(elided[0].plan->NodeKind(), PlanKind::kLimit);
    EXPECT_EQ(static_cast<const LimitPlan*>(elided[0].plan.get())->Src().get(),
              sorted_a.get());

    LogicalExpression tn_inc{
        .operation = LogicalOperator::kTopN,
        .children = {gt},
        .target_list = {
            NamedExpression("b", ColumnValueExp(ColumnName("t", "b"))),
            NamedExpression("v", ColumnValueExp(ColumnName("t", "v")))},
        .sort_ascending = {true, true},
        .sort_nulls_first = {true, true},
        .limit_count = size_t{5}};
    const auto inc_alts =
        FindRule("topn").Apply(memo, gt, tn_inc, ch, {}, rctx);
    ASSERT_EQ(inc_alts.size(), 1U);
    ASSERT_EQ(inc_alts[0].plan->NodeKind(), PlanKind::kLimit);
    EXPECT_EQ(static_cast<const LimitPlan*>(inc_alts[0].plan.get())
                  ->Src()
                  ->NodeKind(),
              PlanKind::kIncrementalSort);
  }

  // 4. StreamAggregate: enabled via EC (`GROUP BY b`) and FD (`GROUP BY pk,
  // v`).
  {
    const auto find_stream = [](const std::vector<PlanAlternative>& alts)
        -> const StreamAggregatePlan* {
      for (const PlanAlternative& a : alts) {
        if (const auto* sp =
                dynamic_cast<const StreamAggregatePlan*>(a.plan.get())) {
          return sp;
        }
      }
      return nullptr;
    };
    const Expression eb = ColumnValueExp(ColumnName("t", "b"));
    LogicalExpression agg_ec{
        .operation = LogicalOperator::kAggregation,
        .children = {gt},
        .target_list = {
            NamedExpression("b", eb),
            NamedExpression("s", AggregateExpressionExp(
                                     AggregationType::kSum,
                                     ColumnValueExp(ColumnName("t", "v"))))},
        .grouping_sets = {eb}};
    const auto ec_agg = FindRule("aggregation")
                            .Apply(memo, gt, agg_ec,
                                   {BestPlan{.plan = sorted_a,
                                             .estimated_rows = 5000.0,
                                             .group = gt}},
                                   {}, rctx);
    ASSERT_NE(find_stream(ec_agg), nullptr);
    EXPECT_TRUE(find_stream(ec_agg)->OrderProvenByPlanner());

    const Expression ea = ColumnValueExp(ColumnName("t", "a"));
    LogicalExpression agg_direct{
        .operation = LogicalOperator::kAggregation,
        .children = {gt},
        .target_list = {
            NamedExpression("a", ea),
            NamedExpression("s", AggregateExpressionExp(
                                     AggregationType::kSum,
                                     ColumnValueExp(ColumnName("t", "v"))))},
        .grouping_sets = {ea}};
    const auto direct_agg = FindRule("aggregation")
                                .Apply(memo, gt, agg_direct,
                                       {BestPlan{.plan = sorted_a,
                                                 .estimated_rows = 5000.0,
                                                 .group = gt}},
                                       {}, rctx);
    ASSERT_NE(find_stream(direct_agg), nullptr);
    EXPECT_FALSE(find_stream(direct_agg)->OrderProvenByPlanner());

    const Expression epk = ColumnValueExp(ColumnName("t", "pk"));
    const Expression ev = ColumnValueExp(ColumnName("t", "v"));
    LogicalExpression agg_fd{
        .operation = LogicalOperator::kAggregation,
        .children = {gt},
        .target_list = {
            NamedExpression("pk", epk), NamedExpression("v", ev),
            NamedExpression("cnt", AggregateExpressionExp(
                                       AggregationType::kCount,
                                       ConstantValueExp(Value(int64_t{1}))))},
        .grouping_sets = {epk, ev}};
    const auto fd_agg = FindRule("aggregation")
                            .Apply(memo, gt, agg_fd,
                                   {BestPlan{.plan = sorted_pk,
                                             .estimated_rows = 5000.0,
                                             .group = gt}},
                                   {}, rctx);
    ASSERT_NE(find_stream(fd_agg), nullptr);
    EXPECT_TRUE(find_stream(fd_agg)->OrderProvenByPlanner());
  }

  // 5. MergeJoin: left child sorted on `t.a` (ASC or DESC) with `t.a = t.b`
  //    joins on `t.b = r.k` without inserting an inline Sort on left!
  {
    const Schema rsc("r", {Column("k", ValueType::kInt64)});
    const Plan r_leaf = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
    const Plan r_asc = std::make_shared<SortPlan>(
        r_leaf, std::vector<SortKey>{
                    SortKey{.expression = ColumnValueExp(ColumnName("r", "k")),
                            .ascending = true,
                            .nulls_first = true}});
    const Plan r_desc = std::make_shared<SortPlan>(
        r_leaf, std::vector<SortKey>{
                    SortKey{.expression = ColumnValueExp(ColumnName("r", "k")),
                            .ascending = false,
                            .nulls_first = false}});
    Memo jmemo;
    jmemo.SetTableSchemas({{"t", tsc}, {"r", rsc}});
    const GroupId jroot = jmemo.Build(
        {"t", "r"},
        {{pred_ab, {"t"}}, {MakeEq("t", "b", "r", "k"), {"t", "r"}}});
    const GroupId gl = jmemo.FindGroup({"t"});
    const GroupId gr = jmemo.FindGroup({"r"});
    jmemo.EnsureLogicalProperties(jroot);
    LogicalExpression jle;
    jle.operation = LogicalOperator::kJoin;
    jle.join_type = 0;
    jle.children = {gl, gr};
    jle.predicate = MakeEq("t", "b", "r", "k");

    const auto asc_alts =
        FindRule("merge_join")
            .Apply(
                jmemo, jroot, jle,
                {BestPlan{
                     .plan = sorted_a, .estimated_rows = 2000.0, .group = gl},
                 BestPlan{
                     .plan = r_asc, .estimated_rows = 2000.0, .group = gr}},
                {}, rctx);
    ASSERT_FALSE(asc_alts.empty());
    const auto* mj_asc =
        dynamic_cast<const MergeJoinPlan*>(asc_alts[0].plan.get());
    ASSERT_NE(mj_asc, nullptr);
    EXPECT_EQ(mj_asc->Left().get(), sorted_a.get());

    const auto desc_alts =
        FindRule("merge_join")
            .Apply(jmemo, jroot, jle,
                   {BestPlan{.plan = sorted_a_desc,
                             .estimated_rows = 2000.0,
                             .group = gl},
                    BestPlan{
                        .plan = r_desc, .estimated_rows = 2000.0, .group = gr}},
                   {}, rctx);
    const bool has_nosort_desc =
        std::ranges::any_of(desc_alts, [&](const PlanAlternative& alt) {
          const auto* mj = dynamic_cast<const MergeJoinPlan*>(alt.plan.get());
          return mj != nullptr && !mj->IsKeyAscending(0) &&
                 mj->Left().get() == sorted_a_desc.get() &&
                 mj->Right().get() == r_desc.get();
        });
    EXPECT_TRUE(has_nosort_desc);
  }

  // 6. SortDistinct: FD `pk -> (a,b,c,v)` elides inline Sort on sorted_pk.
  {
    LogicalExpression dle{.operation = LogicalOperator::kDistinct,
                          .children = {gt}};
    const auto dalts = FindRule("distinct")
                           .Apply(memo, gt, dle,
                                  {BestPlan{.plan = sorted_pk,
                                            .estimated_rows = 2000.0,
                                            .group = gt}},
                                  {}, rctx);
    const auto sd_alts = KindAlts(dalts, PlanKind::kSortDistinct);
    ASSERT_EQ(sd_alts.size(), 1U);
    const auto* sd =
        static_cast<const SortDistinctPlan*>(sd_alts[0].plan.get());
    EXPECT_EQ(sd->Child().get(), sorted_pk.get());
    EXPECT_TRUE(sd->OrderProvenByPlanner());
  }

  // 7. SetOp: UNION ALL MergeAppend elides branch Sort via EC, and UNION
  //    emits pre-ordered merge via PK FD.
  {
    const Schema sc2(
        "u2",
        {Column("pk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
         Column("c", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Plan leaf2 = std::make_shared<ValuesPlan>(sc2, std::vector<Row>{});
    const Plan s2_b = std::make_shared<SortPlan>(
        leaf2, std::vector<SortKey>{
                   SortKey{.expression = ColumnValueExp(ColumnName("u2", "b")),
                           .ascending = true,
                           .nulls_first = true}});
    const Plan s2_pk = std::make_shared<SortPlan>(
        leaf2, std::vector<SortKey>{
                   SortKey{.expression = ColumnValueExp(ColumnName("u2", "pk")),
                           .ascending = true,
                           .nulls_first = true}});
    Memo smemo;
    smemo.SetTableSchemas({{"t", tsc}, {"u2", sc2}});
    smemo.SetTableUniqueKeys({{"t", {{"pk"}}}, {"u2", {{"pk"}}}});
    (void)smemo.Build({"t", "u2"}, {{pred_ab, {"t"}}});
    const GroupId gu1 = smemo.FindGroup({"t"});
    const GroupId gu2 = smemo.FindGroup({"u2"});
    smemo.EnsureLogicalProperties(gu1);
    smemo.EnsureLogicalProperties(gu2);

    LogicalExpression uall{.operation = LogicalOperator::kUnionAll,
                           .children = {gu1, gu2}};
    PhysicalProperties req_b;
    req_b.ordering = {ColumnName("t", "b")};
    req_b.sort_ascending = {true};
    req_b.sort_nulls_first = {true};
    const auto uall_alts =
        FindRule("set_operation")
            .Apply(
                smemo, gu1, uall,
                {BestPlan{
                     .plan = sorted_a, .estimated_rows = 1000.0, .group = gu1},
                 BestPlan{
                     .plan = s2_b, .estimated_rows = 1000.0, .group = gu2}},
                req_b, rctx);
    ASSERT_FALSE(uall_alts.empty());
    const auto* sop =
        dynamic_cast<const SetOperationPlan*>(uall_alts[0].plan.get());
    ASSERT_NE(sop, nullptr);
    ASSERT_EQ(sop->Children().size(), 2U);
    EXPECT_EQ(sop->Children()[0].get(), sorted_a.get());
    EXPECT_EQ(sop->Children()[1].get(), s2_b.get());

    LogicalExpression udist{.operation = LogicalOperator::kUnion,
                            .children = {gu1, gu2}};
    const auto udist_alts =
        FindRule("set_operation")
            .Apply(
                smemo, gu1, udist,
                {BestPlan{
                     .plan = sorted_pk, .estimated_rows = 1000.0, .group = gu1},
                 BestPlan{
                     .plan = s2_pk, .estimated_rows = 1000.0, .group = gu2}},
                {}, rctx);
    const bool has_preordered_union =
        std::ranges::any_of(udist_alts, [](const PlanAlternative& alt) {
          const auto* sp =
              dynamic_cast<const SetOperationPlan*>(alt.plan.get());
          return sp != nullptr && !sp->OrderKeys().empty();
        });
    EXPECT_TRUE(has_preordered_union);
  }

  // 8. Limit: attaches LimitPlan when a non-Sort ordered child satisfies
  //    q->order_expressions_ via EC (`a = b`), and refuses without EC.
  {
    const Plan non_sort_ordered =
        std::make_shared<SelectionPlan>(sorted_a, pred_ab);
    QueryData q({"t"}, nullptr, {});
    q.order_expressions_ = {ColumnValueExp(ColumnName("t", "b"))};
    q.order_ascending_ = {true};
    q.order_nulls_first_ = {true};
    RuleContext lctx = rctx;
    lctx.query = &q;
    LogicalExpression lle{.operation = LogicalOperator::kLimit,
                          .children = {gt},
                          .limit_count = size_t{10}};
    const auto lalts =
        FindRule("limit").Apply(memo, gt, lle,
                                {BestPlan{.plan = non_sort_ordered,
                                          .cost = 500.0,
                                          .estimated_rows = 1000.0,
                                          .group = gt}},
                                {}, lctx);
    ASSERT_EQ(lalts.size(), 1U);
    EXPECT_EQ(lalts[0].plan->NodeKind(), PlanKind::kLimit);

    Memo plain_memo;
    plain_memo.SetTableSchemas({{"t", tsc}});
    const GroupId gp = plain_memo.Build({"t"});
    plain_memo.EnsureLogicalProperties(gp);
    LogicalExpression lle_plain{.operation = LogicalOperator::kLimit,
                                .children = {gp},
                                .limit_count = size_t{10}};
    const auto no_ec =
        FindRule("limit").Apply(plain_memo, gp, lle_plain,
                                {BestPlan{.plan = non_sort_ordered,
                                          .cost = 500.0,
                                          .estimated_rows = 1000.0,
                                          .group = gp}},
                                {}, lctx);
    ASSERT_EQ(no_ec.size(), 1U);
    EXPECT_EQ(no_ec[0].plan.get(), non_sort_ordered.get());
  }

  // 9. IndexJoin: ordered-probe discount fires when left is sorted on `t.a`
  //    with `t.a = t.b` and probes right index on `t.b = ij_r.k`, AND serial
  //    ProductPlan IndexJoin feeds downstream OrderDfsa Sort elision on
  //    `ij_r.k`.
  {
    const Schema ij_r_sc("ij_r", {Column("k", ValueType::kInt64),
                                  Column("w", ValueType::kInt64)});
    {
      TransactionContext wtx = db_->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tr, db_->CreateTable(wtx, ij_r_sc));
      for (int64_t i = 0; i < 400; ++i) {
        ASSERT_SUCCESS(
            tr.Insert(wtx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
      }
      ASSERT_SUCCESS(
          db_->CreateIndex(wtx, "ij_r", IndexSchema("ij_r_pk", {0})));
      ASSERT_SUCCESS(wtx.PreCommit());
    }
    {
      TransactionContext stx = db_->BeginContext();
      ASSERT_SUCCESS(db_->RefreshStatistics(stx, "ij_r"));
      ASSERT_SUCCESS(stx.PreCommit());
    }
    TransactionContext rtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, rtx.GetTable("ij_r"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, str,
                          rtx.GetStats("ij_r"));
    const Plan r_scan = std::make_shared<FullScanPlan>(*tr, *str);

    auto run_ij = [&](bool with_ec) {
      Memo imemo;
      imemo.SetTableSchemas({{"t", tsc}, {"ij_r", ij_r_sc}});
      std::vector<cascades::ConjunctInfo> conjs{
          {MakeEq("t", "b", "ij_r", "k"), {"t", "ij_r"}}};
      if (with_ec) {
        conjs.push_back({pred_ab, {"t"}});
      }
      const GroupId iroot = imemo.Build({"t", "ij_r"}, conjs);
      const GroupId gl = imemo.FindGroup({"t"});
      const GroupId gr = imemo.FindGroup({"ij_r"});
      imemo.EnsureLogicalProperties(iroot);
      LogicalExpression ile;
      ile.operation = LogicalOperator::kJoin;
      ile.join_type = 0;
      ile.children = {gl, gr};
      ile.predicate = MakeEq("t", "b", "ij_r", "k");
      RuleContext ictx = rctx;
      ictx.transaction = &rtx;
      ictx.tables = {{"ij_r", tr}};
      ictx.statistics = {{"ij_r", str}};
      const auto alts =
          FindRule("index_join")
              .Apply(
                  imemo, iroot, ile,
                  {BestPlan{
                       .plan = sorted_a, .estimated_rows = 200.0, .group = gl},
                   BestPlan{
                       .plan = r_scan, .estimated_rows = 400.0, .group = gr}},
                  {}, ictx);
      return std::make_tuple(std::move(imemo), iroot, alts);
    };
    auto [imemo_no_ec, root_no_ec, alts_no_ec] = run_ij(false);
    auto [imemo_ec, root_ec, alts_ec] = run_ij(true);
    ASSERT_FALSE(alts_no_ec.empty());
    ASSERT_FALSE(alts_ec.empty());
    EXPECT_LT(alts_ec[0].local_cost, alts_no_ec[0].local_cost);

    // Downstream Sort on `ij_r.k` over the serial ProductPlan IndexJoin is
    // elided via ProductPlan::PreservesLeftOrder() + EC `{t.a, t.b, ij_r.k}`!
    LogicalExpression post_sort{
        .operation = LogicalOperator::kSort,
        .children = {root_ec},
        .target_list = {
            NamedExpression("k", ColumnValueExp(ColumnName("ij_r", "k")))},
        .sort_ascending = {true},
        .sort_nulls_first = {true}};
    const auto post_alts =
        FindRule("sort").Apply(imemo_ec, root_ec, post_sort,
                               {BestPlan{.plan = alts_ec[0].plan,
                                         .estimated_rows = 200.0,
                                         .group = root_ec}},
                               {}, rctx);
    ASSERT_EQ(post_alts.size(), 1U);
    EXPECT_EQ(post_alts[0].plan.get(), alts_ec[0].plan.get());
    ASSERT_SUCCESS(rtx.Abort());
  }
}

TEST_F(ImplementationRulesTest, OrderDfsaRespectsCollationAndNullOrderSafety) {
  Column ci_a("a", ValueType::kVarChar);
  ci_a.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column ci_b("b", ValueType::kVarChar);
  ci_b.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sc_bin("tb", {Column("a", ValueType::kVarChar),
                             Column("b", ValueType::kVarChar)});
  const Schema sc_ci("tc", {ci_a, ci_b});

  const Plan leaf_bin =
      std::make_shared<ValuesPlan>(sc_bin, std::vector<Row>{});
  const Plan leaf_ci = std::make_shared<ValuesPlan>(sc_ci, std::vector<Row>{});
  const Plan bin_sorted_a = std::make_shared<SortPlan>(
      leaf_bin, std::vector<SortKey>{
                    SortKey{.expression = ColumnValueExp(ColumnName("tb", "a")),
                            .ascending = true,
                            .nulls_first = true,
                            .collation = Collation::kNone}});
  const Plan ci_sorted_a = std::make_shared<SortPlan>(
      leaf_ci, std::vector<SortKey>{
                   SortKey{.expression = ColumnValueExp(ColumnName("tc", "a")),
                           .ascending = true,
                           .nulls_first = true,
                           .collation = Collation::kCaseInsensitive}});

  RuleContext rctx;
  rctx.effective_dop = 1;

  // 1. und:ci EC (`tc.a = tc.b`) must NOT elide binary `ORDER BY b`, and
  //    binary sorted `a` must NOT satisfy `ORDER BY b COLLATE 'und:ci'`.
  {
    Memo m_ci;
    m_ci.SetTableSchemas({{"tc", sc_ci}});
    const GroupId gc =
        m_ci.Build({"tc"}, {{MakeEq("tc", "a", "tc", "b"), {"tc"}}});
    m_ci.EnsureLogicalProperties(gc);

    // Child sorted by tc.a (und:ci) -> ORDER BY tc.b (und:ci) IS elided.
    LogicalExpression ci_sort{.operation = LogicalOperator::kSort,
                              .children = {gc},
                              .target_list = {NamedExpression(
                                  "b", ColumnValueExp(ColumnName("tc", "b")))},
                              .sort_ascending = {true},
                              .sort_nulls_first = {true}};
    const auto ci_ok = FindRule("sort").Apply(
        m_ci, gc, ci_sort,
        {BestPlan{.plan = ci_sorted_a, .estimated_rows = 100.0, .group = gc}},
        {}, rctx);
    ASSERT_EQ(ci_ok.size(), 1U);
    EXPECT_EQ(ci_ok[0].plan.get(), ci_sorted_a.get());

    // Binary-sorted child over tc -> ORDER BY tc.b (und:ci) must NOT elide.
    const Plan tc_bin_a = std::make_shared<SortPlan>(
        leaf_ci, std::vector<SortKey>{SortKey{
                     .expression = ColumnValueExp(ColumnName("tc", "a")),
                     .ascending = true,
                     .nulls_first = true,
                     .collation = Collation::kNone}});
    const auto mixed_bad = FindRule("sort").Apply(
        m_ci, gc, ci_sort,
        {BestPlan{.plan = tc_bin_a, .estimated_rows = 100.0, .group = gc}}, {},
        rctx);
    ASSERT_EQ(mixed_bad.size(), 1U);
    EXPECT_NE(mixed_bad[0].plan.get(), tc_bin_a.get());
    EXPECT_EQ(mixed_bad[0].plan->NodeKind(), PlanKind::kSort);
  }

  // 2. NULLS FIRST vs NULLS LAST: nullable `a = b` must NOT elide mismatch,
  //    while NOT NULL `a` allows eliding mismatch.
  {
    Memo m_null;
    m_null.SetTableSchemas({{"tb", sc_bin}});
    const GroupId gn =
        m_null.Build({"tb"}, {{MakeEq("tb", "a", "tb", "b"), {"tb"}}});
    m_null.EnsureLogicalProperties(gn);
    // Clear NOT NULL bits to test nullable semantics explicitly.
    m_null.Get(gn).logical_properties.not_null_column_ids = plan_ir::IdBitSet{};

    LogicalExpression nl_sort{.operation = LogicalOperator::kSort,
                              .children = {gn},
                              .target_list = {NamedExpression(
                                  "b", ColumnValueExp(ColumnName("tb", "b")))},
                              .sort_ascending = {true},
                              .sort_nulls_first = {false}};
    const auto nullable_res = FindRule("sort").Apply(
        m_null, gn, nl_sort,
        {BestPlan{.plan = bin_sorted_a, .estimated_rows = 100.0, .group = gn}},
        {}, rctx);
    ASSERT_EQ(nullable_res.size(), 1U);
    EXPECT_NE(nullable_res[0].plan.get(), bin_sorted_a.get());
    EXPECT_EQ(nullable_res[0].plan->NodeKind(), PlanKind::kSort);

    // Adding IS NOT NULL on `tb.a` proves NULLS FIRST == NULLS LAST -> elides!
    const auto a_id = m_null.ResolveColumnId(ColumnName("tb", "a"));
    ASSERT_TRUE(a_id.has_value());
    m_null.Get(gn).logical_properties.not_null_column_ids.Set(a_id->value);
    const auto nn_res = FindRule("sort").Apply(
        m_null, gn, nl_sort,
        {BestPlan{.plan = bin_sorted_a, .estimated_rows = 100.0, .group = gn}},
        {}, rctx);
    ASSERT_EQ(nn_res.size(), 1U);
    EXPECT_EQ(nn_res[0].plan.get(), bin_sorted_a.get());
  }

  // 3. ProjectionPlan duplicate/shadowed output columns must NOT falsely
  //    deduce sortedness via OrderDfsa.
  {
    const Schema ps(
        "p", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
              Column("c", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Plan leaf_p = std::make_shared<ValuesPlan>(ps, std::vector<Row>{});
    const Plan sorted_p_a = std::make_shared<SortPlan>(
        leaf_p, std::vector<SortKey>{
                    SortKey{.expression = ColumnValueExp(ColumnName("p", "a")),
                            .ascending = true,
                            .nulls_first = true}});

    // (a) Shadowed duplicate alias: `SELECT b AS a, a AS a, c FROM p` where
    //     `p.a` is sorted, `p.b` is unsorted, and `p.a = p.c` in EC.
    //     `ORDER BY c` (and `ORDER BY a`) must NOT elide Sort!
    {
      Memo mp;
      mp.SetTableSchemas({{"p", ps}});
      const GroupId gp = mp.Build({"p"}, {{MakeEq("p", "a", "p", "c"), {"p"}}});
      mp.EnsureLogicalProperties(gp);
      const Plan dup_proj = std::make_shared<ProjectionPlan>(
          sorted_p_a,
          std::vector<NamedExpression>{
              NamedExpression("a", ColumnValueExp(ColumnName("p", "b"))),
              NamedExpression("a", ColumnValueExp(ColumnName("p", "a"))),
              NamedExpression("c", ColumnValueExp(ColumnName("p", "c")))});
      LogicalExpression sort_c{.operation = LogicalOperator::kSort,
                               .children = {gp},
                               .target_list = {NamedExpression(
                                   "c", ColumnValueExp(ColumnName("", "c")))},
                               .sort_ascending = {true},
                               .sort_nulls_first = {true}};
      const auto dup_c = FindRule("sort").Apply(
          mp, gp, sort_c,
          {BestPlan{.plan = dup_proj, .estimated_rows = 100.0, .group = gp}},
          {}, rctx);
      ASSERT_EQ(dup_c.size(), 1U);
      EXPECT_EQ(dup_c[0].plan->NodeKind(), PlanKind::kSort);

      LogicalExpression sort_a = sort_c;
      sort_a.target_list = {
          NamedExpression("a", ColumnValueExp(ColumnName("", "a")))};
      const auto dup_a = FindRule("sort").Apply(
          mp, gp, sort_a,
          {BestPlan{.plan = dup_proj, .estimated_rows = 100.0, .group = gp}},
          {}, rctx);
      ASSERT_EQ(dup_a.size(), 1U);
      EXPECT_EQ(dup_a[0].plan->NodeKind(), PlanKind::kSort);

      // Positive control: unambiguous `SELECT a, c FROM p` DOES elide Sort!
      const Plan clean_proj = std::make_shared<ProjectionPlan>(
          sorted_p_a,
          std::vector<NamedExpression>{
              NamedExpression("a", ColumnValueExp(ColumnName("p", "a"))),
              NamedExpression("c", ColumnValueExp(ColumnName("p", "c")))});
      const auto clean_c = FindRule("sort").Apply(
          mp, gp, sort_c,
          {BestPlan{.plan = clean_proj, .estimated_rows = 100.0, .group = gp}},
          {}, rctx);
      ASSERT_EQ(clean_c.size(), 1U);
      EXPECT_EQ(clean_c[0].plan.get(), clean_proj.get());
    }

    // (b) Rename shadowing a distinct base column: `SELECT a AS b, c FROM p`
    //     where `p.a` is sorted and `p.b = p.c` (EC on base `p.b`).
    //     `ORDER BY c` must NOT inherit `p.b = p.c` onto renamed `a AS b`.
    {
      Memo mr;
      mr.SetTableSchemas({{"p", ps}});
      const GroupId gr = mr.Build({"p"}, {{MakeEq("p", "b", "p", "c"), {"p"}}});
      mr.EnsureLogicalProperties(gr);
      const Plan rename_proj = std::make_shared<ProjectionPlan>(
          sorted_p_a,
          std::vector<NamedExpression>{
              NamedExpression("b", ColumnValueExp(ColumnName("p", "a"))),
              NamedExpression("c", ColumnValueExp(ColumnName("p", "c")))});
      LogicalExpression sort_c{.operation = LogicalOperator::kSort,
                               .children = {gr},
                               .target_list = {NamedExpression(
                                   "c", ColumnValueExp(ColumnName("", "c")))},
                               .sort_ascending = {true},
                               .sort_nulls_first = {true}};
      const auto ren_c = FindRule("sort").Apply(
          mr, gr, sort_c,
          {BestPlan{.plan = rename_proj, .estimated_rows = 100.0, .group = gr}},
          {}, rctx);
      ASSERT_EQ(ren_c.size(), 1U);
      EXPECT_EQ(ren_c[0].plan->NodeKind(), PlanKind::kSort);
    }

    // (c) Constant shadowing: `SELECT v AS c FROM p WHERE c = 5` where `p.v`
    //     is NOT constant. `ORDER BY c` must NOT elide Sort.
    {
      Memo mc;
      mc.SetTableSchemas({{"p", ps}});
      const Expression c_eq_5 = BinaryExpressionExp(
          ColumnValueExp(ColumnName("p", "c")), BinaryOperation::kEquals,
          ConstantValueExp(Value(int64_t{5})));
      const GroupId gc = mc.Build({"p"}, {{c_eq_5, {"p"}}});
      mc.EnsureLogicalProperties(gc);
      const Plan shadow_const = std::make_shared<ProjectionPlan>(
          leaf_p, std::vector<NamedExpression>{NamedExpression(
                      "c", ColumnValueExp(ColumnName("p", "v")))});
      LogicalExpression sort_c{.operation = LogicalOperator::kSort,
                               .children = {gc},
                               .target_list = {NamedExpression(
                                   "c", ColumnValueExp(ColumnName("", "c")))},
                               .sort_ascending = {true},
                               .sort_nulls_first = {true}};
      const auto sh_c = FindRule("sort").Apply(
          mc, gc, sort_c,
          {BestPlan{
              .plan = shadow_const, .estimated_rows = 100.0, .group = gc}},
          {}, rctx);
      ASSERT_EQ(sh_c.size(), 1U);
      EXPECT_EQ(sh_c[0].plan->NodeKind(), PlanKind::kSort);
    }
  }
}

TEST_F(ImplementationRulesTest,
       ImplSetOpGuardsRowPositionAndAlignsOrUnionBranches) {
  const Schema sc_wide(
      "tbl1",
      {Column("u", ValueType::kInt64), Column("c1", ValueType::kVarChar),
       Column("c2", ValueType::kInt64), Column("c3", ValueType::kDouble)});
  const Schema sc_narrow("tbl1", {Column("u", ValueType::kInt64),
                                  Column("c2", ValueType::kInt64)});
  const Schema sc_reordered(
      "tbl1", {Column("c2", ValueType::kInt64), Column("u", ValueType::kInt64),
               Column("c1", ValueType::kVarChar)});
  const Schema sc_disjoint("tbl1", {Column("x", ValueType::kInt64)});
  const Schema sc_dup(
      "tbl1", {Column("u", ValueType::kInt64), Column("u", ValueType::kInt64)});

  const Plan p_wide = std::make_shared<ValuesPlan>(sc_wide, std::vector<Row>{});
  const Plan p_narrow =
      std::make_shared<ValuesPlan>(sc_narrow, std::vector<Row>{});
  const Plan p_reordered =
      std::make_shared<ValuesPlan>(sc_reordered, std::vector<Row>{});
  const Plan p_disjoint =
      std::make_shared<ValuesPlan>(sc_disjoint, std::vector<Row>{});
  const Plan p_dup = std::make_shared<ValuesPlan>(sc_dup, std::vector<Row>{});

  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;

  // 1. require_row_position must reject ImplSetOp (UPDATE/DELETE sources cannot
  //    consume SetOperationPlan without valid RowPositions).
  {
    Memo memo;
    const GroupId root = memo.Build({"tbl1"});
    const GroupId b0 = memo.EnsureDerivedGroup({"tbl1"}, "or_union_branch:0:0");
    const GroupId b1 = memo.EnsureDerivedGroup({"tbl1"}, "or_union_branch:0:1");
    const LogicalExpression le{.operation = LogicalOperator::kUnionAll,
                               .children = {b0, b1}};
    PhysicalProperties req;
    req.require_row_position = true;
    const auto alts =
        FindRule("set_operation")
            .Apply(
                memo, root, le,
                {BestPlan{.plan = p_wide, .estimated_rows = 10.0, .group = b0},
                 BestPlan{.plan = p_wide, .estimated_rows = 10.0, .group = b1}},
                req, rctx);
    EXPECT_TRUE(alts.empty());
  }

  // 2. General (non-or_union_branch) SetOperation rejects mismatched widths.
  {
    Memo memo;
    const GroupId root = memo.Build({"tbl1"});
    const GroupId b0 = memo.EnsureDerivedGroup({"tbl1"}, "branch_a");
    const GroupId b1 = memo.EnsureDerivedGroup({"tbl1"}, "branch_b");
    const LogicalExpression le{.operation = LogicalOperator::kUnionAll,
                               .children = {b0, b1}};
    const auto alts =
        FindRule("set_operation")
            .Apply(
                memo, root, le,
                {BestPlan{.plan = p_wide, .estimated_rows = 10.0, .group = b0},
                 BestPlan{
                     .plan = p_narrow, .estimated_rows = 10.0, .group = b1}},
                PhysicalProperties{}, rctx);
    EXPECT_TRUE(alts.empty());
  }

  // 3. or_union_branch UNION ALL aligns mismatched width & column order to the
  //    common columns in first-branch order via ProjectionPlan.
  {
    Memo memo;
    const GroupId root = memo.Build({"tbl1"});
    const GroupId b0 = memo.EnsureDerivedGroup({"tbl1"}, "or_union_branch:0:0");
    const GroupId b1 = memo.EnsureDerivedGroup({"tbl1"}, "or_union_branch:0:1");
    const LogicalExpression le{.operation = LogicalOperator::kUnionAll,
                               .children = {b0, b1}};
    const auto alts =
        FindRule("set_operation")
            .Apply(
                memo, root, le,
                {BestPlan{.plan = p_wide, .estimated_rows = 10.0, .group = b0},
                 BestPlan{
                     .plan = p_reordered, .estimated_rows = 10.0, .group = b1}},
                PhysicalProperties{}, rctx);
    ASSERT_EQ(alts.size(), 1U);
    ASSERT_EQ(alts[0].plan->NodeKind(), PlanKind::kSetOperation);
    const auto& sop = static_cast<const SetOperationPlan&>(*alts[0].plan);
    ASSERT_EQ(sop.Children().size(), 2U);
    const Schema& s0 = sop.Children()[0]->GetSchema();
    const Schema& s1 = sop.Children()[1]->GetSchema();
    ASSERT_EQ(s0.ColumnCount(), 3U);
    ASSERT_EQ(s1.ColumnCount(), 3U);
    EXPECT_EQ(s0.GetColumn(0).Name().name, "u");
    EXPECT_EQ(s0.GetColumn(1).Name().name, "c1");
    EXPECT_EQ(s0.GetColumn(2).Name().name, "c2");
    EXPECT_EQ(s1.GetColumn(0).Name().name, "u");
    EXPECT_EQ(s1.GetColumn(1).Name().name, "c1");
    EXPECT_EQ(s1.GetColumn(2).Name().name, "c2");
  }

  // 4. or_union_branch rejects disjoint schemas and duplicate column names.
  {
    Memo memo;
    const GroupId root = memo.Build({"tbl1"});
    const GroupId b0 = memo.EnsureDerivedGroup({"tbl1"}, "or_union_branch:0:0");
    const GroupId b1 = memo.EnsureDerivedGroup({"tbl1"}, "or_union_branch:0:1");
    const LogicalExpression le{.operation = LogicalOperator::kUnionAll,
                               .children = {b0, b1}};
    const auto empty_inter =
        FindRule("set_operation")
            .Apply(
                memo, root, le,
                {BestPlan{
                     .plan = p_narrow, .estimated_rows = 10.0, .group = b0},
                 BestPlan{
                     .plan = p_disjoint, .estimated_rows = 10.0, .group = b1}},
                PhysicalProperties{}, rctx);
    EXPECT_TRUE(empty_inter.empty());

    const auto amb =
        FindRule("set_operation")
            .Apply(
                memo, root, le,
                {BestPlan{
                     .plan = p_narrow, .estimated_rows = 10.0, .group = b0},
                 BestPlan{.plan = p_dup, .estimated_rows = 10.0, .group = b1}},
                PhysicalProperties{}, rctx);
    EXPECT_TRUE(amb.empty());
  }
}

TEST_F(ImplementationRulesTest,
       SemiAntiSingleAndTwoValuedMarkStripRedundantEquiIsNotNullSafely) {
  const Schema lsc(
      "a", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc(
      "b", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Plan lp = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan rp = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const std::vector<BestPlan> ch{BestPlan{.plan = lp, .estimated_rows = 100.0},
                                 BestPlan{.plan = rp, .estimated_rows = 100.0}};

  const Expression eq_k = MakeEq("a", "k", "b", "k");
  const Expression neq_v = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "v")), BinaryOperation::kNotEquals,
      ColumnValueExp(ColumnName("b", "v")));
  const Expression a_k_nn = UnaryExpressionExp(
      ColumnValueExp(ColumnName("a", "k")), UnaryOperation::kIsNotNull);
  const Expression safe_pred = BinaryExpressionExp(
      BinaryExpressionExp(eq_k, BinaryOperation::kAnd, neq_v),
      BinaryOperation::kAnd, a_k_nn);
  const Expression div_v = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide,
                          ColumnValueExp(ColumnName("b", "v"))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
  const Expression throw_pred = BinaryExpressionExp(
      BinaryExpressionExp(eq_k, BinaryOperation::kAnd, a_k_nn),
      BinaryOperation::kAnd, div_v);

  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;
  const Schema joined_sc = lsc + rsc;
  const ScopedActiveRewriteSchema active(&joined_sc);

  auto apply_hash = [&](LogicalOperator op, uint8_t join_type,
                        const Expression& pred, bool mark_null_aware = false) {
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = op;
    le.join_type = join_type;
    le.predicate = pred;
    if (op == LogicalOperator::kJoin &&
        join_type == static_cast<uint8_t>(JoinKind::kMark)) {
      le.mark_column = ColumnName("m", "flag");
      le.mark_null_aware = mark_null_aware;
    }
    return FindRule("hash_join")
        .Apply(memo, root, le, ch, PhysicalProperties{}, rctx);
  };

  // Semi, Anti, Single, and 2-valued Mark strip redundant IS NOT NULL when
  // residuals cannot throw.
  struct Case {
    LogicalOperator op;
    uint8_t jt;
    const char* label;
  };
  for (const Case& c :
       std::vector<Case>{{LogicalOperator::kSemiJoin, 0, "semi"},
                         {LogicalOperator::kAntiJoin, 0, "anti"},
                         {LogicalOperator::kJoin,
                          static_cast<uint8_t>(JoinKind::kSingle), "single"},
                         {LogicalOperator::kJoin,
                          static_cast<uint8_t>(JoinKind::kMark), "mark_2vl"}}) {
    const auto alts =
        apply_hash(c.op, c.jt, safe_pred, /*mark_null_aware=*/false);
    ASSERT_FALSE(alts.empty()) << c.label;
    const auto* pp = dynamic_cast<const ProductPlan*>(alts[0].plan.get());
    ASSERT_NE(pp, nullptr) << c.label;
    ASSERT_NE(pp->ResidualNote(), nullptr) << c.label;
    EXPECT_EQ(pp->ResidualNote()->ToString(), neq_v->ToString()) << c.label;
  }

  // Throwing sibling residual preserves IS NOT NULL on Semi join.
  {
    const auto alts =
        apply_hash(LogicalOperator::kSemiJoin, 0, throw_pred, false);
    ASSERT_FALSE(alts.empty());
    const auto* pp = dynamic_cast<const ProductPlan*>(alts[0].plan.get());
    ASSERT_NE(pp, nullptr);
    ASSERT_NE(pp->ResidualNote(), nullptr);
    EXPECT_NE(pp->ResidualNote()->ToString().find("IS NOT NULL"),
              std::string::npos)
        << pp->ResidualNote()->ToString();
  }

  // 3-valued Mark (mark_null_aware=true) and FullOuter preserve IS NOT NULL.
  {
    const auto m3_alts =
        apply_hash(LogicalOperator::kJoin,
                   static_cast<uint8_t>(JoinKind::kMark), safe_pred,
                   /*mark_null_aware=*/true);
    ASSERT_FALSE(m3_alts.empty());
    const auto* pp = dynamic_cast<const ProductPlan*>(m3_alts[0].plan.get());
    ASSERT_NE(pp, nullptr);
    ASSERT_NE(pp->ResidualNote(), nullptr);
    EXPECT_NE(pp->ResidualNote()->ToString().find("IS NOT NULL"),
              std::string::npos)
        << pp->ResidualNote()->ToString();
  }
  {
    const auto fo_alts =
        apply_hash(LogicalOperator::kOuterJoin, /*full=*/2, safe_pred, false);
    ASSERT_FALSE(fo_alts.empty());
    const auto* pp = dynamic_cast<const ProductPlan*>(fo_alts[0].plan.get());
    ASSERT_NE(pp, nullptr);
    ASSERT_NE(pp->ResidualNote(), nullptr);
    EXPECT_NE(pp->ResidualNote()->ToString().find("IS NOT NULL"),
              std::string::npos)
        << pp->ResidualNote()->ToString();
  }

  // NullAwareAnti must NOT strip IS NOT NULL (so hash NAA rejects residual).
  {
    const Expression naa_pred =
        BinaryExpressionExp(eq_k, BinaryOperation::kAnd, a_k_nn);
    const auto naa_alts = apply_hash(
        LogicalOperator::kAntiJoin,
        static_cast<uint8_t>(JoinKind::kNullAwareAnti), naa_pred, false);
    EXPECT_TRUE(naa_alts.empty());
  }
}

TEST_F(ImplementationRulesTest,
       ParachuteCboCostDiscountsTlcsFkBlockPruningAndFailsClosed) {
  const std::string suffix = RandomString();
  const std::string p_name = "para_p_" + suffix;
  const std::string c_name = "para_c_" + suffix;
  const Schema parent_sc(
      p_name,
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("grp", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  const Schema child_sc(
      c_name,
      {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("p_id", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  {
    TransactionContext wtx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, p, db_->CreateTable(wtx, parent_sc));
    ASSIGN_OR_ASSERT_FAIL(Table, c, db_->CreateTable(wtx, child_sc));
    // 100 parents with grp == id / 10 (10 groups: 0..9).
    for (int64_t i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(
          p.Insert(wtx.txn_, Row({Value(i), Value(i / 10)})).GetStatus());
    }
    // 35,000 child rows (> RowPage::kMaxColumnarRows = 32,768) => 2 TLCS
    // blocks: block 0 has grp in [1..9], block 1 has grp == 0, so `grp = 0`
    // skips block 0 via Parachute block summaries.
    for (int64_t i = 0; i < 35000; ++i) {
      const int64_t pid = (i < 32768) ? (10 + (i % 90)) : (i % 10);
      ASSERT_SUCCESS(
          c.Insert(wtx.txn_, Row({Value(i), Value(pid)})).GetStatus());
    }
    ASSERT_SUCCESS(
        db_->SetTableForeignKeys(wtx, c_name,
                                 {TableForeignKey{.name = "fk_p",
                                                  .child_columns = {"p_id"},
                                                  .parent_table = p_name,
                                                  .parent_columns = {"id"},
                                                  .enforced = true}}));
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  {
    TransactionContext stx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(stx, p_name));
    ASSERT_SUCCESS(db_->RefreshStatistics(stx, c_name));
    ASSERT_SUCCESS(db_->CompactTableToTlcs(stx, c_name, false, true, false));
    ASSERT_SUCCESS(stx.PreCommit());
  }

  TransactionContext rtx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pt, rtx.GetTable(p_name));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ct, rtx.GetTable(c_name));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, pst,
                        rtx.GetStats(p_name));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, cst,
                        rtx.GetStats(c_name));
  ASSERT_NE(ct->GetBackingTlcsStore(), nullptr);
  ASSERT_GT(ct->GetBackingTlcsStore()->BlockCount(), 1U);
  ASSERT_TRUE(
      ct->GetBackingTlcsStore()->HasAuxSection(TlcsFile::kAuxTagParachute));

  auto hash_cost = [&](const std::shared_ptr<Table>& child_tbl,
                       const Expression& parent_pred, double parent_rows) {
    const Expression eq_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName(c_name, "p_id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName(p_name, "id")));
    Memo memo;
    const GroupId gj =
        memo.Build({c_name, p_name}, {{eq_pred, {c_name, p_name}}});
    const GroupId gc = memo.FindGroup({c_name});
    const GroupId gp = memo.FindGroup({p_name});
    const Plan c_scan = std::make_shared<FullScanPlan>(*child_tbl, *cst);
    Plan p_plan = std::make_shared<FullScanPlan>(*pt, *pst);
    if (parent_pred) {
      p_plan = std::make_shared<SelectionPlan>(p_plan, parent_pred);
    }
    const std::vector<BestPlan> kids{
        BestPlan{.plan = c_scan, .estimated_rows = 6000.0, .group = gc},
        BestPlan{.plan = p_plan, .estimated_rows = parent_rows, .group = gp}};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts =
        FindRule("hash_join")
            .Apply(memo, gj,
                   LogicalExpression{.operation = LogicalOperator::kJoin,
                                     .children = {gc, gp},
                                     .predicate = eq_pred},
                   kids, PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts[0].local_cost;
  };

  const Expression selective_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName(p_name, "grp")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{0})));
  const Expression high_sel_skip_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName(p_name, "grp")),
      BinaryOperation::kGreaterThanEquals, ConstantValueExp(Value(int64_t{1})));
  const Expression broad_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName(p_name, "grp")),
      BinaryOperation::kGreaterThanEquals, ConstantValueExp(Value(int64_t{0})));

  // Drop FK metadata on a shallow copy to confirm fail-closed invariance.
  auto ct_no_fk = std::make_shared<Table>(*ct);
  ct_no_fk->SetForeignKeys({});

  // 1. High-selectivity filter (grp = 0): DF fires on both, and Parachute
  //    block pruning adds calibrated TLCS skip savings on top of DF.
  const double with_para_and_df = hash_cost(ct, selective_pred, 10.0);
  const double df_only_no_fk = hash_cost(ct_no_fk, selective_pred, 10.0);
  // 2. Moderate filter (grp >= 1, 90% rows -> DF off, skips block 1):
  //    Parachute still discounts block skipping cleanly.
  const double with_para_no_df = hash_cost(ct, high_sel_skip_pred, 90.0);
  const double no_para_no_df = hash_cost(ct_no_fk, high_sel_skip_pred, 90.0);
  // 3. Broad filter (grp >= 0, 0 blocks skipped): Parachute adds 0 credit.
  const double no_block_skip = hash_cost(ct, broad_pred, 100.0);
  const double no_block_skip_no_fk = hash_cost(ct_no_fk, broad_pred, 100.0);

  EXPECT_LT(with_para_and_df, df_only_no_fk);
  EXPECT_LT(with_para_no_df, no_para_no_df);
  EXPECT_DOUBLE_EQ(no_block_skip, no_block_skip_no_fk);
  ASSERT_SUCCESS(rtx.Abort());
}

TEST_F(ImplementationRulesTest,
       RptTransferCboCostDiscountsMultiJoinProbeSubtreeAndFailsClosed) {
  auto make_stats = [](const Schema& sc, size_t rows,
                       const std::vector<size_t>& ndvs) {
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(sc.GetColumn(i).Type(), rows, 0,
                                               ndvs[i], {}, {}, {}, {}, 0.0));
    }
    ts.Assign(rows, std::move(cols));
    return ts;
  };

  Column u_col("uk", ValueType::kInt64);
  u_col.SetUnsigned(true);
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column vec_col("vk", ValueType::kBytes);
  vec_col.SetVectorDimension(4);
  const Schema sf(
      "rf", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
             Column("iv", ValueType::kInterval), ci_col,
             Column("bin_s", ValueType::kVarChar),
             Column("num", ValueType::kNumeric), u_col, vec_col});
  const Schema sd1("rd1", {Column("id", ValueType::kInt64)});
  const Schema sd2("rd2", {Column("id", ValueType::kInt64),
                           Column("iv", ValueType::kInterval), ci_col,
                           Column("bin_s", ValueType::kVarChar),
                           Column("num", ValueType::kNumeric), u_col, vec_col});
  std::vector<std::shared_ptr<Table>> owned_tables;
  auto dummy_scan = [&](const Schema& sc, size_t rows,
                        const std::vector<size_t>& ndvs) -> Plan {
    const std::string name = std::string(sc.Name()) + "_" + RandomString();
    TransactionContext tx = db_->BeginContext();
    std::vector<Column> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(sc.GetColumn(i));
    }
    Schema phys(name, std::move(cols));
    auto t = db_->CreateTable(tx, phys);
    EXPECT_SUCCESS(t.GetStatus());
    EXPECT_SUCCESS(tx.PreCommit());
    auto tbl = std::make_shared<Table>(t.Value());
    owned_tables.push_back(tbl);
    auto st = make_stats(phys, rows, ndvs);
    return std::make_shared<RelationRenamePlan>(
        std::make_shared<FullScanPlan>(*tbl, st), std::string(sc.Name()), name);
  };

  const Plan pf = dummy_scan(
      sf, 100000, {10000, 10000, 10000, 10000, 10000, 10000, 10000, 10000});
  const Plan pd1 = dummy_scan(sd1, 10000, {10000});
  const Plan pd2 =
      dummy_scan(sd2, 6000, {6000, 6000, 6000, 6000, 6000, 6000, 6000});

  const Plan inner_join = std::make_shared<ProductPlan>(
      pf, std::vector<ColumnName>{ColumnName("rf", "k1")}, pd1,
      std::vector<ColumnName>{ColumnName("rd1", "id")}, HashJoinMode::kInMemory,
      JoinKind::kInner, size_t{100000});

  auto run_top_join = [&](const Plan& probe_plan, const std::string& pcol,
                          const std::string& bcol, size_t budget_bytes) {
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("rf", pcol)), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("rd2", bcol)));
    Memo memo;
    const GroupId gj = memo.Build({"rf", "rd1", "rd2"}, {{eq, {"rf", "rd2"}}});
    const GroupId gp = memo.EnsureDerivedGroup({"rf", "rd1"}, "inner");
    const GroupId gb = memo.FindGroup({"rd2"});
    const std::vector<BestPlan> kids{
        BestPlan{.plan = probe_plan, .estimated_rows = 100000.0, .group = gp},
        BestPlan{.plan = pd2, .estimated_rows = 6000.0, .group = gb}};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = budget_bytes;
    const auto alts =
        FindRule("hash_join")
            .Apply(memo, gj,
                   LogicalExpression{.operation = LogicalOperator::kJoin,
                                     .children = {gp, gb},
                                     .predicate = eq},
                   kids, PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts[0].local_cost;
  };

  const char* prev_rpt = platform::GetEnv("TINYLAMB_DISABLE_RPT");
  const std::optional<std::string> saved_rpt =
      prev_rpt ? std::optional<std::string>(prev_rpt) : std::nullopt;
  struct RestoreRpt {
    std::optional<std::string> saved;
    ~RestoreRpt() {
      if (saved.has_value()) {
        platform::SetEnv("TINYLAMB_DISABLE_RPT", saved->c_str(), 1);
      } else {
        platform::UnsetEnv("TINYLAMB_DISABLE_RPT");
      }
    }
  } restore_rpt{saved_rpt};

  platform::UnsetEnv("TINYLAMB_DISABLE_RPT");
  const double with_rpt =
      run_top_join(inner_join, "k2", "id", size_t{64} << 20);
  const double interval_with_rpt =
      run_top_join(inner_join, "iv", "iv", size_t{64} << 20);
  const double ci_with_rpt =
      run_top_join(inner_join, "ci", "ci", size_t{64} << 20);
  const double mismatch_coll_with_rpt =
      run_top_join(inner_join, "ci", "bin_s", size_t{64} << 20);
  const double num_with_rpt =
      run_top_join(inner_join, "num", "num", size_t{64} << 20);
  const double uint_with_rpt =
      run_top_join(inner_join, "uk", "uk", size_t{64} << 20);
  const double vec_with_rpt =
      run_top_join(inner_join, "vk", "vk", size_t{64} << 20);
  const double single_hop_with_rpt =
      run_top_join(pf, "k2", "id", size_t{64} << 20);

  platform::SetEnv("TINYLAMB_DISABLE_RPT", "1", 1);
  const double without_rpt =
      run_top_join(inner_join, "k2", "id", size_t{64} << 20);
  const double interval_without_rpt =
      run_top_join(inner_join, "iv", "iv", size_t{64} << 20);
  const double ci_without_rpt =
      run_top_join(inner_join, "ci", "ci", size_t{64} << 20);
  const double mismatch_coll_without_rpt =
      run_top_join(inner_join, "ci", "bin_s", size_t{64} << 20);
  const double num_without_rpt =
      run_top_join(inner_join, "num", "num", size_t{64} << 20);
  const double uint_without_rpt =
      run_top_join(inner_join, "uk", "uk", size_t{64} << 20);
  const double vec_without_rpt =
      run_top_join(inner_join, "vk", "vk", size_t{64} << 20);
  const double single_hop_without_rpt =
      run_top_join(pf, "k2", "id", size_t{64} << 20);

  // Transferable types per `rpt_transfer_pass.hpp::IsTransferableKeyType`:
  // INT64, INTERVAL, and matching und:ci VARCHAR receive RPT credit.
  EXPECT_LT(with_rpt, without_rpt);
  EXPECT_LT(interval_with_rpt, interval_without_rpt);
  EXPECT_LT(ci_with_rpt, ci_without_rpt);
  // Fail-closed: NUMERIC, UINT64, VECTOR, mismatched collations, and 2-way
  // (non-multi-join) probes get 0 credit.
  EXPECT_DOUBLE_EQ(mismatch_coll_with_rpt, mismatch_coll_without_rpt);
  EXPECT_DOUBLE_EQ(num_with_rpt, num_without_rpt);
  EXPECT_DOUBLE_EQ(uint_with_rpt, uint_without_rpt);
  EXPECT_DOUBLE_EQ(vec_with_rpt, vec_without_rpt);
  EXPECT_DOUBLE_EQ(single_hop_with_rpt, single_hop_without_rpt);
}

TEST_F(ImplementationRulesTest,
       GroupJoinFuseAndSurrogateDimCboCostInImplAggregation) {
  const std::string suffix = RandomString();
  TransactionContext tx = db_->BeginContext();
  const Schema fact_sc(
      "gj_f_" + suffix,
      {Column("dim_id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("tag", ValueType::kVarChar),
       Column("val", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  const Schema dim_sc(
      "gj_d_" + suffix,
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("cat", ValueType::kVarChar), Column("arr", ValueType::kArray)});
  ASSIGN_OR_ASSERT_FAIL(Table, ft, db_->CreateTable(tx, fact_sc));
  ASSIGN_OR_ASSERT_FAIL(Table, dt, db_->CreateTable(tx, dim_sc));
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
    ts.Assign(rows, std::move(cols));
    return ts;
  };
  const Plan f_scan = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(
          ft, make_stats(fact_sc, 100000, {1000, 1000, 100000})),
      "f", std::string(fact_sc.Name()));
  const Plan d_scan = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(
          dt, make_stats(dim_sc, 1000, {1000, 1000, 10})),
      "d", std::string(dim_sc.Name()));

  auto make_join = [&](HashJoinMode mode) {
    return std::make_shared<ProductPlan>(
        f_scan, std::vector<ColumnName>{ColumnName("f", "dim_id")}, d_scan,
        std::vector<ColumnName>{ColumnName("d", "id")}, mode, JoinKind::kInner,
        size_t{100000});
  };
  const Plan hj_mem = make_join(HashJoinMode::kInMemory);
  const Plan hj_hyb = make_join(HashJoinMode::kHybrid);

  auto agg_cost = [&](const Plan& child, const ColumnName& gcol,
                      double in_rows) {
    Memo memo;
    const GroupId gj = memo.Build({"f", "d"});
    const GroupId ga = memo.EnsureDerivedGroup({"f", "d"}, "agg");
    LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gj},
        .target_list = {
            NamedExpression("k", ColumnValueExp(gcol)),
            NamedExpression(
                "s", AggregateExpressionExp(
                         AggregationType::kSum,
                         ColumnValueExp(ColumnName("f", "val")), false))},
        .grouping_sets = {ColumnValueExp(gcol)}};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts =
        FindRule("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{
                       .plan = child, .estimated_rows = in_rows, .group = gj}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts[0].local_cost;
  };

  // All 3 columns have NDV=1,000 so base HashAgg costs are identical:
  // - d.id (unique build join key): GroupJoinFuse (0.65x).
  // - d.cat (build-side VARCHAR non-join key): SurrogateDim (0.68x + build).
  // - f.tag (probe-side VARCHAR): plain HashAggregate (1.0x).
  const double fuse_cost = agg_cost(hj_mem, ColumnName("d", "id"), 100000.0);
  const double surr_cost = agg_cost(hj_mem, ColumnName("d", "cat"), 100000.0);
  const double probe_cost = agg_cost(hj_mem, ColumnName("f", "tag"), 100000.0);
  const double hybrid_id_cost =
      agg_cost(hj_hyb, ColumnName("d", "id"), 100000.0);
  const double hybrid_cat_cost =
      agg_cost(hj_hyb, ColumnName("d", "cat"), 100000.0);
  const double arr_cost = agg_cost(hj_mem, ColumnName("d", "arr"), 100000.0);

  EXPECT_LT(fuse_cost, surr_cost);
  EXPECT_LT(surr_cost, probe_cost);
  // Fail-closed: hybrid spilling HashJoin and ARRAY keys receive no discount.
  EXPECT_DOUBLE_EQ(hybrid_id_cost, probe_cost);
  EXPECT_DOUBLE_EQ(hybrid_cat_cost, probe_cost);
  EXPECT_DOUBLE_EQ(arr_cost, probe_cost);
}

TEST_F(ImplementationRulesTest,
       TopKFenceCboCostDiscountsDirectIntFullScanAndFailsClosed) {
  const std::string suffix = RandomString();
  TransactionContext tx = db_->BeginContext();
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema sc("tkf_" + suffix, {Column("k", ValueType::kInt64), u_col,
                                    Column("s", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(tx, sc));
  ASSERT_SUCCESS(tx.PreCommit());

  TableStatistics st(sc);
  st.Assign(100000, {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0,
                                               100000, {}, {}, {}, {}, 0.0),
                     ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0,
                                               100000, {}, {}, {}, {}, 0.0),
                     ColumnStats::FromRawParts(ValueType::kVarChar, 100000, 0,
                                               100000, {}, {}, {}, {}, 0.0)});
  const Plan fscan = std::make_shared<FullScanPlan>(tbl, st);
  const Plan filtered = std::make_shared<SelectionPlan>(
      fscan, BinaryExpressionExp(ColumnValueExp(ColumnName(sc.Name(), "k")),
                                 BinaryOperation::kGreaterThan,
                                 ConstantValueExp(Value(int64_t{0}))));

  auto topn_cost = [&](const Plan& child, const std::string& col,
                       bool with_ties = false) {
    Memo memo;
    const GroupId g = memo.Build({std::string(sc.Name())});
    LogicalExpression le{.operation = LogicalOperator::kTopN,
                         .children = {g},
                         .target_list = {NamedExpression(
                             col, ColumnValueExp(ColumnName(sc.Name(), col)))},
                         .sort_ascending = {true},
                         .limit_count = size_t{10},
                         .with_ties = with_ties};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts = FindRule("topn").Apply(
        memo, g, le,
        {BestPlan{.plan = child, .estimated_rows = 100000.0, .group = g}},
        PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts[0].local_cost;
  };

  const double direct_int = topn_cost(fscan, "k");
  const double filtered_int = topn_cost(filtered, "k");
  const double direct_uint = topn_cost(fscan, "u");
  const double direct_str = topn_cost(fscan, "s");
  const double with_ties = topn_cost(fscan, "k", /*with_ties=*/true);

  EXPECT_LT(direct_int, filtered_int);
  EXPECT_LT(direct_int, direct_uint);
  EXPECT_LT(direct_int, direct_str);
  EXPECT_LT(direct_int, with_ties);
  // Unsigned and filtered fail closed to the exact same unfenced formula.
  EXPECT_DOUBLE_EQ(filtered_int, direct_uint);
}

TEST_F(ImplementationRulesTest,
       DiamondHardenedJoinCboCostUsesInnerProbeRowsOnFanout) {
  const std::string suffix = RandomString();
  const std::string a_name = "dhj_a_" + suffix;
  const std::string b_name = "dhj_b_" + suffix;
  const std::string c_name = "dhj_c_" + suffix;
  const Schema sa(a_name, {Column("id", ValueType::kInt64),
                           Column("bk", ValueType::kInt64)});
  const Schema sb(b_name, {Column("ak", ValueType::kInt64),
                           Column("ck", ValueType::kInt64)});
  const Schema sc(
      c_name, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    TransactionContext tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(tx, sa).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, sb).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
    ASSERT_SUCCESS(db_->CreateIndex(tx, c_name, IndexSchema("idx_c_k", {0})));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  auto make_stats = [](const Schema& s, size_t rows,
                       const std::vector<size_t>& ndvs) {
    TableStatistics ts(s);
    std::vector<ColumnStats> cols;
    cols.reserve(s.ColumnCount());
    for (size_t i = 0; i < s.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(s.GetColumn(i).Type(), rows, 0,
                                               ndvs[i], {}, {}, {}, {}, 0.0));
    }
    ts.Assign(rows, std::move(cols));
    return std::make_shared<TableStatistics>(std::move(ts));
  };

  TransactionContext rtx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, rtx.GetTable(a_name));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, rtx.GetTable(b_name));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc, rtx.GetTable(c_name));
  const auto sta = make_stats(sa, 1000, {1000, 100});
  const auto stb = make_stats(sb, 5000, {100, 1000});
  const auto stc = make_stats(sc, 10000, {10000, 10000});

  const Plan pa = std::make_shared<FullScanPlan>(*ta, *sta);
  const Plan pb = std::make_shared<FullScanPlan>(*tb, *stb);
  const Plan pc = std::make_shared<FullScanPlan>(*tc, *stc);
  // Inner right-built HashJoin expands 1,000 rows of A into 50,000 rows.
  auto make_inner = [&](HashJoinMode mode) {
    auto p = std::make_shared<ProductPlan>(
        pa, std::vector<ColumnName>{ColumnName(a_name, "bk")}, pb,
        std::vector<ColumnName>{ColumnName(b_name, "ak")}, mode,
        JoinKind::kInner, size_t{50000});
    // Force right-build (build B, probe A).
    p->SetBuildSideRowHints(50000, 5000);
    return p;
  };
  const Plan inner_mem = make_inner(HashJoinMode::kInMemory);
  const Plan inner_hyb = make_inner(HashJoinMode::kHybrid);
  ASSERT_FALSE(static_cast<const ProductPlan*>(inner_mem.get())->BuildLeft());

  auto idx_join_cost = [&](const Plan& left_plan, const ColumnName& probe_col) {
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp(probe_col), BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName(c_name, "k")));
    Memo memo;
    const GroupId gj = memo.Build({a_name, b_name, c_name},
                                  {{eq, {probe_col.schema, c_name}}});
    const GroupId gl = memo.EnsureDerivedGroup({a_name, b_name}, "ab");
    const GroupId gc = memo.FindGroup({c_name});
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    rctx.tables = {{c_name, tc}};
    rctx.statistics = {{c_name, stc}};
    const auto alts =
        FindRule("index_join")
            .Apply(
                memo, gj,
                LogicalExpression{.operation = LogicalOperator::kJoin,
                                  .children = {gl, gc},
                                  .predicate = eq},
                {BestPlan{
                     .plan = left_plan, .estimated_rows = 50000.0, .group = gl},
                 BestPlan{.plan = pc, .estimated_rows = 10000.0, .group = gc}},
                PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts[0].local_cost;
  };

  // Probe key from inner probe side (a.id): DHJ probes 1,000 rows instead of
  // 50,000!
  const double dhj_cost = idx_join_cost(inner_mem, ColumnName(a_name, "id"));
  // Probe key from inner build side (b.ck): DHJ inapplicable, probes 50,000.
  const double non_dhj_build_key =
      idx_join_cost(inner_mem, ColumnName(b_name, "ck"));
  // Hybrid inner HashJoin: DHJ inapplicable (fail-closed).
  const double non_dhj_hybrid =
      idx_join_cost(inner_hyb, ColumnName(a_name, "id"));

  EXPECT_LT(dhj_cost, non_dhj_build_key * 0.25);
  EXPECT_LT(dhj_cost, non_dhj_hybrid * 0.25);
  EXPECT_DOUBLE_EQ(non_dhj_build_key, non_dhj_hybrid);
  ASSERT_SUCCESS(rtx.Abort());
}

TEST_F(ImplementationRulesTest,
       HashAggregateSpillPartitionCountAdaptsToEstimatedGroupsAndBudget) {
  const std::string tname = "agg_part_t_" + RandomString();
  const Schema sc(
      tname, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  TransactionContext tx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(tx, sc));
  ASSERT_SUCCESS(tx.PreCommit());

  auto make_leaf = [&](size_t rows, size_t ndv) {
    TableStatistics ts(sc);
    ts.Assign(rows, {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, ndv,
                                               {}, {}, {}, {}, 0.0),
                     ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, rows,
                                               {}, {}, {}, {}, 0.0)});
    return std::make_shared<FullScanPlan>(tbl, ts);
  };
  Memo memo;
  const GroupId g = memo.Build({tname});
  const GroupId ga = memo.EnsureDerivedGroup({tname}, "agg");
  LogicalExpression le{
      .operation = LogicalOperator::kAggregation,
      .children = {g},
      .target_list = {
          NamedExpression("k", ColumnValueExp(ColumnName(tname, "k"))),
          NamedExpression("s",
                          AggregateExpressionExp(
                              AggregationType::kSum,
                              ColumnValueExp(ColumnName(tname, "v")), false))},
      .grouping_sets = {ColumnValueExp(ColumnName(tname, "k"))}};

  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{1} << 20;  // 1 MiB.

  // Small group count (500) fitting in 1 MiB => no spill cost.
  const Plan fit_leaf = make_leaf(500, 500);
  const auto fit_alts =
      FindRule("aggregation")
          .Apply(
              memo, ga, le,
              {BestPlan{.plan = fit_leaf, .estimated_rows = 500.0, .group = g}},
              PhysicalProperties{}, rctx);
  ASSERT_FALSE(fit_alts.empty());
  const auto* fit_agg =
      dynamic_cast<const HashAggregatePlan*>(fit_alts[0].plan.get());
  ASSERT_NE(fit_agg, nullptr);
  EXPECT_LE(fit_agg->EstimatedGroups(),
            static_cast<double>(fit_agg->RowCapacity()));
  EXPECT_DOUBLE_EQ(fit_alts[0].cost_breakdown.spill_io, 0.0);

  // Large group count (200k) exceeding 64 KiB => positive spill cost; runtime
  // OocGroupAggSink derives radix partition count from EstimatedGroups() and
  // its live QueryMemoryGrant.
  rctx.operator_memory_budget_bytes = size_t{64} << 10;  // 64 KiB.
  const Plan spill_leaf = make_leaf(200000, 200000);
  const auto spill_alts = FindRule("aggregation")
                              .Apply(memo, ga, le,
                                     {BestPlan{.plan = spill_leaf,
                                               .estimated_rows = 200000.0,
                                               .group = g}},
                                     PhysicalProperties{}, rctx);
  ASSERT_FALSE(spill_alts.empty());
  const auto* spill_agg =
      dynamic_cast<const HashAggregatePlan*>(spill_alts[0].plan.get());
  ASSERT_NE(spill_agg, nullptr);
  EXPECT_GT(spill_agg->EstimatedGroups(),
            static_cast<double>(spill_agg->RowCapacity()));
  EXPECT_GT(spill_alts[0].cost_breakdown.spill_io, 0.0);
}

TEST_F(ImplementationRulesTest,
       IndexStatsClusteringFactorAndLeafPagesCostScanAndLookupJoin) {
  const std::string suffix = RandomString();
  const std::string tname = "idx_cf_t_" + suffix;
  const std::string lname = "idx_cf_l_" + suffix;
  const Schema tsc(
      tname, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
              Column("p", ValueType::kInt64)});
  const Schema lsc(lname, {Column("k", ValueType::kInt64)});
  {
    TransactionContext tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(tx, tsc).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, lsc).GetStatus());
    ASSERT_SUCCESS(db_->CreateIndex(tx, tname, IndexSchema("idx_kv", {0, 1})));
    ASSERT_SUCCESS(db_->CreateIndex(
        tx, tname, IndexSchema("idx_uniq_k", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext rtx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable(tname));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ltbl, rtx.GetTable(lname));
  ASSERT_EQ(tbl->IndexCount(), 2U);
  const Index& non_uniq_idx = tbl->GetIndex(0);
  const Index& uniq_idx = tbl->GetIndex(1);

  auto make_stats = [&](bool has_cf, double cf, uint64_t leaf_pages) {
    TableStatistics ts(tsc);
    // Keep column correlations neutral (0.0) so all clustering signal comes
    // solely from IndexStats::clustering_factor().
    ts.Assign(10000, {ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0,
                                                1000, {}, {}, {}, {}, 0.0),
                      ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0,
                                                10000, {}, {}, {}, {}, 0.0),
                      ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0,
                                                10000, {}, {}, {}, {}, 0.0)});
    IndexStats is_nu;
    is_nu.index_name = non_uniq_idx.sc_.name_;
    is_nu.kind = IndexStatKind::kLsm;
    is_nu.root_pid = static_cast<uint64_t>(non_uniq_idx.Root());
    is_nu.entry_count = 10000;
    is_nu.live_entries = 10000;
    is_nu.has_clustering_stats = has_cf;
    is_nu.clustering_factor_val = has_cf ? cf : 0.0;
    is_nu.leaf_page_count = has_cf ? leaf_pages : 0;

    IndexStats is_u = is_nu;
    is_u.index_name = uniq_idx.sc_.name_;
    is_u.is_unique = true;
    is_u.root_pid = static_cast<uint64_t>(uniq_idx.Root());
    ts.SetIndexStats({is_nu, is_u});
    return std::make_shared<TableStatistics>(std::move(ts));
  };

  auto range_scan_cost = [&](const std::shared_ptr<TableStatistics>& st,
                             bool covering) {
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName(tname, "k")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{5}))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName(tname, "v")),
                            BinaryOperation::kLessThan,
                            ConstantValueExp(Value(int64_t{5000}))));
    Memo memo;
    const GroupId g = memo.Build({tname}, {{pred, {tname}}});
    const LogicalExpression& le = memo.Get(g).expressions.front();
    RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    rctx.effective_dop = 1;
    PhysicalProperties req;
    if (!covering) {
      req.require_row_position = true;
    } else {
      rctx.scan_projections[tname] = {
          NamedExpression("k", ColumnValueExp(ColumnName(tname, "k"))),
          NamedExpression("v", ColumnValueExp(ColumnName(tname, "v")))};
    }
    const auto alts = FindRule("scan").Apply(memo, g, le, {}, req, rctx);
    for (const auto& alt : alts) {
      const PlanBase* p = alt.plan.get();
      if (p->NodeKind() == PlanKind::kSelection) {
        p = static_cast<const SelectionPlan*>(p)->Src().get();
      }
      if (!covering && p->NodeKind() == PlanKind::kIndexScan) {
        const auto* iscan = static_cast<const IndexScanPlan*>(p);
        if (iscan->GetIndex().sc_.name_ == non_uniq_idx.sc_.name_) {
          return alt.local_cost;
        }
      }
      if (covering && p->NodeKind() == PlanKind::kIndexOnlyScan) {
        const auto* ios = static_cast<const IndexOnlyScanPlan*>(p);
        if (ios->GetIndex().sc_.name_ == non_uniq_idx.sc_.name_) {
          return alt.local_cost;
        }
      }
    }
    ADD_FAILURE() << "missing expected index scan alternative";
    return -1.0;
  };

  const auto st_clustered_small = make_stats(true, 1.0, 8);
  const auto st_scattered_small = make_stats(true, 0.0, 8);
  const auto st_clustered_big = make_stats(true, 1.0, 2048);
  const auto st_no_cf = make_stats(false, 0.0, 0);

  // 1. Range IndexScan: scattered (cf=0) costs more than clustered (cf=1);
  //    more leaf_pages costs more; covering IndexOnlyScan is unaffected by cf
  //    but reflects leaf_pages.
  const double scan_cf1_p8 = range_scan_cost(st_clustered_small, false);
  const double scan_cf0_p8 = range_scan_cost(st_scattered_small, false);
  const double scan_cf1_p2048 = range_scan_cost(st_clustered_big, false);
  const double cov_cf1_p8 = range_scan_cost(st_clustered_small, true);
  const double cov_cf0_p8 = range_scan_cost(st_scattered_small, true);
  const double cov_cf1_p2048 = range_scan_cost(st_clustered_big, true);

  EXPECT_GT(scan_cf0_p8, scan_cf1_p8 * 2.0);
  EXPECT_GT(scan_cf1_p2048, scan_cf1_p8);
  EXPECT_DOUBLE_EQ(cov_cf0_p8, cov_cf1_p8);
  EXPECT_GT(cov_cf1_p2048, cov_cf1_p8);

  // 2. LookupJoin (AddIndexJoinAlts): non-unique multi-row lookup reflects
  //    both clustering_factor and leaf_pages, while unique 1:1 point probe
  //    reflects leaf_pages without a clustering_factor penalty.
  TableStatistics lst(lsc);
  lst.Assign(200, {ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 200, {},
                                             {}, {}, {}, 0.0)});
  const Plan lplan = std::make_shared<FullScanPlan>(*ltbl, lst);

  auto lookup_cost = [&](const std::shared_ptr<TableStatistics>& st,
                         const std::string& want_idx_name) {
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName(lname, "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName(tname, "k")));
    Memo memo;
    const GroupId gj = memo.Build({lname, tname}, {{eq, {lname, tname}}});
    const GroupId gl = memo.FindGroup({lname});
    const GroupId gr = memo.FindGroup({tname});
    const Plan rplan = std::make_shared<FullScanPlan>(*tbl, *st);
    RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    rctx.effective_dop = 1;
    const auto alts =
        FindRule("index_join")
            .Apply(
                memo, gj,
                LogicalExpression{.operation = LogicalOperator::kJoin,
                                  .children = {gl, gr},
                                  .predicate = eq},
                {BestPlan{.plan = lplan, .estimated_rows = 200.0, .group = gl},
                 BestPlan{
                     .plan = rplan, .estimated_rows = 10000.0, .group = gr}},
                PhysicalProperties{}, rctx);
    for (const auto& alt : alts) {
      const auto* pp = dynamic_cast<const ProductPlan*>(alt.plan.get());
      if (pp != nullptr && pp->RightIndex() != nullptr &&
          pp->RightIndex()->sc_.name_ == want_idx_name) {
        return alt.local_cost;
      }
    }
    ADD_FAILURE() << "missing index_join alt for " << want_idx_name;
    return -1.0;
  };

  const double nu_cf1_p8 =
      lookup_cost(st_clustered_small, non_uniq_idx.sc_.name_);
  const double nu_cf0_p8 =
      lookup_cost(st_scattered_small, non_uniq_idx.sc_.name_);
  const double nu_cf1_p2048 =
      lookup_cost(st_clustered_big, non_uniq_idx.sc_.name_);
  const double nu_nocf = lookup_cost(st_no_cf, non_uniq_idx.sc_.name_);
  const double u_cf1_p8 = lookup_cost(st_clustered_small, uniq_idx.sc_.name_);
  const double u_cf0_p8 = lookup_cost(st_scattered_small, uniq_idx.sc_.name_);
  const double u_cf1_p2048 = lookup_cost(st_clustered_big, uniq_idx.sc_.name_);
  const double u_nocf = lookup_cost(st_no_cf, uniq_idx.sc_.name_);

  EXPECT_GT(nu_cf0_p8, nu_cf1_p8 * 1.5);
  EXPECT_GT(nu_cf1_p2048, nu_cf1_p8);
  EXPECT_DOUBLE_EQ(nu_cf1_p8, nu_nocf);
  EXPECT_DOUBLE_EQ(u_cf0_p8, u_cf1_p8);
  EXPECT_GT(u_cf1_p2048, u_cf1_p8);
  EXPECT_DOUBLE_EQ(u_cf1_p8, u_nocf);
  ASSERT_SUCCESS(rtx.Abort());
}

TEST_F(ImplementationRulesTest,
       InnerJoinWrappedSelectionDoesNotDuplicateResidualNote) {
  auto make_side = [](const std::string& rel) {
    return std::make_shared<ValuesPlan>(
        Schema(rel, {Column(ColumnName(rel, "k"), ValueType::kInt64),
                     Column(ColumnName(rel, "v"), ValueType::kInt64)}),
        std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})}),
                         Row({Value(int64_t{2}), Value(int64_t{100})})});
  };
  const Plan lp = make_side("l");
  const Plan rp = make_side("r");
  const std::vector<BestPlan> children{
      BestPlan{.plan = lp, .estimated_rows = 2.0},
      BestPlan{.plan = rp, .estimated_rows = 2.0}};
  Memo memo;
  const GroupId root = memo.Build({"l", "r"});
  const Expression equi = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("r", "k")));
  const Expression unsafe_res = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "v")), BinaryOperation::kLessThan,
      BinaryExpressionExp(ColumnValueExp(ColumnName("r", "v")),
                          BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{20}))));
  const Expression volatile_res = BinaryExpressionExp(
      FunctionCallExp("random", {}), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(-1.0)));

  // 1. Inner hash join with unsafe residual wraps SelectionPlan while keeping
  //    ProductPlan::ResidualNote() aligned with SelectionPlan::Predicate() so
  //    in-join tuple residuals stay active AND ChildAppliesPredicate() is true
  //    (eliminating the duplicate post-join FilterOp).
  {
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.predicate = BinaryExpressionExp(equi, BinaryOperation::kAnd, unsafe_res);
    const auto alts = FindRule("hash_join")
                          .Apply(memo, root, le, children, PhysicalProperties{},
                                 RuleContext::Empty());
    ASSERT_FALSE(alts.empty());
    const auto* sel = dynamic_cast<const SelectionPlan*>(alts[0].plan.get());
    ASSERT_NE(sel, nullptr);
    const auto* prod = dynamic_cast<const ProductPlan*>(sel->Src().get());
    ASSERT_NE(prod, nullptr);
    EXPECT_EQ(prod->ResidualNote(), sel->Predicate());
    EXPECT_TRUE(sel->ChildAppliesPredicate());
  }

  // 2. Inner batch nested loop with unsafe residual wraps SelectionPlan while
  //    keeping ProductPlan::ResidualNote() for in-loop BNL filtering AND
  //    marking ChildAppliesPredicate() true.
  {
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.predicate = unsafe_res;
    const auto alts = FindRule("nested_loop_join")
                          .Apply(memo, root, le, children, PhysicalProperties{},
                                 RuleContext::Empty());
    ASSERT_FALSE(alts.empty());
    const auto* sel = dynamic_cast<const SelectionPlan*>(alts[0].plan.get());
    ASSERT_NE(sel, nullptr);
    const auto* prod = dynamic_cast<const ProductPlan*>(sel->Src().get());
    ASSERT_NE(prod, nullptr);
    EXPECT_EQ(prod->ResidualNote(), sel->Predicate());
    EXPECT_TRUE(sel->ChildAppliesPredicate());
  }

  // 3. Volatile inner residual and non-inner outer residual are NOT wrapped
  //    and keep ProductPlan::ResidualNote() populated; a manual SelectionPlan
  //    above a LEFT OUTER join with the same predicate pointer must NOT report
  //    ChildAppliesPredicate() (ON != WHERE for outer joins).
  {
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.predicate =
        BinaryExpressionExp(equi, BinaryOperation::kAnd, volatile_res);
    const auto alts = FindRule("hash_join")
                          .Apply(memo, root, le, children, PhysicalProperties{},
                                 RuleContext::Empty());
    ASSERT_FALSE(alts.empty());
    const auto* prod = dynamic_cast<const ProductPlan*>(alts[0].plan.get());
    ASSERT_NE(prod, nullptr);
    EXPECT_NE(prod->ResidualNote(), nullptr);
    const SelectionPlan manual_volatile_sel(alts[0].plan, prod->ResidualNote());
    EXPECT_FALSE(manual_volatile_sel.ChildAppliesPredicate());
  }
  {
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kOuterJoin;
    le.join_type = 0;
    le.predicate = BinaryExpressionExp(equi, BinaryOperation::kAnd, unsafe_res);
    const auto alts = FindRule("hash_join")
                          .Apply(memo, root, le, children, PhysicalProperties{},
                                 RuleContext::Empty());
    ASSERT_FALSE(alts.empty());
    const auto* prod = dynamic_cast<const ProductPlan*>(alts[0].plan.get());
    ASSERT_NE(prod, nullptr);
    EXPECT_NE(prod->ResidualNote(), nullptr);
    const SelectionPlan outer_where_sel(alts[0].plan, prod->ResidualNote());
    EXPECT_FALSE(outer_where_sel.ChildAppliesPredicate());
  }
}

TEST_F(ImplementationRulesTest,
       UncertaintyAwareRobustCostingPenalizesCliffPlansWithoutRegressingExact) {
  auto ctx = db_->BeginContext();
  Schema sc_a(
      "ra", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64)});
  Schema sc_b(
      "rb", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64)});
  Schema sc_c(
      "rc", {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(ctx, sc_a).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(ctx, sc_b).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(ctx, sc_c).GetStatus());
  ASSERT_SUCCESS(db_->CreateIndex(
      ctx, "rc", IndexSchema("idx_rc_id", {0}, {}, IndexMode::kUnique)));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, ctx.GetTable("ra"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ctx.GetTable("rb"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc, ctx.GetTable("rc"));

  const auto make_stats = [](const Schema& sc, size_t rows, size_t ndv,
                             double linf, bool measured) {
    auto ts = std::make_shared<TableStatistics>(sc);
    std::vector<ColumnStats> cols;
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(
          ValueType::kInt64, rows, 0, ndv, {}, {}, {}, {}, 0.0, 0.0, linf, 8.0,
          0, /*norms_exact_upper=*/measured, /*is_measured=*/measured));
    }
    ts->Assign(rows, std::move(cols), /*layout_generation=*/1,
               /*is_measured=*/measured);
    return ts;
  };
  // ra ⋈ rb has point estimate 10 rows, while LpBound on ra.k = rb.k is huge
  // (1000 * 500 = 500,000 rows -> 50,000x gap -> max uncertainty u = 2.0).
  auto sa = make_stats(sc_a, 1000, 2, 500.0, true);
  auto sb = make_stats(sc_b, 1000, 2, 500.0, true);
  auto sc = make_stats(sc_c, 5000, 5000, 1.0, true);

  const Expression ab_eq = MakeEq("ra", "k", "rb", "k");
  const Expression ac_eq = MakeEq("ra", "id", "rc", "id");
  const Expression ac_lt =
      BinaryExpressionExp(ColumnValueExp("ra.id"), BinaryOperation::kLessThan,
                          ColumnValueExp("rc.id"));

  Memo memo;
  const GroupId root = memo.Build(
      {"ra", "rb", "rc"}, {{ab_eq, {"ra", "rb"}}, {ac_eq, {"ra", "rc"}}});
  const GroupId g_ab = memo.EnsureGroup({"ra", "rb"});
  const GroupId g_c = memo.EnsureGroup({"rc"});
  ASSERT_NE(g_ab, cascades::kInvalidGroup);
  ASSERT_NE(g_c, cascades::kInvalidGroup);

  RuleContext rctx;
  rctx.transaction = &ctx;
  rctx.tables = {{"ra", ta}, {"rb", tb}, {"rc", tc}};
  rctx.statistics = {{"ra", sa}, {"rb", sb}, {"rc", sc}};
  rctx.operator_memory_budget_bytes = size_t{256} << 10;
  auto ce_cache = MakeJoinCeCache();
  ASSERT_TRUE(PrimeJoinCeCache(*ce_cache, memo, {"ra", "rb", "rc"},
                               {ab_eq, ac_eq}, rctx, /*want_lp=*/true));

  Plan p_a = std::make_shared<FullScanPlan>(*ta, *sa);
  Plan p_b = std::make_shared<FullScanPlan>(*tb, *sb);
  auto p_ab = std::make_shared<ProductPlan>(
      p_a, std::vector<ColumnName>{ColumnName("ra", "k")}, p_b,
      std::vector<ColumnName>{ColumnName("rb", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner, 10);
  Plan p_c = std::make_shared<FullScanPlan>(*tc, *sc);

  std::vector<BestPlan> ch{
      BestPlan{
          .plan = p_ab, .cost = 50.0, .estimated_rows = 10.0, .group = g_ab},
      BestPlan{
          .plan = p_c, .cost = 500.0, .estimated_rows = 5000.0, .group = g_c},
  };
  LogicalExpression le_eq{.operation = LogicalOperator::kJoin,
                          .children = {g_ab, g_c},
                          .predicate = ac_eq};
  LogicalExpression le_lt{.operation = LogicalOperator::kJoin,
                          .children = {g_ab, g_c},
                          .predicate = ac_lt};

  // Without ce_cache (tight / baseline), compute reference costs.
  const auto ij_tight =
      FindRule("index_join")
          .Apply(memo, root, le_eq, ch, PhysicalProperties{}, rctx);
  const auto hj_tight =
      FindRule("hash_join")
          .Apply(memo, root, le_eq, ch, PhysicalProperties{}, rctx);
  const auto bnl_tight =
      FindRule("nested_loop_join")
          .Apply(memo, root, le_lt, ch, PhysicalProperties{}, rctx);
  ASSERT_FALSE(ij_tight.empty());
  ASSERT_FALSE(hj_tight.empty());
  ASSERT_FALSE(bnl_tight.empty());

  // With ce_cache exposing huge LpBound uncertainty on (ra ⋈ rb), all three
  // cliff operators (IndexJoin, tiny-build HashJoin risking OOC overflow, and
  // quadratic BatchNestedLoop) incur smooth upward risk premiums.
  RuleContext unc_ctx = rctx;
  unc_ctx.ce_cache = ce_cache;
  const auto ij_unc =
      FindRule("index_join")
          .Apply(memo, root, le_eq, ch, PhysicalProperties{}, unc_ctx);
  const auto hj_unc =
      FindRule("hash_join")
          .Apply(memo, root, le_eq, ch, PhysicalProperties{}, unc_ctx);
  const auto bnl_unc =
      FindRule("nested_loop_join")
          .Apply(memo, root, le_lt, ch, PhysicalProperties{}, unc_ctx);
  ASSERT_FALSE(ij_unc.empty());
  ASSERT_FALSE(hj_unc.empty());
  ASSERT_FALSE(bnl_unc.empty());
  EXPECT_GT(ij_unc[0].local_cost, ij_tight[0].local_cost * 1.5);
  EXPECT_GT(hj_unc[0].local_cost, hj_tight[0].local_cost);
  EXPECT_GT(bnl_unc[0].local_cost, bnl_tight[0].local_cost * 1.5);

  // Exact CE feedback (`cardinality_override`) removes uncertainty penalties,
  // while a multi-table join without LpBound retains a conservative non-zero
  // depth floor strictly below the huge LpBound uncertainty premium.
  RuleContext exact_ctx = unc_ctx;
  exact_ctx.cardinality_override = 10.0;
  const auto ij_exact =
      FindRule("index_join")
          .Apply(memo, root, le_eq, ch, PhysicalProperties{}, exact_ctx);
  const auto bnl_exact =
      FindRule("nested_loop_join")
          .Apply(memo, root, le_lt, ch, PhysicalProperties{}, exact_ctx);
  ASSERT_FALSE(ij_exact.empty());
  ASSERT_FALSE(bnl_exact.empty());
  EXPECT_LT(ij_exact[0].local_cost, ij_tight[0].local_cost);
  EXPECT_LT(ij_tight[0].local_cost, ij_unc[0].local_cost);
  EXPECT_LT(bnl_exact[0].local_cost, bnl_tight[0].local_cost);
  EXPECT_LT(bnl_tight[0].local_cost, bnl_unc[0].local_cost);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST_F(ImplementationRulesTest,
       FreeJoinColtGroupsCoOccurringVarsAndModelsLazySubTries) {
  struct StubPlan final : public PlanBase {
    Schema sc;
    TableStatistics ts;
    StubPlan(Schema s, TableStatistics t)
        : sc(std::move(s)), ts(std::move(t)) {}
    PlanKind NodeKind() const noexcept override { return PlanKind::kValues; }
    const Table* ScanSource() const override { return nullptr; }
    const Schema& GetSchema() const override { return sc; }
    const TableStatistics& GetStats() const override { return ts; }
    size_t AccessRowCount() const override { return ts.Rows(); }
    size_t EmitRowCount() const override { return ts.Rows(); }
    void Dump(std::ostream& o, int) const override { o << sc.Name(); }
    std::string ToString() const override { return std::string(sc.Name()); }
  };

  auto make_composite_edge = [](const char* alias, size_t rows, size_t ndv,
                                double linf) {
    Schema sc(
        alias,
        {Column("s1", ValueType::kInt64), Column("s2", ValueType::kInt64),
         Column("d1", ValueType::kInt64), Column("d2", ValueType::kInt64)});
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    for (size_t i = 0; i < 4; ++i) {
      cols.push_back(ColumnStats::FromRawParts(
          ValueType::kInt64, rows, 0, ndv, {}, {}, {}, {}, 0.0, 0.0, linf, 8.0,
          0, /*norms_exact_upper=*/true, /*is_measured=*/true));
    }
    ts.Assign(rows, std::move(cols), /*layout_generation=*/1,
              /*is_measured=*/true);
    auto p = std::make_shared<StubPlan>(sc, std::move(ts));
    PlanExplainInfo ei;
    ei.cumulative_cost = 100.0;
    p->SetExplainInfo(std::move(ei));
    return Plan(std::move(p));
  };

  // Composite-key cyclic triangle: 6 variables across 3 pairs of co-occurring
  // join keys -> COLT must collapse into 3 two-variable levels instead of 6.
  const Plan e1 = make_composite_edge("c1", 1000, 200, 200.0);
  const Plan e2 = make_composite_edge("c2", 1000, 200, 200.0);
  const Plan e3 = make_composite_edge("c3", 1000, 200, 200.0);
  const auto e12 = std::make_shared<ProductPlan>(
      e1,
      std::vector<ColumnName>{ColumnName("c1", "d1"), ColumnName("c1", "d2")},
      e2,
      std::vector<ColumnName>{ColumnName("c2", "s1"), ColumnName("c2", "s2")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  e12->ApplyJoinCardinality(40000, std::nullopt, std::nullopt, false, false);
  const Expression root_pred = BinaryExpressionExp(
      BinaryExpressionExp(MakeEq("c2", "d1", "c3", "s1"), BinaryOperation::kAnd,
                          MakeEq("c2", "d2", "c3", "s2")),
      BinaryOperation::kAnd,
      BinaryExpressionExp(MakeEq("c3", "d1", "c1", "s1"), BinaryOperation::kAnd,
                          MakeEq("c3", "d2", "c1", "s2")));

  const auto built = TryBuildFreeJoinPlan(
      e12, e3, root_pred, 500.0, /*external_full_lp_ub=*/2000.0,
      /*external_binary_inter_ub=*/40000.0, /*binary_dop_factor=*/1.0, false,
      std::nullopt, nullptr,
      /*operator_memory_budget_bytes=*/static_cast<double>(size_t{64} << 20));
  ASSERT_TRUE(built.has_value());
  const auto* fj = dynamic_cast<const FreeJoinPlan*>(built->plan.get());
  ASSERT_NE(fj, nullptr);
  EXPECT_EQ(fj->NumVars(), 6U);
  ASSERT_EQ(fj->Levels().size(), 3U) << fj->ToString();
  for (const FreeJoinLevel& lvl : fj->Levels()) {
    EXPECT_EQ(lvl.vars.size(), 2U);
  }
  EXPECT_NE(fj->ToString().find("vars=6, levels=3"), std::string::npos)
      << fj->ToString();

  // High-NDV root keys (`ndv=500`, avg bucket=2 <= kColtLinearThreshold) incur
  // lower lazy sub-trie build cost than low-NDV root keys (`ndv=5`, avg=200).
  const Plan hi1 = make_composite_edge("c1", 1000, 500, 200.0);
  const Plan hi2 = make_composite_edge("c2", 1000, 500, 200.0);
  const Plan hi3 = make_composite_edge("c3", 1000, 500, 200.0);
  const auto hi12 = std::make_shared<ProductPlan>(
      hi1,
      std::vector<ColumnName>{ColumnName("c1", "d1"), ColumnName("c1", "d2")},
      hi2,
      std::vector<ColumnName>{ColumnName("c2", "s1"), ColumnName("c2", "s2")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  hi12->ApplyJoinCardinality(40000, std::nullopt, std::nullopt, false, false);
  const Plan lo1 = make_composite_edge("c1", 1000, 5, 200.0);
  const Plan lo2 = make_composite_edge("c2", 1000, 5, 200.0);
  const Plan lo3 = make_composite_edge("c3", 1000, 5, 200.0);
  const auto lo12 = std::make_shared<ProductPlan>(
      lo1,
      std::vector<ColumnName>{ColumnName("c1", "d1"), ColumnName("c1", "d2")},
      lo2,
      std::vector<ColumnName>{ColumnName("c2", "s1"), ColumnName("c2", "s2")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  lo12->ApplyJoinCardinality(40000, std::nullopt, std::nullopt, false, false);
  const auto hi_built = TryBuildFreeJoinPlan(
      hi12, hi3, root_pred, 500.0, 2000.0, 40000.0, 1.0, false, std::nullopt,
      nullptr, static_cast<double>(size_t{64} << 20));
  const auto lo_built = TryBuildFreeJoinPlan(
      lo12, lo3, root_pred, 500.0, 2000.0, 40000.0, 1.0, false, std::nullopt,
      nullptr, static_cast<double>(size_t{64} << 20));
  ASSERT_TRUE(hi_built.has_value());
  ASSERT_TRUE(lo_built.has_value());
  EXPECT_LT(hi_built->free_join_cost, lo_built->free_join_cost);
}

TEST_F(ImplementationRulesTest,
       VectorSearchCboCompetesSecondaryIndexPreFilterVsHnswPostFilter) {
  const std::string path = "vs_cbo_idx_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    Column vec_col("v", ValueType::kBytes, Constraint(Constraint::kNotNull));
    vec_col.SetVectorDimension(4);
    Schema sc(
        "vs_idx_t",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("cat", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         std::move(vec_col)});
    ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "vs_idx_t", IndexSchema("idx_id", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "vs_idx_t",
        IndexSchema("idx_cat", {1}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "vs_idx_t"));
    for (int64_t i = 0; i < 400; ++i) {
      const float x = (i % 100 == 0) ? 1.0F : 0.1F;
      const float y = (i % 100 == 0) ? static_cast<float>(i) * 0.001F : 1.0F;
      const std::array<float, 4> vec{x, y, 0.0F, 0.0F};
      std::string payload;
      ASSERT_SUCCESS(EncodeVectorPayload(vec, &payload));
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 100),
                                    Value::VectorFromPayload(payload)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->CreateVectorIndex(
        ctx, "vs_idx_t", IndexSchema("idx_v", {2}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "vs_idx_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("vs_idx_t"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                        ctx.GetStats("vs_idx_t"));
  const std::array<float, 4> qv{1.0F, 0.0F, 0.0F, 0.0F};
  std::string q_payload;
  ASSERT_SUCCESS(EncodeVectorPayload(qv, &q_payload));
  const Value query_val = Value::VectorFromPayload(q_payload);
  RuleContext rctx;
  rctx.transaction = &ctx;
  rctx.tables = {{"vs_idx_t", tbl}};
  rctx.statistics = {{"vs_idx_t", st}};

  auto has_node_kind = [](const PlanBase* root, PlanKind target) {
    bool found = false;
    auto walk = [&](auto&& self, const PlanBase* p) -> void {
      if (!p || found) {
        return;
      }
      if (p->NodeKind() == target) {
        found = true;
        return;
      }
      for (const PlanBase* c : p->PlanChildren()) {
        self(self, c);
      }
    };
    walk(walk, root);
    return found;
  };

  {
    auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
        cascades::VectorSearchLogicalSpec{
            .table = "vs_idx_t",
            .index_name = "idx_v",
            .vector_column = "v",
            .vector_col_idx = 2,
            .query_vector = query_val,
            .top_k = 2,
            .ef_search = 32,
            .pushed_where = BinaryExpressionExp(
                ColumnValueExp(ColumnName("vs_idx_t", "cat")),
                BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0}))),
        });
    cascades::Memo memo;
    const cascades::GroupId g = memo.Build({"vs_idx_t"});
    LogicalExpression le{.operation = LogicalOperator::kVectorSearch,
                         .table = "vs_idx_t",
                         .vector_search = spec};
    const auto alts = FindRule("vector_search")
                          .Apply(memo, g, le, {}, PhysicalProperties{}, rctx);
    ASSERT_FALSE(alts.empty());
    const auto best =
        std::ranges::min_element(alts, [](const auto& a, const auto& b) {
          return a.local_cost < b.local_cost;
        });
    EXPECT_FALSE(has_node_kind(best->plan.get(), PlanKind::kVectorSearch));
    EXPECT_TRUE(has_node_kind(best->plan.get(), PlanKind::kTopN));
    EXPECT_TRUE(has_node_kind(best->plan.get(), PlanKind::kIndexScan));
  }

  {
    auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
        cascades::VectorSearchLogicalSpec{
            .table = "vs_idx_t",
            .index_name = "idx_v",
            .vector_column = "v",
            .vector_col_idx = 2,
            .query_vector = query_val,
            .top_k = 5,
            .ef_search = 32,
            .pushed_where = nullptr,
        });
    cascades::Memo memo;
    const cascades::GroupId g = memo.Build({"vs_idx_t"});
    LogicalExpression le{.operation = LogicalOperator::kVectorSearch,
                         .table = "vs_idx_t",
                         .vector_search = spec};
    const auto alts = FindRule("vector_search")
                          .Apply(memo, g, le, {}, PhysicalProperties{}, rctx);
    ASSERT_EQ(alts.size(), 2U);
    const auto best =
        std::ranges::min_element(alts, [](const auto& a, const auto& b) {
          return a.local_cost < b.local_cost;
        });
    EXPECT_TRUE(has_node_kind(best->plan.get(), PlanKind::kVectorSearch));
  }

  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST_F(ImplementationRulesTest,
       TopNElidedAndIncrementalSortPreserveCostBreakdownAndStartup) {
  const std::string suffix = RandomString();
  const std::string tname = "topn_bd_" + suffix;
  const Schema sc(
      tname, {Column("a", ValueType::kInt64, Constraint(Constraint::kNotNull)),
              Column("b", ValueType::kInt64, Constraint(Constraint::kNotNull)),
              Column("v", ValueType::kInt64)});
  {
    TransactionContext tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
    ASSERT_SUCCESS(db_->CreateIndex(
        tx, tname, IndexSchema("idx_a", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(tx.PreCommit());
  }
  TransactionContext rtx = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable(tname));
  auto st = std::make_shared<TableStatistics>(sc);
  st->Assign(100000, {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0,
                                                1000, {}, {}, {}, {}, 0.0),
                      ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0,
                                                100000, {}, {}, {}, {}, 0.0),
                      ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0,
                                                100000, {}, {}, {}, {}, 0.0)});
  const Index& idx_a = tbl->GetIndex(0);
  Plan idx_scan = std::make_shared<IndexScanPlan>(
      *tbl, idx_a, *st, std::vector<Value>{}, std::vector<Value>{},
      /*ascending=*/true, Expression{},
      std::vector<ColumnName>{ColumnName(tname, "a")});

  // 1. Elided TopN (ORDER BY a LIMIT 10 over IndexScan(a)): child cost
  //    breakdown must be scaled and preserved (not zeroed out!).
  {
    Memo memo;
    const GroupId gs = memo.Build({tname});
    memo.SetTableSchemas({{tname, sc}});
    const GroupId gt = memo.EnsureDerivedGroup({tname}, "topn_elided");
    ASSERT_TRUE(memo.AddExpression(
        gt, LogicalExpression{.operation = LogicalOperator::kTopN,
                              .children = {gs},
                              .target_list = {NamedExpression(
                                  "a", ColumnValueExp(ColumnName(tname, "a")))},
                              .sort_ascending = {true},
                              .limit_count = size_t{10}}));

    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "emit_idx", cascades::Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const cascades::Bindings&,
            const LogicalExpression&, const std::vector<BestPlan>&,
            const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = idx_scan,
              .local_cost = 1000.0,
              .estimated_rows = 100000.0,
              .rule_name = "emit_idx",
              .startup_cost = 10.0,
              .has_startup_cost = true,
              .cost_breakdown = {.startup = 10.0,
                                 .total = 1000.0,
                                 .cpu = 200.0,
                                 .rand_io = 800.0},
          }};
        },
        LogicalOperator::kScan));
    impl.Add(FindRule("topn"));

    RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    rctx.effective_dop = 1;
    const cascades::RuleSet no_rules;
    cascades::SearchEngine search(std::move(memo), no_rules);
    const auto best = search.Optimize(gt, PhysicalProperties{}, impl, rctx);

    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan->NodeKind(), PlanKind::kLimit);
    EXPECT_GT(best->cost_breakdown.rand_io, 0.0);
    EXPECT_GT(best->cost_breakdown.cpu, 0.0);
    EXPECT_NEAR(best->cost_breakdown.cpu + best->cost_breakdown.rand_io,
                best->cost, 1e-6);
  }

  // 2. IncrementalSort + Limit (ORDER BY a, b LIMIT 10 over IndexScan(a)):
  //    preserves scaled child cost_breakdown AND sets has_startup_cost = true
  //    with startup_cost strictly above child startup (includes first prefix
  //    group sort work).
  {
    Memo memo;
    const GroupId gs = memo.Build({tname});
    memo.SetTableSchemas({{tname, sc}});
    const GroupId gt = memo.EnsureDerivedGroup({tname}, "topn_inc");
    LogicalExpression le{
        .operation = LogicalOperator::kTopN,
        .children = {gs},
        .target_list = {
            NamedExpression("a", ColumnValueExp(ColumnName(tname, "a"))),
            NamedExpression("b", ColumnValueExp(ColumnName(tname, "b")))},
        .sort_ascending = {true, true},
        .limit_count = size_t{10}};
    ASSERT_TRUE(memo.AddExpression(gt, le));

    RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;

    const auto direct_alts =
        FindRule("topn").Apply(memo, gt, le,
                               {BestPlan{.plan = idx_scan,
                                         .cost = 1000.0,
                                         .estimated_rows = 100000.0,
                                         .group = gs,
                                         .startup_cost = 10.0,
                                         .cost_breakdown = {.startup = 10.0,
                                                            .total = 1000.0,
                                                            .cpu = 200.0,
                                                            .rand_io = 800.0}}},
                               PhysicalProperties{}, rctx);
    ASSERT_EQ(direct_alts.size(), 1U);
    EXPECT_TRUE(direct_alts[0].has_startup_cost);
    EXPECT_GT(direct_alts[0].startup_cost, 10.0);
    EXPECT_LE(direct_alts[0].startup_cost,
              direct_alts[0].child_cost_override.value_or(0.0) +
                  direct_alts[0].local_cost + 1e-6);

    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "emit_idx", cascades::Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const cascades::Bindings&,
            const LogicalExpression&, const std::vector<BestPlan>&,
            const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = idx_scan,
              .local_cost = 1000.0,
              .estimated_rows = 100000.0,
              .rule_name = "emit_idx",
              .startup_cost = 10.0,
              .has_startup_cost = true,
              .cost_breakdown = {.startup = 10.0,
                                 .total = 1000.0,
                                 .cpu = 200.0,
                                 .rand_io = 800.0},
          }};
        },
        LogicalOperator::kScan));
    impl.Add(FindRule("topn"));
    const cascades::RuleSet no_rules;
    cascades::SearchEngine search(std::move(memo), no_rules);
    const auto best = search.Optimize(gt, PhysicalProperties{}, impl, rctx);

    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan->NodeKind(), PlanKind::kLimit);
    EXPECT_GT(best->cost_breakdown.rand_io, 0.0);
    EXPECT_GT(best->cost_breakdown.cpu, 0.0);
    EXPECT_GT(best->startup_cost, 10.0);
  }
  ASSERT_SUCCESS(rtx.Abort());
}

TEST_F(ImplementationRulesTest, CteAnchorInlineSetsStartupCostFromConsumer) {
  const Schema sc("t", {Column("a", ValueType::kInt64)});
  Plan prod_plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  Plan cons_plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  Memo memo;
  const GroupId g_prod = memo.Build({"t"});
  const GroupId g_cons = memo.EnsureDerivedGroup({"t"}, "cons");
  const GroupId g_anchor = memo.EnsureDerivedGroup({"t"}, "anchor");
  LogicalExpression le{.operation = LogicalOperator::kCteAnchor,
                       .children = {g_prod, g_cons},
                       .cte_id = plan_ir::CteId{1}};

  const BestPlan cons_bp{
      .plan = cons_plan,
      .cost = 250.0,
      .estimated_rows = 100.0,
      .group = g_cons,
      .startup_cost = 42.5,
      .cost_breakdown = {.startup = 42.5, .total = 250.0, .cpu = 250.0}};

  // Branch 1: forced-inline (`ch[0].plan == nullptr`).
  const auto alts_null_prod = FindRule("cte").Apply(
      memo, g_anchor, le, {BestPlan{.plan = nullptr, .group = g_prod}, cons_bp},
      PhysicalProperties{}, RuleContext::Empty());
  ASSERT_EQ(alts_null_prod.size(), 1U);
  EXPECT_EQ(alts_null_prod[0].rule_name, "cte_anchor_inline");
  EXPECT_TRUE(alts_null_prod[0].has_startup_cost);
  EXPECT_DOUBLE_EQ(alts_null_prod[0].startup_cost, 42.5);

  // Branch 2: producer materialized but consumer uses == 0 (all sites inlined).
  const auto alts_zero_uses =
      FindRule("cte").Apply(memo, g_anchor, le,
                            {BestPlan{.plan = prod_plan,
                                      .cost = 999.0,
                                      .estimated_rows = 500.0,
                                      .group = g_prod,
                                      .startup_cost = 500.0},
                             cons_bp},
                            PhysicalProperties{}, RuleContext::Empty());
  ASSERT_EQ(alts_zero_uses.size(), 1U);
  EXPECT_EQ(alts_zero_uses[0].rule_name, "cte_anchor_inline");
  EXPECT_TRUE(alts_zero_uses[0].has_startup_cost);
  EXPECT_DOUBLE_EQ(alts_zero_uses[0].startup_cost, 42.5);
}

TEST_F(ImplementationRulesTest,
       SharedTopKFenceGuardsRowFiltersPeeksAndNonParallelScans) {
  const std::string suffix = RandomString();
  const std::string tname = "tkf_guard_" + suffix;
  TransactionContext tx = db_->BeginContext();
  const Schema sc(
      tname, {Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
              Column("v", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->CreateTable(tx, sc));
  ASSERT_SUCCESS(tx.PreCommit());

  TableStatistics st(sc);
  st.Assign(100000, {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0,
                                               100000, {}, {}, {}, {}, 0.0),
                     ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0,
                                               100000, {}, {}, {}, {}, 0.0)});
  const Plan direct = std::make_shared<FullScanPlan>(tbl, st);
  const Plan peeked = std::make_shared<FullScanPlan>(
      tbl, st,
      std::vector<IntegerPeekCompare>{IntegerPeekCompare{
          .column = 1, .op = BinaryOperation::kGreaterThan, .constant = 5}});
  auto search_idx_scan = std::make_shared<FullScanPlan>(tbl, st);
  search_idx_scan->SetSearchIndexChoice(FullScanPlan::SearchIndexChoice{
      .index_pos = 0, .index_name = "sidx", .query = "abc", .exact = false});
  const Plan locked = std::make_shared<FullScanPlan>(
      tbl, st, std::numeric_limits<size_t>::max(), /*lock_rows=*/true);
  const Plan renamed =
      std::make_shared<RelationRenamePlan>(direct, "alias_t", tname);

  auto topn_cost = [&](const Plan& child, const std::string& rel_name) {
    Memo memo;
    const GroupId g = memo.Build({rel_name});
    LogicalExpression le{.operation = LogicalOperator::kTopN,
                         .children = {g},
                         .target_list = {NamedExpression(
                             "k", ColumnValueExp(ColumnName(rel_name, "k")))},
                         .sort_ascending = {true},
                         .limit_count = size_t{10}};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts = FindRule("topn").Apply(
        memo, g, le,
        {BestPlan{.plan = child, .estimated_rows = 100000.0, .group = g}},
        PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts[0].local_cost;
  };

  const double direct_cost = topn_cost(direct, tname);
  const double peeked_cost = topn_cost(peeked, tname);
  const double search_cost = topn_cost(search_idx_scan, tname);
  const double locked_cost = topn_cost(locked, tname);
  const double renamed_cost = topn_cost(renamed, "alias_t");

  // Direct unfiltered parallel FullScan gets SharedTopKFence discount.
  EXPECT_LT(direct_cost, peeked_cost);
  // Peeks, search-index filters, lock_rows, and non-empty RelationRename
  // (RenameOp prevents out->operators.empty()) all fail closed identically.
  EXPECT_DOUBLE_EQ(peeked_cost, search_cost);
  EXPECT_DOUBLE_EQ(peeked_cost, locked_cost);
  EXPECT_DOUBLE_EQ(peeked_cost, renamed_cost);
}

TEST_F(ImplementationRulesTest, GroupJoinFuseExcludesNonCompactAggregates) {
  const std::string suffix = RandomString();
  TransactionContext tx = db_->BeginContext();
  const Schema fact_sc(
      "gjnc_f_" + suffix,
      {Column("dim_id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("tag", ValueType::kVarChar),
       Column("val", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  std::vector<Column> dim_cols{
      Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
      Column("cat", ValueType::kVarChar)};
  for (int i = 0; i < 16; ++i) {
    dim_cols.emplace_back("k" + std::to_string(i), ValueType::kInt64);
  }
  const Schema dim_sc("gjnc_d_" + suffix, std::move(dim_cols));
  ASSIGN_OR_ASSERT_FAIL(Table, ft, db_->CreateTable(tx, fact_sc));
  ASSIGN_OR_ASSERT_FAIL(Table, dt, db_->CreateTable(tx, dim_sc));
  ASSERT_SUCCESS(tx.PreCommit());

  auto make_stats = [](const Schema& sc, size_t rows, size_t ndv) {
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(sc.GetColumn(i).Type(), rows, 0,
                                               ndv, {}, {}, {}, {}, 0.0));
    }
    ts.Assign(rows, std::move(cols));
    return ts;
  };
  const Plan f_scan = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(ft, make_stats(fact_sc, 100000, 1000)),
      "f", std::string(fact_sc.Name()));
  const Plan d_scan = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(dt, make_stats(dim_sc, 1000, 1000)), "d",
      std::string(dim_sc.Name()));
  const Plan hj_mem = std::make_shared<ProductPlan>(
      f_scan, std::vector<ColumnName>{ColumnName("f", "dim_id")}, d_scan,
      std::vector<ColumnName>{ColumnName("d", "id")}, HashJoinMode::kInMemory,
      JoinKind::kInner, size_t{100000});
  const Plan hj_hyb = std::make_shared<ProductPlan>(
      f_scan, std::vector<ColumnName>{ColumnName("f", "dim_id")}, d_scan,
      std::vector<ColumnName>{ColumnName("d", "id")}, HashJoinMode::kHybrid,
      JoinKind::kInner, size_t{100000});

  auto agg_cost = [&](const Plan& child, const std::vector<Expression>& gkeys,
                      const Expression& agg_expr) {
    Memo memo;
    const GroupId gj = memo.Build({"f", "d"});
    const GroupId ga = memo.EnsureDerivedGroup({"f", "d"}, "agg");
    std::vector<NamedExpression> targets;
    for (size_t i = 0; i < gkeys.size(); ++i) {
      targets.emplace_back("g" + std::to_string(i), gkeys[i]);
    }
    targets.emplace_back("a", agg_expr);
    LogicalExpression le{.operation = LogicalOperator::kAggregation,
                         .children = {gj},
                         .target_list = std::move(targets),
                         .grouping_sets = gkeys};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts =
        FindRule("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{
                       .plan = child, .estimated_rows = 100000.0, .group = gj}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts[0].local_cost;
  };

  const std::vector<Expression> id_key{ColumnValueExp(ColumnName("d", "id"))};
  const Expression sum_compact = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("f", "val")), false);
  const Expression string_agg =
      AggregateExpressionExp(AggregationType::kStringAgg,
                             ColumnValueExp(ColumnName("f", "tag")), false);
  const Expression array_agg =
      AggregateExpressionExp(AggregationType::kArrayAgg,
                             ColumnValueExp(ColumnName("f", "val")), false);
  auto filtered_sum_node = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp(ColumnName("f", "val")), false);
  filtered_sum_node->SetWhereFilter(BinaryExpressionExp(
      ColumnValueExp(ColumnName("f", "val")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{0}))));
  const Expression filtered_sum = filtered_sum_node;

  // Compact SUM gets GroupJoinFuse discount (hj_mem < hj_hyb).
  EXPECT_LT(agg_cost(hj_mem, id_key, sum_compact),
            agg_cost(hj_hyb, id_key, sum_compact));
  // Non-compact STRING_AGG, ARRAY_AGG, and FILTER (WHERE) must fail closed
  // (no GroupJoinFuse/SurrogateDim discount: hj_mem == hj_hyb).
  EXPECT_DOUBLE_EQ(agg_cost(hj_mem, id_key, string_agg),
                   agg_cost(hj_hyb, id_key, string_agg));
  EXPECT_DOUBLE_EQ(agg_cost(hj_mem, id_key, array_agg),
                   agg_cost(hj_hyb, id_key, array_agg));
  EXPECT_DOUBLE_EQ(agg_cost(hj_mem, id_key, filtered_sum),
                   agg_cost(hj_hyb, id_key, filtered_sum));

  // > 16 group keys (exceeds CompactState::kMaxCompactKeys == 16) must also
  // fail closed (no SurrogateDim/GroupJoinFuse discount).
  std::vector<Expression> seventeen_keys{ColumnValueExp(ColumnName("d", "id"))};
  for (int i = 0; i < 16; ++i) {
    seventeen_keys.push_back(
        ColumnValueExp(ColumnName("d", "k" + std::to_string(i))));
  }
  EXPECT_DOUBLE_EQ(agg_cost(hj_mem, seventeen_keys, sum_compact),
                   agg_cost(hj_hyb, seventeen_keys, sum_compact));
}

TEST_F(ImplementationRulesTest,
       VectorSearchDistanceStatsAndPostFilterSelectivity) {
  const std::string suffix = RandomString();
  const std::string tname = "vs_dist_" + suffix;
  Column vec_col("v", ValueType::kVarChar, Constraint(Constraint::kNotNull));
  vec_col.SetVectorDimension(4);
  const Schema sc(
      tname, {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
              std::move(vec_col)});
  {
    TransactionContext tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(tx, tname));
    for (int64_t i = 0; i < 200; ++i) {
      const std::array<float, 4> vec{1.0F, static_cast<float>(i) * 0.01F, 0.0F,
                                     0.0F};
      std::string payload;
      ASSERT_SUCCESS(EncodeVectorPayload(vec, &payload));
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_,
                     Row({Value(i), Value::VectorFromPayload(payload)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateVectorIndex(
        tx, tname, IndexSchema("idx_v", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->RefreshStatistics(tx, tname));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext rtx = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable(tname));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                        rtx.GetStats(tname));
  const std::array<float, 4> qv{1.0F, 0.0F, 0.0F, 0.0F};
  std::string q_payload;
  ASSERT_SUCCESS(EncodeVectorPayload(qv, &q_payload));
  const Value query_val = Value::VectorFromPayload(q_payload);

  // 1. VectorSearchPlan::GetStats() models `distance` as continuous [0.0, 2.0]
  //    rather than constant 0.0 with NDV=1.
  const VectorSearchPlan vs(*tbl, *st, tname, "idx_v", "v", 1, query_val,
                            /*top_k=*/100, /*ef_search=*/100);
  const Schema& vsc = vs.GetSchema();
  const TableStatistics& vst = vs.GetStats();
  ASSERT_EQ(vsc.ColumnCount(), 3U);
  const ColumnStats& dist_cs = vst.Column(2);
  EXPECT_TRUE(dist_cs.IsMeasured());
  EXPECT_EQ(dist_cs.NonNullCount(), 100U);
  EXPECT_EQ(dist_cs.Distinct(), 100U);
  ASSERT_TRUE(dist_cs.MinMax().has_value());
  EXPECT_DOUBLE_EQ(dist_cs.MinMax()->min_value.value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(dist_cs.MinMax()->max_value.value.double_value, 2.0);

  const Expression dist_lt_03 = BinaryExpressionExp(
      ColumnValueExp(ColumnName(tname, "distance")), BinaryOperation::kLessThan,
      ConstantValueExp(Value(0.3)));
  const Expression dist_lt_16 = BinaryExpressionExp(
      ColumnValueExp(ColumnName(tname, "distance")), BinaryOperation::kLessThan,
      ConstantValueExp(Value(1.6)));
  const Expression dist_gt_15 = BinaryExpressionExp(
      ColumnValueExp(ColumnName(tname, "distance")),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(1.5)));
  const Expression dist_eq_0 = BinaryExpressionExp(
      ColumnValueExp(ColumnName(tname, "distance")), BinaryOperation::kEquals,
      ConstantValueExp(Value(0.0)));
  const double sel_lt_03 = vst.EstimateSelectivity(vsc, dist_lt_03);
  const double sel_lt_16 = vst.EstimateSelectivity(vsc, dist_lt_16);
  const double sel_gt_15 = vst.EstimateSelectivity(vsc, dist_gt_15);
  const double sel_eq_0 = vst.EstimateSelectivity(vsc, dist_eq_0);
  EXPECT_GT(sel_lt_03, 0.05);
  EXPECT_LT(sel_lt_03, 0.25);
  EXPECT_GT(sel_lt_16, 0.65);
  EXPECT_LT(sel_lt_16, 0.90);
  EXPECT_GT(sel_gt_15, 0.15);
  EXPECT_LT(sel_gt_15, 0.35);
  EXPECT_LT(sel_eq_0, 0.10);

  // 2. Both EstimateLogicalLeafCardinality and ImplVectorSearch use
  //    Selectivity() on post_filter instead of hardcoded 0.25.
  RuleContext rctx;
  rctx.transaction = &rtx;
  rctx.tables = {{tname, tbl}};
  rctx.statistics = {{tname, st}};
  auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
      cascades::VectorSearchLogicalSpec{.table = tname,
                                        .index_name = "idx_v",
                                        .vector_column = "v",
                                        .vector_col_idx = 1,
                                        .query_vector = query_val,
                                        .top_k = 100,
                                        .ef_search = 100});
  auto eval_post_filter = [&](const Expression& pf) {
    Memo memo;
    const GroupId g = memo.Build({tname});
    memo.MergeScanFilter(g, pf);
    LogicalExpression le{.operation = LogicalOperator::kVectorSearch,
                         .table = tname,
                         .vector_search = spec};
    const auto gc = EstimateLogicalLeafCardinality(memo, g, le, rctx);
    const auto alts = FindRule("vector_search")
                          .Apply(memo, g, le, {}, PhysicalProperties{}, rctx);
    EXPECT_TRUE(gc.has_value());
    EXPECT_FALSE(alts.empty());
    return std::pair{gc ? gc->rows : -1.0,
                     alts.empty() ? -1.0 : alts[0].estimated_rows};
  };

  const auto [gc_03, alt_03] = eval_post_filter(dist_lt_03);
  const auto [gc_16, alt_16] = eval_post_filter(dist_lt_16);
  const auto [gc_false, alt_false] =
      eval_post_filter(ConstantValueExp(Value(int64_t{0})));
  EXPECT_NEAR(gc_03, 100.0 * sel_lt_03, 1e-6);
  EXPECT_NEAR(alt_03, 100.0 * sel_lt_03, 1e-6);
  EXPECT_NEAR(gc_16, 100.0 * sel_lt_16, 1e-6);
  EXPECT_NEAR(alt_16, 100.0 * sel_lt_16, 1e-6);
  EXPECT_LT(gc_03 * 3.0, gc_16);
  EXPECT_DOUBLE_EQ(gc_false, 0.0);
  EXPECT_DOUBLE_EQ(alt_false, 0.0);
}

TEST_F(ImplementationRulesTest,
       VectorSearchCalibrationExactUnfilteredAndIndexScanNoParallelDfac) {
  const std::string suffix = RandomString();
  const std::string small_t = "vs_small_" + suffix;
  const std::string unmeas_t = "vs_unmeas_" + suffix;
  const std::string big_t = "vs_big_" + suffix;
  auto make_table = [&](const std::string& name, size_t dim, int64_t rows,
                        bool analyze, bool add_cat_idx) {
    Column vec_col("v", ValueType::kVarChar, Constraint(Constraint::kNotNull));
    vec_col.SetVectorDimension(static_cast<uint32_t>(dim));
    Schema sc(
        name,
        {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("cat", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         std::move(vec_col)});
    TransactionContext tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
    if (add_cat_idx) {
      ASSERT_SUCCESS(db_->CreateIndex(
          tx, name, IndexSchema("idx_cat", {1}, {}, IndexMode::kNonUnique)));
    }
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db_->GetTable(tx, name));
    for (int64_t i = 0; i < rows; ++i) {
      std::vector<float> vec(dim, 0.0F);
      vec[0] = 1.0F;
      vec[1] = static_cast<float>(i % 17) * 0.05F;
      std::string payload;
      ASSERT_SUCCESS(EncodeVectorPayload(vec, &payload));
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(i), Value(i % 100),
                                   Value::VectorFromPayload(payload)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db_->CreateVectorIndex(
        tx, name, IndexSchema("idx_v", {2}, {}, IndexMode::kNonUnique)));
    if (analyze) {
      ASSERT_SUCCESS(db_->RefreshStatistics(tx, name));
    }
    ASSERT_SUCCESS(tx.PreCommit());
  };

  make_table(small_t, /*dim=*/4, /*rows=*/40, /*analyze=*/true, false);
  make_table(unmeas_t, /*dim=*/4, /*rows=*/4, /*analyze=*/false, false);
  make_table(big_t, /*dim=*/256, /*rows=*/100, /*analyze=*/true, true);

  auto make_qval = [](size_t dim) {
    std::vector<float> qv(dim, 0.0F);
    qv[0] = 1.0F;
    std::string payload;
    EXPECT_TRUE(EncodeVectorPayload(qv, &payload).ok());
    return Value::VectorFromPayload(payload);
  };
  auto has_kind = [](const PlanBase* root, PlanKind target) {
    bool found = false;
    auto walk = [&](auto&& self, const PlanBase* p) -> void {
      if (!p || found) {
        return;
      }
      if (p->NodeKind() == target) {
        found = true;
        return;
      }
      for (const PlanBase* c : p->PlanChildren()) {
        self(self, c);
      }
    };
    walk(walk, root);
    return found;
  };

  TransactionContext rtx = db_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_small,
                        rtx.GetTable(small_t));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_small,
                        rtx.GetStats(small_t));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_unmeas,
                        rtx.GetTable(unmeas_t));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_unmeas,
                        rtx.GetStats(unmeas_t));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_big, rtx.GetTable(big_t));

  // 1. Small measured unfiltered table: both HNSW and Exact compete, and Exact
  //    wins on cost. Also Alt 1 breakdown is calibrated (not 50/50) and
  //    cpu/rand_io scales with vector dimension.
  {
    RuleContext rctx;
    rctx.transaction = &rtx;
    rctx.tables = {{small_t, tbl_small}};
    rctx.statistics = {{small_t, st_small}};
    auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
        cascades::VectorSearchLogicalSpec{.table = small_t,
                                          .index_name = "idx_v",
                                          .vector_column = "v",
                                          .vector_col_idx = 2,
                                          .query_vector = make_qval(4),
                                          .top_k = 5,
                                          .ef_search = 32});
    Memo memo;
    const GroupId g = memo.Build({small_t});
    LogicalExpression le{.operation = LogicalOperator::kVectorSearch,
                         .table = small_t,
                         .vector_search = spec};
    const auto alts = FindRule("vector_search")
                          .Apply(memo, g, le, {}, PhysicalProperties{}, rctx);
    ASSERT_EQ(alts.size(), 2U);
    EXPECT_TRUE(has_kind(alts[0].plan.get(), PlanKind::kVectorSearch));
    EXPECT_TRUE(has_kind(alts[1].plan.get(), PlanKind::kTopN));
    EXPECT_LT(alts[1].local_cost, alts[0].local_cost);
    EXPECT_GT(alts[0].cost_breakdown.cpu, alts[0].cost_breakdown.rand_io);
    EXPECT_NEAR(alts[0].cost_breakdown.cpu + alts[0].cost_breakdown.rand_io,
                alts[0].local_cost, 1e-6);

    // Compare dim=4 vs dim=256 Alt 1 cpu/rand_io ratio.
    const double ratio_dim4 =
        alts[0].cost_breakdown.cpu / alts[0].cost_breakdown.rand_io;
    auto st_big_256 = std::make_shared<TableStatistics>(tbl_big->GetSchema());
    st_big_256->Assign(
        20000, {ColumnStats::FromRawParts(ValueType::kInt64, 20000, 0, 20000,
                                          {}, {}, {}, {}, 0.0),
                ColumnStats::FromRawParts(ValueType::kInt64, 20000, 0, 1000, {},
                                          {}, {}, {}, 0.0),
                ColumnStats::FromRawParts(ValueType::kVarChar, 20000, 0, 20000,
                                          {}, {}, {}, {}, 0.0)});
    RuleContext rctx_big;
    rctx_big.transaction = &rtx;
    rctx_big.tables = {{big_t, tbl_big}};
    rctx_big.statistics = {{big_t, st_big_256}};
    auto spec_256 = std::make_shared<cascades::VectorSearchLogicalSpec>(
        cascades::VectorSearchLogicalSpec{.table = big_t,
                                          .index_name = "idx_v",
                                          .vector_column = "v",
                                          .vector_col_idx = 2,
                                          .query_vector = make_qval(256),
                                          .top_k = 5,
                                          .ef_search = 32});
    Memo memo_big;
    const GroupId gb = memo_big.Build({big_t});
    LogicalExpression le_big{.operation = LogicalOperator::kVectorSearch,
                             .table = big_t,
                             .vector_search = spec_256};
    const auto alts_big =
        FindRule("vector_search")
            .Apply(memo_big, gb, le_big, {}, PhysicalProperties{}, rctx_big);
    ASSERT_EQ(alts_big.size(), 1U);
    const double ratio_dim256 =
        alts_big[0].cost_breakdown.cpu / alts_big[0].cost_breakdown.rand_io;
    EXPECT_GT(ratio_dim256, ratio_dim4 * 1.4);
  }

  // 2. Unmeasured small unfiltered table keeps HNSW-only (preserves unanalyzed
  //    EXPLAIN behavior).
  {
    RuleContext rctx;
    rctx.transaction = &rtx;
    rctx.tables = {{unmeas_t, tbl_unmeas}};
    rctx.statistics = {{unmeas_t, st_unmeas}};
    auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
        cascades::VectorSearchLogicalSpec{.table = unmeas_t,
                                          .index_name = "idx_v",
                                          .vector_column = "v",
                                          .vector_col_idx = 2,
                                          .query_vector = make_qval(4),
                                          .top_k = 2,
                                          .ef_search = 32});
    Memo memo;
    const GroupId g = memo.Build({unmeas_t});
    LogicalExpression le{.operation = LogicalOperator::kVectorSearch,
                         .table = unmeas_t,
                         .vector_search = spec};
    const auto alts = FindRule("vector_search")
                          .Apply(memo, g, le, {}, PhysicalProperties{}, rctx);
    ASSERT_EQ(alts.size(), 1U);
    EXPECT_TRUE(has_kind(alts[0].plan.get(), PlanKind::kVectorSearch));
  }

  // 3. Alt 2 parallel DOP guard + breakdown preservation on a 20,000-row table:
  //    - Selective `cat = 0` picks single-threaded IndexScan: DOP=8 must NOT
  //      discount cost vs DOP=1, and base scan's cpu + rand_io are preserved.
  //    - Non-indexed `id >= 0` picks parallel FullScan: DOP=8 IS strictly
  //      cheaper than DOP=1.
  {
    auto st_big = std::make_shared<TableStatistics>(tbl_big->GetSchema());
    st_big->Assign(
        20000, {ColumnStats::FromRawParts(ValueType::kInt64, 20000, 0, 20000,
                                          {}, {}, {}, {}, 0.0),
                ColumnStats::FromRawParts(ValueType::kInt64, 20000, 0, 1000, {},
                                          {}, {}, {}, 0.0),
                ColumnStats::FromRawParts(ValueType::kVarChar, 20000, 0, 20000,
                                          {}, {}, {}, {}, 0.0)});
    auto eval_exact = [&](const Expression& pushed_where, size_t dop) {
      RuleContext rctx;
      rctx.transaction = &rtx;
      rctx.tables = {{big_t, tbl_big}};
      rctx.statistics = {{big_t, st_big}};
      rctx.effective_dop = dop;
      auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
          cascades::VectorSearchLogicalSpec{.table = big_t,
                                            .index_name = "idx_v",
                                            .vector_column = "v",
                                            .vector_col_idx = 2,
                                            .query_vector = make_qval(256),
                                            .top_k = 5,
                                            .ef_search = 32,
                                            .pushed_where = pushed_where});
      Memo memo;
      const GroupId g = memo.Build({big_t});
      LogicalExpression le{.operation = LogicalOperator::kVectorSearch,
                           .table = big_t,
                           .vector_search = spec};
      const auto alts = FindRule("vector_search")
                            .Apply(memo, g, le, {}, PhysicalProperties{}, rctx);
      auto it = std::ranges::find_if(alts, [&](const PlanAlternative& alt) {
        return has_kind(alt.plan.get(), PlanKind::kTopN);
      });
      EXPECT_NE(it, alts.end());
      return *it;
    };

    const Expression idx_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName(big_t, "cat")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{0})));
    const PlanAlternative idx_dop1 = eval_exact(idx_pred, 1);
    const PlanAlternative idx_dop8 = eval_exact(idx_pred, 8);
    EXPECT_TRUE(has_kind(idx_dop1.plan.get(), PlanKind::kIndexScan));
    EXPECT_DOUBLE_EQ(idx_dop1.local_cost, idx_dop8.local_cost);
    EXPECT_DOUBLE_EQ(idx_dop1.cost_breakdown.cpu, idx_dop8.cost_breakdown.cpu);
    EXPECT_GT(idx_dop1.cost_breakdown.rand_io, 0.0);
    EXPECT_GT(idx_dop1.cost_breakdown.cpu, 0.0);

    const Expression fs_pred =
        BinaryExpressionExp(ColumnValueExp(ColumnName(big_t, "id")),
                            BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(int64_t{0})));
    const PlanAlternative fs_dop1 = eval_exact(fs_pred, 1);
    const PlanAlternative fs_dop8 = eval_exact(fs_pred, 8);
    EXPECT_TRUE(has_kind(fs_dop1.plan.get(), PlanKind::kFullScan));
    EXPECT_LT(fs_dop8.local_cost, fs_dop1.local_cost);
    EXPECT_LT(fs_dop8.cost_breakdown.cpu, fs_dop1.cost_breakdown.cpu);
    EXPECT_GT(fs_dop1.cost_breakdown.seq_io, 0.0);
  }
}

TEST_F(ImplementationRulesTest,
       W64SharedOrderDfsaCacheImplWindowHardOrderKeyAndVectorSearch) {
  const std::string suffix = RandomString();
  const std::string ta = "w64_a_" + suffix;
  const std::string tb = "w64_b_" + suffix;
  const std::string tv = "w64_v_" + suffix;

  Column a_id("id", ValueType::kInt64);
  a_id.SetNotNull(true);
  Column a_k("k", ValueType::kInt64);
  a_k.SetNotNull(true);
  Column a_p("p", ValueType::kInt64);
  a_p.SetNotNull(true);
  Column a_o("o", ValueType::kInt64);
  Column a_s("s", ValueType::kVarChar);
  Column b_k("k", ValueType::kInt64);
  b_k.SetNotNull(true);
  Column b_s("s", ValueType::kVarChar);
  b_s.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sa(ta, {a_id, a_k, a_p, a_o, a_s});
  const Schema sb(tb, {b_k, b_s});

  Column v_id("id", ValueType::kInt64);
  Column v_vec("v", ValueType::kVarChar);
  v_vec.SetVectorDimension(4);
  const Schema sv(tv, {v_id, v_vec});

  {
    TransactionContext tx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(tx, sa).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, sb).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, sv).GetStatus());
    ASSERT_SUCCESS(db_->CreateVectorIndex(
        tx, tv, IndexSchema("idx_v", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext rtx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_a, rtx.GetTable(ta));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_b, rtx.GetTable(tb));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_v, rtx.GetTable(tv));

  // 1. ScopedOrderDfsaCache shares OrderDfsa + GroupContext across repeated
  //    OrderSatisfiedWithDfsa and TryBuildIncrementalSort calls.
  {
    const Expression p_eq_1 = BinaryExpressionExp(
        ColumnValueExp(ColumnName(ta, "p")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    Memo memo;
    memo.SetTableSchemas({{ta, sa}});
    const GroupId ga = memo.Build({ta}, {{p_eq_1, {ta}}});
    memo.EnsureLogicalProperties(ga);

    TableStatistics st_a(sa);
    st_a.Assign(1000, {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0,
                                                 1000, {}, {}, {}, {}, 0.0),
                       ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0,
                                                 100, {}, {}, {}, {}, 0.0),
                       ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1,
                                                 {}, {}, {}, {}, 0.0),
                       ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0,
                                                 500, {}, {}, {}, {}, 0.0),
                       ColumnStats::FromRawParts(ValueType::kVarChar, 1000, 0,
                                                 200, {}, {}, {}, {}, 0.0)});
    const Plan base_a = std::make_shared<FullScanPlan>(*tbl_a, st_a);
    const Plan sorted_o = std::make_shared<BufferedSortPlan>(
        base_a, std::vector<SortKey>{
                    SortKey{ColumnValueExp(ColumnName(ta, "o")), true, true}});

    cascades::OrderDfsa dfsa;
    cascades::OrderDfsa::GroupContext base_gctx;
    cascades::PopulateOrderDfsaGroupContext(memo, memo.Get(ga), nullptr,
                                            &base_gctx);
    RuleContext rctx;
    rctx.stats_filter_cache = MakeStatsFilterCache();
    ScopedOrderDfsaCache scope(
        &rctx.stats_filter_cache, &dfsa, &memo, &base_gctx,
        +[](void* p, GroupId) -> cascades::OrderDfsa::GroupContext& {
          return *static_cast<cascades::OrderDfsa::GroupContext*>(p);
        });

    const GroupId gs = memo.EnsureDerivedGroup({ta}, "sort");
    LogicalExpression sort_le{
        .operation = LogicalOperator::kSort,
        .children = {ga},
        .target_list = {
            NamedExpression("p", ColumnValueExp(ColumnName(ta, "p"))),
            NamedExpression("o", ColumnValueExp(ColumnName(ta, "o")))},
        .sort_ascending = {true, true}};
    LogicalExpression inc_le{
        .operation = LogicalOperator::kSort,
        .children = {ga},
        .target_list = {
            NamedExpression("o", ColumnValueExp(ColumnName(ta, "o"))),
            NamedExpression("k", ColumnValueExp(ColumnName(ta, "k"))),
            NamedExpression("id", ColumnValueExp(ColumnName(ta, "id")))},
        .sort_ascending = {true, true, true}};
    const std::vector<BestPlan> ch{
        BestPlan{.plan = sorted_o, .estimated_rows = 1000.0, .group = ga}};
    const ImplementationRule& sort_rule = FindRule("sort");
    for (int i = 0; i < 4; ++i) {
      const auto alts =
          sort_rule.Apply(memo, gs, sort_le, ch, PhysicalProperties{}, rctx);
      ASSERT_EQ(alts.size(), 1U);
      EXPECT_DOUBLE_EQ(alts[0].local_cost, 0.0);
    }
    const auto inc_alts =
        sort_rule.Apply(memo, gs, inc_le, ch, PhysicalProperties{}, rctx);
    EXPECT_FALSE(inc_alts.empty());
    EXPECT_GE(scope.CacheHitsForTest(), 5U);
    EXPECT_GT(dfsa.StateCountForTest(), 1U);
  }

  // 2. ImplWindow discounts sort and spill costs when child ordering satisfies
  //    (PARTITION BY, ORDER BY) or PARTITION BY alone (incl. via OrderDfsa),
  //    while rejecting direction/collation mismatches.
  {
    TableStatistics st_a(sa);
    st_a.Assign(20000, {ColumnStats::FromRawParts(ValueType::kInt64, 20000, 0,
                                                  20000, {}, {}, {}, {}, 0.0),
                        ColumnStats::FromRawParts(ValueType::kInt64, 20000, 0,
                                                  2000, {}, {}, {}, {}, 0.0),
                        ColumnStats::FromRawParts(ValueType::kInt64, 20000, 0,
                                                  100, {}, {}, {}, {}, 0.0),
                        ColumnStats::FromRawParts(ValueType::kInt64, 20000, 0,
                                                  20000, {}, {}, {}, {}, 0.0),
                        ColumnStats::FromRawParts(ValueType::kVarChar, 20000, 0,
                                                  500, {}, {}, {}, {}, 0.0)});
    const Plan unord = std::make_shared<FullScanPlan>(*tbl_a, st_a);
    const Plan ord_p = std::make_shared<BufferedSortPlan>(
        unord, std::vector<SortKey>{
                   SortKey{ColumnValueExp(ColumnName(ta, "p")), true, true}});
    const Plan ord_po = std::make_shared<BufferedSortPlan>(
        unord, std::vector<SortKey>{
                   SortKey{ColumnValueExp(ColumnName(ta, "p")), true, true},
                   SortKey{ColumnValueExp(ColumnName(ta, "o")), true, true}});
    const Plan ord_po_desc = std::make_shared<BufferedSortPlan>(
        unord, std::vector<SortKey>{
                   SortKey{ColumnValueExp(ColumnName(ta, "p")), true, true},
                   SortKey{ColumnValueExp(ColumnName(ta, "o")), false, false}});
    const Plan ord_o = std::make_shared<BufferedSortPlan>(
        unord, std::vector<SortKey>{
                   SortKey{ColumnValueExp(ColumnName(ta, "o")), true, true}});

    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    wf->partition_by = {ColumnValueExp(ColumnName(ta, "p"))};
    wf->order_by = {
        WindowOrderTerm{.expression = ColumnValueExp(ColumnName(ta, "o")),
                        .ascending = true,
                        .nulls_first = true}};

    Memo memo;
    memo.SetTableSchemas({{ta, sa}});
    const GroupId ga = memo.Build({ta});
    const GroupId gw = memo.EnsureDerivedGroup({ta}, "win");
    LogicalExpression win_le{
        .operation = LogicalOperator::kWindow,
        .children = {ga},
        .target_list = {NamedExpression("rn", Expression(wf))}};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 10;
    const ImplementationRule& win_rule = FindRule("window");
    auto eval_win = [&](const Plan& child) {
      const auto alts = win_rule.Apply(
          memo, gw, win_le,
          {BestPlan{.plan = child, .estimated_rows = 20000.0, .group = ga}},
          PhysicalProperties{}, rctx);
      EXPECT_EQ(alts.size(), 1U);
      return alts[0];
    };

    const PlanAlternative w_unord = eval_win(unord);
    const PlanAlternative w_part = eval_win(ord_p);
    const PlanAlternative w_full = eval_win(ord_po);
    const PlanAlternative w_desc = eval_win(ord_po_desc);
    // OocWindowSink streams per contiguous partition when raw provided_order
    // covers the shared PARTITION BY, but has no input_fully_ordered sort-skip
    // path, so (p, o ASC) and (p, o DESC) match (p ASC) without a phantom O(N)
    // discount.
    EXPECT_DOUBLE_EQ(w_full.local_cost, w_part.local_cost);
    EXPECT_LT(w_part.local_cost, w_unord.local_cost);
    EXPECT_LT(w_part.cost_breakdown.spill_io, w_unord.cost_breakdown.spill_io);
    EXPECT_DOUBLE_EQ(w_desc.local_cost, w_part.local_cost);

    // CoversPartition checks raw provided_order only (no OrderDfsa), so
    // `p = 1` with raw order `(o ASC)` must NOT claim partition-stream
    // discounts.
    const Expression p_eq_1 = BinaryExpressionExp(
        ColumnValueExp(ColumnName(ta, "p")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{1})));
    Memo memo_c;
    memo_c.SetTableSchemas({{ta, sa}});
    const GroupId gac = memo_c.Build({ta}, {{p_eq_1, {ta}}});
    memo_c.EnsureLogicalProperties(gac);
    const GroupId gwc = memo_c.EnsureDerivedGroup({ta}, "win");
    LogicalExpression win_lec = win_le;
    win_lec.children = {gac};
    const auto w_const_alts = win_rule.Apply(
        memo_c, gwc, win_lec,
        {BestPlan{.plan = ord_o, .estimated_rows = 20000.0, .group = gac}},
        PhysicalProperties{}, rctx);
    ASSERT_EQ(w_const_alts.size(), 1U);
    EXPECT_DOUBLE_EQ(w_const_alts[0].cost_breakdown.cpu,
                     w_unord.cost_breakdown.cpu);
    EXPECT_DOUBLE_EQ(w_const_alts[0].cost_breakdown.spill_io,
                     w_unord.cost_breakdown.spill_io);

    // Empty PARTITION BY (`OVER (ORDER BY o)`) cannot enter
    // partition_stream_mode_, so ordered `o` gets no phantom O(N) discount.
    auto wf_nopart = std::make_shared<WindowFunctionCallExpression>();
    wf_nopart->function = "ROW_NUMBER";
    wf_nopart->order_by = wf->order_by;
    LogicalExpression win_np{
        .operation = LogicalOperator::kWindow,
        .children = {ga},
        .target_list = {NamedExpression("rn", Expression(wf_nopart))}};
    const auto np_unord = win_rule.Apply(
        memo, gw, win_np,
        {BestPlan{.plan = unord, .estimated_rows = 20000.0, .group = ga}},
        PhysicalProperties{}, rctx);
    const auto np_ord = win_rule.Apply(
        memo, gw, win_np,
        {BestPlan{.plan = ord_o, .estimated_rows = 20000.0, .group = ga}},
        PhysicalProperties{}, rctx);
    ASSERT_EQ(np_unord.size(), 1U);
    ASSERT_EQ(np_ord.size(), 1U);
    EXPECT_DOUBLE_EQ(np_ord[0].local_cost, np_unord[0].local_cost);

    // Unordered partition aggregate `SUM(id) OVER (PARTITION BY p)` skips
    // sorting once raw order covers `p`.
    auto wf_part_only = std::make_shared<WindowFunctionCallExpression>();
    wf_part_only->function = "SUM";
    wf_part_only->args = {ColumnValueExp(ColumnName(ta, "id"))};
    wf_part_only->partition_by = {ColumnValueExp(ColumnName(ta, "p"))};
    LogicalExpression win_po_le{
        .operation = LogicalOperator::kWindow,
        .children = {ga},
        .target_list = {NamedExpression("s", Expression(wf_part_only))}};
    const auto po_unord = win_rule.Apply(
        memo, gw, win_po_le,
        {BestPlan{.plan = unord, .estimated_rows = 20000.0, .group = ga}},
        PhysicalProperties{}, rctx);
    const auto po_ord = win_rule.Apply(
        memo, gw, win_po_le,
        {BestPlan{.plan = ord_p, .estimated_rows = 20000.0, .group = ga}},
        PhysicalProperties{}, rctx);
    ASSERT_EQ(po_unord.size(), 1U);
    ASSERT_EQ(po_ord.size(), 1U);
    EXPECT_LT(po_ord[0].cost_breakdown.cpu, w_part.cost_breakdown.cpu);
    EXPECT_LT(po_ord[0].local_cost, po_unord[0].local_cost);

    // Shared CTE barrier clears provided_order in AnalyzeOrder, so no discount.
    auto shared_ord_p = std::make_shared<RelationRenamePlan>(ord_p, ta, "");
    shared_ord_p->SetSharedCte(true);
    EXPECT_DOUBLE_EQ(eval_win(shared_ord_p).local_cost, w_unord.local_cost);
  }

  // 3. MakeGroupPropKey shares hard-order cache entries via `red_s` for
  //    equivalent keys (binary EC) while keeping und:ci vs binary and
  //    nullable NULLS FIRST vs NULLS LAST distinct.
  {
    const Expression eq_k = BinaryExpressionExp(
        ColumnValueExp(ColumnName(ta, "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName(tb, "k")));
    Memo memo;
    memo.SetTableSchemas({{ta, sa}, {tb, sb}});
    const GroupId gj = memo.Build({ta, tb}, {{eq_k, {ta, tb}}});
    const GroupId gr = memo.EnsureDerivedGroup({ta, tb}, "proj_root");
    ASSERT_TRUE(memo.AddExpression(
        gr,
        LogicalExpression{.operation = LogicalOperator::kProjection,
                          .children = {gj},
                          .target_list = {NamedExpression(
                              "out_k", ColumnValueExp(ColumnName(ta, "k")))}}));
    ASSERT_TRUE(memo.AddExpression(
        gr,
        LogicalExpression{.operation = LogicalOperator::kProjection,
                          .children = {gj},
                          .target_list = {NamedExpression(
                              "out_k", ColumnValueExp(ColumnName(tb, "k")))}}));

    const Plan dummy_a =
        std::make_shared<FullScanPlan>(*tbl_a, TableStatistics(sa));
    const Plan dummy_b =
        std::make_shared<FullScanPlan>(*tbl_b, TableStatistics(sb));
    const Plan dummy_j = std::make_shared<ProductPlan>(
        dummy_a, std::vector<ColumnName>{ColumnName(ta, "k")}, dummy_b,
        std::vector<ColumnName>{ColumnName(tb, "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 10);
    const Plan sorted_j = std::make_shared<BufferedSortPlan>(
        dummy_j, std::vector<SortKey>{
                     SortKey{ColumnValueExp(ColumnName(ta, "k")), true, true}});

    std::vector<std::string> hard_join_keys;
    cascades::RuleSet empty_rules;
    cascades::SearchEngine engine(std::move(memo), empty_rules);
    PhysicalProperties req;
    req.ordering = {ColumnName("", "out_k")};
    req.sort_ascending = {true};
    req.sort_nulls_first = {true};
    req.ordering_required = true;
    const auto best = engine.Optimize(
        gr, req,
        [&](GroupId g, const Memo&, const LogicalExpression& e,
            const std::vector<BestPlan>& kids, const PhysicalProperties& p,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (e.operation == LogicalOperator::kProjection) {
            return {PlanAlternative{.plan = std::make_shared<ProjectionPlan>(
                                        kids[0].plan, e.target_list),
                                    .local_cost = 1.0,
                                    .estimated_rows = 10.0}};
          }
          if (g == gj && e.operation == LogicalOperator::kJoin) {
            if (p.ordering_required) {
              const std::string pk = p.Key();
              if (std::ranges::find(hard_join_keys, pk) ==
                  hard_join_keys.end()) {
                hard_join_keys.push_back(pk);
              }
            }
            return {PlanAlternative{
                .plan = sorted_j, .local_cost = 10.0, .estimated_rows = 10.0}};
          }
          return {PlanAlternative{
              .plan = dummy_a, .local_cost = 5.0, .estimated_rows = 10.0}};
        },
        RuleContext::Empty());
    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(hard_join_keys.size(), 1U);

    // Nullable column: ASC NULLS FIRST vs ASC NULLS LAST must NOT collide.
    Memo memo_null;
    memo_null.SetTableSchemas({{ta, sa}});
    const GroupId gan = memo_null.Build({ta});
    cascades::SearchEngine eng_nf(memo_null, empty_rules);
    cascades::SearchEngine eng_nl(memo_null, empty_rules);
    const Plan sorted_o_nf = std::make_shared<BufferedSortPlan>(
        dummy_a, std::vector<SortKey>{
                     SortKey{ColumnValueExp(ColumnName(ta, "o")), true, true}});
    const Plan sorted_o_nl = std::make_shared<BufferedSortPlan>(
        dummy_a, std::vector<SortKey>{SortKey{
                     ColumnValueExp(ColumnName(ta, "o")), true, false}});
    PhysicalProperties req_nf;
    req_nf.ordering = {ColumnName(ta, "o")};
    req_nf.sort_ascending = {true};
    req_nf.sort_nulls_first = {true};
    req_nf.ordering_required = true;
    PhysicalProperties req_nl = req_nf;
    req_nl.sort_nulls_first = {false};
    auto scan_impl = [&](GroupId, const Memo&, const LogicalExpression&,
                         const std::vector<BestPlan>&,
                         const PhysicalProperties&,
                         const RuleContext&) -> std::vector<PlanAlternative> {
      return {
          PlanAlternative{
              .plan = sorted_o_nf, .local_cost = 5.0, .estimated_rows = 10},
          PlanAlternative{
              .plan = sorted_o_nl, .local_cost = 5.0, .estimated_rows = 10}};
    };
    const auto b_nf =
        eng_nf.Optimize(gan, req_nf, scan_impl, RuleContext::Empty());
    const auto b_nl =
        eng_nl.Optimize(gan, req_nl, scan_impl, RuleContext::Empty());
    ASSERT_TRUE(b_nf.has_value());
    ASSERT_TRUE(b_nl.has_value());
    EXPECT_EQ(b_nf->plan.get(), sorted_o_nf.get());
    EXPECT_EQ(b_nl->plan.get(), sorted_o_nl.get());
  }

  // 4. VectorSearchPlan::IsOrderedBy accepts both ASC NULLS FIRST and ASC
  //    NULLS LAST (distance is NOT NULL), and ExtractProvidedOrderAtoms +
  //    PopulateOrderDfsaGroupContext agree.
  {
    std::vector<float> qvec{1.0F, 0.0F, 0.0F, 0.0F};
    std::string qpayload;
    ASSERT_TRUE(EncodeVectorPayload(qvec, &qpayload).ok());
    Value qval = Value::VectorFromPayload(qpayload);
    const VectorSearchPlan vs(*tbl_v, TableStatistics(sv), tv, "idx_v", "v", 1,
                              qval, 5, 16);
    const Expression dist_expr = ColumnValueExp(ColumnName(tv, "distance"));
    const Expression id_expr = ColumnValueExp(ColumnName(tv, "id"));
    EXPECT_TRUE(vs.IsOrderedBy({dist_expr}, {true}, {true}));
    EXPECT_TRUE(vs.IsOrderedBy({dist_expr}, {true}, {false}));
    EXPECT_TRUE(vs.IsOrderedBy({dist_expr}, {true}, {std::nullopt}));
    EXPECT_FALSE(vs.IsOrderedBy({dist_expr}, {false}, {false}));
    EXPECT_FALSE(vs.IsOrderedBy({id_expr}, {true}, {true}));

    Memo memo;
    memo.SetTableSchemas({{tv, vs.GetSchema()}});
    const GroupId gv = memo.Build({tv});
    auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>(
        cascades::VectorSearchLogicalSpec{.table = tv,
                                          .index_name = "idx_v",
                                          .vector_column = "v",
                                          .vector_col_idx = 1,
                                          .query_vector = qval,
                                          .top_k = 5,
                                          .ef_search = 16});
    ASSERT_TRUE(memo.AddExpression(
        gv, LogicalExpression{.operation = LogicalOperator::kVectorSearch,
                              .table = tv,
                              .vector_search = spec}));
    const auto& grp = memo.Get(gv);
    std::vector<cascades::OrderAtom> atoms;
    ASSERT_TRUE(cascades::ExtractProvidedOrderAtoms(memo, grp, vs, &atoms));
    ASSERT_EQ(atoms.size(), 1U);
    EXPECT_TRUE(atoms[0].ascending);
    EXPECT_FALSE(atoms[0].nulls_first);
    EXPECT_EQ(atoms[0].collation, Collation::kBinary);

    cascades::OrderDfsa dfsa;
    cascades::OrderDfsa::GroupContext gctx;
    cascades::PopulateOrderDfsaGroupContext(memo, grp, &vs.GetSchema(), &gctx);
    const uint32_t prov = dfsa.Intern(atoms);
    const cascades::OrderAtom nf_atom{atoms[0].column, true, true,
                                      Collation::kBinary};
    const cascades::OrderAtom nl_atom{atoms[0].column, true, false,
                                      Collation::kBinary};
    const cascades::OrderAtom desc_atom{atoms[0].column, false, false,
                                        Collation::kBinary};
    EXPECT_TRUE(dfsa.Satisfies(gctx, prov, dfsa.Intern({&nf_atom, 1})));
    EXPECT_TRUE(dfsa.Satisfies(gctx, prov, dfsa.Intern({&nl_atom, 1})));
    EXPECT_FALSE(dfsa.Satisfies(gctx, prov, dfsa.Intern({&desc_atom, 1})));
  }

  ASSERT_SUCCESS(rtx.Abort());
}

TEST_F(ImplementationRulesTest,
       W67aIncrementalSortFullScanIndexBitmapOfferLeftFreeJoinAndL12) {
  const std::string sfx = RandomString();
  TransactionContext tx = db_->BeginContext();

  // 1. Incremental sort cost uses statistical NDV, RowWidthScale, and spill.
  {
    const std::string tn = "w67_n_" + sfx;
    const std::string tw = "w67_w_" + sfx;
    const Schema scn(
        tn, {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
    const Schema scw(
        tw, {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
    auto make_ts = [](const Schema& sc, size_t rows, double avg_w) {
      auto ts = std::make_shared<TableStatistics>(sc);
      ts->Assign(rows, {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0,
                                                  rows, {}, {}, {}, {}, 0.0),
                        ColumnStats::FromRawParts(ValueType::kVarChar, rows, 0,
                                                  rows, {}, {}, {}, {}, 0.0,
                                                  0.0, 1.0, avg_w)});
      return ts;
    };
    ASSERT_SUCCESS(db_->CreateTable(tx, scn).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, scw).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbln, tx.GetTable(tn));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tblw, tx.GetTable(tw));
    RuleContext rctx;
    rctx.tables = {{tn, tbln}, {tw, tblw}};
    rctx.statistics = {{tn, make_ts(scn, 40000, 8.0)},
                       {tw, make_ts(scw, 40000, 512.0)}};
    const cascades::MemoryBudget loose{size_t{64} << 20, 64};
    const cascades::MemoryBudget tight{size_t{4} << 10, 64};
    const auto low_ndv =
        EstimateIncrementalSortPlanCost(40000.0, 4.0, scn, rctx, loose);
    const auto high_ndv =
        EstimateIncrementalSortPlanCost(40000.0, 4000.0, scn, rctx, loose);
    const auto wide_c =
        EstimateIncrementalSortPlanCost(40000.0, 40.0, scw, rctx, loose);
    const auto narrow_c =
        EstimateIncrementalSortPlanCost(40000.0, 40.0, scn, rctx, loose);
    const auto spill_c =
        EstimateIncrementalSortPlanCost(40000.0, 4.0, scn, rctx, tight);
    EXPECT_GT(low_ndv.total, high_ndv.total);
    EXPECT_GT(low_ndv.startup, high_ndv.startup);
    EXPECT_GT(wide_c.total, narrow_c.total);
    EXPECT_DOUBLE_EQ(low_ndv.spill_io, 0.0);
    EXPECT_GT(spill_c.spill_io, 0.0);
    EXPECT_GT(spill_c.total, low_ndv.total);
  }

  // 2. FullScan width baseline unified to 128B and shares EffectivePlannerDop.
  {
    const std::string tname = "w67_fs_" + sfx;
    const Schema sc(tname, {Column("k", ValueType::kInt64),
                            Column("s", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, tbl_val, db_->CreateTable(tx, sc));
    auto tbl = std::make_shared<Table>(std::move(tbl_val));
    auto scan_cost = [&](double avg_w, size_t dop) {
      auto ts = std::make_shared<TableStatistics>(sc);
      ts->Assign(
          200000,
          {ColumnStats::FromRawParts(ValueType::kInt64, 200000, 0, 200000, {},
                                     {}, {}, {}, 0.0),
           ColumnStats::FromRawParts(ValueType::kVarChar, 200000, 0, 200000, {},
                                     {}, {}, {}, 0.0, 0.0, 1.0, avg_w)});
      Memo memo;
      const GroupId g = memo.Build({tname});
      RuleContext rctx;
      rctx.tables = {{tname, tbl}};
      rctx.statistics = {{tname, ts}};
      rctx.effective_dop = dop;
      const auto alts = FindRule("scan").Apply(
          memo, g, memo.Get(g).expressions[0], {}, PhysicalProperties{}, rctx);
      for (const auto& alt : alts) {
        if (alt.plan->NodeKind() == PlanKind::kFullScan) {
          return alt.cost_breakdown.seq_io;
        }
      }
      ADD_FAILURE() << "missing full scan";
      return -1.0;
    };
    const double c16 = scan_cost(16.0, 1);
    const double c64 = scan_cost(64.0, 1);
    const double c512 = scan_cost(512.0, 1);
    const double c16_dop4 = scan_cost(16.0, 4);
    EXPECT_DOUBLE_EQ(c16, c64);
    EXPECT_GT(c512, c64 * 1.5);
    EXPECT_LT(c16_dop4, c16);
  }

  // 3. IndexLeafPageIoCost / IndexLeafProbeScale apply when leaf_pages > 0
  //    even without has_clustering_factor(); BitmapScan reflects leaf_pages
  //    and real row width.
  {
    const std::string tname = "w67_idx_" + sfx;
    const std::string lname = "w67_lkp_" + sfx;
    const Schema sc(
        tname, {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
                Column("pad", ValueType::kVarChar)});
    const Schema lsc(lname, {Column("a", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, lsc).GetStatus());
    ASSERT_SUCCESS(
        db_->CreateIndex(tx, tname, IndexSchema("idx_a_" + sfx, {0})));
    ASSERT_SUCCESS(
        db_->CreateIndex(tx, tname, IndexSchema("idx_b_" + sfx, {1})));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable(tname));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ltbl, tx.GetTable(lname));

    auto make_st = [&](uint64_t leaf_pages, double avg_w) {
      auto ts = std::make_shared<TableStatistics>(sc);
      ts->Assign(
          100000,
          {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 100, {}, {},
                                     {}, {}, 0.0),
           ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 100, {}, {},
                                     {}, {}, 0.0),
           ColumnStats::FromRawParts(ValueType::kVarChar, 100000, 0, 100000, {},
                                     {}, {}, {}, 0.0, 0.0, 1.0, avg_w)});
      std::vector<IndexStats> istats;
      for (size_t i = 0; i < tbl->IndexCount(); ++i) {
        const Index& idx = tbl->GetIndex(i);
        IndexStats is;
        is.index_name = idx.sc_.name_;
        is.kind = IndexStatKind::kLsm;
        is.root_pid = static_cast<uint64_t>(idx.Root());
        is.entry_count = 100000;
        is.live_entries = 100000;
        is.has_clustering_stats = false;
        is.leaf_page_count = leaf_pages;
        istats.push_back(is);
      }
      ts->SetIndexStats(std::move(istats));
      return ts;
    };
    const auto st_p8 = make_st(8, 16.0);
    const auto st_p4096 = make_st(4096, 16.0);
    const auto st_wide = make_st(8, 2048.0);

    const Expression eq_a = BinaryExpressionExp(
        ColumnValueExp(ColumnName(tname, "a")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{7})));
    const Expression eq_b = BinaryExpressionExp(
        ColumnValueExp(ColumnName(tname, "b")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{9})));
    const Expression and_ab =
        BinaryExpressionExp(eq_a, BinaryOperation::kAnd, eq_b);

    auto find_scan_cost = [&](const std::shared_ptr<TableStatistics>& st,
                              const Expression& pred, PlanKind want_kind,
                              size_t budget) {
      Memo memo;
      const GroupId g = memo.Build({tname}, {{pred, {tname}}});
      RuleContext rctx;
      rctx.tables = {{tname, tbl}};
      rctx.statistics = {{tname, st}};
      rctx.effective_dop = 1;
      rctx.operator_memory_budget_bytes = budget;
      PhysicalProperties req;
      req.require_row_position = (want_kind == PlanKind::kIndexScan);
      const auto alts = FindRule("scan").Apply(
          memo, g, memo.Get(g).expressions[0], {}, req, rctx);
      for (const auto& alt : alts) {
        const PlanBase* root = alt.plan.get();
        if (root->NodeKind() == PlanKind::kSelection) {
          root = root->PlanChildren().front();
        }
        if (root->NodeKind() == want_kind) {
          return alt;
        }
      }
      ADD_FAILURE() << "missing plan kind " << static_cast<int>(want_kind);
      return cascades::PlanAlternative{};
    };
    EXPECT_GT(
        find_scan_cost(st_p4096, eq_a, PlanKind::kIndexScan, 0).local_cost,
        find_scan_cost(st_p8, eq_a, PlanKind::kIndexScan, 0).local_cost);

    const auto bm_p8 =
        find_scan_cost(st_p8, and_ab, PlanKind::kBitmapScan, size_t{64} << 10);
    const auto bm_p4096 = find_scan_cost(
        st_p4096, and_ab, PlanKind::kBitmapScan, size_t{64} << 10);
    const auto bm_wide = find_scan_cost(st_wide, and_ab, PlanKind::kBitmapScan,
                                        size_t{64} << 10);
    EXPECT_GT(bm_p4096.local_cost, bm_p8.local_cost);
    EXPECT_GT(bm_wide.cost_breakdown.spill_io, bm_p8.cost_breakdown.spill_io);

    // LookupJoin probe scale also activates without clustering_factor.
    TableStatistics lst(lsc);
    lst.Assign(200, {ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 200,
                                               {}, {}, {}, {}, 0.0)});
    const Plan lp = std::make_shared<FullScanPlan>(*ltbl, lst);
    const Expression jeq = MakeEq(lname, "a", tname, "a");
    auto lkp_cost = [&](const std::shared_ptr<TableStatistics>& st) {
      Memo memo;
      const GroupId gj = memo.Build({lname, tname}, {{jeq, {lname, tname}}});
      const GroupId gl = memo.FindGroup({lname});
      const GroupId gr = memo.FindGroup({tname});
      RuleContext rctx;
      rctx.tables = {{tname, tbl}};
      rctx.statistics = {{tname, st}};
      rctx.effective_dop = 1;
      const auto alts =
          FindRule("index_join")
              .Apply(
                  memo, gj,
                  LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {gl, gr},
                                    .predicate = jeq},
                  {BestPlan{.plan = lp, .estimated_rows = 200.0, .group = gl},
                   BestPlan{.plan = std::make_shared<FullScanPlan>(*tbl, *st),
                            .estimated_rows = 100000.0,
                            .group = gr}},
                  PhysicalProperties{}, rctx);
      EXPECT_FALSE(alts.empty());
      return alts.empty() ? -1.0 : alts[0].local_cost;
    };
    EXPECT_GT(lkp_cost(st_p4096), lkp_cost(st_p8));
  }

  // 4. offer_left_build applies uncertainty premium on left-built kSemi.
  {
    const std::string na = "w67_sa_" + sfx;
    const std::string nb = "w67_sb_" + sfx;
    const std::string nc = "w67_sc_" + sfx;
    const Schema sca(
        na, {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64)});
    const Schema scb(
        nb, {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64)});
    const Schema scc(
        nc, {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(tx, sca).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, scb).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, scc).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, tx.GetTable(na));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, tx.GetTable(nb));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc, tx.GetTable(nc));
    auto mk = [](const Schema& sc, size_t rows, size_t ndv, double linf) {
      auto ts = std::make_shared<TableStatistics>(sc);
      std::vector<ColumnStats> cs;
      for (size_t i = 0; i < sc.ColumnCount(); ++i) {
        cs.push_back(ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, ndv,
                                               {}, {}, {}, {}, 0.0, 0.0, linf,
                                               8.0, 0, true, true));
      }
      ts->Assign(rows, std::move(cs), 1, true);
      return ts;
    };
    auto sa = mk(sca, 1000, 2, 500.0);
    auto sb = mk(scb, 1000, 2, 500.0);
    auto sc = mk(scc, 5000, 5000, 1.0);
    const Expression ab = MakeEq(na, "k", nb, "k");
    const Expression ac = MakeEq(na, "id", nc, "id");
    Memo memo;
    const GroupId root = memo.Build({na, nb, nc}, {{ab, {na, nb}}});
    const GroupId gab = memo.EnsureGroup({na, nb});
    const GroupId gc = memo.EnsureGroup({nc});
    RuleContext rctx;
    rctx.transaction = &tx;
    rctx.tables = {{na, ta}, {nb, tb}, {nc, tc}};
    rctx.statistics = {{na, sa}, {nb, sb}, {nc, sc}};
    rctx.operator_memory_budget_bytes = size_t{256} << 10;
    auto ce_cache = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*ce_cache, memo, {na, nb, nc}, {ab, ac}, rctx,
                                 /*want_lp=*/true));
    auto pab = std::make_shared<ProductPlan>(
        std::make_shared<FullScanPlan>(*ta, *sa),
        std::vector<ColumnName>{ColumnName(na, "k")},
        std::make_shared<FullScanPlan>(*tb, *sb),
        std::vector<ColumnName>{ColumnName(nb, "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 10);
    auto pc = std::make_shared<FullScanPlan>(*tc, *sc);
    LogicalExpression semi{.operation = LogicalOperator::kSemiJoin,
                           .children = {gab, gc},
                           .predicate = ac};
    std::vector<BestPlan> ch{
        BestPlan{
            .plan = pab, .cost = 50.0, .estimated_rows = 10.0, .group = gab},
        BestPlan{
            .plan = pc, .cost = 500.0, .estimated_rows = 5000.0, .group = gc}};
    auto left_build_cost = [&](const RuleContext& c) {
      for (const auto& alt :
           FindRule("hash_join").Apply(memo, root, semi, ch, {}, c)) {
        const auto* pp = dynamic_cast<const ProductPlan*>(alt.plan.get());
        if (pp != nullptr && pp->BuildLeft()) {
          return alt.local_cost;
        }
      }
      ADD_FAILURE() << "missing left-built semi join alt";
      return -1.0;
    };
    RuleContext unc_ctx = rctx;
    unc_ctx.ce_cache = ce_cache;
    RuleContext exact_ctx = unc_ctx;
    exact_ctx.cardinality_override = 10.0;
    EXPECT_GT(left_build_cost(unc_ctx), left_build_cost(exact_ctx));
  }

  // 5. L12 co-partitioned HashJoin -> HashAggregate / Distinct discount
  //    activates only when constrained and K_join is a subset of K_down.
  {
    const std::string ln = "w67_jl_" + sfx;
    const std::string rn = "w67_jr_" + sfx;
    const Schema scl(
        ln, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema scr(
        rn, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(tx, scl).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, scr).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, tx.GetTable(ln));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, tx.GetTable(rn));
    auto mk = [](const Schema& sc) {
      TableStatistics ts(sc);
      ts.Assign(100000,
                {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 50000,
                                           {}, {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 50000,
                                           {}, {}, {}, {}, 0.0)});
      return ts;
    };
    const Plan pl = std::make_shared<FullScanPlan>(*tl, mk(scl));
    const Plan pr = std::make_shared<FullScanPlan>(*tr, mk(scr));
    auto hj = std::make_shared<ProductPlan>(
        pl, std::vector<ColumnName>{ColumnName(ln, "k")}, pr,
        std::vector<ColumnName>{ColumnName(rn, "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 100000);
    auto hj_ns = std::make_shared<ProductPlan>(
        pl, std::vector<ColumnName>{ColumnName(ln, "k")}, pr,
        std::vector<ColumnName>{ColumnName(rn, "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 100000);
    hj_ns->SetJoinNotes({true}, nullptr);
    auto hj_lo = std::make_shared<ProductPlan>(
        pl, std::vector<ColumnName>{ColumnName(ln, "k")}, pr,
        std::vector<ColumnName>{ColumnName(rn, "k")}, HashJoinMode::kInMemory,
        JoinKind::kLeftOuter, 100000);

    Memo memo;
    const GroupId gj = memo.Build({ln, rn});
    const GroupId ga = memo.EnsureDerivedGroup({ln, rn}, "agg");
    auto agg_alt = [&](const Plan& in, const ColumnName& gcol, size_t budget) {
      LogicalExpression le{
          .operation = LogicalOperator::kAggregation,
          .children = {gj},
          .target_list = {
              NamedExpression("g", ColumnValueExp(gcol)),
              NamedExpression("cd", AggregateExpressionExp(
                                        AggregationType::kArrayAgg,
                                        ColumnValueExp(ColumnName(ln, "v")),
                                        /*is_distinct=*/false))},
          .grouping_sets = {ColumnValueExp(gcol)}};
      RuleContext rctx;
      rctx.effective_dop = 1;
      rctx.operator_memory_budget_bytes = budget;
      const auto alts =
          FindRule("aggregation")
              .Apply(memo, ga, le,
                     {BestPlan{
                         .plan = in, .estimated_rows = 100000.0, .group = gj}},
                     {}, rctx);
      EXPECT_FALSE(alts.empty());
      return alts[0];
    };
    const size_t tight = size_t{64} << 10;
    const size_t loose = size_t{256} << 20;
    const auto a_match = agg_alt(hj, ColumnName(ln, "k"), tight);
    const auto a_miss = agg_alt(hj, ColumnName(ln, "v"), tight);
    const auto a_ns = agg_alt(hj_ns, ColumnName(ln, "k"), tight);
    const auto a_lo_r = agg_alt(hj_lo, ColumnName(rn, "k"), tight);
    EXPECT_LT(a_match.cost_breakdown.spill_io, a_miss.cost_breakdown.spill_io);
    EXPECT_LT(a_match.local_cost, a_miss.local_cost);
    EXPECT_DOUBLE_EQ(a_ns.local_cost, a_miss.local_cost);
    EXPECT_DOUBLE_EQ(a_lo_r.local_cost, a_miss.local_cost);
    EXPECT_DOUBLE_EQ(agg_alt(hj, ColumnName(ln, "k"), loose).local_cost,
                     agg_alt(hj, ColumnName(ln, "v"), loose).local_cost);

    // Distinct over projected join keys vs non-keys under tight budget.
    const Plan proj_kv = std::make_shared<ProjectionPlan>(
        hj, std::vector<NamedExpression>{
                NamedExpression("k", ColumnValueExp(ColumnName(ln, "k"))),
                NamedExpression("v", ColumnValueExp(ColumnName(ln, "v")))});
    const Plan proj_vv = std::make_shared<ProjectionPlan>(
        hj, std::vector<NamedExpression>{
                NamedExpression("lv", ColumnValueExp(ColumnName(ln, "v"))),
                NamedExpression("rv", ColumnValueExp(ColumnName(rn, "v")))});
    auto dist_cost = [&](const Plan& in) {
      LogicalExpression le{.operation = LogicalOperator::kDistinct,
                           .children = {gj}};
      RuleContext rctx;
      rctx.effective_dop = 1;
      rctx.operator_memory_budget_bytes = tight;
      for (const auto& alt :
           FindRule("distinct")
               .Apply(memo, ga, le,
                      {BestPlan{
                          .plan = in, .estimated_rows = 100000.0, .group = gj}},
                      {}, rctx)) {
        if (alt.plan->NodeKind() == PlanKind::kDistinct) {
          return alt.local_cost;
        }
      }
      ADD_FAILURE() << "missing hash distinct alt";
      return -1.0;
    };
    EXPECT_LT(dist_cost(proj_kv), dist_cost(proj_vv));
  }

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       W610LimitHintPropagationPreCachedCeBnbAndUncertaintyExtensions) {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  const std::string sfx = RandomString();
  TransactionContext tx = db_->BeginContext();

  // 1. RequiredChildProperties: kUnionAll, kMark, kSingle, RIGHT, FULL.
  {
    PhysicalProperties req;
    req.limit_hint = 12;
    const LogicalExpression mark_e{
        .operation = LogicalOperator::kJoin,
        .children = {0, 1},
        .join_type = static_cast<uint8_t>(JoinKind::kMark)};
    const LogicalExpression single_e{
        .operation = LogicalOperator::kJoin,
        .children = {0, 1},
        .join_type = static_cast<uint8_t>(JoinKind::kSingle)};
    const LogicalExpression right_e{.operation = LogicalOperator::kOuterJoin,
                                    .children = {0, 1},
                                    .join_type = 1};
    const LogicalExpression full_e{.operation = LogicalOperator::kOuterJoin,
                                   .children = {0, 1},
                                   .join_type = 2};
    const LogicalExpression uall_e{.operation = LogicalOperator::kUnionAll,
                                   .children = {0, 1, 2}};
    const LogicalExpression udist_e{.operation = LogicalOperator::kUnion,
                                    .children = {0, 1}};
    EXPECT_EQ(cascades::SearchEngine::RequiredChildProperties(mark_e, req)[0]
                  .limit_hint,
              12U);
    EXPECT_EQ(cascades::SearchEngine::RequiredChildProperties(mark_e, req)[1]
                  .limit_hint,
              kMax);
    EXPECT_EQ(cascades::SearchEngine::RequiredChildProperties(single_e, req)[0]
                  .limit_hint,
              12U);
    EXPECT_EQ(cascades::SearchEngine::RequiredChildProperties(single_e, req)[1]
                  .limit_hint,
              kMax);
    EXPECT_EQ(cascades::SearchEngine::RequiredChildProperties(right_e, req)[0]
                  .limit_hint,
              kMax);
    EXPECT_EQ(cascades::SearchEngine::RequiredChildProperties(right_e, req)[1]
                  .limit_hint,
              12U);
    EXPECT_EQ(cascades::SearchEngine::RequiredChildProperties(full_e, req)[0]
                  .limit_hint,
              kMax);
    EXPECT_EQ(cascades::SearchEngine::RequiredChildProperties(full_e, req)[1]
                  .limit_hint,
              kMax);
    for (const auto& cp :
         cascades::SearchEngine::RequiredChildProperties(uall_e, req)) {
      EXPECT_EQ(cp.limit_hint, 12U);
    }
    PhysicalProperties ord_req = req;
    ord_req.ordering = {ColumnName("t", "a")};
    for (const auto& cp :
         cascades::SearchEngine::RequiredChildProperties(uall_e, ord_req)) {
      EXPECT_EQ(cp.limit_hint, kMax);
    }
    for (const auto& cp :
         cascades::SearchEngine::RequiredChildProperties(udist_e, req)) {
      EXPECT_EQ(cp.limit_hint, kMax);
    }
  }

  // 2. CanShortCircuitUnorderedLimit does not truncate scans inside joins.
  {
    const std::string t1 = "w610_j1_" + sfx;
    const std::string t2 = "w610_j2_" + sfx;
    const Schema sc1(t1, {Column("k", ValueType::kInt64)});
    const Schema sc2(t2, {Column("k", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(tx, sc1).GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(tx, sc2).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl1, tx.GetTable(t1));
    auto ts1 = std::make_shared<TableStatistics>(sc1);
    ts1->Assign(1000, {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0,
                                                 1000, {}, {}, {}, {}, 0.0)});
    Memo memo;
    const GroupId g1 = memo.Build({t1});
    QueryData q_join({t1, t2}, nullptr, {});
    q_join.limit_count_ = 2;
    RuleContext rctx;
    rctx.query = &q_join;
    rctx.tables = {{t1, tbl1}};
    rctx.statistics = {{t1, ts1}};
    PhysicalProperties req;
    req.limit_hint = 8;
    const auto alts = FindRule("scan").Apply(
        memo, g1, memo.Get(g1).expressions[0], {}, req, rctx);
    ASSERT_FALSE(alts.empty());
    const auto* fs = dynamic_cast<const FullScanPlan*>(alts[0].plan.get());
    ASSERT_NE(fs, nullptr);
    EXPECT_EQ(fs->MaxRows(), kMax);
  }
  ASSERT_SUCCESS(tx.Abort());

  // 3. Stage::kInit pre-cached CE yields dynamic join limit_hint attenuation
  //    (instead of hardcoded 0.25) when JoinCeCache is primed.
  {
    const std::string la = "w610_la_" + sfx;
    const std::string lb = "w610_lb_" + sfx;
    const Schema sca(la, {Column("k", ValueType::kInt64)});
    const Schema scb(lb, {Column("k", ValueType::kInt64)});
    {
      TransactionContext ins_tx = db_->BeginContext();
      ASSERT_SUCCESS(db_->CreateTable(ins_tx, sca).GetStatus());
      ASSERT_SUCCESS(db_->CreateTable(ins_tx, scb).GetStatus());
      ASSERT_SUCCESS(db_->CreateIndex(
          ins_tx, la,
          IndexSchema("idx_la_" + sfx, {0}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(db_->CreateIndex(
          ins_tx, lb,
          IndexSchema("idx_lb_" + sfx, {0}, {}, IndexMode::kNonUnique)));
      ASSIGN_OR_ASSERT_FAIL(Table, ta_w, db_->GetTable(ins_tx, la));
      ASSIGN_OR_ASSERT_FAIL(Table, tb_w, db_->GetTable(ins_tx, lb));
      for (int64_t i = 0; i < 1000; ++i) {
        ASSERT_SUCCESS(ta_w.Insert(ins_tx.txn_, Row({Value(i)})).GetStatus());
      }
      for (int64_t i = 0; i < 10; ++i) {
        ASSERT_SUCCESS(tb_w.Insert(ins_tx.txn_, Row({Value(i)})).GetStatus());
      }
      ASSERT_SUCCESS(ins_tx.PreCommit());
    }
    {
      TransactionContext st_tx = db_->BeginContext();
      ASSERT_SUCCESS(db_->RefreshStatistics(st_tx, la));
      ASSERT_SUCCESS(db_->RefreshStatistics(st_tx, lb));
      ASSERT_SUCCESS(st_tx.PreCommit());
    }
    TransactionContext r_tx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, r_tx.GetTable(la));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, r_tx.GetTable(lb));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sa,
                          r_tx.GetStats(la));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sb,
                          r_tx.GetStats(lb));
    const Expression eq = MakeEq(la, "k", lb, "k");

    auto run_limit_join = [&](bool use_ce_cache) {
      Memo memo;
      const GroupId gj = memo.Build({la, lb}, {{eq, {la, lb}}});
      const GroupId ga = memo.FindGroup({la});
      const GroupId gb = memo.FindGroup({lb});
      memo.SetTableSchemas({{la, sca}, {lb, scb}});
      const GroupId gl = memo.EnsureDerivedGroup({la, lb}, "lim");
      EXPECT_TRUE(memo.AddExpression(
          gl, LogicalExpression{.operation = LogicalOperator::kLimit,
                                .children = {gj},
                                .limit_count = 10}));
      RuleContext rctx;
      rctx.transaction = &r_tx;
      rctx.tables = {{la, ta}, {lb, tb}};
      rctx.statistics = {{la, sa}, {lb, sb}};
      rctx.effective_dop = 1;
      if (use_ce_cache) {
        auto cache = MakeJoinCeCache();
        EXPECT_TRUE(
            PrimeJoinCeCache(*cache, memo, {la, lb}, {eq}, rctx, false));
        rctx.ce_cache = cache;
      }
      cascades::ImplementationRuleSet wrap;
      std::vector<size_t> left_limits;
      wrap.Add(cascades::ImplementationRule(
          "obs_scan", cascades::Pattern::Op(LogicalOperator::kScan, {}),
          [&](GroupId g, const Memo& m, const cascades::Bindings&,
              const LogicalExpression& e, const std::vector<BestPlan>& ch,
              const PhysicalProperties& p, const RuleContext& c) {
            if (g == ga && p.limit_hint != kMax && p.ordering.empty()) {
              left_limits.push_back(p.limit_hint);
            }
            return FindRule("scan").Apply(m, g, e, ch, p, c);
          }));
      wrap.Add(FindRule("hash_join"));
      wrap.Add(FindRule("limit"));
      (void)gb;
      rctx.implementation_rules = &wrap;
      const cascades::RuleSet empty_rules;
      cascades::SearchEngine eng(memo, empty_rules);
      (void)eng.Optimize(gl, PhysicalProperties{}, wrap, rctx);
      return left_limits;
    };
    const auto with_cache = run_limit_join(true);
    const auto without_cache = run_limit_join(false);
    ASSERT_FALSE(with_cache.empty());
    ASSERT_FALSE(without_cache.empty());
    // 10/1000 = 0.01 selectivity => much larger attenuated hint than 0.25.
    EXPECT_GT(with_cache.front(), without_cache.front());
    ASSERT_SUCCESS(r_tx.Abort());
  }

  // 4. B&B under LIMIT: parity with B&B disabled and non-zero pruning on a
  //    blocking keyless Aggregation group competing with a cheap precomputed
  //    derived plan under LIMIT.
  {
    TransactionContext bnb_tx = db_->BeginContext();
    const std::string t2 = "w610_bb_" + sfx;
    const Schema sc2(
        t2, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(bnb_tx, sc2).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, bnb_tx.GetTable(t2));
    auto s2 = std::make_shared<TableStatistics>(sc2);
    s2->Assign(50000, {ColumnStats::FromRawParts(ValueType::kInt64, 50000, 0,
                                                 50000, {}, {}, {}, {}, 0.0),
                       ColumnStats::FromRawParts(ValueType::kInt64, 50000, 0,
                                                 50000, {}, {}, {}, {}, 0.0)});
    const Schema mv_sc("mv_" + sfx, {Column("c1", ValueType::kInt64),
                                     Column("c2", ValueType::kInt64)});
    auto mv_plan = std::make_shared<ValuesPlan>(
        mv_sc,
        std::vector<Row>{Row({Value(int64_t{50000}), Value(int64_t{50000})})});
    PlanExplainInfo mv_info;
    mv_info.cumulative_cost = 1.0;
    mv_plan->SetExplainInfo(mv_info);

    auto run_bnb = [&](bool enable_bnb) -> std::pair<double, size_t> {
      Memo memo;
      const GroupId g2 = memo.Build({t2});
      const GroupId gagg = memo.EnsureDerivedGroup({t2}, "kagg");
      EXPECT_TRUE(memo.AddExpression(
          gagg, LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                  .derived_plan = mv_plan}));
      EXPECT_TRUE(memo.AddExpression(
          gagg,
          LogicalExpression{
              .operation = LogicalOperator::kAggregation,
              .children = {g2},
              .target_list = {
                  NamedExpression(
                      "c1", AggregateExpressionExp(
                                AggregationType::kCount,
                                ColumnValueExp(ColumnName(t2, "v")), false)),
                  NamedExpression("c2", AggregateExpressionExp(
                                            AggregationType::kCount,
                                            ColumnValueExp(ColumnName(t2, "k")),
                                            false))}}));
      const GroupId gl = memo.EnsureDerivedGroup({t2}, "lim");
      EXPECT_TRUE(memo.AddExpression(
          gl, LogicalExpression{.operation = LogicalOperator::kLimit,
                                .children = {gagg},
                                .limit_count = 5}));
      RuleContext rctx;
      rctx.transaction = &bnb_tx;
      rctx.tables = {{t2, tbl2}};
      rctx.statistics = {{t2, s2}};
      rctx.effective_dop = 1;
      auto rules = DefaultImplementationRules();
      rctx.implementation_rules = &rules;
      const cascades::RuleSet empty_rules;
      cascades::SearchEngine eng(memo, empty_rules);
      eng.SetBranchAndBoundForTest(enable_bnb);
      const auto best = eng.Optimize(gl, PhysicalProperties{}, rules, rctx);
      EXPECT_TRUE(best.has_value());
      return {best ? best->cost : -1.0, eng.PrunedBranchesForTest()};
    };
    const auto [cost_on, pruned_on] = run_bnb(true);
    const auto [cost_off, pruned_off] = run_bnb(false);
    EXPECT_DOUBLE_EQ(cost_on, cost_off);
    EXPECT_EQ(pruned_off, 0U);
    EXPECT_GT(pruned_on, 0U);
    ASSERT_SUCCESS(bnb_tx.Abort());
  }

  // 5. Uncertainty extensions: IndexScan staleness/unmeasured, MergeJoin and
  //    HashAggregate spill-cliff penalties on multi-table unprimed/LpBound.
  {
    tx = db_->BeginContext();
    const std::string tname = "w610_us_" + sfx;
    const Schema sc(tname, {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
    ASSERT_SUCCESS(
        db_->CreateIndex(tx, tname, IndexSchema("idx_uk_" + sfx, {0})));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable(tname));
    auto mk = [&](bool measured, uint64_t mods) {
      auto ts = std::make_shared<TableStatistics>(sc);
      ts->Assign(10000,
                 {ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 1000,
                                            {}, {}, {}, {}, 0.0, 0.0, 10.0, 8.0,
                                            0, measured, measured),
                  ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10000,
                                            {}, {}, {}, {}, 0.0, 0.0, 1.0, 8.0,
                                            0, measured, measured)},
                 1, measured);
      ts->SetModificationCount(mods);
      return ts;
    };
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName(tname, "k")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{3})));
    auto idx_cost = [&](const std::shared_ptr<TableStatistics>& st) {
      Memo memo;
      const GroupId g = memo.Build({tname}, {{pred, {tname}}});
      RuleContext rctx;
      rctx.tables = {{tname, tbl}};
      rctx.statistics = {{tname, st}};
      rctx.effective_dop = 1;
      PhysicalProperties req;
      req.require_row_position = true;
      for (const auto& alt : FindRule("scan").Apply(
               memo, g, memo.Get(g).expressions[0], {}, req, rctx)) {
        if (alt.plan->NodeKind() == PlanKind::kIndexScan) {
          return alt.local_cost;
        }
      }
      ADD_FAILURE() << "missing index scan";
      return -1.0;
    };
    const double fresh = idx_cost(mk(true, 0));
    const double stale = idx_cost(mk(true, 50000));
    const double unmeas = idx_cost(mk(false, 0));
    EXPECT_GT(stale, fresh);
    EXPECT_GT(unmeas, fresh);

    // HashAggregate spill-cliff penalty on a multi-table input without LpBound.
    const std::string t2 = "w610_ua_" + sfx;
    const Schema sc2(t2, {Column("k", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(tx, sc2).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, tx.GetTable(t2));
    auto s_fresh = std::make_shared<TableStatistics>(sc);
    s_fresh->Assign(900,
                    {ColumnStats::FromRawParts(ValueType::kInt64, 900, 0, 900,
                                               {}, {}, {}, {}, 0.0),
                     ColumnStats::FromRawParts(ValueType::kInt64, 900, 0, 900,
                                               {}, {}, {}, {}, 0.0)},
                    1, true);
    auto s2 = std::make_shared<TableStatistics>(sc2);
    s2->Assign(900, {ColumnStats::FromRawParts(ValueType::kInt64, 900, 0, 900,
                                               {}, {}, {}, {}, 0.0)});
    auto pj = std::make_shared<ProductPlan>(
        std::make_shared<FullScanPlan>(*tbl, *s_fresh),
        std::vector<ColumnName>{ColumnName(tname, "k")},
        std::make_shared<FullScanPlan>(*tbl2, *s2),
        std::vector<ColumnName>{ColumnName(t2, "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 900);
    Memo memo;
    const GroupId gj = memo.Build({tname, t2});
    const GroupId ga = memo.EnsureDerivedGroup({tname, t2}, "agg");
    LogicalExpression ale{
        .operation = LogicalOperator::kAggregation,
        .children = {gj},
        .target_list = {
            NamedExpression("k", ColumnValueExp(ColumnName(tname, "k"))),
            NamedExpression(
                "c", AggregateExpressionExp(
                         AggregationType::kCount,
                         ColumnValueExp(ColumnName(tname, "v")), false))},
        .grouping_sets = {ColumnValueExp(ColumnName(tname, "k"))}};
    RuleContext rctx;
    rctx.statistics = {{tname, s_fresh}, {t2, s2}};
    rctx.effective_dop = 1;
    // Budget fits ~1000 groups (64 KiB / 64 B), so 900 fits in memory while
    // 900 * 2^(2 * 0.2) ~= 1188 crosses the spill cliff.
    rctx.operator_memory_budget_bytes = size_t{64} << 10;
    const auto a_unc =
        FindRule("aggregation")
            .Apply(memo, ga, ale,
                   {BestPlan{.plan = pj, .estimated_rows = 900.0, .group = gj}},
                   {}, rctx);
    RuleContext exact_ctx = rctx;
    exact_ctx.cardinality_override = 900.0;
    const auto a_exact =
        FindRule("aggregation")
            .Apply(memo, ga, ale,
                   {BestPlan{.plan = pj, .estimated_rows = 900.0, .group = gj}},
                   {}, exact_ctx);
    ASSERT_FALSE(a_unc.empty());
    ASSERT_FALSE(a_exact.empty());
    EXPECT_GT(a_unc[0].local_cost, a_exact[0].local_cost);

    // MergeJoin spill-cliff penalty on unsorted multi-table input.
    const std::string t3 = "w610_um_" + sfx;
    const Schema sc3(t3, {Column("k", ValueType::kInt64)});
    ASSERT_SUCCESS(db_->CreateTable(tx, sc3).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl3, tx.GetTable(t3));
    Memo memo_mj;
    const GroupId gm = memo_mj.Build({tname, t2, t3});
    const GroupId gj_mj = memo_mj.EnsureGroup({tname, t2});
    const GroupId g3 = memo_mj.FindGroup({t3});
    LogicalExpression mle{.operation = LogicalOperator::kJoin,
                          .children = {gj_mj, g3},
                          .predicate = MakeEq(tname, "k", t3, "k")};
    auto p3 = std::make_shared<FullScanPlan>(*tbl3, *s2);
    const std::vector<BestPlan> mch{
        BestPlan{
            .plan = pj, .cost = 100.0, .estimated_rows = 900.0, .group = gj_mj},
        BestPlan{
            .plan = p3, .cost = 100.0, .estimated_rows = 100.0, .group = g3}};
    const auto m_unc =
        FindRule("merge_join").Apply(memo_mj, gm, mle, mch, {}, rctx);
    const auto m_exact =
        FindRule("merge_join").Apply(memo_mj, gm, mle, mch, {}, exact_ctx);
    ASSERT_FALSE(m_unc.empty());
    ASSERT_FALSE(m_exact.empty());
    EXPECT_GT(m_unc[0].local_cost, m_exact[0].local_cost);
  }

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       W69JoinedStatsPropagatesFunctionalDepsRespectingOuterNullSides) {
  const Schema lsc(
      "l", {Column("pk", ValueType::kInt64, Constraint(Constraint::kNotNull)),
            Column("nk", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("pk", ValueType::kInt64, Constraint(Constraint::kNotNull)),
            Column("nk", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto make_fd = [](std::vector<size_t> det, size_t dep, bool exact = true,
                    double deg = 1.0) {
    stats::FunctionalDependencyStat fd;
    fd.determinant_cols = std::move(det);
    fd.dependent_col = dep;
    fd.exact_full_scan = exact;
    fd.degree = deg;
    fd.support_rows = 100;
    return fd;
  };
  auto make_side = [&](const Schema& sc) {
    TableStatistics ts(sc);
    auto fds = std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
        std::vector<stats::FunctionalDependencyStat>{
            make_fd({0}, 2, /*exact=*/true, 1.0),
            make_fd({1}, 2, /*exact=*/true, 1.0),
            make_fd({0}, 1, /*exact=*/false, 0.9),
        });
    ts.Assign(
        100,
        {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {}, {},
                                   {}, 0.0, 0.0, 1.0, 8.0, 0, true, true),
         ColumnStats::FromRawParts(ValueType::kInt64, 90, 10, 90, {}, {}, {},
                                   {}, 0.0, 0.0, 1.0, 8.0, 0, true, true),
         ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 50, {}, {}, {},
                                   {}, 0.0, 0.0, 2.0, 8.0, 0, true, true)},
        1, true, nullptr, std::move(fds));
    return ts;
  };
  const TableStatistics ls = make_side(lsc);
  const TableStatistics rs = make_side(rsc);
  auto has_fd = [](const TableStatistics& ts, std::vector<size_t> det,
                   size_t dep) {
    const auto* fds = ts.FunctionalDeps();
    if (fds == nullptr) {
      return false;
    }
    return std::ranges::any_of(*fds, [&](const auto& fd) {
      return fd.determinant_cols == det && fd.dependent_col == dep;
    });
  };
  const std::vector<ColumnName> lk{ColumnName("l", "pk")};
  const std::vector<ColumnName> rk{ColumnName("r", "pk")};

  // Inner join preserves all FDs on both sides (right remapped by +3) plus the
  // exact bidirectional equi-join key FDs (0 <-> 3).
  const TableStatistics inner =
      plan_detail::JoinedStats(ls, lsc, rs, rsc, JoinKind::kInner, 100, lk, rk);
  ASSERT_NE(inner.FunctionalDeps(), nullptr);
  EXPECT_EQ(inner.FunctionalDeps()->size(), 8U);
  EXPECT_TRUE(has_fd(inner, {0}, 2));
  EXPECT_TRUE(has_fd(inner, {1}, 2));
  EXPECT_TRUE(has_fd(inner, {3}, 5));
  EXPECT_TRUE(has_fd(inner, {4}, 5));
  EXPECT_TRUE(has_fd(inner, {0}, 3));
  EXPECT_TRUE(has_fd(inner, {3}, 0));

  // Left outer and Single preserve all left FDs; on right (null-supplying),
  // keep exact NOT NULL determinant (3 -> 5), drop nullable (4 -> 5) and
  // approximate (3 -> 4).
  for (const JoinKind jk : {JoinKind::kLeftOuter, JoinKind::kSingle}) {
    const TableStatistics lo =
        plan_detail::JoinedStats(ls, lsc, rs, rsc, jk, 100, lk, rk);
    ASSERT_NE(lo.FunctionalDeps(), nullptr);
    EXPECT_EQ(lo.FunctionalDeps()->size(), 4U);
    EXPECT_TRUE(has_fd(lo, {0}, 2));
    EXPECT_TRUE(has_fd(lo, {1}, 2));
    EXPECT_TRUE(has_fd(lo, {0}, 1));
    EXPECT_TRUE(has_fd(lo, {3}, 5));
    EXPECT_FALSE(has_fd(lo, {4}, 5));
    EXPECT_FALSE(has_fd(lo, {3}, 4));
  }

  // Right outer is symmetric: left is null-supplying, right is preserved.
  const TableStatistics ro = plan_detail::JoinedStats(
      ls, lsc, rs, rsc, JoinKind::kRightOuter, 100, lk, rk);
  ASSERT_NE(ro.FunctionalDeps(), nullptr);
  EXPECT_EQ(ro.FunctionalDeps()->size(), 4U);
  EXPECT_TRUE(has_fd(ro, {0}, 2));
  EXPECT_FALSE(has_fd(ro, {1}, 2));
  EXPECT_FALSE(has_fd(ro, {0}, 1));
  EXPECT_TRUE(has_fd(ro, {3}, 5));
  EXPECT_TRUE(has_fd(ro, {4}, 5));
  EXPECT_TRUE(has_fd(ro, {3}, 4));

  // Full outer keeps only exact NOT NULL determinant FDs from both sides.
  const TableStatistics fo = plan_detail::JoinedStats(
      ls, lsc, rs, rsc, JoinKind::kFullOuter, 100, lk, rk);
  ASSERT_NE(fo.FunctionalDeps(), nullptr);
  EXPECT_EQ(fo.FunctionalDeps()->size(), 2U);
  EXPECT_TRUE(has_fd(fo, {0}, 2));
  EXPECT_TRUE(has_fd(fo, {3}, 5));

  // Semi, Anti, and Mark omit right-side columns/FDs and preserve left FDs.
  for (const JoinKind jk :
       {JoinKind::kSemi, JoinKind::kAnti, JoinKind::kMark}) {
    const TableStatistics st =
        plan_detail::JoinedStats(ls, lsc, rs, rsc, jk, 100, lk, rk);
    ASSERT_NE(st.FunctionalDeps(), nullptr);
    EXPECT_EQ(st.FunctionalDeps()->size(), 3U);
    EXPECT_TRUE(has_fd(st, {0}, 2));
    EXPECT_FALSE(has_fd(st, {3}, 5));
  }
}

TEST_F(ImplementationRulesTest,
       SamePhysicalJoinTypeRejectsMismatchedAndCollatedComposites) {
  auto make_struct = [](std::vector<Column> fields) {
    Column c("s", ValueType::kStruct);
    EXPECT_EQ(c.SetNestedColumns(std::move(fields)), Status::kSuccess);
    return c;
  };
  auto make_array = [](Column elem) {
    Column c("s", ValueType::kArray);
    EXPECT_EQ(c.SetNestedColumns({std::move(elem)}), Status::kSuccess);
    return c;
  };
  auto make_int = [](std::string name, uint8_t bits = 64) {
    Column c(std::move(name), ValueType::kInt64);
    c.SetIntegerBits(bits);
    return c;
  };
  auto make_ci_str = [](std::string name) {
    Column c(std::move(name), ValueType::kVarChar);
    c.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    return c;
  };

  auto check_pair = [&](const Column& lc, const Column& rc,
                        bool expect_hash_key, bool expect_merge_key,
                        const char* label) {
    const Schema lsc("l", {lc});
    const Schema rsc("r", {rc});
    Plan lp = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
    Plan rp = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
    Memo memo;
    const Expression pred = MakeEq("l", "s", "r", "s");
    const GroupId root = memo.Build({"l", "r"}, {{pred, {"l", "r"}}});
    const GroupId gl = memo.FindGroup({"l"});
    const GroupId gr = memo.FindGroup({"r"});
    LogicalExpression le{.operation = LogicalOperator::kJoin,
                         .children = {gl, gr},
                         .predicate = pred};
    const std::vector<BestPlan> ch{
        BestPlan{.plan = lp, .cost = 10.0, .estimated_rows = 10.0, .group = gl},
        BestPlan{
            .plan = rp, .cost = 10.0, .estimated_rows = 10.0, .group = gr}};
    RuleContext rctx;
    rctx.effective_dop = 1;

    bool has_hash_equi = false;
    for (const auto& alt :
         FindRule("hash_join").Apply(memo, root, le, ch, {}, rctx)) {
      const PlanBase* p = alt.plan.get();
      if (p != nullptr && p->NodeKind() == PlanKind::kSelection) {
        p = static_cast<const SelectionPlan*>(p)->Src().get();
      }
      if (p != nullptr && p->NodeKind() == PlanKind::kProduct &&
          !static_cast<const ProductPlan*>(p)->LeftKeys().empty()) {
        has_hash_equi = true;
      }
    }
    const auto merge_alts =
        FindRule("merge_join").Apply(memo, root, le, ch, {}, rctx);
    EXPECT_EQ(has_hash_equi, expect_hash_key) << label;
    EXPECT_EQ(!merge_alts.empty(), expect_merge_key) << label;
  };

  check_pair(make_struct({make_int("x")}), make_struct({make_int("x")}), true,
             true, "matching STRUCT<INT64>");
  check_pair(make_struct({make_int("x")}),
             make_struct({Column("x", ValueType::kDouble)}), false, false,
             "STRUCT<INT64> vs STRUCT<DOUBLE>");
  check_pair(make_struct({make_int("x")}),
             make_struct({make_int("x"), make_int("y")}), false, false,
             "STRUCT arity mismatch");
  check_pair(make_array(make_int("", 32)), make_array(make_int("", 64)), false,
             false, "ARRAY<INT32> vs ARRAY<INT64>");
  check_pair(make_struct({make_ci_str("c")}), make_struct({make_ci_str("c")}),
             false, false, "nested und:ci STRUCT");
  check_pair(Column("s", ValueType::kStruct), Column("s", ValueType::kStruct),
             false, false, "untyped STRUCT without nested metadata");
  check_pair(Column("s", ValueType::kVarChar), make_ci_str("s"), true, false,
             "top-level VARCHAR vs und:ci VARCHAR");

  const std::string sfx = RandomString(8);
  auto exec = [&](const std::string& sql) -> std::vector<Row> {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    auto r = engine.Execute(ctx, sql);
    EXPECT_TRUE(r.HasValue()) << sql << " -> " << r.GetStatus().GetMessage();
    std::vector<Row> rows;
    if (!r.HasValue()) {
      (void)ctx.Abort();
      return rows;
    }
    r.Value().ForEach([&](const Row& row) { rows.push_back(row); });
    EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    EXPECT_EQ(ctx.PreCommit(), Status::kSuccess) << sql;
    return rows;
  };
  const std::string t1 = "cp06_i_" + sfx;
  const std::string t2 = "cp06_d_" + sfx;
  exec("CREATE TABLE " + t1 + " (id INT64 PRIMARY KEY, s STRUCT<x INT64>);");
  exec("CREATE TABLE " + t2 + " (id INT64 PRIMARY KEY, s STRUCT<x DOUBLE>);");
  exec("INSERT INTO " + t1 +
       " VALUES (1, STRUCT(1 AS x)), (2, STRUCT(CAST(NULL AS INT64) AS x));");
  exec("INSERT INTO " + t2 +
       " VALUES (1, STRUCT(1.0 AS x)), (2, STRUCT(CAST(NULL AS DOUBLE) AS x)),"
       " (3, STRUCT(CAST('NaN' AS DOUBLE) AS x));");

  const auto rows_id = exec("SELECT a.id, b.id FROM " + t1 + " a JOIN " + t2 +
                            " b ON a.s = b.s ORDER BY a.id, b.id;");
  ASSERT_EQ(rows_id.size(), 1U);
  EXPECT_EQ(rows_id[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows_id[0][1], Value(int64_t{1}));

  const auto rows_nan = exec("SELECT a.id, b.id FROM " + t2 + " a JOIN " + t2 +
                             " b ON a.s = b.s ORDER BY a.id, b.id;");
  ASSERT_EQ(rows_nan.size(), 1U);
  EXPECT_EQ(rows_nan[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows_nan[0][1], Value(int64_t{1}));

  const auto rows_ci = exec(
      "SELECT a.id, b.id FROM ("
      "  SELECT 1 AS id, STRUCT(COLLATE('a', 'und:ci') AS c) AS s"
      "  UNION ALL"
      "  SELECT 2 AS id, STRUCT(COLLATE('A', 'und:ci') AS c) AS s"
      ") a JOIN ("
      "  SELECT 1 AS id, STRUCT(COLLATE('a', 'und:ci') AS c) AS s"
      "  UNION ALL"
      "  SELECT 2 AS id, STRUCT(COLLATE('A', 'und:ci') AS c) AS s"
      ") b ON a.s = b.s ORDER BY a.id, b.id;");
  EXPECT_EQ(rows_ci.size(), 4U);
}

TEST_F(ImplementationRulesTest, OrderDfsaRejectsShadowedColumnInsideJoinChild) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  const std::string tl_name = "cp12_l_" + sfx;
  const std::string tr_name = "cp12_r_" + sfx;
  const Schema lsc(
      tl_name, {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
                Column("b", ValueType::kInt64)});
  const Schema rsc(tr_name, {Column("id", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(tx, lsc).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, rsc).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, tx.GetTable(tl_name));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, tx.GetTable(tr_name));

  const Expression eq_a = BinaryExpressionExp(
      ColumnValueExp(ColumnName(tl_name, "a")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{5})));
  const Expression eq_id = MakeEq(tl_name, "id", tr_name, "id");
  Memo memo;
  memo.SetTableSchemas({{tl_name, lsc}, {tr_name, rsc}});
  const GroupId gj = memo.Build(
      {tl_name, tr_name}, {{eq_a, {tl_name}}, {eq_id, {tl_name, tr_name}}});
  memo.EnsureLogicalProperties(gj);
  const GroupId gs = memo.EnsureDerivedGroup({tl_name, tr_name}, "sort");

  TableStatistics lst(lsc);
  lst.Assign(100, {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {},
                                             {}, {}, {}, 0.0),
                   ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {},
                                             {}, {}, {}, 0.0),
                   ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {},
                                             {}, {}, {}, 0.0)});
  TableStatistics rst(rsc);
  rst.Assign(100, {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {},
                                             {}, {}, {}, 0.0)});
  const Plan lscan = std::make_shared<FullScanPlan>(*tl, lst);
  const Plan rscan = std::make_shared<FullScanPlan>(*tr, rst);

  // Left child shadows `a` with `b AS a`, while memo knows base `l.a = 5`.
  const Plan shadowed_left = std::make_shared<ProjectionPlan>(
      lscan,
      std::vector<NamedExpression>{
          NamedExpression("id", ColumnValueExp(ColumnName(tl_name, "id"))),
          NamedExpression("a", ColumnValueExp(ColumnName(tl_name, "b")))});
  const Plan shadowed_join = std::make_shared<ProductPlan>(
      shadowed_left, std::vector<ColumnName>{ColumnName(tl_name, "id")}, rscan,
      std::vector<ColumnName>{ColumnName(tr_name, "id")},
      HashJoinMode::kInMemory, JoinKind::kInner, 100);
  // Plain join preserves `l.a` identity, so `ORDER BY l.a` is elided via DFSA.
  const Plan plain_join = std::make_shared<ProductPlan>(
      lscan, std::vector<ColumnName>{ColumnName(tl_name, "id")}, rscan,
      std::vector<ColumnName>{ColumnName(tr_name, "id")},
      HashJoinMode::kInMemory, JoinKind::kInner, 100);

  LogicalExpression sort_le{.operation = LogicalOperator::kSort,
                            .children = {gj},
                            .target_list = {NamedExpression(
                                "a", ColumnValueExp(ColumnName("", "a")))},
                            .sort_ascending = {true}};
  RuleContext rctx;
  rctx.effective_dop = 1;
  const auto shadowed_alts = FindRule("sort").Apply(
      memo, gs, sort_le,
      {BestPlan{.plan = shadowed_join, .estimated_rows = 100.0, .group = gj}},
      PhysicalProperties{}, rctx);
  ASSERT_EQ(shadowed_alts.size(), 1U);
  EXPECT_EQ(shadowed_alts[0].plan->NodeKind(), PlanKind::kSort);
  EXPECT_GT(shadowed_alts[0].local_cost, 0.0);

  LogicalExpression sort_plain_le{
      .operation = LogicalOperator::kSort,
      .children = {gj},
      .target_list = {
          NamedExpression("a", ColumnValueExp(ColumnName(tl_name, "a")))},
      .sort_ascending = {true}};
  const auto plain_alts = FindRule("sort").Apply(
      memo, gs, sort_plain_le,
      {BestPlan{.plan = plain_join, .estimated_rows = 100.0, .group = gj}},
      PhysicalProperties{}, rctx);
  ASSERT_EQ(plain_alts.size(), 1U);
  EXPECT_DOUBLE_EQ(plain_alts[0].local_cost, 0.0);

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       VectorSearchExactMatchesDefaultAscAndNullsLastOrdering) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  const std::string tname = "cp17_vec_" + sfx;
  Column emb_col("emb", ValueType::kBytes);
  emb_col.SetVectorDimension(3);
  const Schema sc(tname, {Column("id", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey)),
                          emb_col});
  ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable(tname));

  auto st = std::make_shared<TableStatistics>(sc);
  st->Assign(10,
             {ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {}, {},
                                        {}, {}, 0.0),
              ColumnStats::FromRawParts(ValueType::kBytes, 10, 0, 10, {}, {},
                                        {}, {}, 0.0)},
             1, true);
  Memo memo;
  const GroupId gv = memo.Build({tname});
  auto spec = std::make_shared<cascades::VectorSearchLogicalSpec>();
  spec->index_name = "idx_vec";
  spec->vector_column = "emb";
  spec->vector_col_idx = 1;
  std::string q_payload;
  ASSERT_SUCCESS(
      EncodeVectorPayload(std::vector<float>{1.0F, 0.0F, 0.0F}, &q_payload));
  spec->query_vector = Value::VectorFromPayload(q_payload);
  spec->top_k = 5;
  spec->ef_search = 16;
  LogicalExpression le{.operation = LogicalOperator::kVectorSearch,
                       .table = tname,
                       .vector_search = spec};
  RuleContext rctx;
  rctx.tables = {{tname, tbl}};
  rctx.statistics = {{tname, st}};
  rctx.effective_dop = 1;

  auto find_exact = [&](const PhysicalProperties& req) -> Plan {
    for (const auto& alt :
         FindRule("vector_search").Apply(memo, gv, le, {}, req, rctx)) {
      if (alt.plan &&
          alt.plan->ToString().find("VectorSearchExact") != std::string::npos) {
        return alt.plan;
      }
      const PlanBase* p = alt.plan.get();
      if (p != nullptr && p->NodeKind() == PlanKind::kRelationRename) {
        const Plan& inner =
            static_cast<const RelationRenamePlan*>(p)->GetSource();
        if (inner &&
            inner->ToString().find("VectorSearchExact") != std::string::npos) {
          return alt.plan;
        }
      }
    }
    return nullptr;
  };

  const Plan exact_default = find_exact(PhysicalProperties{});
  ASSERT_NE(exact_default, nullptr);
  EXPECT_TRUE(
      exact_default->IsOrderedBy({ColumnValueExp("distance")}, {true}, {true}));

  const GroupId gs = memo.EnsureDerivedGroup({tname}, "sort");
  LogicalExpression sort_asc{
      .operation = LogicalOperator::kSort,
      .children = {gv},
      .target_list = {NamedExpression("distance", ColumnValueExp("distance"))},
      .sort_ascending = {true},
      .sort_nulls_first = {true}};
  const auto sort_alts = FindRule("sort").Apply(
      memo, gs, sort_asc,
      {BestPlan{.plan = exact_default, .estimated_rows = 5.0, .group = gv}},
      PhysicalProperties{}, rctx);
  ASSERT_EQ(sort_alts.size(), 1U);
  EXPECT_DOUBLE_EQ(sort_alts[0].local_cost, 0.0);

  PhysicalProperties req_nl;
  req_nl.ordering = {ColumnName("", "distance")};
  req_nl.sort_ascending = {true};
  req_nl.sort_nulls_first = {false};
  const Plan exact_nl = find_exact(req_nl);
  ASSERT_NE(exact_nl, nullptr);
  EXPECT_TRUE(
      exact_nl->IsOrderedBy({ColumnValueExp("distance")}, {true}, {false}));

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest, ImplWindowForwardsRankingLimitSlot) {
  const Schema sc(
      "wt", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  auto mk_wf = [](std::string fn) {
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = std::move(fn);
    wf->partition_by = {ColumnValueExp(ColumnName("wt", "k"))};
    wf->order_by = {
        WindowOrderTerm{.expression = ColumnValueExp(ColumnName("wt", "v")),
                        .ascending = true}};
    return Expression(wf);
  };
  Memo memo;
  const GroupId g = memo.Build({"wt"});
  const GroupId gw = memo.EnsureDerivedGroup({"wt"}, "win");
  LogicalExpression le{
      .operation = LogicalOperator::kWindow,
      .children = {g},
      .target_list = {NamedExpression("rn", mk_wf("ROW_NUMBER")),
                      NamedExpression("rk", mk_wf("RANK"))},
      .ranking_limit = size_t{5},
      .ranking_limit_slot = size_t{1}};
  const auto alts = FindRule("window").Apply(
      memo, gw, le,
      {BestPlan{.plan = leaf, .estimated_rows = 50.0, .group = g}},
      PhysicalProperties{}, RuleContext::Empty());
  ASSERT_EQ(alts.size(), 1U);
  ASSERT_EQ(alts[0].plan->NodeKind(), PlanKind::kWindow);
  const auto& wp = static_cast<const WindowPlan&>(*alts[0].plan);
  EXPECT_EQ(wp.RankingLimit(), std::optional<size_t>{5});
  EXPECT_EQ(wp.RankingLimitSlot(), std::optional<size_t>{1});
}

TEST_F(ImplementationRulesTest,
       FreeJoinSpillCliffUsesAtomLeavesNotIntermediate) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  const std::string rn = "cp12_r_" + sfx;
  const std::string sn = "cp12_s_" + sfx;
  const std::string tn = "cp12_t_" + sfx;
  const Schema scr(
      rn, {Column("a", ValueType::kInt64), Column("c", ValueType::kInt64)});
  const Schema scs(
      sn, {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema sct(
      tn, {Column("b", ValueType::kInt64), Column("c", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(tx, scr).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, scs).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, sct).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, tx.GetTable(rn));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ts, tx.GetTable(sn));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tt, tx.GetTable(tn));

  auto mk_st = [](const Schema& sc, size_t rows, bool measured) {
    auto st = std::make_shared<TableStatistics>(sc);
    st->Assign(rows,
               {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, rows, {},
                                          {}, {}, {}, 0.0, 0.0, 1.0, 8.0, 0,
                                          measured, measured),
                ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, rows, {},
                                          {}, {}, {}, 0.0, 0.0, 1.0, 8.0, 0,
                                          measured, measured)},
               1, measured);
    return st;
  };
  const auto str_fresh = mk_st(scr, 100, true);
  const auto sts_fresh = mk_st(scs, 100, true);
  const auto stt_fresh = mk_st(sct, 100, true);

  const Expression eq_rs = MakeEq(rn, "a", sn, "a");
  const Expression eq_st = MakeEq(sn, "b", tn, "b");
  const Expression eq_rt = MakeEq(rn, "c", tn, "c");
  const Expression root_pred =
      BinaryExpressionExp(eq_st, BinaryOperation::kAnd, eq_rt);

  auto eval_fj = [&](const std::shared_ptr<TableStatistics>& sr, bool filter_r,
                     size_t budget, bool exact_override) {
    Plan pr = std::make_shared<FullScanPlan>(*tr, *sr);
    if (filter_r) {
      TableStatistics sel_st = *sr;
      pr = std::make_shared<SelectionPlan>(
          std::move(pr),
          BinaryExpressionExp(ColumnValueExp(ColumnName(rn, "a")),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{0}))),
          std::move(sel_st), SelectionPlan::PrecomputedStatsTag{});
    }
    Plan ps = std::make_shared<FullScanPlan>(*ts, *sts_fresh);
    Plan pt = std::make_shared<FullScanPlan>(*tt, *stt_fresh);
    auto rs_join = std::make_shared<ProductPlan>(
        pr, std::vector<ColumnName>{ColumnName(rn, "a")}, ps,
        std::vector<ColumnName>{ColumnName(sn, "a")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 100);
    Memo memo;
    const GroupId root =
        memo.Build({rn, sn, tn},
                   {{eq_rs, {rn, sn}}, {eq_st, {sn, tn}}, {eq_rt, {rn, tn}}});
    const GroupId grs = memo.EnsureGroup({rn, sn});
    const GroupId gt = memo.FindGroup({tn});
    if (filter_r) {
      memo.MergeScanFilter(
          memo.FindGroup({rn}),
          BinaryExpressionExp(ColumnValueExp(ColumnName(rn, "a")),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{0}))));
    }

    // Prime an LpBound snapshot where binary intermediate (r ⋈ s) is huge
    // (100 * 100000 = 1e7) while the triangle (r ⋈ s ⋈ t) is small (100).
    LpBoundSnapshot snap;
    auto mk_rel = [&](size_t bit, double rows, double linf0, double linf1) {
      LpBoundRelSnap rel;
      rel.rel_bit = bit;
      rel.base_rows = rows;
      rel.valid = true;
      rel.cols.push_back(
          {.slot = 0, .l1 = rows, .linf = linf0, .linf_exact_upper = true});
      rel.cols.push_back(
          {.slot = 1, .l1 = rows, .linf = linf1, .linf_exact_upper = true});
      snap.rels.push_back(std::move(rel));
    };
    mk_rel(0, static_cast<double>(sr->Rows()), 100000.0, 1.0);
    mk_rel(1, 100.0, 100000.0, 1.0);
    mk_rel(2, 100.0, 1.0, 1.0);
    snap.eqs.push_back({.r1 = 0, .c1 = 0, .r2 = 1, .c2 = 0});
    snap.eqs.push_back({.r1 = 1, .c1 = 1, .r2 = 2, .c2 = 0});
    snap.eqs.push_back({.r1 = 0, .c1 = 1, .r2 = 2, .c2 = 1});
    auto cache = std::make_shared<JoinCeCache>();
    cache->primed = true;
    cache->lp_snap = std::make_shared<LpBoundSnapshot>(std::move(snap));

    RuleContext rctx;
    rctx.tables = {{rn, tr}, {sn, ts}, {tn, tt}};
    rctx.statistics = {{rn, sr}, {sn, sts_fresh}, {tn, stt_fresh}};
    rctx.ce_cache = cache;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = budget;
    if (exact_override) {
      rctx.cardinality_override = 100.0;
    }
    LogicalExpression le{.operation = LogicalOperator::kJoin,
                         .children = {grs, gt},
                         .predicate = root_pred};
    const std::vector<BestPlan> ch{
        BestPlan{.plan = rs_join,
                 .cost = 50.0,
                 .estimated_rows = 100.0,
                 .group = grs},
        BestPlan{
            .plan = pt, .cost = 20.0, .estimated_rows = 100.0, .group = gt}};
    const auto alts = FindRule("free_join").Apply(memo, root, le, ch, {}, rctx);
    EXPECT_EQ(alts.size(), 1U);
    if (!alts.empty()) {
      EXPECT_DOUBLE_EQ(alts[0].cost_breakdown.spill_io, 0.0);
    }
    return alts.empty() ? -1.0 : alts[0].local_cost;
  };

  // Fresh 100-row atoms easily fit in 1 MiB despite huge (r ⋈ s) LpBound:
  // no bogus spill-cliff penalty (unc == exact).
  EXPECT_DOUBLE_EQ(eval_fj(str_fresh, false, size_t{1} << 20, false),
                   eval_fj(str_fresh, false, size_t{1} << 20, true));

  // Stale filtered atom (u_r = 0.75 => 2^(1.5) ~= 2.83x) whose nominal
  // resident bytes fit in 150 KB (~120 KB < 150 KB, spill_io == 0) while
  // worst-case leaf bytes exceed 150 KB (1000*2.83*64 + 200*64 ~= 194 KB)
  // triggers the spill-cliff penalty.
  const auto str_stale = mk_st(scr, 1000, true);
  str_stale->SetModificationCount(50000);
  EXPECT_GT(eval_fj(str_stale, true, size_t{150000}, false),
            eval_fj(str_stale, true, size_t{150000}, true));

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       GroupJoinFuseAndSurrogateDimCheckCompactAdmissibleChildType) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  const Schema fact_sc(
      "cp13_f_" + sfx,
      {Column("dim_id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("tag", ValueType::kVarChar), Column("raw", ValueType::kBytes),
       Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDate),
       Column("tm", ValueType::kTime),
       Column("val", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("dbl", ValueType::kDouble)});
  const Schema dim_sc(
      "cp13_d_" + sfx,
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("cat", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(Table, ft, db_->CreateTable(tx, fact_sc));
  ASSIGN_OR_ASSERT_FAIL(Table, dt, db_->CreateTable(tx, dim_sc));
  ASSERT_SUCCESS(tx.PreCommit());

  auto make_stats = [](const Schema& sc, size_t rows, size_t ndv) {
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(sc.GetColumn(i).Type(), rows, 0,
                                               ndv, {}, {}, {}, {}, 0.0));
    }
    ts.Assign(rows, std::move(cols));
    return ts;
  };
  const Plan f_scan = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(ft, make_stats(fact_sc, 100000, 1000)),
      "f", std::string(fact_sc.Name()));
  const Plan d_scan = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(dt, make_stats(dim_sc, 1000, 1000)), "d",
      std::string(dim_sc.Name()));
  const Plan hj_mem = std::make_shared<ProductPlan>(
      f_scan, std::vector<ColumnName>{ColumnName("f", "dim_id")}, d_scan,
      std::vector<ColumnName>{ColumnName("d", "id")}, HashJoinMode::kInMemory,
      JoinKind::kInner, size_t{100000});
  const Plan hj_hyb = std::make_shared<ProductPlan>(
      f_scan, std::vector<ColumnName>{ColumnName("f", "dim_id")}, d_scan,
      std::vector<ColumnName>{ColumnName("d", "id")}, HashJoinMode::kHybrid,
      JoinKind::kInner, size_t{100000});

  auto agg_alt = [&](const Plan& child, const std::string& gcol,
                     AggregationType at, const Expression& arg) {
    Memo memo;
    const GroupId gj = memo.Build({"f", "d"});
    const GroupId ga = memo.EnsureDerivedGroup({"f", "d"}, "agg");
    const Expression gk = ColumnValueExp(ColumnName("d", gcol));
    LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gj},
        .target_list = {
            NamedExpression("g", gk),
            NamedExpression("a", AggregateExpressionExp(at, arg, false))},
        .grouping_sets = {gk}};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts =
        FindRule("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{
                       .plan = child, .estimated_rows = 100000.0, .group = gj}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts[0];
  };
  auto col = [](const std::string& n) {
    return ColumnValueExp(ColumnName("f", n));
  };

  // Inadmissible child types must fail closed for both GroupJoinFuse (`id`)
  // and SurrogateDim (`cat`).
  for (const std::string& gk : {std::string("id"), std::string("cat")}) {
    EXPECT_DOUBLE_EQ(
        agg_alt(hj_mem, gk, AggregationType::kMin, col("tag")).local_cost,
        agg_alt(hj_hyb, gk, AggregationType::kMin, col("tag")).local_cost)
        << "MIN(VARCHAR) " << gk;
    EXPECT_DOUBLE_EQ(
        agg_alt(hj_mem, gk, AggregationType::kMax, col("ts")).local_cost,
        agg_alt(hj_hyb, gk, AggregationType::kMax, col("ts")).local_cost)
        << "MAX(TIMESTAMP) " << gk;
    EXPECT_DOUBLE_EQ(
        agg_alt(hj_mem, gk, AggregationType::kMax, col("raw")).local_cost,
        agg_alt(hj_hyb, gk, AggregationType::kMax, col("raw")).local_cost)
        << "MAX(BYTES) " << gk;
    EXPECT_DOUBLE_EQ(
        agg_alt(hj_mem, gk, AggregationType::kSum, col("dt")).local_cost,
        agg_alt(hj_hyb, gk, AggregationType::kSum, col("dt")).local_cost)
        << "SUM(DATE) " << gk;
    EXPECT_DOUBLE_EQ(
        agg_alt(hj_mem, gk, AggregationType::kMin, col("missing_col"))
            .local_cost,
        agg_alt(hj_hyb, gk, AggregationType::kMin, col("missing_col"))
            .local_cost)
        << "unresolved MIN " << gk;
  }

  // Admissible types retain the compact GroupJoinFuse discount.
  EXPECT_LT(agg_alt(hj_mem, "id", AggregationType::kMin, col("dt")).local_cost,
            agg_alt(hj_hyb, "id", AggregationType::kMin, col("dt")).local_cost);
  EXPECT_LT(agg_alt(hj_mem, "id", AggregationType::kMax, col("tm")).local_cost,
            agg_alt(hj_hyb, "id", AggregationType::kMax, col("tm")).local_cost);
  EXPECT_LT(
      agg_alt(hj_mem, "id", AggregationType::kMax, col("dbl")).local_cost,
      agg_alt(hj_hyb, "id", AggregationType::kMax, col("dbl")).local_cost);
  EXPECT_LT(
      agg_alt(hj_mem, "id", AggregationType::kCount, col("tag")).local_cost,
      agg_alt(hj_hyb, "id", AggregationType::kCount, col("tag")).local_cost);
}

TEST_F(ImplementationRulesTest,
       ScanUncertaintyIsSymmetricAndDepthPenaltyIsBoundedAndAttenuated) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  const std::string tname = "cp14_t_" + sfx;
  const Schema sc(
      tname, {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
              Column("pad", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
  ASSERT_SUCCESS(db_->CreateIndex(tx, tname, IndexSchema("idx_a_" + sfx, {0})));
  ASSERT_SUCCESS(db_->CreateIndex(tx, tname, IndexSchema("idx_b_" + sfx, {1})));
  ASSERT_SUCCESS(
      db_->CreateIndex(tx, tname, IndexSchema("idx_ab_" + sfx, {0, 1})));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable(tname));

  auto mk_st = [&](bool measured, uint64_t mods) {
    auto ts = std::make_shared<TableStatistics>(sc);
    ts->Assign(10000,
               {ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 4, {},
                                          {}, {}, {}, 0.0, 0.0, 2500.0, 8.0, 0,
                                          measured, measured),
                ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 1000, {},
                                          {}, {}, {}, 0.0, 0.0, 10.0, 8.0, 0,
                                          measured, measured),
                ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10000,
                                          {}, {}, {}, {}, 0.0, 0.0, 1.0, 8.0, 0,
                                          measured, measured)},
               1, measured);
    ts->SetModificationCount(mods);
    // Keep net LiveRows() equal to analyzed Rows() so `cardinality_override`
    // compares pure staleness uncertainty without changing live table size.
    ts->SetDeletedModificationCount(mods / 2);
    return ts;
  };
  const auto st_fresh = mk_st(true, 0);
  const auto st_stale = mk_st(true, 50000);

  // BitmapScan AND (`a = 1 AND b = 7`) and IndexSkipScan (`b = 7`) both get
  // the same uncertainty scaling when stats are stale, and drop it under
  // `cardinality_override`.
  auto find_bm_cost = [&](const std::shared_ptr<TableStatistics>& st,
                          std::optional<double> ov) {
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName(tname, "a")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1}))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName(tname, "b")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{7}))));
    Memo memo;
    const GroupId g = memo.Build({tname}, {{pred, {tname}}});
    RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    rctx.effective_dop = 1;
    rctx.cardinality_override = ov;
    for (const auto& alt : FindRule("scan").Apply(
             memo, g, memo.Get(g).expressions[0], {}, {}, rctx)) {
      if (LeafScanKind(alt.plan.get()) == PlanKind::kBitmapScan) {
        return alt.local_cost;
      }
    }
    return -1.0;
  };
  const double bm_fresh = find_bm_cost(st_fresh, std::nullopt);
  const double bm_stale = find_bm_cost(st_stale, std::nullopt);
  ASSERT_GT(bm_fresh, 0.0);
  EXPECT_GT(bm_stale, bm_fresh);
  EXPECT_DOUBLE_EQ(find_bm_cost(st_stale, 10.0), find_bm_cost(st_fresh, 10.0));

  auto find_skip_cost = [&](const std::shared_ptr<TableStatistics>& st,
                            std::optional<double> ov) {
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName(tname, "b")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{7})));
    Memo memo;
    const GroupId g = memo.Build({tname}, {{pred, {tname}}});
    RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    rctx.effective_dop = 1;
    rctx.cardinality_override = ov;
    for (const auto& alt : FindRule("scan").Apply(
             memo, g, memo.Get(g).expressions[0], {}, {}, rctx)) {
      const PlanBase* p = alt.plan.get();
      while (p != nullptr && p->PlanChildren().size() == 1 &&
             p->NodeKind() != PlanKind::kIndexScan) {
        p = p->PlanChildren().front();
      }
      if (p != nullptr && p->NodeKind() == PlanKind::kIndexScan &&
          static_cast<const IndexScanPlan*>(p)->SkipPrefixCols() > 0) {
        return alt.local_cost;
      }
    }
    return -1.0;
  };
  const double skip_fresh = find_skip_cost(st_fresh, std::nullopt);
  const double skip_stale = find_skip_cost(st_stale, std::nullopt);
  ASSERT_GT(skip_fresh, 0.0);
  EXPECT_GT(skip_stale, skip_fresh);
  EXPECT_DOUBLE_EQ(find_skip_cost(st_stale, 10.0),
                   find_skip_cost(st_fresh, 10.0));

  // CE-FB attenuation and bounded depth cap in EstimateSideUncertainty.
  const std::string t2 = "cp14_t2_" + sfx;
  const Schema sc2(t2, {Column("a", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(tx, sc2).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl2, tx.GetTable(t2));
  auto s1 = std::make_shared<TableStatistics>(sc);
  s1->Assign(900,
             {ColumnStats::FromRawParts(ValueType::kInt64, 900, 0, 900, {}, {},
                                        {}, {}, 0.0),
              ColumnStats::FromRawParts(ValueType::kInt64, 900, 0, 900, {}, {},
                                        {}, {}, 0.0),
              ColumnStats::FromRawParts(ValueType::kInt64, 900, 0, 900, {}, {},
                                        {}, {}, 0.0)},
             1, true);
  auto s2 = std::make_shared<TableStatistics>(sc2);
  s2->Assign(900,
             {ColumnStats::FromRawParts(ValueType::kInt64, 900, 0, 900, {}, {},
                                        {}, {}, 0.0)},
             1, true);
  const Expression eq = MakeEq(tname, "a", t2, "a");
  auto pj = std::make_shared<ProductPlan>(
      std::make_shared<FullScanPlan>(*tbl, *s1),
      std::vector<ColumnName>{ColumnName(tname, "a")},
      std::make_shared<FullScanPlan>(*tbl2, *s2),
      std::vector<ColumnName>{ColumnName(t2, "a")}, HashJoinMode::kInMemory,
      JoinKind::kInner, 900);
  Memo memo;
  const GroupId gj = memo.Build({tname, t2}, {{eq, {tname, t2}}});
  const GroupId ga = memo.EnsureDerivedGroup({tname, t2}, "agg");
  LogicalExpression ale{
      .operation = LogicalOperator::kAggregation,
      .children = {gj},
      .target_list = {
          NamedExpression("a", ColumnValueExp(ColumnName(tname, "a"))),
          NamedExpression("c",
                          AggregateExpressionExp(
                              AggregationType::kCount,
                              ColumnValueExp(ColumnName(tname, "b")), false))},
      .grouping_sets = {ColumnValueExp(ColumnName(tname, "a"))}};
  RuleContext rctx;
  rctx.tables = {{tname, tbl}, {t2, tbl2}};
  rctx.statistics = {{tname, s1}, {t2, s2}};
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 10;
  const double c_no_fb =
      FindRule("aggregation")
          .Apply(memo, ga, ale,
                 {BestPlan{.plan = pj, .estimated_rows = 900.0, .group = gj}},
                 {}, rctx)[0]
          .local_cost;

  feedback::CeFeedbackCache fb;
  const std::vector<feedback::RelationInstance> insts{
      {.alias = tname,
       .physical_table = tname,
       .layout_generation = tbl->LayoutGeneration()},
      {.alias = t2,
       .physical_table = t2,
       .layout_generation = tbl2->LayoutGeneration()}};
  const std::vector<Expression> eq_conjs{eq};
  const auto fkey = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kJoin), insts, eq_conjs);
  ASSERT_TRUE(fkey.has_value());
  fb.Record(*fkey, 900.0, 900.0);
  RuleContext fb_ctx = rctx;
  fb_ctx.ce_feedback = &fb;
  const double c_with_fb =
      FindRule("aggregation")
          .Apply(memo, ga, ale,
                 {BestPlan{.plan = pj, .estimated_rows = 900.0, .group = gj}},
                 {}, fb_ctx)[0]
          .local_cost;
  EXPECT_LT(c_with_fb, c_no_fb);

  // Depth penalty caps at 0.60 for fresh stats (8 rels == 12 rels).
  auto deep_agg_cost = [&](size_t nrels) {
    std::vector<std::string> rels{tname, t2};
    RuleContext dctx = rctx;
    for (size_t i = 2; i < nrels; ++i) {
      const std::string rn = "cp14_d_" + std::to_string(i);
      rels.push_back(rn);
      dctx.statistics[rn] = s2;
    }
    Memo dm;
    const GroupId dg = dm.Build(rels);
    const GroupId dga = dm.EnsureDerivedGroup(rels, "agg");
    LogicalExpression dle = ale;
    dle.children = {dg};
    return FindRule("aggregation")
        .Apply(dm, dga, dle,
               {BestPlan{.plan = pj, .estimated_rows = 900.0, .group = dg}}, {},
               dctx)[0]
        .local_cost;
  };
  EXPECT_DOUBLE_EQ(deep_agg_cost(8), deep_agg_cost(12));

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       L12UsesActualBuildRowWidthAndModelsPass2GroupAggChains) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  const std::string ln = "cp15_l_" + sfx;
  const std::string rn_narrow = "cp15_rn_" + sfx;
  const std::string rn_wide = "cp15_rw_" + sfx;
  const Schema scl(
      ln, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema scr_narrow(rn_narrow, {Column("k", ValueType::kInt64)});
  const Schema scr_wide(rn_wide, {Column("k", ValueType::kInt64),
                                  Column("payload", ValueType::kVarChar)});
  ASSERT_SUCCESS(db_->CreateTable(tx, scl).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, scr_narrow).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, scr_wide).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, tx.GetTable(ln));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, trn, tx.GetTable(rn_narrow));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, trw, tx.GetTable(rn_wide));

  TableStatistics stl(scl);
  stl.Assign(
      1000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 500, {}, {}, {},
                                 {}, 0.0, 0.0, 2.0, 8.0, 0, true, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 500, {}, {}, {},
                                 {}, 0.0, 0.0, 2.0, 8.0, 0, true, true)},
      1, true);
  TableStatistics strn(scr_narrow);
  strn.Assign(
      1000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000, {}, {}, {},
                                 {}, 0.0, 0.0, 1.0, 8.0, 0, true, true)},
      1, true);
  TableStatistics strw(scr_wide);
  strw.Assign(
      1000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000, {}, {}, {},
                                 {}, 0.0, 0.0, 1.0, 8.0, 0, true, true),
       ColumnStats::FromRawParts(ValueType::kVarChar, 1000, 0, 1000, {}, {}, {},
                                 {}, 0.0, 0.0, 1.0, 512.0, 0, true, true)},
      1, true);

  // Build rows = 1000, probe rows = 1000, budget = 250 KiB.
  // Make both sides of `hj_wide` wide so `BuildLeft()` chooses a wide build
  // side regardless of orientation: narrow = 1000*64 + 32KB < 250KB (OFF),
  // wide = 1000*536 + 32KB > 250KB (ON).
  const std::string ln_wide = "cp15_lw_" + sfx;
  const Schema scl_wide(
      ln_wide, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
                Column("payload", ValueType::kVarChar)});
  ASSERT_SUCCESS(db_->CreateTable(tx, scl_wide).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tlw, tx.GetTable(ln_wide));
  TableStatistics stlw(scl_wide);
  stlw.Assign(
      1000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 500, {}, {}, {},
                                 {}, 0.0, 0.0, 2.0, 8.0, 0, true, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 500, {}, {}, {},
                                 {}, 0.0, 0.0, 2.0, 8.0, 0, true, true),
       ColumnStats::FromRawParts(ValueType::kVarChar, 1000, 0, 1000, {}, {}, {},
                                 {}, 0.0, 0.0, 1.0, 512.0, 0, true, true)},
      1, true);
  auto hj_narrow = std::make_shared<ProductPlan>(
      std::make_shared<FullScanPlan>(*tl, stl),
      std::vector<ColumnName>{ColumnName(ln, "k")},
      std::make_shared<FullScanPlan>(*trn, strn),
      std::vector<ColumnName>{ColumnName(rn_narrow, "k")},
      HashJoinMode::kHybrid, JoinKind::kInner, 1000);
  auto hj_wide = std::make_shared<ProductPlan>(
      std::make_shared<FullScanPlan>(*tlw, stlw),
      std::vector<ColumnName>{ColumnName(ln_wide, "k")},
      std::make_shared<FullScanPlan>(*trw, strw),
      std::vector<ColumnName>{ColumnName(rn_wide, "k")}, HashJoinMode::kHybrid,
      JoinKind::kInner, 1000);

  auto eval_agg = [&](const Plan& in, const std::string& lrel,
                      const ColumnName& gcol, size_t budget) {
    Memo memo;
    const GroupId gj = memo.Build({lrel, rn_narrow});
    const GroupId ga = memo.EnsureDerivedGroup({lrel, rn_narrow}, "agg");
    LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gj},
        .target_list = {
            NamedExpression("g", ColumnValueExp(gcol)),
            NamedExpression("cd",
                            AggregateExpressionExp(
                                AggregationType::kArrayAgg,
                                ColumnValueExp(ColumnName(lrel, "v")), false))},
        .grouping_sets = {ColumnValueExp(gcol)}};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = budget;
    return FindRule("aggregation")
        .Apply(memo, ga, le,
               {BestPlan{.plan = in, .estimated_rows = 1000.0, .group = gj}},
               {}, rctx)[0]
        .local_cost;
  };
  const size_t mid_budget = size_t{250} << 10;
  // Wide build activates L12 (key k < non-key v); narrow build does not.
  EXPECT_LT(eval_agg(hj_wide, ln_wide, ColumnName(ln_wide, "k"), mid_budget),
            eval_agg(hj_wide, ln_wide, ColumnName(ln_wide, "v"), mid_budget));
  EXPECT_DOUBLE_EQ(eval_agg(hj_narrow, ln, ColumnName(ln, "k"), mid_budget),
                   eval_agg(hj_narrow, ln, ColumnName(ln, "v"), mid_budget));

  // Pass 2: HashAggregate(GROUP BY k) -> HashAggregate / Distinct / Window.
  TableStatistics st_big(scl);
  st_big.Assign(100000,
                {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 50000,
                                           {}, {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 50000,
                                           {}, {}, {}, {}, 0.0)},
                1, true);
  const Plan big_scan = std::make_shared<FullScanPlan>(*tl, st_big);
  AggregatePayload up_pl;
  up_pl.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName(ln, "k")))};
  up_pl.aggregates = {NamedExpression(
      "sv",
      AggregateExpressionExp(AggregationType::kSum,
                             ColumnValueExp(ColumnName(ln, "v")), false))};
  up_pl.estimated_groups = 50000.0;
  const Plan up_agg = std::make_shared<HashAggregatePlan>(big_scan, up_pl);
  const Plan up_agg_filtered = std::make_shared<SelectionPlan>(
      up_agg,
      BinaryExpressionExp(ColumnValueExp(ColumnName("", "sv")),
                          BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      up_agg->GetStats());

  const size_t tight = size_t{64} << 10;
  Memo memo;
  const GroupId gu = memo.Build({ln});
  const GroupId gd = memo.EnsureDerivedGroup({ln}, "down");
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = tight;
  const BestPlan up_bp{.plan = up_agg, .estimated_rows = 50000.0, .group = gu};
  const BestPlan up_filt_bp{
      .plan = up_agg_filtered, .estimated_rows = 50000.0, .group = gu};

  // GroupAgg -> GroupAgg (matching key `k` vs non-key `sv`, and filter blocks
  // Pass 2).
  auto agg_over = [&](const BestPlan& bp, const ColumnName& gcol) {
    LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gu},
        .target_list = {
            NamedExpression("g", ColumnValueExp(gcol)),
            NamedExpression("c",
                            AggregateExpressionExp(
                                AggregationType::kCount,
                                ColumnValueExp(ColumnName("", "sv")), false))},
        .grouping_sets = {ColumnValueExp(gcol)}};
    return FindRule("aggregation")
        .Apply(memo, gd, le, {bp}, {}, rctx)[0]
        .local_cost;
  };
  EXPECT_LT(agg_over(up_bp, ColumnName("", "k")),
            agg_over(up_bp, ColumnName("", "sv")));
  EXPECT_LT(agg_over(up_bp, ColumnName("", "k")),
            agg_over(up_filt_bp, ColumnName("", "k")));

  // GroupAgg -> Distinct (covers key `k` vs blocked by filter).
  LogicalExpression dle{.operation = LogicalOperator::kDistinct,
                        .children = {gu}};
  auto dist_over = [&](const BestPlan& bp) {
    for (const auto& alt :
         FindRule("distinct").Apply(memo, gd, dle, {bp}, {}, rctx)) {
      if (alt.plan->NodeKind() == PlanKind::kDistinct) {
        return alt.local_cost;
      }
    }
    return -1.0;
  };
  EXPECT_LT(dist_over(up_bp), dist_over(up_filt_bp));

  // GroupAgg -> Window (PARTITION BY k matches vs PARTITION BY sv).
  auto win_over = [&](const ColumnName& pcol) {
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    wf->partition_by = {ColumnValueExp(pcol)};
    wf->order_by = {WindowOrderTerm{
        .expression = ColumnValueExp(ColumnName("", "sv")), .ascending = true}};
    LogicalExpression wle{
        .operation = LogicalOperator::kWindow,
        .children = {gu},
        .target_list = {NamedExpression("rn", Expression(wf))}};
    return FindRule("window")
        .Apply(memo, gd, wle, {up_bp}, {}, rctx)[0]
        .local_cost;
  };
  EXPECT_LT(win_over(ColumnName("", "k")), win_over(ColumnName("", "sv")));

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       DistinctModelsR17CompactAndTopNModelsL16WithL12Exclusion) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  const std::string tn = "cp17_t_" + sfx;
  const std::string rn = "cp17_r_" + sfx;
  const Schema sc_ok(
      tn, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  Column ci_k("k", ValueType::kVarChar);
  ci_k.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sc_ci("cp17_ci_" + sfx, {ci_k});
  const Schema sc_arr("cp17_arr_" + sfx, {Column("a", ValueType::kArray)});
  const Schema sc_r(rn, {Column("k", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(tx, sc_ok).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, sc_ci).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, sc_arr).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, sc_r).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t_ok, tx.GetTable(tn));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t_ci,
                        tx.GetTable("cp17_ci_" + sfx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t_arr,
                        tx.GetTable("cp17_arr_" + sfx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t_r, tx.GetTable(rn));

  auto mk_st = [](const Schema& sc, size_t rows, size_t ndv) {
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(sc.GetColumn(i).Type(), rows, 0,
                                               ndv, {}, {}, {}, {}, 0.0));
    }
    ts.Assign(rows, std::move(cols), 1, true);
    return ts;
  };
  const Plan p_ok =
      std::make_shared<FullScanPlan>(*t_ok, mk_st(sc_ok, 10000, 1500));
  const Plan p_ci =
      std::make_shared<FullScanPlan>(*t_ci, mk_st(sc_ci, 10000, 1500));
  const Plan p_arr =
      std::make_shared<FullScanPlan>(*t_arr, mk_st(sc_arr, 10000, 1500));
  const Plan p_r =
      std::make_shared<FullScanPlan>(*t_r, mk_st(sc_r, 10000, 1500));

  auto dist_alt = [&](const Plan& in, size_t budget) {
    Memo memo;
    const GroupId g = memo.Build({tn});
    const GroupId gd = memo.EnsureDerivedGroup({tn}, "dist");
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = budget;
    LogicalExpression le{.operation = LogicalOperator::kDistinct,
                         .children = {g}};
    for (const auto& alt :
         FindRule("distinct")
             .Apply(
                 memo, gd, le,
                 {BestPlan{.plan = in, .estimated_rows = 10000.0, .group = g}},
                 {}, rctx)) {
      if (alt.plan->NodeKind() == PlanKind::kDistinct) {
        return alt;
      }
    }
    ADD_FAILURE() << "missing hash distinct alt";
    return PlanAlternative{};
  };
  // R17 compact Distinct has lower CPU than collated/ARRAY Distinct, stays
  // strictly above single-threaded streaming SortDistinct (`0.80 * rows`), and
  // under a tight 64 KiB budget avoids spilling 1500 1-INT64 rows (1500*24 =
  // 36 KB vs 1500*64 = 96 KB).
  const auto d_ok = dist_alt(p_r, size_t{64} << 10);
  const auto d_ci = dist_alt(p_ci, size_t{64} << 10);
  const auto d_arr = dist_alt(p_arr, size_t{64} << 10);
  EXPECT_LT(d_ok.cost_breakdown.cpu, d_ci.cost_breakdown.cpu);
  EXPECT_LT(d_ok.cost_breakdown.cpu, d_arr.cost_breakdown.cpu);
  EXPECT_GT(d_ok.cost_breakdown.cpu, 10000.0 * 0.8);
  EXPECT_DOUBLE_EQ(d_ok.cost_breakdown.spill_io, 0.0);
  EXPECT_GT(d_ci.cost_breakdown.spill_io, 0.0);
  EXPECT_GT(d_arr.cost_breakdown.spill_io, 0.0);

  // L16 direct TopN fusion over HashAggregate: limit + offset <= 16384 gets
  // discounted vs a plain scan of the same schema/rows; > 16384, HAVING, or
  // L12 chain membership (`HashJoin(k) -> HashAggregate(k)`) disables L16.
  AggregatePayload pl_plain;
  pl_plain.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName(tn, "k")))};
  pl_plain.aggregates = {NamedExpression(
      "s", AggregateExpressionExp(AggregationType::kSum,
                                  ColumnValueExp(ColumnName(tn, "v")), false))};
  pl_plain.estimated_groups = 20000.0;
  pl_plain.memory.memory_budget_bytes = size_t{64} << 20;
  pl_plain.memory.estimated_row_bytes = 64;
  const Plan agg_plain = std::make_shared<HashAggregatePlan>(p_ok, pl_plain);

  AggregatePayload pl_having = pl_plain;
  pl_having.having = BinaryExpressionExp(ColumnValueExp(ColumnName("", "s")),
                                         BinaryOperation::kGreaterThan,
                                         ConstantValueExp(Value(int64_t{0})));
  const Plan agg_having = std::make_shared<HashAggregatePlan>(p_ok, pl_having);

  const Plan hj_k = std::make_shared<ProductPlan>(
      p_ok, std::vector<ColumnName>{ColumnName(tn, "k")}, p_r,
      std::vector<ColumnName>{ColumnName(rn, "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner, 20000);
  const Plan agg_chained = std::make_shared<HashAggregatePlan>(hj_k, pl_plain);

  auto topn_cost = [&](const Plan& in, size_t limit, size_t offset) {
    Memo memo;
    const GroupId g = memo.Build({tn});
    const GroupId gt = memo.EnsureDerivedGroup({tn}, "topn");
    LogicalExpression le{.operation = LogicalOperator::kTopN,
                         .children = {g},
                         .target_list = {NamedExpression(
                             "s", ColumnValueExp(ColumnName("", "s")))},
                         .sort_ascending = {false},
                         .limit_count = limit,
                         .limit_offset = offset};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts = FindRule("topn").Apply(
        memo, gt, le,
        {BestPlan{.plan = in, .estimated_rows = 20000.0, .group = g}}, {},
        rctx);
    EXPECT_EQ(alts.size(), 1U);
    return alts.empty() ? -1.0 : alts[0].local_cost;
  };
  EXPECT_LT(topn_cost(agg_plain, 100, 0), topn_cost(agg_having, 100, 0));
  // Under ample in-memory budget (64 MiB), Pass 1 L12 does not fire so
  // `HashJoin(k) -> HashAggregate(k) -> TopN` receives L16 savings.
  EXPECT_DOUBLE_EQ(topn_cost(agg_chained, 100, 0),
                   topn_cost(agg_plain, 100, 0));
  // Boundary: 16384 eligible, 16385 (16000 + 385) ineligible.
  EXPECT_LT(topn_cost(agg_plain, 16000, 384),
            topn_cost(agg_having, 16000, 384));
  EXPECT_DOUBLE_EQ(topn_cost(agg_plain, 16000, 385),
                   topn_cost(agg_having, 16000, 385));

  // L16 also applies to R17 Distinct -> TopN (including in-memory
  // `HashJoin(k) -> Distinct` when Pass 1 L12 is not constrained).
  const Plan dist_plain = std::make_shared<DistinctPlan>(p_r);
  const Plan dist_ci = std::make_shared<DistinctPlan>(p_ci);
  const Plan dist_chained =
      std::make_shared<DistinctPlan>(std::make_shared<ProjectionPlan>(
          hj_k, std::vector<NamedExpression>{NamedExpression(
                    "k", ColumnValueExp(ColumnName(tn, "k")))}));
  auto dist_topn_cost = [&](const Plan& in, size_t budget = size_t{64} << 20) {
    Memo memo;
    const GroupId g = memo.Build({tn});
    const GroupId gt = memo.EnsureDerivedGroup({tn}, "dtopn");
    LogicalExpression le{.operation = LogicalOperator::kTopN,
                         .children = {g},
                         .target_list = {NamedExpression(
                             "k", ColumnValueExp(ColumnName("", "k")))},
                         .sort_ascending = {true},
                         .limit_count = 100};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = budget;
    const auto alts = FindRule("topn").Apply(
        memo, gt, le,
        {BestPlan{.plan = in, .estimated_rows = 20000.0, .group = g}}, {},
        rctx);
    EXPECT_EQ(alts.size(), 1U);
    return alts.empty() ? -1.0 : alts[0].local_cost;
  };
  EXPECT_LT(dist_topn_cost(dist_plain), dist_topn_cost(dist_ci));
  EXPECT_DOUBLE_EQ(dist_topn_cost(dist_chained), dist_topn_cost(dist_plain));

  // Under budget pressure where `Distinct` itself fits (20k*24=480KB <= 800KB)
  // while the Pass 1 L12 working set (640KB + 480KB = 1.12MB > 800KB) triggers
  // L12, L16 is disabled to avoid double-discounting.
  EXPECT_LT(dist_topn_cost(dist_plain, size_t{800} << 10),
            dist_topn_cost(dist_chained, size_t{800} << 10));

  // Budget-pressured HashJoin -> HashAggregate (agg fits 20k*64=1.28MB <=
  // 1.5MB, chain est_ws = 640KB + 1.28MB = 1.92MB > 1.5MB):
  // - non-fused probe-side key excludes L16;
  // - fused build-side key on kInMemory retains L16;
  // - kHybrid build-side key (non-fused) excludes L16;
  // - Pass 2 GroupAgg -> GroupAgg retains L16 when unconstrained (64 MiB),
  //   excludes L16 under tight budget when upstream is unfused (including
  //   kHybrid join), and retains L16 when upstream is join-fused (1-stage
  //   orphan cannot form L12).
  const size_t tight_agg_budget = size_t{1536} << 10;
  AggregatePayload pl_tight = pl_plain;
  pl_tight.memory.memory_budget_bytes = tight_agg_budget;
  const Plan agg_tight_plain =
      std::make_shared<HashAggregatePlan>(p_ok, pl_tight);
  const Plan agg_tight_probe =
      std::make_shared<HashAggregatePlan>(hj_k, pl_tight);
  AggregatePayload pl_tight_having = pl_tight;
  pl_tight_having.having = pl_having.having;
  const Plan agg_tight_having =
      std::make_shared<HashAggregatePlan>(p_ok, pl_tight_having);
  AggregatePayload pl_tight_build = pl_tight;
  pl_tight_build.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName(rn, "k")))};
  const Plan agg_tight_fused =
      std::make_shared<HashAggregatePlan>(hj_k, pl_tight_build);
  const Plan hj_k_hyb = std::make_shared<ProductPlan>(
      p_ok, std::vector<ColumnName>{ColumnName(tn, "k")}, p_r,
      std::vector<ColumnName>{ColumnName(rn, "k")}, HashJoinMode::kHybrid,
      JoinKind::kInner, 20000);
  const Plan agg_tight_hyb =
      std::make_shared<HashAggregatePlan>(hj_k_hyb, pl_tight_build);
  AggregatePayload pl_outer = pl_plain;
  pl_outer.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName("", "k")))};
  pl_outer.aggregates = {NamedExpression(
      "s", AggregateExpressionExp(AggregationType::kSum,
                                  ColumnValueExp(ColumnName("", "s")), false))};
  const Plan agg_over_agg =
      std::make_shared<HashAggregatePlan>(agg_plain, pl_outer);
  AggregatePayload pl_outer_tight = pl_outer;
  pl_outer_tight.memory.memory_budget_bytes = tight_agg_budget;
  const Plan agg_over_agg_tight =
      std::make_shared<HashAggregatePlan>(agg_tight_plain, pl_outer_tight);
  const Plan agg_over_fused_tight =
      std::make_shared<HashAggregatePlan>(agg_tight_fused, pl_outer_tight);
  const Plan agg_over_hyb_tight =
      std::make_shared<HashAggregatePlan>(agg_tight_hyb, pl_outer_tight);
  EXPECT_LT(topn_cost(agg_tight_plain, 100, 0),
            topn_cost(agg_tight_having, 100, 0));
  EXPECT_DOUBLE_EQ(topn_cost(agg_tight_probe, 100, 0),
                   topn_cost(agg_tight_having, 100, 0));
  EXPECT_DOUBLE_EQ(topn_cost(agg_tight_fused, 100, 0),
                   topn_cost(agg_tight_plain, 100, 0));
  EXPECT_DOUBLE_EQ(topn_cost(agg_tight_hyb, 100, 0),
                   topn_cost(agg_tight_having, 100, 0));
  EXPECT_DOUBLE_EQ(topn_cost(agg_over_agg, 100, 0),
                   topn_cost(agg_plain, 100, 0));
  EXPECT_DOUBLE_EQ(topn_cost(agg_over_agg_tight, 100, 0),
                   topn_cost(agg_tight_having, 100, 0));
  EXPECT_DOUBLE_EQ(topn_cost(agg_over_fused_tight, 100, 0),
                   topn_cost(agg_tight_plain, 100, 0));
  EXPECT_DOUBLE_EQ(topn_cost(agg_over_hyb_tight, 100, 0),
                   topn_cost(agg_tight_having, 100, 0));

  // Same alignment for R17 Distinct -> TopN over HashAggregate.
  AggregatePayload pl_key_only = pl_plain;
  pl_key_only.aggregates.clear();
  AggregatePayload pl_key_only_build = pl_key_only;
  pl_key_only_build.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName(rn, "k")))};
  const Plan dist_over_agg = std::make_shared<DistinctPlan>(
      std::make_shared<HashAggregatePlan>(p_ok, pl_key_only));
  const Plan dist_over_fused_agg = std::make_shared<DistinctPlan>(
      std::make_shared<HashAggregatePlan>(hj_k, pl_key_only_build));
  EXPECT_DOUBLE_EQ(dist_topn_cost(dist_over_agg), dist_topn_cost(dist_plain));
  EXPECT_LT(dist_topn_cost(dist_plain, size_t{800} << 10),
            dist_topn_cost(dist_over_agg, size_t{800} << 10));
  EXPECT_DOUBLE_EQ(dist_topn_cost(dist_over_fused_agg, size_t{800} << 10),
                   dist_topn_cost(dist_plain, size_t{800} << 10));

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       CteAnchorChargesFullMaterializeIoWhenFanoutDisallowed) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64)});
  const Plan prod = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  auto make_consumer = [&]() -> Plan {
    auto rn = std::make_shared<RelationRenamePlan>(prod, "c", "");
    rn->SetSharedCte(true);
    return rn;
  };
  auto make_union = [&](size_t k) -> Plan {
    std::vector<Plan> branches;
    branches.reserve(k);
    for (size_t i = 0; i < k; ++i) {
      branches.push_back(make_consumer());
    }
    return std::make_shared<SetOperationPlan>(std::move(branches),
                                              SetOperationKind::kUnionAll);
  };
  auto wrap_agg = [&](Plan in) -> Plan {
    AggregatePayload pl;
    pl.group_keys = {
        NamedExpression("k", ColumnValueExp(ColumnName("c", "k")))};
    pl.aggregates = {NamedExpression(
        "m",
        AggregateExpressionExp(AggregationType::kMax,
                               ColumnValueExp(ColumnName("c", "a")), false))};
    return std::make_shared<HashAggregatePlan>(std::move(in), pl);
  };

  Memo memo;
  const GroupId g_prod = memo.Build({"t"});
  const GroupId g_body = memo.EnsureDerivedGroup({"t"}, "body");
  const GroupId g_anchor = memo.EnsureDerivedGroup({"t"}, "anchor");
  LogicalExpression le{.operation = LogicalOperator::kCteAnchor,
                       .children = {g_prod, g_body},
                       .cte_name = "$split_d_0",
                       .cte_id = plan_ir::CteId{7}};

  const double rows = 10000.0;
  std::unordered_map<plan_ir::CteId, cascades::ActiveCteState> active;
  active[plan_ir::CteId{7}] =
      cascades::ActiveCteState{.producer_plan = prod,
                               .producer_cost = 1000.0,
                               .spool_write_cost = rows * 0.25,
                               .spool_read_cost = rows * 0.125,
                               .producer_rows = rows,
                               .spool_write_bd = {.startup = rows * 0.25,
                                                  .total = rows * 0.25,
                                                  .cpu = rows * 0.05,
                                                  .mem_bw = rows * 0.20}};
  RuleContext rctx;
  rctx.active_ctes = &active;
  rctx.operator_memory_budget_bytes = size_t{64} << 20;

  auto anchor_alt = [&](Plan body, size_t k) {
    const BestPlan pbp{
        .plan = prod, .cost = 1000.0, .estimated_rows = rows, .group = g_prod};
    const BestPlan bbp{.plan = std::move(body),
                       .cost = static_cast<double>(k) * rows * 0.125,
                       .estimated_rows = 100.0,
                       .group = g_body};
    const auto alts = FindRule("cte").Apply(memo, g_anchor, le, {pbp, bbp},
                                            PhysicalProperties{}, rctx);
    EXPECT_EQ(alts.size(), 1U);
    return alts[0];
  };

  // Root UNION ALL of blocking HashAgg consumers (fanout allowed) keeps
  // baseline 0.25 * rows write cost.
  auto make_union_agg = [&](size_t k) -> Plan {
    std::vector<Plan> branches;
    branches.reserve(k);
    for (size_t i = 0; i < k; ++i) {
      branches.push_back(wrap_agg(make_consumer()));
    }
    return std::make_shared<SetOperationPlan>(std::move(branches),
                                              SetOperationKind::kUnionAll);
  };
  auto wrap_outer_agg = [&](Plan in) -> Plan {
    AggregatePayload pl;
    pl.group_keys = {NamedExpression("k", ColumnValueExp(ColumnName("", "k")))};
    pl.aggregates = {NamedExpression(
        "m2",
        AggregateExpressionExp(AggregationType::kMax,
                               ColumnValueExp(ColumnName("", "m")), false))};
    return std::make_shared<HashAggregatePlan>(std::move(in), pl);
  };
  const auto root_u2_agg = anchor_alt(make_union_agg(2), 2);
  EXPECT_DOUBLE_EQ(root_u2_agg.local_cost, rows * 0.25);

  // UNION ALL beneath blocking HashAggregate (SplitMultiDistinctAgg shape)
  // charges 1 write + K reads total (across anchor + K consumers).
  const auto blocked_u2 = anchor_alt(wrap_outer_agg(make_union_agg(2)), 2);
  const auto blocked_u3 = anchor_alt(wrap_outer_agg(make_union_agg(3)), 3);
  EXPECT_GT(blocked_u2.local_cost, root_u2_agg.local_cost);
  EXPECT_DOUBLE_EQ(blocked_u2.local_cost + 2.0 * rows * 0.125, 3.0 * rows);
  EXPECT_DOUBLE_EQ(blocked_u3.local_cost + 3.0 * rows * 0.125, 4.0 * rows);
  EXPECT_DOUBLE_EQ(
      blocked_u2.cost_breakdown.cpu + blocked_u2.cost_breakdown.mem_bw +
          blocked_u2.cost_breakdown.seq_io + blocked_u2.cost_breakdown.spill_io,
      blocked_u2.local_cost);

  // Bare root UNION ALL (no blocking consumer stage), root direct read, and
  // single-consumer CTE (`uses == 1`) all charge 1 write + K reads.
  const auto bare_u2 = anchor_alt(make_union(2), 2);
  EXPECT_DOUBLE_EQ(bare_u2.local_cost + 2.0 * rows * 0.125, 3.0 * rows);
  const auto single_root = anchor_alt(make_consumer(), 1);
  EXPECT_DOUBLE_EQ(single_root.local_cost + 1.0 * rows * 0.125, 2.0 * rows);
  const auto single_agg = anchor_alt(wrap_agg(make_consumer()), 1);
  EXPECT_DOUBLE_EQ(single_agg.local_cost + 1.0 * rows * 0.125, 2.0 * rows);

  // Self-join (`c a JOIN c b`) reads one side on HashJoin probe -> disallowed.
  auto make_aliased = [&](std::string alias) -> Plan {
    auto rn = std::make_shared<RelationRenamePlan>(prod, std::move(alias), "");
    rn->SetSharedCte(true);
    return rn;
  };
  const Plan self_join = std::make_shared<ProductPlan>(
      make_aliased("a"), std::vector<ColumnName>{ColumnName("a", "k")},
      make_aliased("b"), std::vector<ColumnName>{ColumnName("b", "k")},
      HashJoinMode::kInMemory, JoinKind::kInner, 100);
  const auto self_join_alt = anchor_alt(self_join, 2);
  EXPECT_DOUBLE_EQ(self_join_alt.local_cost + 2.0 * rows * 0.125, 3.0 * rows);

  // Direct SetOp (`INTERSECT`) rejects fanout (`OocSetOpInputSink`), whereas
  // blocking `HashAgg` branches inside `INTERSECT` allow fanout.
  const Plan direct_inter = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{make_consumer(), make_consumer()},
      SetOperationKind::kIntersect);
  EXPECT_DOUBLE_EQ(anchor_alt(direct_inter, 2).local_cost + 2.0 * rows * 0.125,
                   3.0 * rows);
  const Plan agg_inter = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{wrap_agg(make_consumer()), wrap_agg(make_consumer())},
      SetOperationKind::kIntersect);
  EXPECT_DOUBLE_EQ(anchor_alt(agg_inter, 2).local_cost, rows * 0.25);

  // Two HashJoin build-side consumers allow fanout unless one enables
  // `allow_build_side_flip`, `semi_reduction`, or `surrogate_dim_spec`.
  // `dynamic_filter` alone does not override `allow_build_side_flip = false`.
  const Schema d1_sc(
      "d1", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64),
             Column("y", ValueType::kInt64)});
  const Schema d2_sc(
      "d2", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64),
             Column("y", ValueType::kInt64)});
  const Plan d1 = std::make_shared<ValuesPlan>(d1_sc, std::vector<Row>{});
  const Plan d2 = std::make_shared<ValuesPlan>(d2_sc, std::vector<Row>{});
  auto make_build_join = [&](const Plan& probe, const std::string& p_alias,
                             const std::string& c_alias, bool flip,
                             bool dyn_filter, bool semi_red) {
    auto hj = std::make_shared<ProductPlan>(
        probe, std::vector<ColumnName>{ColumnName(p_alias, "k")},
        make_aliased(c_alias),
        std::vector<ColumnName>{ColumnName(c_alias, "k")},
        HashJoinMode::kInMemory, semi_red ? JoinKind::kSemi : JoinKind::kInner,
        100);
    hj->SetAllowBuildSideFlip(flip);
    if (dyn_filter) {
      hj->PreferDynamicFilter(/*build_left=*/false);
    }
    if (semi_red) {
      hj->PreferSemiReduction();
    }
    return hj;
  };
  auto pair_joins = [&](Plan j1, Plan j2) -> Plan {
    return std::make_shared<ProductPlan>(
        std::move(j1), std::vector<ColumnName>{ColumnName("d1", "k")},
        std::move(j2), std::vector<ColumnName>{ColumnName("d2", "k")},
        HashJoinMode::kInMemory, JoinKind::kInner, 100);
  };
  EXPECT_DOUBLE_EQ(
      anchor_alt(
          pair_joins(make_build_join(d1, "d1", "c1", false, false, false),
                     make_build_join(d2, "d2", "c2", false, false, false)),
          2)
          .local_cost,
      rows * 0.25);
  EXPECT_DOUBLE_EQ(
      anchor_alt(
          pair_joins(make_build_join(d1, "d1", "c1", true, false, false),
                     make_build_join(d2, "d2", "c2", false, false, false)),
          2)
              .local_cost +
          2.0 * rows * 0.125,
      3.0 * rows);
  EXPECT_DOUBLE_EQ(
      anchor_alt(
          pair_joins(make_build_join(d1, "d1", "c1", false, true, false),
                     make_build_join(d2, "d2", "c2", false, false, false)),
          2)
          .local_cost,
      rows * 0.25);
  EXPECT_DOUBLE_EQ(
      anchor_alt(
          pair_joins(make_build_join(d1, "d1", "c1", true, true, false),
                     make_build_join(d2, "d2", "c2", false, false, false)),
          2)
              .local_cost +
          2.0 * rows * 0.125,
      3.0 * rows);
  EXPECT_DOUBLE_EQ(
      anchor_alt(
          pair_joins(make_build_join(d1, "d1", "c1", false, false, true),
                     make_build_join(d2, "d2", "c2", false, false, false)),
          2)
              .local_cost +
          2.0 * rows * 0.125,
      3.0 * rows);
  {
    const Plan j1 = make_build_join(d1, "d1", "c1", false, false, false);
    AggregatePayload sd_pl;
    sd_pl.group_keys = {
        NamedExpression("a", ColumnValueExp(ColumnName("c1", "a")))};
    sd_pl.aggregates = {NamedExpression(
        "s",
        AggregateExpressionExp(AggregationType::kSum,
                               ColumnValueExp(ColumnName("d1", "x")), false))};
    const Plan j1_sd = std::make_shared<HashAggregatePlan>(j1, sd_pl);
    const Plan j2 = make_build_join(d2, "d2", "c2", false, false, false);
    const Plan paired_sd = std::make_shared<ProductPlan>(
        j1_sd, std::vector<ColumnName>{ColumnName("c1", "a")}, j2,
        std::vector<ColumnName>{ColumnName("d2", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 100);
    EXPECT_DOUBLE_EQ(anchor_alt(paired_sd, 2).local_cost + 2.0 * rows * 0.125,
                     3.0 * rows);
  }

  // `Limit` above root `UNION ALL` or nested blocking stage under root `UNION
  // ALL` disables `root_concat_deferred` fanout.
  const Plan lim_u2 = std::make_shared<LimitPlan>(make_union_agg(2), 10, 0);
  EXPECT_DOUBLE_EQ(anchor_alt(lim_u2, 2).local_cost + 2.0 * rows * 0.125,
                   3.0 * rows);
  const Plan nested_u2 = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{wrap_outer_agg(wrap_agg(make_consumer())),
                        wrap_agg(make_consumer())},
      SetOperationKind::kUnionAll);
  EXPECT_DOUBLE_EQ(anchor_alt(nested_u2, 2).local_cost + 2.0 * rows * 0.125,
                   3.0 * rows);

  // Under a tight memory budget, per-stream spill I/O is charged for 1 write +
  // K reads.
  rctx.operator_memory_budget_bytes = size_t{64} << 10;
  const auto spilled_u2 = anchor_alt(wrap_outer_agg(make_union_agg(2)), 2);
  EXPECT_GT(spilled_u2.cost_breakdown.spill_io, 0.0);
  EXPECT_GT(spilled_u2.local_cost, blocked_u2.local_cost);
}

TEST_F(ImplementationRulesTest, FreeJoinDerivedAtomIgnoresUntaggedJoinLpBound) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  // Alphabetical prefixes align directly with Memo::Build rel_bits 0..3.
  const std::string rn = "c2p8_0r_" + sfx;
  const std::string sn = "c2p8_1s_" + sfx;
  const std::string r2n = "c2p8_2r2_" + sfx;
  const std::string tn = "c2p8_3t_" + sfx;
  const Schema scr(
      rn, {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema scs(
      sn, {Column("b", ValueType::kInt64), Column("c", ValueType::kInt64)});
  const Schema scr2(
      r2n, {Column("a", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const Schema sct(
      tn, {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(tx, scr).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, scs).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, scr2).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, sct).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, tx.GetTable(rn));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ts, tx.GetTable(sn));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr2, tx.GetTable(r2n));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tt, tx.GetTable(tn));

  auto mk_st = [](const Schema& sc, size_t rows, size_t ndv, bool measured) {
    auto st = std::make_shared<TableStatistics>(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, ndv,
                                               {}, {}, {}, {}, 0.0, 0.0, 1.0,
                                               8.0, 0, measured, measured));
    }
    st->Assign(rows, std::move(cols), 1, measured);
    return st;
  };
  const auto str_fresh = mk_st(scr, 100, 10, true);
  const auto sts_fresh = mk_st(scs, 100, 10, true);
  const auto str2 = mk_st(scr2, 100, 100, true);
  const auto stt = mk_st(sct, 100, 100, true);

  auto eval_derived = [&](const std::shared_ptr<TableStatistics>& sr,
                          bool link_join_expr, bool wrap_shared_cte,
                          size_t budget, bool exact_override,
                          std::optional<size_t>* out_atom0_group = nullptr) {
    Plan pr = std::make_shared<FullScanPlan>(*tr, *sr);
    Plan ps = std::make_shared<FullScanPlan>(*ts, *sts_fresh);
    Plan pr2 = std::make_shared<FullScanPlan>(*tr2, *str2);
    Plan pt = std::make_shared<FullScanPlan>(*tt, *stt);
    auto rs_join = std::make_shared<ProductPlan>(
        pr, std::vector<ColumnName>{ColumnName(rn, "b")}, ps,
        std::vector<ColumnName>{ColumnName(sn, "b")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 10000);
    AggregatePayload agg_pl;
    agg_pl.group_keys = {
        NamedExpression("a", ColumnValueExp(ColumnName(rn, "a"))),
        NamedExpression("c", ColumnValueExp(ColumnName(sn, "c")))};
    agg_pl.estimated_groups = 100.0;
    Plan rs_atom = std::make_shared<HashAggregatePlan>(rs_join, agg_pl);
    std::string a_rel = rn;
    std::string c_rel = sn;
    if (wrap_shared_cte) {
      auto cte = std::make_shared<RelationRenamePlan>(rs_atom, "rs", "");
      cte->SetSharedCte(true);
      rs_atom = std::move(cte);
      a_rel = "rs";
      c_rel = "rs";
    }
    auto left_join = std::make_shared<ProductPlan>(
        rs_atom, std::vector<ColumnName>{ColumnName(a_rel, "a")}, pr2,
        std::vector<ColumnName>{ColumnName(r2n, "a")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 100);
    const Expression eq_d = MakeEq(r2n, "d", tn, "d");
    const Expression eq_c = MakeEq(c_rel, "c", tn, "c");
    const Expression root_pred =
        BinaryExpressionExp(eq_d, BinaryOperation::kAnd, eq_c);

    Memo memo;
    (void)memo.Build({rn, sn, r2n, tn});
    (void)memo.EnsureGroup({rn, sn});
    const GroupId g_r2 = memo.FindGroup({r2n});
    const GroupId g_t = memo.FindGroup({tn});
    const GroupId g_rs_agg =
        memo.EnsureDerivedGroup({rn, sn}, wrap_shared_cte ? "cte_rs" : "agg");
    const GroupId g_left =
        memo.EnsureDerivedGroup({rn, sn, r2n}, "join_rs_agg");
    if (link_join_expr) {
      EXPECT_EQ(
          memo.TryAddExpression(
                  g_left,
                  LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {g_rs_agg, g_r2},
                                    .predicate = MakeEq(a_rel, "a", r2n, "a")})
              .GetStatus(),
          Status::kSuccess);
    }
    const GroupId g_root =
        memo.EnsureDerivedGroup({rn, sn, r2n, tn}, "join_root");

    LpBoundSnapshot snap;
    auto mk_rel = [&](size_t bit, double rows, double linf0, double linf1) {
      LpBoundRelSnap rel;
      rel.rel_bit = bit;
      rel.base_rows = rows;
      rel.valid = true;
      rel.cols.push_back(
          {.slot = 0, .l1 = rows, .linf = linf0, .linf_exact_upper = true});
      rel.cols.push_back(
          {.slot = 1, .l1 = rows, .linf = linf1, .linf_exact_upper = true});
      snap.rels.push_back(std::move(rel));
    };
    mk_rel(0, 10000.0, 1.0, 100000.0);
    mk_rel(1, 10000.0, 100000.0, 1.0);
    mk_rel(2, 100.0, 1.0, 1.0);
    mk_rel(3, 100.0, 1.0, 1.0);
    snap.eqs.push_back({.r1 = 0, .c1 = 1, .r2 = 1, .c2 = 0});
    snap.eqs.push_back({.r1 = 0, .c1 = 0, .r2 = 2, .c2 = 0});
    snap.eqs.push_back({.r1 = 2, .c1 = 1, .r2 = 3, .c2 = 1});
    snap.eqs.push_back({.r1 = 1, .c1 = 1, .r2 = 3, .c2 = 0});
    auto cache = std::make_shared<JoinCeCache>();
    cache->primed = true;
    cache->lp_snap = std::make_shared<LpBoundSnapshot>(std::move(snap));

    RuleContext rctx;
    rctx.tables = {{rn, tr}, {sn, ts}, {r2n, tr2}, {tn, tt}};
    rctx.statistics = {{rn, sr}, {sn, sts_fresh}, {r2n, str2}, {tn, stt}};
    rctx.ce_cache = cache;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = budget;
    if (exact_override) {
      rctx.cardinality_override = 100.0;
    }
    LogicalExpression le{.operation = LogicalOperator::kJoin,
                         .children = {g_left, g_t},
                         .predicate = root_pred};
    const auto alts = FindRule("free_join")
                          .Apply(memo, g_root, le,
                                 {BestPlan{.plan = left_join,
                                           .cost = 50.0,
                                           .estimated_rows = 100.0,
                                           .group = g_left},
                                  BestPlan{.plan = pt,
                                           .cost = 20.0,
                                           .estimated_rows = 100.0,
                                           .group = g_t}},
                                 {}, rctx);
    EXPECT_EQ(alts.size(), 1U);
    if (!alts.empty() && out_atom0_group != nullptr) {
      const auto& fj = static_cast<const FreeJoinPlan&>(*alts[0].plan);
      *out_atom0_group = fj.Atoms()[0].source_group;
    }
    return alts.empty() ? -1.0 : alts[0].local_cost;
  };

  std::optional<size_t> atom0_group;
  const double linked_unc = eval_derived(
      str_fresh, /*link_join_expr=*/true, /*wrap_shared_cte=*/false,
      size_t{1} << 20, /*exact_override=*/false, &atom0_group);
  const double linked_exact = eval_derived(
      str_fresh, /*link_join_expr=*/true, /*wrap_shared_cte=*/false,
      size_t{1} << 20, /*exact_override=*/true);
  EXPECT_TRUE(atom0_group.has_value());
  EXPECT_DOUBLE_EQ(linked_unc, linked_exact);

  std::optional<size_t> unlinked_group;
  const double unlinked_unc = eval_derived(
      str_fresh, /*link_join_expr=*/false, /*wrap_shared_cte=*/false,
      size_t{1} << 20, /*exact_override=*/false, &unlinked_group);
  const double unlinked_exact = eval_derived(
      str_fresh, /*link_join_expr=*/false, /*wrap_shared_cte=*/false,
      size_t{1} << 20, /*exact_override=*/true);
  EXPECT_FALSE(unlinked_group.has_value());
  EXPECT_DOUBLE_EQ(unlinked_unc, unlinked_exact);

  // Even without a linked memo group, shared-CTE wrapping ignores untagged
  // (r ⋈ s) LpBound while stale base stats still trigger a bounded penalty
  // once worst-case bytes cross a tight budget.
  EXPECT_DOUBLE_EQ(eval_derived(str_fresh, false, true, size_t{1} << 20, false),
                   eval_derived(str_fresh, false, true, size_t{1} << 20, true));
  const auto str_unmeasured = mk_st(scr, 100, 10, false);
  EXPECT_GT(eval_derived(str_unmeasured, false, false, size_t{36000}, false),
            eval_derived(str_unmeasured, false, false, size_t{36000}, true));

  // Nested FreeJoin flattening preserves source_group on existing atoms.
  const auto st_a = mk_st(scr, 100, 100, true);
  const auto st_b = mk_st(scs, 100, 100, true);
  const Schema scc("c2p8_cyc_" + sfx, {Column("a", ValueType::kInt64),
                                       Column("c", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(tx, scc).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc,
                        tx.GetTable(std::string(scc.Name())));
  const auto st_cyc = mk_st(scc, 100, 100, true);
  const auto ab = std::make_shared<ProductPlan>(
      std::make_shared<FullScanPlan>(*tr, *st_a),
      std::vector<ColumnName>{ColumnName(rn, "b")},
      std::make_shared<FullScanPlan>(*ts, *st_b),
      std::vector<ColumnName>{ColumnName(sn, "b")}, HashJoinMode::kInMemory,
      JoinKind::kInner, 100);
  const Plan fs_a = ab->Left();
  const Plan fs_b = ab->Right();
  const Plan fs_c = std::make_shared<FullScanPlan>(*tc, *st_cyc);
  const std::vector<std::pair<const PlanBase*, size_t>> gmap{
      {fs_a.get(), 41}, {fs_b.get(), 42}, {fs_c.get(), 43}};
  const auto tri = TryBuildFreeJoinPlan(
      ab, fs_c,
      BinaryExpressionExp(MakeEq(rn, "a", std::string(scc.Name()), "a"),
                          BinaryOperation::kAnd,
                          MakeEq(sn, "c", std::string(scc.Name()), "c")),
      100.0, 100.0, 1e6, 1.0, false, std::nullopt, nullptr, 0.0, gmap);
  ASSERT_TRUE(tri.has_value());
  const Plan fs_d = std::make_shared<FullScanPlan>(*tr2, *str2);
  const std::vector<std::pair<const PlanBase*, size_t>> gmap2{{fs_d.get(), 44}};
  const auto quad = TryBuildFreeJoinPlan(
      tri->plan, fs_d, MakeEq(r2n, "a", std::string(scc.Name()), "a"), 100.0,
      100.0, 1e6, 1.0, false, std::nullopt, nullptr, 0.0, gmap2);
  ASSERT_TRUE(quad.has_value());
  const auto& qfj = static_cast<const FreeJoinPlan&>(*quad->plan);
  ASSERT_EQ(qfj.Atoms().size(), 4U);
  EXPECT_EQ(qfj.Atoms()[0].source_group, std::optional<size_t>{41});
  EXPECT_EQ(qfj.Atoms()[1].source_group, std::optional<size_t>{42});
  EXPECT_EQ(qfj.Atoms()[2].source_group, std::optional<size_t>{43});
  EXPECT_EQ(qfj.Atoms()[3].source_group, std::optional<size_t>{44});

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       CompactAggRejectsBoolColumnsAndBigNumericExpressions) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  Column flag_col("flag", ValueType::kInt64);
  flag_col.SetBool(true);
  Column num_col("num", ValueType::kNumeric);
  num_col.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  Column bn_col("bn", ValueType::kNumeric);
  bn_col.SetDeclaredNumericKind(DeclaredNumericKind::kBigNumeric);
  const Schema fact_sc(
      "c2p9_f_" + sfx,
      {Column("dim_id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       flag_col, num_col, bn_col,
       Column("val", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  const Schema dim_sc(
      "c2p9_d_" + sfx,
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("cat", ValueType::kVarChar)});
  ASSERT_SUCCESS(db_->CreateTable(tx, fact_sc).GetStatus());
  ASSERT_SUCCESS(db_->CreateTable(tx, dim_sc).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ft,
                        tx.GetTable("c2p9_f_" + sfx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dt,
                        tx.GetTable("c2p9_d_" + sfx));

  auto mk_st = [](const Schema& sc, size_t rows, size_t ndv) {
    TableStatistics ts(sc);
    std::vector<ColumnStats> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cols.push_back(ColumnStats::FromRawParts(sc.GetColumn(i).Type(), rows, 0,
                                               ndv, {}, {}, {}, {}, 0.0));
    }
    ts.Assign(rows, std::move(cols));
    return ts;
  };
  const Plan f_scan = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(*ft, mk_st(fact_sc, 100000, 1000)), "f",
      std::string(fact_sc.Name()));
  const Plan d_scan = std::make_shared<RelationRenamePlan>(
      std::make_shared<FullScanPlan>(*dt, mk_st(dim_sc, 1000, 1000)), "d",
      std::string(dim_sc.Name()));
  const Plan hj_mem = std::make_shared<ProductPlan>(
      f_scan, std::vector<ColumnName>{ColumnName("f", "dim_id")}, d_scan,
      std::vector<ColumnName>{ColumnName("d", "id")}, HashJoinMode::kInMemory,
      JoinKind::kInner, size_t{100000});
  const Plan hj_hyb = std::make_shared<ProductPlan>(
      f_scan, std::vector<ColumnName>{ColumnName("f", "dim_id")}, d_scan,
      std::vector<ColumnName>{ColumnName("d", "id")}, HashJoinMode::kHybrid,
      JoinKind::kInner, size_t{100000});

  auto agg_cost = [&](const Plan& child, const std::string& gcol,
                      const Expression& agg_expr) {
    Memo memo;
    const GroupId gj = memo.Build({"f", "d"});
    const GroupId ga = memo.EnsureDerivedGroup({"f", "d"}, "agg");
    const Expression gk = ColumnValueExp(ColumnName("d", gcol));
    LogicalExpression le{.operation = LogicalOperator::kAggregation,
                         .children = {gj},
                         .target_list = {NamedExpression("a", agg_expr)},
                         .grouping_sets = {gk}};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts =
        FindRule("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{
                       .plan = child, .estimated_rows = 100000.0, .group = gj}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts.empty() ? -1.0 : alts[0].local_cost;
  };
  auto col = [](const std::string& n) {
    return ColumnValueExp(ColumnName("f", n));
  };
  auto cast = [](Expression child, std::string tgt) -> Expression {
    return std::make_shared<CastExpression>(std::move(child), std::move(tgt));
  };

  const Expression min_flag =
      AggregateExpressionExp(AggregationType::kMin, col("flag"), false);
  const Expression max_flag =
      AggregateExpressionExp(AggregationType::kMax, col("flag"), false);
  const Expression min_cast_bool = AggregateExpressionExp(
      AggregationType::kMin, cast(col("val"), "BOOL"), false);
  const Expression sum_bn_col =
      AggregateExpressionExp(AggregationType::kSum, col("bn"), false);
  const Expression sum_cast_bn = AggregateExpressionExp(
      AggregationType::kSum, cast(col("num"), "BIGNUMERIC"), false);
  const Expression sum_cast_bn_param = AggregateExpressionExp(
      AggregationType::kSum, cast(col("val"), " bignumeric (50, 12) "), false);
  const Expression sum_cast_bigdec = AggregateExpressionExp(
      AggregationType::kSum, cast(col("val"), "BIGDECIMAL"), false);
  const Expression sum_bn_add = AggregateExpressionExp(
      AggregationType::kSum,
      BinaryExpressionExp(col("bn"), BinaryOperation::kAdd, col("num")), false);
  const Expression sum_coalesce_bn = AggregateExpressionExp(
      AggregationType::kSum,
      FunctionCallExp("coalesce", {col("bn"), col("num")}), false);
  const Expression sum_bn_const = AggregateExpressionExp(
      AggregationType::kSum,
      ConstantValueExp(Value::Numeric(Numeric128::FromInt64(1, 12))), false);
  auto partial_bigdec = std::make_shared<AggregateExpression>(
      AggregationType::kSum, col("val"), false);
  partial_bigdec->SetPartialMode(PartialAggMode::kPartial);
  partial_bigdec->SetArrayElementSqlType("BIGDECIMAL(40, 10)");

  for (const std::string& gk : {std::string("id"), std::string("cat")}) {
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, min_flag),
                     agg_cost(hj_hyb, gk, min_flag));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, max_flag),
                     agg_cost(hj_hyb, gk, max_flag));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, min_cast_bool),
                     agg_cost(hj_hyb, gk, min_cast_bool));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, sum_bn_col),
                     agg_cost(hj_hyb, gk, sum_bn_col));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, sum_cast_bn),
                     agg_cost(hj_hyb, gk, sum_cast_bn));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, sum_cast_bn_param),
                     agg_cost(hj_hyb, gk, sum_cast_bn_param));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, sum_cast_bigdec),
                     agg_cost(hj_hyb, gk, sum_cast_bigdec));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, sum_bn_add),
                     agg_cost(hj_hyb, gk, sum_bn_add));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, sum_coalesce_bn),
                     agg_cost(hj_hyb, gk, sum_coalesce_bn));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, sum_bn_const),
                     agg_cost(hj_hyb, gk, sum_bn_const));
    EXPECT_DOUBLE_EQ(agg_cost(hj_mem, gk, partial_bigdec),
                     agg_cost(hj_hyb, gk, partial_bigdec));
  }

  // Admissible counterparts retain the compact GroupJoinFuse discount.
  const Expression count_flag =
      AggregateExpressionExp(AggregationType::kCount, col("flag"), false);
  const Expression sum_num =
      AggregateExpressionExp(AggregationType::kSum, col("num"), false);
  const Expression sum_cast_num = AggregateExpressionExp(
      AggregationType::kSum, cast(col("bn"), "NUMERIC"), false);
  const Expression sum_cast_i64 = AggregateExpressionExp(
      AggregationType::kSum, cast(col("bn"), "INT64"), false);
  EXPECT_LT(agg_cost(hj_mem, "id", count_flag),
            agg_cost(hj_hyb, "id", count_flag));
  EXPECT_LT(agg_cost(hj_mem, "id", sum_num), agg_cost(hj_hyb, "id", sum_num));
  EXPECT_LT(agg_cost(hj_mem, "id", sum_cast_num),
            agg_cost(hj_hyb, "id", sum_cast_num));
  EXPECT_LT(agg_cost(hj_mem, "id", sum_cast_i64),
            agg_cost(hj_hyb, "id", sum_cast_i64));

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       L12Pass2ExcludesCompoundAggregatesAndWidthMismatch) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  const std::string tn = "c2p10_t_" + sfx;
  const Schema sc(
      tn, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable(tn));

  TableStatistics st(sc);
  st.Assign(100000,
            {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 50000, {},
                                       {}, {}, {}, 0.0),
             ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 50000, {},
                                       {}, {}, {}, 0.0)},
            1, true);
  const Plan scan = std::make_shared<FullScanPlan>(*tbl, st);

  const Expression sum_v = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName(tn, "v")), false);
  const Expression sum_v_plus_1 = BinaryExpressionExp(
      sum_v, BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1})));
  const Expression having_s = BinaryExpressionExp(
      ColumnValueExp(ColumnName("", "s")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{10})));

  AggregatePayload pl_plain;
  pl_plain.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName(tn, "k")))};
  pl_plain.aggregates = {NamedExpression("s", sum_v)};
  pl_plain.estimated_groups = 50000.0;
  const Plan agg_plain = std::make_shared<HashAggregatePlan>(scan, pl_plain);

  AggregatePayload pl_plain_having = pl_plain;
  pl_plain_having.having = having_s;
  const Plan agg_plain_having =
      std::make_shared<HashAggregatePlan>(scan, pl_plain_having);

  AggregatePayload pl_compound = pl_plain;
  pl_compound.aggregates = {NamedExpression("s", sum_v_plus_1)};
  const Plan agg_compound =
      std::make_shared<HashAggregatePlan>(scan, pl_compound);

  AggregatePayload pl_compound_having = pl_compound;
  pl_compound_having.having = having_s;
  const Plan agg_compound_having =
      std::make_shared<HashAggregatePlan>(scan, pl_compound_having);

  class WideSchemaAgg final : public AggregationPlan {
   public:
    WideSchemaAgg(Plan child, AggregatePayload payload, Schema wide)
        : AggregationPlan(std::move(child), std::move(payload),
                          AggregationStrategy::kHash),
          wide_(std::move(wide)) {}
    const Schema& GetSchema() const override { return wide_; }

   private:
    Schema wide_;
  };
  const Schema wide_sc(
      "", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
           Column("extra", ValueType::kInt64)});
  const Plan agg_wide =
      std::make_shared<WideSchemaAgg>(scan, pl_plain, wide_sc);

  auto wrap_filter = [&](const Plan& p) -> Plan {
    return std::make_shared<SelectionPlan>(
        p, having_s, p->GetStats(), SelectionPlan::PrecomputedStatsTag{});
  };

  Memo memo;
  const GroupId gu = memo.Build({tn});
  const GroupId gd = memo.EnsureDerivedGroup({tn}, "down");
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = size_t{64} << 10;

  auto win_cost = [&](const Plan& up, const std::string& pcol) {
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    wf->partition_by = {ColumnValueExp(ColumnName("", pcol))};
    wf->order_by = {WindowOrderTerm{
        .expression = ColumnValueExp(ColumnName("", "s")), .ascending = true}};
    LogicalExpression wle{
        .operation = LogicalOperator::kWindow,
        .children = {gu},
        .target_list = {NamedExpression("rn", Expression(wf))}};
    return FindRule("window")
        .Apply(memo, gd, wle,
               {BestPlan{.plan = up, .estimated_rows = 50000.0, .group = gu}},
               {}, rctx)[0]
        .local_cost;
  };
  auto agg_cost = [&](const Plan& up) {
    LogicalExpression ale{
        .operation = LogicalOperator::kAggregation,
        .children = {gu},
        .target_list = {NamedExpression(
            "c", AggregateExpressionExp(AggregationType::kCount,
                                        ColumnValueExp(ColumnName("", "s")),
                                        false))},
        .grouping_sets = {ColumnValueExp(ColumnName("", "k"))}};
    return FindRule("aggregation")
        .Apply(memo, gd, ale,
               {BestPlan{.plan = up, .estimated_rows = 50000.0, .group = gu}},
               {}, rctx)[0]
        .local_cost;
  };
  auto dist_cost = [&](const Plan& up) {
    LogicalExpression dle{.operation = LogicalOperator::kDistinct,
                          .children = {gu}};
    for (const auto& alt :
         FindRule("distinct")
             .Apply(
                 memo, gd, dle,
                 {BestPlan{.plan = up, .estimated_rows = 50000.0, .group = gu}},
                 {}, rctx)) {
      if (alt.plan->NodeKind() == PlanKind::kDistinct) {
        return alt.local_cost;
      }
    }
    return -1.0;
  };

  // Plain GroupAgg (with or without internal HAVING) qualifies for Pass 2 L12.
  EXPECT_LT(win_cost(agg_plain, "k"), win_cost(wrap_filter(agg_plain), "k"));
  EXPECT_LT(win_cost(agg_plain_having, "k"),
            win_cost(wrap_filter(agg_plain_having), "k"));

  // Compound aggregates (with and without HAVING) and width-mismatched
  // aggregates fail closed across Window, GroupAgg, and Distinct.
  EXPECT_DOUBLE_EQ(win_cost(agg_compound, "k"),
                   win_cost(wrap_filter(agg_compound), "k"));
  EXPECT_DOUBLE_EQ(win_cost(agg_compound_having, "k"),
                   win_cost(wrap_filter(agg_compound_having), "k"));
  EXPECT_DOUBLE_EQ(win_cost(agg_wide, "k"),
                   win_cost(wrap_filter(agg_wide), "k"));
  EXPECT_DOUBLE_EQ(agg_cost(agg_compound), agg_cost(wrap_filter(agg_compound)));
  EXPECT_DOUBLE_EQ(agg_cost(agg_compound_having),
                   agg_cost(wrap_filter(agg_compound_having)));
  EXPECT_DOUBLE_EQ(dist_cost(agg_compound),
                   dist_cost(wrap_filter(agg_compound)));
  EXPECT_DOUBLE_EQ(dist_cost(agg_compound_having),
                   dist_cost(wrap_filter(agg_compound_having)));

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest, ImplSetOpModelsR17CompactGroupAggDelegation) {
  const std::string sfx = RandomString(8);
  TransactionContext tx = db_->BeginContext();
  auto make_scan = [&](const std::string& name, std::vector<Column> cols,
                       size_t rows, size_t ndv) -> Plan {
    const Schema sc(name + "_" + sfx, std::move(cols));
    EXPECT_EQ(db_->CreateTable(tx, sc).GetStatus(), Status::kSuccess);
    auto tbl_or = tx.GetTable(std::string(sc.Name()));
    EXPECT_EQ(tbl_or.GetStatus(), Status::kSuccess);
    TableStatistics ts(sc);
    std::vector<ColumnStats> cstats;
    cstats.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cstats.push_back(ColumnStats::FromRawParts(sc.GetColumn(i).Type(), rows,
                                                 0, ndv, {}, {}, {}, {}, 0.0));
    }
    ts.Assign(rows, std::move(cstats), 1, true);
    return std::make_shared<FullScanPlan>(*tbl_or.Value(), std::move(ts));
  };

  auto run_setop = [&](LogicalOperator op, const std::vector<Plan>& branches,
                       double rows_each, size_t budget) {
    Memo memo;
    std::vector<std::string> rels;
    std::vector<GroupId> kids;
    std::vector<BestPlan> bps;
    rels.reserve(branches.size());
    kids.reserve(branches.size());
    bps.reserve(branches.size());
    for (size_t i = 0; i < branches.size(); ++i) {
      const std::string r = "b" + std::to_string(i);
      rels.push_back(r);
      const GroupId g = memo.EnsureGroup({r});
      kids.push_back(g);
      bps.push_back(BestPlan{
          .plan = branches[i], .estimated_rows = rows_each, .group = g});
    }
    const GroupId root = memo.EnsureDerivedGroup(rels, "setop");
    LogicalExpression le{.operation = op, .children = std::move(kids)};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = budget;
    const auto alts =
        FindRule("set_operation").Apply(memo, root, le, bps, {}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts.empty() ? PlanAlternative{} : alts[0];
  };

  // Low-cardinality INTERSECT DISTINCT over (INT64, DATE): 2 * 100k rows,
  // NDV = 10 per column -> <= 100 distinct pairs per branch -> unique_rows
  // <= 200 (0 spill under 64 KiB) and discounted compact CPU (< in_rows).
  const Plan a_ok =
      make_scan("c2p12_a",
                {Column("k", ValueType::kInt64), Column("d", ValueType::kDate)},
                100000, 10);
  const Plan b_ok =
      make_scan("c2p12_b",
                {Column("k", ValueType::kInt64), Column("d", ValueType::kDate)},
                100000, 10);
  const auto inter_ok = run_setop(LogicalOperator::kIntersect, {a_ok, b_ok},
                                  100000.0, size_t{64} << 10);
  const auto union_ok = run_setop(LogicalOperator::kUnion, {a_ok, b_ok},
                                  100000.0, size_t{64} << 10);
  EXPECT_DOUBLE_EQ(inter_ok.cost_breakdown.spill_io, 0.0);
  EXPECT_DOUBLE_EQ(inter_ok.cost_breakdown.cpu, 200000.0 * 0.90);
  EXPECT_DOUBLE_EQ(union_ok.cost_breakdown.cpu, 200000.0 * 0.85);
  EXPECT_LT(union_ok.cost_breakdown.cpu, inter_ok.cost_breakdown.cpu);

  // Ineligible schemas (collated, ARRAY, kNull, mixed signedness, mismatched
  // NUMERIC scale, VECTOR) fail closed to non-R17 pricing (cpu == in_rows,
  // spill_io > 0 under 64 KiB).
  Column ci("k", ValueType::kVarChar);
  ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Plan p_ci = make_scan("c2p12_ci", {ci}, 100000, 100);
  const Plan p_arr =
      make_scan("c2p12_arr", {Column("k", ValueType::kArray)}, 100000, 100);
  const Plan p_null = std::make_shared<ValuesPlan>(
      Schema("c2p12_null", {Column("k", ValueType::kNull)}),
      std::vector<Row>{});
  Column u_col("k", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Plan p_u = make_scan("c2p12_u", {u_col}, 100000, 100);
  Column b_col("k", ValueType::kInt64);
  b_col.SetBool(true);
  const Plan p_b = make_scan("c2p12_bool", {b_col}, 100000, 2);
  const Plan p_s =
      make_scan("c2p12_s", {Column("k", ValueType::kInt64)}, 100000, 100);
  Column n1("k", ValueType::kNumeric);
  n1.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  n1.SetNumericParameters(10, 2);
  Column n2("k", ValueType::kNumeric);
  n2.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  n2.SetNumericParameters(10, 4);
  const Plan p_n1 = make_scan("c2p12_n1", {n1}, 100000, 100);
  const Plan p_n2 = make_scan("c2p12_n2", {n2}, 100000, 100);
  for (const auto& pair : std::vector<std::pair<Plan, Plan>>{{p_ci, p_ci},
                                                             {p_arr, p_arr},
                                                             {p_null, p_null},
                                                             {p_s, p_u},
                                                             {p_s, p_b},
                                                             {p_n1, p_n2}}) {
    const auto alt =
        run_setop(LogicalOperator::kIntersect, {pair.first, pair.second},
                  100000.0, size_t{64} << 10);
    EXPECT_DOUBLE_EQ(alt.cost_breakdown.cpu, 200000.0);
    EXPECT_GT(alt.cost_breakdown.spill_io, 0.0);
  }

  // > 16 columns still deduplicates onto unique_rows via OocGroupAggSink, but
  // does not receive CompactState's CPU discount.
  std::vector<Column> wide_cols;
  wide_cols.reserve(17);
  for (int i = 0; i < 17; ++i) {
    wide_cols.emplace_back("c" + std::to_string(i), ValueType::kInt64);
  }
  const Plan p_wide = make_scan("c2p12_w", wide_cols, 100000, 1);
  const auto wide_alt = run_setop(LogicalOperator::kUnion, {p_wide, p_wide},
                                  100000.0, size_t{64} << 10);
  EXPECT_DOUBLE_EQ(wide_alt.cost_breakdown.cpu, 200000.0);
  EXPECT_DOUBLE_EQ(wide_alt.cost_breakdown.spill_io, 0.0);

  // 33-way INTERSECT exceeds the 32-slot limit and falls back, while 33-way
  // UNION (1 slot) and EXCEPT (2 slots) remain R17-eligible.
  const std::vector<Plan> thirty_three(33, p_s);
  const auto inter_33 = run_setop(LogicalOperator::kIntersect, thirty_three,
                                  10000.0, size_t{256} << 10);
  const auto union_33 = run_setop(LogicalOperator::kUnion, thirty_three,
                                  10000.0, size_t{256} << 10);
  const auto except_33 = run_setop(LogicalOperator::kExcept, thirty_three,
                                   10000.0, size_t{256} << 10);
  EXPECT_DOUBLE_EQ(inter_33.cost_breakdown.cpu, 330000.0);
  EXPECT_GT(inter_33.cost_breakdown.spill_io, 0.0);
  EXPECT_DOUBLE_EQ(union_33.cost_breakdown.cpu, 330000.0 * 0.85);
  EXPECT_DOUBLE_EQ(except_33.cost_breakdown.cpu, 330000.0 * 0.90);

  // Disjoint INTERSECT still sizes spill on union of distinct rows (10k + 10k)
  // rather than the smaller intersection output estimate.
  const Plan d_a =
      make_scan("c2p12_da", {Column("k", ValueType::kInt64)}, 10000, 10000);
  const Plan d_b =
      make_scan("c2p12_db", {Column("k", ValueType::kInt64)}, 10000, 10000);
  const auto inter_big_ndv = run_setop(LogicalOperator::kIntersect, {d_a, d_b},
                                       10000.0, size_t{64} << 10);
  EXPECT_GT(inter_big_ndv.cost_breakdown.spill_io, 0.0);

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest, CountStarFormsShareZeroArgCost) {
  const ImplementationRule& rule = FindRule("aggregation");
  const Expression kcol = ColumnValueExp(ColumnName("fact", "k"));
  const Expression vcol = ColumnValueExp(ColumnName("fact", "v"));
  const Plan leaf_plan = MakeValuesLeaf("fact");
  Memo memo;
  const GroupId leaf = memo.Build({"fact"});
  const GroupId agg_g = memo.EnsureDerivedGroup({"fact"}, "agg");
  const std::vector<BestPlan> children{
      BestPlan{.plan = leaf_plan, .estimated_rows = 200.0}};

  auto local_cost = [&](Expression count_expr) -> double {
    LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {leaf},
        .target_list = {NamedExpression("c", std::move(count_expr))},
        .grouping_sets = {kcol}};
    const auto alts = rule.Apply(memo, agg_g, le, children,
                                 PhysicalProperties{}, RuleContext::Empty());
    EXPECT_FALSE(alts.empty());
    return alts.empty() ? -1.0 : alts.front().local_cost;
  };

  const double c_null_child =
      local_cost(AggregateExpressionExp(AggregationType::kCount, nullptr));
  const double c_star = local_cost(
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")));
  const double c_one = local_cost(AggregateExpressionExp(
      AggregationType::kCount, ConstantValueExp(Value(int64_t{1}))));
  const double c_col =
      local_cost(AggregateExpressionExp(AggregationType::kCount, vcol));
  const double c_null_lit = local_cost(AggregateExpressionExp(
      AggregationType::kCount, ConstantValueExp(Value())));
  const double c_distinct_one =
      local_cost(std::make_shared<AggregateExpression>(
          AggregationType::kCount, ConstantValueExp(Value(int64_t{1})),
          /*distinct=*/true));

  EXPECT_DOUBLE_EQ(c_star, c_null_child);
  EXPECT_DOUBLE_EQ(c_one, c_null_child);
  EXPECT_DOUBLE_EQ(c_col, c_null_child + 20.0);
  EXPECT_DOUBLE_EQ(c_null_lit, c_null_child + 20.0);
  EXPECT_GT(c_distinct_one, c_null_child);
}

TEST_F(ImplementationRulesTest,
       CascadesJoinCeHandlesNonEquiResidualWithoutDoubleCounting) {
  const std::string path = "join_ce_res_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(path));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("ra", {Column("k", ValueType::kInt64),
                                           Column("dt", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("rb", {Column("k", ValueType::kInt64),
                                           Column("dt", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ra", IndexSchema("idx_ra_k", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "rb", IndexSchema("idx_rb_k", {0}, {}, IndexMode::kNonUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, ra, db->GetTable(ctx, "ra"));
    ASSIGN_OR_ASSERT_FAIL(Table, rb, db->GetTable(ctx, "rb"));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          ra.Insert(ctx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
      ASSERT_SUCCESS(
          rb.Insert(ctx.txn_, Row({Value(i), Value((i * 2) + 1)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "ra"));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "rb"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  TransactionContext ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ra, ctx.GetTable("ra"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rb, ctx.GetTable("rb"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sra,
                        ctx.GetStats("ra"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, srb,
                        ctx.GetStats("rb"));

  const Expression eq = MakeEq("ra", "k", "rb", "k");
  const Expression lt =
      MakeEq("ra", "dt", "rb", "dt", BinaryOperation::kLessThan);
  const Expression gt =
      MakeEq("ra", "dt", "rb", "dt", BinaryOperation::kGreaterThan);
  const Plan pa = std::make_shared<FullScanPlan>(*ra, *sra);
  const Plan pb = std::make_shared<FullScanPlan>(*rb, *srb);

  auto eval_card = [&](const std::vector<Expression>& memo_conjs,
                       const Expression& pred,
                       const std::shared_ptr<TableStatistics>& sa,
                       const std::shared_ptr<JoinCeCache>& cache) -> double {
    Memo memo;
    std::vector<cascades::ConjunctInfo> mc;
    for (const Expression& c : memo_conjs) {
      mc.push_back(cascades::ConjunctInfo{c, {"ra", "rb"}});
    }
    const auto g_or = memo.TryBuild({"ra", "rb"}, mc);
    EXPECT_TRUE(g_or.HasValue());
    if (!g_or.HasValue()) {
      return -1.0;
    }
    const GroupId ga = memo.FindGroup({"ra"});
    const GroupId gb = memo.FindGroup({"rb"});
    const LogicalExpression le{.operation = LogicalOperator::kJoin,
                               .children = {ga, gb},
                               .predicate = pred};
    RuleContext rctx;
    rctx.transaction = &ctx;
    rctx.tables = {{"ra", ra}, {"rb", rb}};
    rctx.statistics = {{"ra", sa}, {"rb", srb}};
    rctx.ce_cache = cache;
    const auto gc = EstimateLogicalOperatorCardinality(
        memo, g_or.Value(), le,
        {BestPlan{.plan = pa, .estimated_rows = 20.0, .group = ga},
         BestPlan{.plan = pb, .estimated_rows = 20.0, .group = gb}},
        rctx);
    EXPECT_TRUE(gc.has_value());
    return gc.has_value() ? gc->rows : -1.0;
  };

  // Correlated (k, dt): all 20 matched pairs satisfy ra.dt < rb.dt (2k < 2k+1)
  // and 0 satisfy ra.dt > rb.dt; CS2 must run instead of falling back to ~10.
  const Expression eq_and_lt =
      BinaryExpressionExp(eq, BinaryOperation::kAnd, lt);
  const Expression eq_and_gt =
      BinaryExpressionExp(eq, BinaryOperation::kAnd, gt);
  EXPECT_DOUBLE_EQ(eval_card({eq, lt}, eq_and_lt, sra, nullptr), 20.0);
  EXPECT_DOUBLE_EQ(eval_card({eq, gt}, eq_and_gt, sra, nullptr), 0.0);

  // Primed cache with the residual is reused (cache hit) and stays exact.
  {
    Memo pm;
    ASSERT_SUCCESS(
        pm.TryBuild({"ra", "rb"}, {{eq, {"ra", "rb"}}, {lt, {"ra", "rb"}}})
            .GetStatus());
    RuleContext pctx;
    pctx.transaction = &ctx;
    pctx.tables = {{"ra", ra}, {"rb", rb}};
    pctx.statistics = {{"ra", sra}, {"rb", srb}};
    auto fresh_cache = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*fresh_cache, pm, {"ra", "rb"}, {eq, lt}, pctx,
                                 /*want_lp=*/true));
    EXPECT_DOUBLE_EQ(eval_card({eq, lt}, eq_and_lt, sra, fresh_cache), 20.0);
    EXPECT_EQ(fresh_cache->ce_cache.size(), 1U);
  }

  // Primed cache missing the residual must not return a stale residual-less 20.
  {
    Memo pm;
    ASSERT_SUCCESS(pm.TryBuild({"ra", "rb"}, {{eq, {"ra", "rb"}}}).GetStatus());
    RuleContext pctx;
    pctx.transaction = &ctx;
    pctx.tables = {{"ra", ra}, {"rb", rb}};
    pctx.statistics = {{"ra", sra}, {"rb", srb}};
    auto stale_cache = MakeJoinCeCache();
    ASSERT_TRUE(PrimeJoinCeCache(*stale_cache, pm, {"ra", "rb"}, {eq}, pctx,
                                 /*want_lp=*/true));
    EXPECT_DOUBLE_EQ(eval_card({eq}, eq_and_gt, sra, stale_cache), 0.0);
  }

  // IBJS fallback (CS2 stripped) applies residual selectivity once (~0.525 ->
  // ~10.5 on 20 rows), NOT squared (~5.5) when `lt` is in both memo and `pred`.
  TableStatistics no_cs2 = *sra;
  no_cs2.SetExtendedStats({});
  const auto no_cs2_ptr = std::make_shared<TableStatistics>(no_cs2);
  const double ibjs_rows = eval_card({eq, lt}, eq_and_lt, no_cs2_ptr, nullptr);
  EXPECT_GT(ibjs_rows, 8.5);
  EXPECT_LT(ibjs_rows, 12.5);

  // Unpushed single-relation and constant-false residuals must not be silently
  // dropped by join_ce (which would return the unfiltered 20.0).
  const Expression unpushed_false = BinaryExpressionExp(
      ColumnValueExp(ColumnName("ra", "dt")), BinaryOperation::kLessThan,
      ConstantValueExp(Value(int64_t{0})));
  const Expression eq_and_unpushed =
      BinaryExpressionExp(eq, BinaryOperation::kAnd, unpushed_false);
  EXPECT_LE(eval_card({eq}, eq_and_unpushed, sra, nullptr), 1.0);
  const Expression eq_and_false = BinaryExpressionExp(
      eq, BinaryOperation::kAnd, ConstantValueExp(Value(false)));
  EXPECT_DOUBLE_EQ(eval_card({eq}, eq_and_false, sra, nullptr), 0.0);
}

TEST_F(ImplementationRulesTest,
       EstimateExprEvalCostDifferentiatesFunctionCategories) {
  const Schema sc(
      "fn_t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar),
               Column("v", ValueType::kBytes)});
  const Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  Memo m;
  const GroupId g = m.Build({"fn_t"});
  const BestPlan ch{.plan = leaf, .cost = 100.0, .estimated_rows = 1000.0};
  const Expression k = ColumnValueExp(ColumnName("fn_t", "k"));
  const Expression s = ColumnValueExp(ColumnName("fn_t", "s"));
  const Expression v = ColumnValueExp(ColumnName("fn_t", "v"));
  auto call = [](std::string name, std::vector<Expression> args) -> Expression {
    return std::make_shared<FunctionCallExpression>(std::move(name),
                                                    std::move(args));
  };
  auto sel_cost = [&](Expression pred) -> double {
    const auto alts =
        FindRule("selection")
            .Apply(m, g,
                   LogicalExpression{.operation = LogicalOperator::kSelection,
                                     .children = {g},
                                     .predicate = std::move(pred)},
                   {ch}, PhysicalProperties{}, RuleContext::Empty());
    EXPECT_EQ(alts.size(), 1U);
    return alts.empty() ? -1.0 : alts[0].local_cost;
  };

  const double c_abs = sel_cost(call("ABS", {k}));
  const double c_coalesce =
      sel_cost(call("COALESCE", {k, ConstantValueExp(Value(int64_t{0}))}));
  const double c_lower = sel_cost(call("LOWER", {s}));
  const double c_substr =
      sel_cost(call("CONTAINS_SUBSTR", {s, ConstantValueExp(Value("a"))}));
  const double c_md5 = sel_cost(call("MD5", {s}));
  const double c_json =
      sel_cost(call("JSON_EXTRACT", {s, ConstantValueExp(Value("$.a"))}));
  const double c_cos = sel_cost(call("COSINE_DISTANCE", {v, v}));
  const double c_regex =
      sel_cost(call("REGEXP_CONTAINS", {s, ConstantValueExp(Value("a.*b"))}));
  const double c_udf = sel_cost(call("custom_user_udf", {s}));

  EXPECT_DOUBLE_EQ(c_abs, c_coalesce);
  EXPECT_LT(c_abs, c_lower);
  EXPECT_LT(c_lower, c_substr);
  EXPECT_LT(c_substr, c_md5);
  EXPECT_LT(c_md5, c_json);
  EXPECT_LT(c_json, c_cos);
  EXPECT_LT(c_cos, c_regex);
  EXPECT_LT(c_regex, c_udf);
}

TEST_F(ImplementationRulesTest,
       FullScanPricesPushedFilterCpuScaledByZoneMapAndDop) {
  const std::string tname = "fs_fcpu_" + RandomString(8);
  const Schema sc(tname, {Column("k", ValueType::kInt64),
                          Column("s", ValueType::kVarChar)});
  TransactionContext tx = db_->BeginContext();
  ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
  ASSERT_SUCCESS(db_->CreateIndex(
      tx, tname, IndexSchema("idx_" + tname, {0}, {1}, IndexMode::kNonUnique)));
  ASSIGN_OR_ASSERT_FAIL(Table, tbl_val, db_->GetTable(tx, tname));
  auto tbl = std::make_shared<Table>(std::move(tbl_val));
  auto st = std::make_shared<TableStatistics>(sc);
  st->Assign(20000,
             {plan_detail::MakeUniformIntRangeStats(0, 19999, 20000, 0),
              ColumnStats::FromRawParts(ValueType::kVarChar, 20000, 0, 20000,
                                        {}, {}, {}, {}, 0.0, 0.0, 1.0, 16.0)},
             0, /*is_measured=*/true);

  const Expression k = ColumnValueExp(ColumnName(tname, "k"));
  const Expression s = ColumnValueExp(ColumnName(tname, "s"));
  const Expression abs_pred = BinaryExpressionExp(
      std::make_shared<FunctionCallExpression>("ABS",
                                               std::vector<Expression>{k}),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
  const Expression regex_pred = std::make_shared<FunctionCallExpression>(
      "REGEXP_CONTAINS",
      std::vector<Expression>{s, ConstantValueExp(Value("a.*b"))});

  auto run_scan = [&](const Expression& pred, size_t dop) {
    Memo memo;
    const GroupId g =
        pred ? memo.Build({tname}, {{pred, {tname}}}) : memo.Build({tname});
    RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    rctx.effective_dop = dop;
    return FindRule("scan").Apply(memo, g, memo.Get(g).expressions.front(), {},
                                  PhysicalProperties{}, rctx);
  };

  const auto unfilt = FullScanAlts(run_scan(nullptr, 1));
  const auto cheap = FullScanAlts(run_scan(abs_pred, 1));
  const auto heavy = FullScanAlts(run_scan(regex_pred, 1));
  const auto heavy_dop4 = FullScanAlts(run_scan(regex_pred, 4));
  ASSERT_EQ(unfilt.size(), 1U);
  ASSERT_EQ(cheap.size(), 1U);
  ASSERT_EQ(heavy.size(), 1U);
  ASSERT_EQ(heavy_dop4.size(), 1U);
  EXPECT_DOUBLE_EQ(unfilt[0].cost_breakdown.cpu, 0.0);
  EXPECT_NEAR(cheap[0].cost_breakdown.cpu, 20000.0 * 3.0 * 0.05, 1e-6);
  EXPECT_NEAR(heavy[0].cost_breakdown.cpu, 20000.0 * 40.0 * 0.05, 1e-6);
  EXPECT_NEAR(
      heavy_dop4[0].cost_breakdown.cpu,
      heavy[0].cost_breakdown.cpu / cost_model::ParallelSpeedup(4, 0.85), 1e-6);
  EXPECT_DOUBLE_EQ(heavy[0].local_cost, heavy[0].cost_breakdown.startup +
                                            heavy[0].cost_breakdown.seq_io +
                                            heavy[0].cost_breakdown.cpu);

  // Unselective covering index + expensive regex symmetrically charges regex
  // CPU on the index alternative, so parallel full scan (dop=4) stays cheaper.
  const Expression broad_regex = BinaryExpressionExp(
      BinaryExpressionExp(k, BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kAnd, regex_pred);
  const auto broad_all = run_scan(broad_regex, 4);
  const auto broad_fs = FullScanAlts(broad_all);
  const auto broad_idx = IndexScanAlts(broad_all);
  ASSERT_EQ(broad_fs.size(), 1U);
  ASSERT_FALSE(broad_idx.empty());
  for (const PlanAlternative& ia : broad_idx) {
    EXPECT_NEAR(ia.cost_breakdown.cpu, 20000.0 * 40.0 * 0.05, 1e-6);
    EXPECT_LT(broad_fs[0].local_cost, ia.local_cost);
  }

  // Selective point lookup + expensive regex still prefers the index scan.
  const Expression narrow_regex = BinaryExpressionExp(
      BinaryExpressionExp(k, BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAnd, regex_pred);
  const auto narrow_all = run_scan(narrow_regex, 1);
  const auto narrow_fs = FullScanAlts(narrow_all);
  const auto narrow_idx = IndexScanAlts(narrow_all);
  ASSERT_EQ(narrow_fs.size(), 1U);
  ASSERT_FALSE(narrow_idx.empty());
  const double best_idx =
      std::ranges::min_element(narrow_idx, {}, &PlanAlternative::local_cost)
          ->local_cost;
  EXPECT_LT(best_idx, narrow_fs[0].local_cost);
  // Short-circuiting along the ranked conjunct order attenuates the trailing
  // regex CPU after selective `k = 1`.
  EXPECT_LT(narrow_fs[0].cost_breakdown.cpu,
            heavy[0].cost_breakdown.cpu * 0.25);

  ASSERT_SUCCESS(tx.Abort());

  // Non-covering index + broad regex at dop=1 also stays costlier than full
  // scan (even when UDF/regex dominates scan I/O).
  const std::string nc_name = "fs_fcpu_nc_" + RandomString(8);
  const Schema nc_sc(nc_name, {Column("k", ValueType::kInt64),
                               Column("s", ValueType::kVarChar)});
  TransactionContext ntx = db_->BeginContext();
  ASSERT_SUCCESS(db_->CreateTable(ntx, nc_sc).GetStatus());
  ASSERT_SUCCESS(db_->CreateIndex(
      ntx, nc_name,
      IndexSchema("idx_" + nc_name, {0}, {}, IndexMode::kNonUnique)));
  ASSIGN_OR_ASSERT_FAIL(Table, nc_tbl_val, db_->GetTable(ntx, nc_name));
  auto nc_tbl = std::make_shared<Table>(std::move(nc_tbl_val));
  auto nc_st = std::make_shared<TableStatistics>(nc_sc);
  nc_st->Assign(
      20000,
      {plan_detail::MakeUniformIntRangeStats(0, 19999, 20000, 0),
       ColumnStats::FromRawParts(ValueType::kVarChar, 20000, 0, 20000, {}, {},
                                 {}, {}, 0.0, 0.0, 1.0, 16.0)},
      0, /*is_measured=*/true);
  const Expression nc_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName(nc_name, "k")),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kAnd,
      std::make_shared<FunctionCallExpression>(
          "REGEXP_CONTAINS",
          std::vector<Expression>{ColumnValueExp(ColumnName(nc_name, "s")),
                                  ConstantValueExp(Value("a.*b"))}));
  Memo nc_memo;
  const GroupId nc_g = nc_memo.Build({nc_name}, {{nc_pred, {nc_name}}});
  RuleContext nc_ctx;
  nc_ctx.tables = {{nc_name, nc_tbl}};
  nc_ctx.statistics = {{nc_name, nc_st}};
  nc_ctx.effective_dop = 1;
  const auto nc_alts = FindRule("scan").Apply(
      nc_memo, nc_g, nc_memo.Get(nc_g).expressions.front(), {},
      PhysicalProperties{}, nc_ctx);
  const auto nc_fs = FullScanAlts(nc_alts);
  const auto nc_idx = IndexScanAlts(nc_alts);
  ASSERT_EQ(nc_fs.size(), 1U);
  ASSERT_FALSE(nc_idx.empty());
  for (const PlanAlternative& ia : nc_idx) {
    EXPECT_LT(nc_fs[0].local_cost, ia.local_cost);
  }
  ASSERT_SUCCESS(ntx.Abort());

  // TLCS ZoneMap block skipping scales pushed-down filter CPU by surviving
  // fraction (0 matching blocks -> 0.05 floor vs all matching -> 1.0).
  const std::string zm_name = "fs_fcpu_zm_" + RandomString(8);
  {
    TransactionContext wtx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(wtx,
                         Schema(zm_name, {Column("k", ValueType::kInt64),
                                          Column("p", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, zt, db_->GetTable(wtx, zm_name));
    const std::string pad(40, 'p');
    for (int64_t i = 0; i < 6000; ++i) {
      ASSERT_SUCCESS(
          zt.Insert(wtx.txn_, Row({Value(i), Value(std::string(pad))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  {
    TransactionContext stx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CompactTableToTlcs(stx, zm_name, false, true, false));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  {
    TransactionContext rtx = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, zt, rtx.GetTable(zm_name));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, zst,
                          rtx.GetStats(zm_name));
    ASSERT_NE(zt->GetBackingTlcsStore(), nullptr);
    auto zm_cpu = [&](BinaryOperation op) -> double {
      const Expression pred =
          BinaryExpressionExp(ColumnValueExp(ColumnName(zm_name, "k")), op,
                              ConstantValueExp(Value(int64_t{0})));
      Memo memo;
      const GroupId g = memo.Build({zm_name}, {{pred, {zm_name}}});
      RuleContext rctx;
      rctx.transaction = &rtx;
      rctx.tables = {{zm_name, zt}};
      rctx.statistics = {{zm_name, zst}};
      rctx.effective_dop = 1;
      const auto alts = FullScanAlts(
          FindRule("scan").Apply(memo, g, memo.Get(g).expressions.front(), {},
                                 PhysicalProperties{}, rctx));
      EXPECT_EQ(alts.size(), 1U);
      return alts.empty() ? -1.0 : alts[0].cost_breakdown.cpu;
    };
    const double miss_cpu = zm_cpu(BinaryOperation::kLessThan);
    const double hit_cpu = zm_cpu(BinaryOperation::kGreaterThanEquals);
    EXPECT_NEAR(miss_cpu, 6000.0 * 0.05 * 0.05, 1e-6);
    EXPECT_NEAR(hit_cpu, 6000.0 * 1.0 * 0.05, 1e-6);
    ASSERT_SUCCESS(rtx.Abort());
  }
}

struct CustomStatsStubPlan final : public PlanBase {
  Schema sc;
  TableStatistics ts;
  CustomStatsStubPlan(Schema s, TableStatistics t)
      : sc(std::move(s)), ts(std::move(t)) {}
  PlanKind NodeKind() const noexcept override { return PlanKind::kValues; }
  const Table* ScanSource() const override { return nullptr; }
  const Schema& GetSchema() const override { return sc; }
  const TableStatistics& GetStats() const override { return ts; }
  size_t AccessRowCount() const override { return ts.LiveRows(); }
  size_t EmitRowCount() const override { return ts.LiveRows(); }
  void Dump(std::ostream& o, int) const override { o << sc.Name(); }
  std::string ToString() const override { return std::string(sc.Name()); }
};

TEST_F(ImplementationRulesTest,
       IndexJoinUsesHistogramSelectivityForTrailingRange) {
  const std::string rname = "ij_rng_" + RandomString(8);
  const Schema rsc(
      rname, {Column("k", ValueType::kInt64), Column("dt", ValueType::kInt64),
              Column("p", ValueType::kInt64)});
  TransactionContext tx = db_->BeginContext();
  ASSERT_SUCCESS(db_->CreateTable(tx, rsc).GetStatus());
  ASSERT_SUCCESS(db_->CreateIndex(
      tx, rname,
      IndexSchema("idx_" + rname, {0, 1}, {}, IndexMode::kNonUnique)));
  ASSIGN_OR_ASSERT_FAIL(Table, rtbl_val, db_->GetTable(tx, rname));
  auto rtbl = std::make_shared<Table>(std::move(rtbl_val));
  auto rst = std::make_shared<TableStatistics>(rsc);
  rst->Assign(100000,
              {plan_detail::MakeUniformIntRangeStats(0, 99, 100000, 0),
               plan_detail::MakeUniformIntRangeStats(0, 999, 100000, 0),
               plan_detail::MakeUniformIntRangeStats(0, 999, 100000, 0)},
              /*layout_generation=*/1, /*is_measured=*/true);
  IndexStats rst_idx;
  rst_idx.index_name = rtbl->GetIndex(0).sc_.name_;
  rst_idx.kind = IndexStatKind::kLsm;
  rst_idx.root_pid = static_cast<uint64_t>(rtbl->GetIndex(0).Root());
  rst_idx.entry_count = 100000;
  rst_idx.live_entries = 100000;
  rst_idx.has_clustering_stats = true;
  rst_idx.clustering_factor_val = 1.0;
  rst->SetIndexStats({rst_idx});

  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("dt", ValueType::kInt64)});
  const Plan rplan = std::make_shared<FullScanPlan>(*rtbl, *rst);
  auto lookup_cost = [&](int64_t dt_lo, int64_t dt_hi, bool measured,
                         bool contradictory = false,
                         bool grew_from_empty = false) -> double {
    TableStatistics lst(lsc);
    if (grew_from_empty) {
      const auto empty = ColumnStats::FromRawParts(ValueType::kInt64, 0, 0, 0,
                                                   {}, {}, {}, {}, 0.0);
      lst.Assign(0, {empty, empty});
      lst.SetModificationCount(10);
    } else if (measured) {
      lst.Assign(10,
                 {plan_detail::MakeUniformIntRangeStats(0, 99, 10, 0),
                  plan_detail::MakeUniformIntRangeStats(dt_lo, dt_hi, 10, 0)},
                 /*layout_generation=*/1, /*is_measured=*/true);
    } else {
      lst.Assign(
          10, {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64)},
          /*layout_generation=*/0, /*is_measured=*/false);
    }
    const Plan lplan =
        std::make_shared<CustomStatsStubPlan>(lsc, std::move(lst));
    Expression pred = BinaryExpressionExp(
        MakeEq("l", "k", rname, "k"), BinaryOperation::kAnd,
        MakeEq(rname, "dt", "l", "dt", BinaryOperation::kGreaterThan));
    if (contradictory) {
      pred = BinaryExpressionExp(
          pred, BinaryOperation::kAnd,
          MakeEq(rname, "dt", "l", "dt", BinaryOperation::kLessThan));
    }
    Memo memo;
    const GroupId g = memo.Build({"l", rname}, {{pred, {"l", rname}}});
    const GroupId gl = memo.FindGroup({"l"});
    const GroupId gr = memo.FindGroup({rname});
    const LogicalExpression le{.operation = LogicalOperator::kJoin,
                               .children = {gl, gr},
                               .predicate = pred};
    RuleContext rctx;
    rctx.tables = {{rname, rtbl}};
    rctx.statistics = {{rname, rst}};
    const auto alts =
        FindRule("index_join")
            .Apply(
                memo, g, le,
                {BestPlan{.plan = lplan, .estimated_rows = 10.0, .group = gl},
                 BestPlan{
                     .plan = rplan, .estimated_rows = 100000.0, .group = gr}},
                PhysicalProperties{}, rctx);
    EXPECT_EQ(alts.size(), 1U);
    return alts.empty() ? -1.0 : alts[0].local_cost;
  };

  // r.dt in [0, 999]: l.dt in [990, 999] is ~0.5% selective, unmeasured falls
  // back to 1/3, l.dt in [0, 9] is ~99.5% selective.
  const double c_sel = lookup_cost(990, 999, /*measured=*/true);
  const double c_unmeas = lookup_cost(990, 999, /*measured=*/false);
  const double c_broad = lookup_cost(0, 9, /*measured=*/true);
  const double c_empty =
      lookup_cost(0, 999, /*measured=*/true, /*contradictory=*/true);
  EXPECT_DOUBLE_EQ(
      lookup_cost(990, 999, /*measured=*/true,
                  /*contradictory=*/false, /*grew_from_empty=*/true),
      c_unmeas);
  EXPECT_LT(c_sel, c_unmeas * 0.25);
  EXPECT_LT(c_unmeas * 1.5, c_broad);
  EXPECT_LE(c_empty, c_sel);

  // Both interval bounds have the same marginal histograms. The paired
  // sample distinguishes positive spans from inverted and empty spans.
  const auto interval_fetch = [&](std::vector<Row> sample, bool inclusive,
                                  bool elide_upper = false) {
    const Schema sc(
        "l", {Column("k", ValueType::kInt64), Column("lo", ValueType::kInt64),
              Column("hi", ValueType::kInt64)});
    TableStatistics st(sc);
    const auto bounds = plan_detail::MakeUniformIntRangeStats(0, 999, 1000, 0);
    st.Assign(
        1000,
        {plan_detail::MakeUniformIntRangeStats(0, 99, 1000, 0), bounds, bounds},
        1, true);
    st.SetRowSampleForTesting(std::move(sample),
                              {static_cast<uint8_t>(elide_upper ? 4 : 0)});
    const Plan left = std::make_shared<CustomStatsStubPlan>(sc, std::move(st));
    using enum BinaryOperation;
    const auto pred =
        CombineConjuncts({MakeEq("l", "k", rname, "k"),
                          MakeEq(rname, "dt", "l", "lo",
                                 inclusive ? kGreaterThanEquals : kGreaterThan),
                          MakeEq(rname, "dt", "l", "hi",
                                 inclusive ? kLessThanEquals : kLessThan)});
    Memo memo;
    const GroupId g = memo.Build({"l", rname}, {{pred, {"l", rname}}});
    const GroupId gl = memo.FindGroup({"l"});
    const GroupId gr = memo.FindGroup({rname});
    const LogicalExpression le{.operation = LogicalOperator::kJoin,
                               .children = {gl, gr},
                               .predicate = pred};
    RuleContext ctx;
    ctx.tables = {{rname, rtbl}};
    ctx.statistics = {{rname, rst}};
    ctx.cardinality_override = 1000.0;
    const auto alts =
        FindRule("index_join")
            .Apply(
                memo, g, le,
                {BestPlan{.plan = left, .estimated_rows = 1000.0, .group = gl},
                 BestPlan{
                     .plan = rplan, .estimated_rows = 100000.0, .group = gr}},
                PhysicalProperties{}, ctx);
    EXPECT_EQ(alts.size(), 1U);
    return alts.empty() ? -1.0 : alts[0].cost_breakdown.rand_io;
  };
  const Value zero(int64_t{0});
  const Value max(int64_t{999});
  const Row full{zero, zero, max};
  const Row inverted{zero, max, zero};
  const Row missing{zero, Value(), max};

  const double all = interval_fetch({full}, true);
  const double mixed = interval_fetch({full, inverted, missing}, true);
  const double empty = interval_fetch({inverted}, true);
  const double fallback = interval_fetch({}, false);

  EXPECT_GT(all, 0.0);
  EXPECT_NEAR(mixed / all, 1.0 / 3.0, 0.01);
  EXPECT_LT(empty, all * 0.01);
  EXPECT_LT(interval_fetch({full}, false), all);
  EXPECT_GT(fallback, all * 0.1);
  EXPECT_LT(fallback, all * 0.4);
  EXPECT_DOUBLE_EQ(interval_fetch({inverted}, false, true), fallback);

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest, FreeJoinPreGateIncludesBinaryRowWidthAndSpill) {
  auto make_wide_edge = [](const std::string& name, size_t rows,
                           double pad_avg_w) -> Plan {
    const Schema sc(name, {Column("src", ValueType::kInt64),
                           Column("dst", ValueType::kInt64),
                           Column("pad", ValueType::kVarChar)});
    TableStatistics ts(sc);
    std::vector<ValueFrequency> lo_vf{{.value = Value(int64_t{0}), .count = 1}};
    std::vector<ValueFrequency> hi_vf{
        {.value = Value(int64_t{199}), .count = 1}};
    ts.Assign(
        rows,
        {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, 200, {}, lo_vf,
                                   hi_vf, {}, 0.0, 0.0, 5.0, 8.0, 0,
                                   /*norms_exact_upper=*/true,
                                   /*is_measured=*/true),
         ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, 200, {}, lo_vf,
                                   hi_vf, {}, 0.0, 0.0, 5.0, 8.0, 0,
                                   /*norms_exact_upper=*/true,
                                   /*is_measured=*/true),
         ColumnStats::FromRawParts(ValueType::kVarChar, rows, 0, 200, {}, {},
                                   {}, {}, 0.0, 0.0, 0.0, pad_avg_w, 0,
                                   /*norms_exact_upper=*/false,
                                   /*is_measured=*/true)},
        /*layout_generation=*/1, /*is_measured=*/true);
    return std::make_shared<CustomStatsStubPlan>(sc, std::move(ts));
  };

  auto run_tri = [&](double pad_w, double full_lp_ub) {
    const Plan e1 = make_wide_edge("w1", 1000, pad_w);
    const Plan e2 = make_wide_edge("w2", 1000, pad_w);
    const Plan e3 = make_wide_edge("w3", 1000, pad_w);
    const auto e12 = std::make_shared<ProductPlan>(
        e1, std::vector<ColumnName>{ColumnName("w1", "dst")}, e2,
        std::vector<ColumnName>{ColumnName("w2", "src")},
        HashJoinMode::kInMemory, JoinKind::kInner);
    e12->ApplyJoinCardinality(10000, std::nullopt, std::nullopt, false, false);
    const Expression root_pred = BinaryExpressionExp(
        MakeEq("w2", "dst", "w3", "src"), BinaryOperation::kAnd,
        MakeEq("w3", "dst", "w1", "src"));
    return TryBuildFreeJoinPlan(
        e12, e3, root_pred, 500.0, full_lp_ub,
        /*external_binary_inter_ub=*/10000.0, /*binary_dop_factor=*/1.0,
        /*has_cached_distinct_trie_ub=*/true, std::nullopt, nullptr,
        /*operator_memory_budget_bytes=*/static_cast<double>(size_t{64} << 20));
  };

  // 1. Wide-row cyclic triangle: binary intermediate/build steps scale with
  //    row width just like FreeJoin atoms and `JoinAlternatives`.
  const auto narrow = run_tri(16.0, 4000.0);
  const auto wide = run_tri(2048.0, 4000.0);
  ASSERT_TRUE(narrow.has_value());
  ASSERT_TRUE(wide.has_value());
  EXPECT_GT(wide->binary_inter_cost, narrow->binary_inter_cost * 3.0);
  // With `full_lp_ub = 18000`, FreeJoin was wrongly rejected without binary
  // width scaling (since wide `fj_cost` ~39k exceeded unscaled `bin_cost` ~15k)
  // but is accepted once binary steps account for row width (~75k).
  EXPECT_TRUE(run_tri(2048.0, 18000.0).has_value());

  // 2. Spilling bushy 4-cycle: when binary intermediates (12000 x 64B = 768 KB)
  //    spill past a 512 KiB budget while all 4 FreeJoin atoms stay resident
  //    (~398 KB), FreeJoin flips from rejected (at 64 MiB) to accepted, and is
  //    still rejected when the budget drops below FreeJoin's own footprint.
  auto make_narrow_edge = [](const std::string& name) -> Plan {
    const Schema sc(name, {Column("src", ValueType::kInt64),
                           Column("dst", ValueType::kInt64)});
    TableStatistics ts(sc);
    std::vector<ValueFrequency> lo_vf{{.value = Value(int64_t{0}), .count = 1}};
    std::vector<ValueFrequency> hi_vf{
        {.value = Value(int64_t{199}), .count = 1}};
    ts.Assign(1000,
              {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 200, {},
                                         lo_vf, hi_vf, {}, 0.0, 0.0, 5.0, 8.0,
                                         0, true, true),
               ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 200, {},
                                         lo_vf, hi_vf, {}, 0.0, 0.0, 5.0, 8.0,
                                         0, true, true)},
              /*layout_generation=*/1, /*is_measured=*/true);
    return std::make_shared<CustomStatsStubPlan>(sc, std::move(ts));
  };
  const Plan q1 = make_narrow_edge("q1");
  const Plan q2 = make_narrow_edge("q2");
  const Plan q3 = make_narrow_edge("q3");
  const Plan q4 = make_narrow_edge("q4");
  const auto q12 = std::make_shared<ProductPlan>(
      q1, std::vector<ColumnName>{ColumnName("q1", "dst")}, q2,
      std::vector<ColumnName>{ColumnName("q2", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  q12->ApplyJoinCardinality(12000, std::nullopt, std::nullopt, false, false);
  const auto q34 = std::make_shared<ProductPlan>(
      q3, std::vector<ColumnName>{ColumnName("q3", "dst")}, q4,
      std::vector<ColumnName>{ColumnName("q4", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  q34->ApplyJoinCardinality(12000, std::nullopt, std::nullopt, false, false);
  const Expression q_pred = BinaryExpressionExp(
      MakeEq("q2", "dst", "q3", "src"), BinaryOperation::kAnd,
      MakeEq("q4", "dst", "q1", "src"));
  auto run_quad = [&](size_t budget_bytes) {
    return TryBuildFreeJoinPlan(
        q12, q34, q_pred, 500.0, /*external_full_lp_ub=*/120000.0,
        /*external_binary_inter_ub=*/12000.0, /*binary_dop_factor=*/1.0,
        /*has_cached_distinct_trie_ub=*/true, std::nullopt, nullptr,
        static_cast<double>(budget_bytes));
  };
  EXPECT_FALSE(run_quad(size_t{64} << 20).has_value());
  const auto mid = run_quad(size_t{512} << 10);
  ASSERT_TRUE(mid.has_value());
  EXPECT_DOUBLE_EQ(mid->spill_io_cost, 0.0);
  EXPECT_FALSE(run_quad(size_t{64} << 10).has_value());
}

TEST_F(ImplementationRulesTest,
       DefaultOperatorMemoryBudgetUnifiesFivePlannerSites) {
  struct BudgetGuard {
    size_t prev_q{QueryMemoryBudget::Global().Limit()};
    bool prev_spill{ProcessMemoryBudget::Global().AlwaysSpillEnabled()};
    ~BudgetGuard() {
      QueryMemoryBudget::Global().ResetForTest(prev_q);
      ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_spill);
    }
  } guard;

  const std::string tn = "r2p122_" + RandomString(6);
  const Schema sc(
      tn, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  TableStatistics ts(sc);
  ts.Assign(
      100000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 100000, {}, {},
                                 {}, {}, 0.0, 0.0, 1.0, 8.0, 0, true, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 100000, {}, {},
                                 {}, {}, 0.0, 0.0, 1.0, 8.0, 0, true, true)},
      /*layout_generation=*/1, /*is_measured=*/true);
  const Plan leaf = std::make_shared<CustomStatsStubPlan>(sc, ts);

  // 16 MiB query limit split across 4 concurrent blocking ops -> 4 MiB default
  // (whereas static 64 MiB ignored both the query limit and concurrency split).
  QueryMemoryBudget::Global().ResetForTest(size_t{16} << 20);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(false);
  RuleContext rctx;
  rctx.effective_dop = 1;
  rctx.operator_memory_budget_bytes = 0;
  rctx.concurrent_blocking_ops = 4;
  constexpr size_t kExpected4MiB = size_t{4} << 20;

  Memo memo;
  const GroupId g = memo.Build({tn});
  const GroupId gs = memo.EnsureDerivedGroup({tn}, "sort");
  const LogicalExpression sort_le{
      .operation = LogicalOperator::kSort,
      .children = {g},
      .target_list = {
          NamedExpression("v", ColumnValueExp(ColumnName(tn, "v")))},
      .sort_ascending = {true}};
  const auto sort_4m = FindRule("sort").Apply(
      memo, gs, sort_le,
      {BestPlan{.plan = leaf, .estimated_rows = 10000.0, .group = g}}, {},
      rctx);
  ASSERT_EQ(sort_4m.size(), 1U);
  EXPECT_EQ(static_cast<const SortPlan&>(*sort_4m[0].plan)
                .Memory()
                .memory_budget_bytes,
            kExpected4MiB);

  const GroupId ga = memo.EnsureDerivedGroup({tn}, "agg");
  const LogicalExpression agg_le{
      .operation = LogicalOperator::kAggregation,
      .children = {g},
      .target_list = {NamedExpression(
          "s",
          AggregateExpressionExp(AggregationType::kSum,
                                 ColumnValueExp(ColumnName(tn, "v")), false))},
      .grouping_sets = {ColumnValueExp(ColumnName(tn, "k"))}};
  const auto agg_4m =
      FindRule("aggregation")
          .Apply(
              memo, ga, agg_le,
              {BestPlan{.plan = leaf, .estimated_rows = 100000.0, .group = g}},
              {}, rctx);
  size_t found_agg_budget = 0;
  for (const auto& alt : agg_4m) {
    if (alt.plan->NodeKind() == PlanKind::kAggregation) {
      const auto& ap = static_cast<const AggregationPlan&>(*alt.plan);
      if (ap.Strategy() == AggregationStrategy::kHash) {
        found_agg_budget = ap.Memory().memory_budget_bytes;
      }
    }
  }
  EXPECT_EQ(found_agg_budget, kExpected4MiB);

  // Under AlwaysSpillEnabled, all 5 sites observe the 256 KiB spill default:
  // 100k x 64B = 6.4 MiB exceeds 256 KiB (but was well under static 64 MiB).
  auto run_join_mode = [&](bool always_spill) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(always_spill);
    QueryMemoryBudget::Global().ResetForTest(0);
    RuleContext jctx;
    jctx.effective_dop = 1;
    jctx.operator_memory_budget_bytes = 0;
    jctx.concurrent_blocking_ops = 1;
    const std::string rn = tn + "_r";
    const Schema rsc(rn, {Column("k", ValueType::kInt64)});
    TableStatistics rts(rsc);
    rts.Assign(
        100000,
        {ColumnStats::FromRawParts(ValueType::kInt64, 100000, 0, 100000, {}, {},
                                   {}, {}, 0.0, 0.0, 1.0, 8.0, 0, true, true)},
        /*layout_generation=*/1, /*is_measured=*/true);
    const Plan rleaf = std::make_shared<CustomStatsStubPlan>(rsc, rts);
    Memo jm;
    const GroupId jj =
        jm.Build({tn, rn}, {{MakeEq(tn, "k", rn, "k"), {tn, rn}}});
    const GroupId jl = jm.FindGroup({tn});
    const GroupId jr = jm.FindGroup({rn});
    const LogicalExpression jle{.operation = LogicalOperator::kJoin,
                                .children = {jl, jr},
                                .predicate = MakeEq(tn, "k", rn, "k")};
    const auto alts =
        FindRule("hash_join")
            .Apply(
                jm, jj, jle,
                {BestPlan{
                     .plan = leaf, .estimated_rows = 100000.0, .group = jl},
                 BestPlan{
                     .plan = rleaf, .estimated_rows = 100000.0, .group = jr}},
                {}, jctx);
    EXPECT_FALSE(alts.empty());
    return static_cast<const ProductPlan&>(*alts[0].plan).GetHashJoinMode();
  };
  EXPECT_EQ(run_join_mode(false), HashJoinMode::kInMemory);
  EXPECT_EQ(run_join_mode(true), HashJoinMode::kHybrid);

  // ImplWindow: 100k x 64B = 6.4 MiB switches to spill-capable under 4 MiB or
  // AlwaysSpill (256 KiB), whereas 64 MiB kept it buffered.
  auto run_window_spill = [&](size_t qlim, size_t ops, bool always_spill) {
    QueryMemoryBudget::Global().ResetForTest(qlim);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(always_spill);
    RuleContext wctx;
    wctx.effective_dop = 1;
    wctx.operator_memory_budget_bytes = 0;
    wctx.concurrent_blocking_ops = ops;
    auto wf = std::make_shared<WindowFunctionCallExpression>();
    wf->function = "ROW_NUMBER";
    wf->partition_by = {ColumnValueExp(ColumnName(tn, "k"))};
    const GroupId gw = memo.EnsureDerivedGroup({tn}, "win");
    const LogicalExpression wle{
        .operation = LogicalOperator::kWindow,
        .children = {g},
        .target_list = {NamedExpression("rn", Expression(wf))}};
    const auto alts = FindRule("window").Apply(
        memo, gw, wle,
        {BestPlan{.plan = leaf, .estimated_rows = 100000.0, .group = g}}, {},
        wctx);
    EXPECT_EQ(alts.size(), 1U);
    return static_cast<const WindowPlan&>(*alts[0].plan).SpillCapable();
  };
  EXPECT_FALSE(run_window_spill(0, 1, false));
  EXPECT_TRUE(run_window_spill(size_t{16} << 20, 4, false));
  EXPECT_TRUE(run_window_spill(0, 1, true));

  // Agg-TopN (L16) with memory_budget_bytes == 0 falls back to
  // DefaultPlannerOperatorMemoryBudgetBytes instead of 64 MiB: 10k x 64B =
  // 640 KiB fits at 64 MiB (discounted) and exceeds 256 KiB under AlwaysSpill.
  AggregatePayload pl_zero;
  pl_zero.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName(tn, "k")))};
  pl_zero.aggregates = {NamedExpression(
      "s", AggregateExpressionExp(AggregationType::kSum,
                                  ColumnValueExp(ColumnName(tn, "v")), false))};
  pl_zero.estimated_groups = 10000.0;
  pl_zero.memory.memory_budget_bytes = 0;
  pl_zero.memory.estimated_row_bytes = 64;
  const Plan agg_zero = std::make_shared<HashAggregatePlan>(leaf, pl_zero);
  auto run_topn = [&](bool always_spill) {
    QueryMemoryBudget::Global().ResetForTest(0);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(always_spill);
    RuleContext tctx;
    tctx.effective_dop = 1;
    tctx.operator_memory_budget_bytes = 0;
    const GroupId gt = memo.EnsureDerivedGroup({tn}, "topn");
    const LogicalExpression tle{.operation = LogicalOperator::kTopN,
                                .children = {g},
                                .target_list = {NamedExpression(
                                    "s", ColumnValueExp(ColumnName("", "s")))},
                                .sort_ascending = {false},
                                .limit_count = 100,
                                .limit_offset = 0};
    const auto alts = FindRule("topn").Apply(
        memo, gt, tle,
        {BestPlan{.plan = agg_zero, .estimated_rows = 10000.0, .group = g}}, {},
        tctx);
    EXPECT_EQ(alts.size(), 1U);
    return alts[0].local_cost;
  };
  EXPECT_LT(run_topn(false), run_topn(true));
}

TEST_F(ImplementationRulesTest,
       FreeJoinPreGateAlignsBinaryCpuProbeWidthBudgetSpillAndSanityRatio) {
  struct BudgetGuard {
    size_t prev_q{QueryMemoryBudget::Global().Limit()};
    bool prev_spill{ProcessMemoryBudget::Global().AlwaysSpillEnabled()};
    ~BudgetGuard() {
      QueryMemoryBudget::Global().ResetForTest(prev_q);
      ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_spill);
    }
  } guard;

  auto make_edge = [](const std::string& name, size_t rows,
                      double pad_w) -> Plan {
    const Schema sc(name, {Column("src", ValueType::kInt64),
                           Column("dst", ValueType::kInt64),
                           Column("pad", ValueType::kVarChar)});
    TableStatistics ts(sc);
    ts.Assign(
        rows,
        {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, 200, {}, {}, {},
                                   {}, 0.0, 0.0, 5.0, 8.0, 0, true, true),
         ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, 200, {}, {}, {},
                                   {}, 0.0, 0.0, 5.0, 8.0, 0, true, true),
         ColumnStats::FromRawParts(ValueType::kVarChar, rows, 0, 200, {}, {},
                                   {}, {}, 0.0, 0.0, 0.0, pad_w, 0, false,
                                   true)},
        /*layout_generation=*/1, /*is_measured=*/true);
    return std::make_shared<CustomStatsStubPlan>(sc, std::move(ts));
  };

  auto build_tri = [&](double pad_w, size_t e12_rows, double root_est,
                       double full_lp_ub, double bin_inter_ub,
                       double budget_bytes, const RuleContext* rctx = nullptr) {
    const Plan e1 = make_edge("a", 1000, pad_w);
    const Plan e2 = make_edge("b", 1000, pad_w);
    const Plan e3 = make_edge("c", 1000, pad_w);
    const auto e12 = std::make_shared<ProductPlan>(
        e1, std::vector<ColumnName>{ColumnName("a", "dst")}, e2,
        std::vector<ColumnName>{ColumnName("b", "src")},
        HashJoinMode::kInMemory, JoinKind::kInner);
    e12->ApplyJoinCardinality(e12_rows, std::nullopt, std::nullopt, false,
                              false);
    const Expression pred = BinaryExpressionExp(MakeEq("b", "dst", "c", "src"),
                                                BinaryOperation::kAnd,
                                                MakeEq("c", "dst", "a", "src"));
    return TryBuildFreeJoinPlan(e12, e3, pred, root_est, full_lp_ub,
                                bin_inter_ub, /*binary_dop_factor=*/1.0,
                                /*has_cached_distinct_trie_ub=*/true,
                                std::nullopt, nullptr, budget_bytes, {}, rctx);
  };

  // (a) BinaryStep charges probe_rows CPU and only excess inter_rows emit:
  // two non-expanding root outputs (100 vs 500 <= 1000 + 10000) yield equal
  // binary_inter_cost matching JoinAlternatives, not hash_probe_row * inter.
  const auto r100 = build_tri(16.0, 10000, 100.0, 2000.0, 0.0,
                              static_cast<double>(size_t{64} << 20));
  const auto r500 = build_tri(16.0, 10000, 500.0, 2000.0, 0.0,
                              static_cast<double>(size_t{64} << 20));
  ASSERT_TRUE(r100.has_value());
  ASSERT_TRUE(r500.has_value());
  EXPECT_DOUBLE_EQ(r100->binary_inter_cost, r500->binary_inter_cost);
  const auto& w = cost_model::kDefaultWeights;
  const double expected_bin =
      ((1000.0 * w.hash_build_row) + (1000.0 * w.hash_probe_row) +
       (8000.0 * w.seq_row_scan)) +
      ((1000.0 * w.hash_build_row) + (10000.0 * w.hash_probe_row));
  EXPECT_DOUBLE_EQ(r100->binary_inter_cost, expected_bin);

  // (b) FreeJoin probe cost scales with WidthScale(row_bytes): adding 1000
  // probe rows on wide atoms (2080 B) costs sqrt(2080/128)x more than narrow.
  const auto n_lo = build_tri(16.0, 10000, 100.0, 2000.0, 0.0,
                              static_cast<double>(size_t{64} << 20));
  const auto n_hi = build_tri(16.0, 10000, 100.0, 3000.0, 0.0,
                              static_cast<double>(size_t{64} << 20));
  const auto w_lo = build_tri(2048.0, 10000, 100.0, 2000.0, 0.0,
                              static_cast<double>(size_t{64} << 20));
  const auto w_hi = build_tri(2048.0, 10000, 100.0, 3000.0, 0.0,
                              static_cast<double>(size_t{64} << 20));
  ASSERT_TRUE(n_lo && n_hi && w_lo && w_hi);
  const double narrow_delta = n_hi->free_join_cost - n_lo->free_join_cost;
  const double wide_delta = w_hi->free_join_cost - w_lo->free_join_cost;
  EXPECT_NEAR(narrow_delta, 1000.0 * w.hash_probe_row, 1e-6);
  EXPECT_NEAR(wide_delta, 1000.0 * w.hash_probe_row * std::sqrt(2080.0 / 128.0),
              1e-3);

  // (c) operator_memory_budget_bytes == 0 resolves via DefaultPlanner /
  // Global().Limit() / 4 and AlwaysSpillEnabled (instead of infinite), and
  // RuleContext provides row width fallback for unmeasured plans.
  QueryMemoryBudget::Global().ResetForTest(0);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);  // 256 KiB
  // 3 narrow atoms x 1000 rows x (64 + 8 + 24*1.15) ~= 299 KiB > 256 KiB.
  EXPECT_FALSE(build_tri(16.0, 10000, 100.0, 2000.0, 0.0, 0.0).has_value());
  RuleContext roomy_ctx;
  roomy_ctx.operator_memory_budget_bytes = size_t{64} << 20;
  EXPECT_TRUE(
      build_tri(16.0, 10000, 100.0, 2000.0, 0.0, 0.0, &roomy_ctx).has_value());
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(false);
  // Global query limit 512 KiB -> /4 = 128 KiB -> resident tries exceed grant.
  QueryMemoryBudget::Global().ResetForTest(size_t{512} << 10);
  EXPECT_FALSE(build_tri(16.0, 10000, 100.0, 2000.0, 0.0, 0.0).has_value());
  QueryMemoryBudget::Global().ResetForTest(0);

  // (c) eff_bin_inter propagates into bin_spill_io on a bushy 4-cycle when the
  // sibling intermediate exceeds the budget (450 KiB fits all 4 atoms ~398 KiB,
  // while 9000 x 64 B = 576 KiB spills and proportionally spills
  // eff_bin_inter).
  const Plan q1 = make_edge("qa", 1000, 16.0);
  const Plan q2 = make_edge("qb", 1000, 16.0);
  const Plan q3 = make_edge("qc", 1000, 16.0);
  const Plan q4 = make_edge("qd", 1000, 16.0);
  const auto q12 = std::make_shared<ProductPlan>(
      q1, std::vector<ColumnName>{ColumnName("qa", "dst")}, q2,
      std::vector<ColumnName>{ColumnName("qb", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  q12->ApplyJoinCardinality(9000, std::nullopt, std::nullopt, false, false);
  const auto q34 = std::make_shared<ProductPlan>(
      q3, std::vector<ColumnName>{ColumnName("qc", "dst")}, q4,
      std::vector<ColumnName>{ColumnName("qd", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  q34->ApplyJoinCardinality(9000, std::nullopt, std::nullopt, false, false);
  const Expression q_pred = BinaryExpressionExp(
      MakeEq("qb", "dst", "qc", "src"), BinaryOperation::kAnd,
      MakeEq("qd", "dst", "qa", "src"));
  const auto quad_roomy = TryBuildFreeJoinPlan(
      q12, q34, q_pred, 500.0, 2000.0, 50000.0, 1.0, true, std::nullopt,
      nullptr, static_cast<double>(size_t{64} << 20));
  const auto quad_tight_lo = TryBuildFreeJoinPlan(
      q12, q34, q_pred, 500.0, 2000.0, 10000.0, 1.0, true, std::nullopt,
      nullptr, static_cast<double>(size_t{450} << 10));
  const auto quad_tight_hi = TryBuildFreeJoinPlan(
      q12, q34, q_pred, 500.0, 2000.0, 50000.0, 1.0, true, std::nullopt,
      nullptr, static_cast<double>(size_t{450} << 10));
  ASSERT_TRUE(quad_roomy && quad_tight_lo && quad_tight_hi);
  // Larger eff_bin_inter adds extra probe spill beyond CPU growth alone.
  const double spill_hi =
      quad_tight_hi->binary_inter_cost - quad_roomy->binary_inter_cost;
  const auto quad_roomy_lo = TryBuildFreeJoinPlan(
      q12, q34, q_pred, 500.0, 2000.0, 10000.0, 1.0, true, std::nullopt,
      nullptr, static_cast<double>(size_t{64} << 20));
  ASSERT_TRUE(quad_roomy_lo.has_value());
  const double spill_lo =
      quad_tight_lo->binary_inter_cost - quad_roomy_lo->binary_inter_cost;
  EXPECT_GT(spill_hi, spill_lo);

  // (d) Relaxed 2.0x sanity ratio keeps resident FreeJoin candidates between
  // 0.90x and 2.0x alive for Cascades while rejecting >= 2.0x.
  // expected_bin = 22000, fj_build ~= 4950; full_lp_ub = 20000 -> fj ~= 24950
  // (1.13x bin_cost, previously rejected by 0.90), while 45000 -> ~49950 (>2x).
  const auto borderline = build_tri(16.0, 10000, 100.0, 20000.0, 0.0,
                                    static_cast<double>(size_t{64} << 20));
  ASSERT_TRUE(borderline.has_value());
  EXPECT_GT(borderline->free_join_cost, borderline->binary_inter_cost * 0.90);
  EXPECT_LT(borderline->free_join_cost, borderline->binary_inter_cost * 2.0);
  EXPECT_FALSE(build_tri(16.0, 10000, 100.0, 45000.0, 0.0,
                         static_cast<double>(size_t{64} << 20))
                   .has_value());
}

TEST_F(ImplementationRulesTest, DistinctCapsAnalyzedNdvAtLivePopulation) {
  auto tx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, tx.GetTable("fact"));
  const auto& sc = table->GetSchema();
  const Expression k = ColumnValueExp(ColumnName("fact", "k"));
  for (const size_t analyzed : {0U, 1000U}) {
    TableStatistics stats(sc);
    const auto col = ColumnStats::FromRawParts(ValueType::kInt64, analyzed, 0,
                                               analyzed, {}, {}, {}, {}, 0.0);
    stats.Assign(analyzed, {col, col}, 0, /*is_measured=*/true);
    stats.SetModificationCount(analyzed == 0 ? 50 : 950);
    stats.SetDeletedModificationCount(analyzed == 0 ? 0 : 950);
    const Plan scan = std::make_shared<FullScanPlan>(*table, stats);

    const DistinctPlan all(scan);
    const DistinctPlan on_key(scan, {k});
    const SkipScanDistinctPlan skip(*table, table->GetIndex(0), stats, true,
                                    {NamedExpression("k", k)},
                                    Schema("fact", {sc.GetColumn(0)}));

    EXPECT_EQ(all.EmitRowCount(), 50U);
    EXPECT_EQ(all.GetStats().LiveRows(), 50U);
    EXPECT_EQ(on_key.EmitRowCount(), 50U);
    EXPECT_EQ(skip.EmitRowCount(), 50U);
    if (analyzed == 0) {
      EXPECT_FALSE(on_key.GetStats().Column(0).IsMeasured());
    }
  }
  ASSERT_SUCCESS(tx.PreCommit());
}

TEST_F(ImplementationRulesTest,
       LiveRowsWiringCoversLeafScansDopAndAvoidsOorDoubleScaling) {
  const std::string tname = "r2p13_" + RandomString(6);
  const Schema sc(
      tname, {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  TransactionContext tx = db_->BeginContext();
  ASSERT_SUCCESS(db_->CreateTable(tx, sc).GetStatus());
  ASSERT_SUCCESS(
      db_->CreateIndex(tx, tname, IndexSchema("idx_k_" + tname, {0})));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable(tname));
  const Index& idx = tbl->GetIndex(0);

  auto make_stats = [&](size_t rows, uint64_t mods, uint64_t dels) {
    auto st = std::make_shared<TableStatistics>(sc);
    std::vector<HistogramBucket> hist;
    std::vector<ValueFrequency> lo;
    std::vector<ValueFrequency> hi;
    if (rows > 0) {
      hist.push_back(HistogramBucket{.lower = Value(int64_t{1}),
                                     .upper = Value(static_cast<int64_t>(rows)),
                                     .count = rows,
                                     .distinct = rows});
      lo.push_back({.value = Value(int64_t{1}), .count = 1});
      hi.push_back({.value = Value(static_cast<int64_t>(rows)), .count = 1});
    }
    st->Assign(
        rows,
        {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, rows, hist, lo,
                                   hi, {}, /*correlation=*/1.0, 0.0,
                                   rows > 0 ? 1.0 : 0.0, 8.0, 0, true, true,
                                   /*is_non_decreasing=*/true),
         ColumnStats::FromRawParts(
             ValueType::kInt64, rows, 0,
             rows > 0 ? std::min<size_t>(10, rows) : 0, {}, {}, {}, {}, 0.0,
             0.0, rows > 0 ? static_cast<double>(rows) / 10.0 : 0.0, 8.0, 0,
             true, true)},
        tbl->LayoutGeneration(), /*is_measured=*/true);
    st->SetModificationCount(mods);
    st->SetDeletedModificationCount(dels);
    return st;
  };

  auto leaf_card = [&](const std::shared_ptr<TableStatistics>& st,
                       const Expression& pred) {
    Memo memo;
    const GroupId g =
        pred ? memo.Build({tname}, {{pred, {tname}}}) : memo.Build({tname});
    RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    const auto gc = EstimateLogicalLeafCardinality(
        memo, g, memo.Get(g).expressions[0], rctx);
    EXPECT_TRUE(gc.has_value());
    return gc ? gc->rows : -1.0;
  };

  const Expression in_range = BinaryExpressionExp(
      ColumnValueExp(ColumnName(tname, "v")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{5})));
  const Expression oor_pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName(tname, "k")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{1000})));

  const auto base_st = make_stats(1000, 0, 0);
  const auto grown_st = make_stats(1000, 500, 0);
  const auto shrunk_st = make_stats(1000, 900, 900);
  const auto empty_grown_st = make_stats(0, 500, 0);

  // Unfiltered leaf cardinality tracks LiveRows() (including empty-analyzed +
  // inserts and net deletes), and in-range filters scale proportionally.
  EXPECT_DOUBLE_EQ(leaf_card(base_st, nullptr), 1000.0);
  EXPECT_DOUBLE_EQ(leaf_card(grown_st, nullptr), 1500.0);
  EXPECT_DOUBLE_EQ(leaf_card(shrunk_st, nullptr), 100.0);
  EXPECT_DOUBLE_EQ(leaf_card(empty_grown_st, nullptr), 500.0);
  EXPECT_GT(leaf_card(empty_grown_st, in_range), 0.0);
  EXPECT_NEAR(leaf_card(grown_st, in_range), leaf_card(base_st, in_range) * 1.5,
              1e-6);

  // OOR predicate (`k > 1000` with 500 appended rows above max=1000) must NOT
  // be double-scaled by `LiveRows() / Rows()` (expected ~500, not 750).
  const double sel_oor = grown_st->EstimateSelectivity(sc, oor_pred);
  const double oor_rows = leaf_card(grown_st, oor_pred);
  EXPECT_GT(sel_oor, 0.4);
  EXPECT_NEAR(oor_rows, 1000.0 * sel_oor, 1e-6);
  EXPECT_LE(oor_rows, 500.0);

  // Neither projection nor a parameterized filter (no precomputed stats)
  // may revert to the ANALYZE population.
  const auto param_pred = BinaryExpressionExp(
      ColumnValueExp("v"), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(0, Value(int64_t{5})));
  for (const auto& st : {grown_st, shrunk_st, empty_grown_st}) {
    st->SetUnanalyzedDeltaUpper(st->ModificationCount());
    const Plan projected = std::make_shared<ProjectionPlan>(
        std::make_shared<FullScanPlan>(*tbl, *st),
        std::vector<NamedExpression>{
            NamedExpression("v", ColumnValueExp("v"))});
    const auto& ps = projected->GetStats();
    const SelectionPlan lazy(projected, param_pred);
    const SelectionPlan eager(projected, param_pred, ps);
    const double expected = plan_detail::EstimateLiveFilteredRows(
        ps, projected->GetSchema(), param_pred);

    EXPECT_EQ(ps.Rows(), st->Rows());
    EXPECT_EQ(ps.LiveRows(), st->LiveRows());
    EXPECT_EQ(ps.OorModificationCount(), st->OorModificationCount());
    EXPECT_EQ(ps.LayoutGeneration(), 0U);
    EXPECT_FALSE(ps.UnanalyzedDeltaUpper().has_value());
    EXPECT_GT(expected, 0.0);
    EXPECT_EQ(lazy.EmitRowCount(), std::ceil(expected));
    EXPECT_EQ(eager.EmitRowCount(), lazy.EmitRowCount());
    EXPECT_EQ(lazy.GetStats().LiveRows(), lazy.EmitRowCount());
    if (st->Rows() == 0) {
      EXPECT_FALSE(lazy.GetStats().Column(0).IsMeasured());
    }
  }
  const Plan grown_scan = std::make_shared<FullScanPlan>(*tbl, *grown_st);
  EXPECT_EQ(SelectionPlan(grown_scan, oor_pred).EmitRowCount(),
            std::ceil(oor_rows));

  // IndexScanPlan and IndexOnlyScanPlan reflect LiveRows() while keeping
  // analyzed `Rows()` on the stats struct.
  const IndexScanPlan is_grown(*tbl, idx, *grown_st, {}, {}, true, nullptr, {});
  const IndexOnlyScanPlan ios_grown(*tbl, idx, *grown_st, {}, {}, true, nullptr,
                                    {});
  const IndexScanPlan is_empty_grown(*tbl, idx, *empty_grown_st,
                                     {Value(int64_t{1})}, {Value(int64_t{10})},
                                     true, nullptr, {});
  EXPECT_EQ(is_grown.EmitRowCount(), 1500U);
  EXPECT_EQ(is_grown.GetStats().Rows(), 1000U);
  EXPECT_EQ(ios_grown.EmitRowCount(), 1500U);
  EXPECT_EQ(ios_grown.GetStats().Rows(), 1000U);
  EXPECT_GT(is_empty_grown.EmitRowCount(), 0U);

  // FullScan cost scales with LiveRows() (both up and down), and
  // `effective_dop` switches to parallel once LiveRows() crosses
  // kParallelScanMinRows.
  auto full_scan_cost = [&](const std::shared_ptr<TableStatistics>& st,
                            size_t dop) {
    Memo memo;
    const GroupId g = memo.Build({tname});
    RuleContext rctx;
    rctx.tables = {{tname, tbl}};
    rctx.statistics = {{tname, st}};
    rctx.effective_dop = dop;
    for (const auto& alt : FindRule("scan").Apply(
             memo, g, memo.Get(g).expressions[0], {}, {}, rctx)) {
      if (LeafScanKind(alt.plan.get()) == PlanKind::kFullScan) {
        return alt.local_cost;
      }
    }
    return -1.0;
  };
  EXPECT_GT(full_scan_cost(grown_st, 1), full_scan_cost(base_st, 1));
  EXPECT_LT(full_scan_cost(shrunk_st, 1), full_scan_cost(base_st, 1));
  const auto big_grown_st = make_stats(1000, 100000, 0);
  EXPECT_LT(full_scan_cost(big_grown_st, 4), full_scan_cost(big_grown_st, 1));

  // StatsFilterCache invalidates when DeletedModificationCount changes under
  // identical ModificationCount.
  auto cache = MakeStatsFilterCache();
  RuleContext cctx;
  cctx.tables = {{tname, tbl}};
  auto mut_st = make_stats(1000, 500, 0);
  cctx.statistics = {{tname, mut_st}};
  cctx.stats_filter_cache = cache;
  Memo cm;
  const GroupId cg = cm.Build({tname}, {{oor_pred, {tname}}});
  const auto gc1 =
      EstimateLogicalLeafCardinality(cm, cg, cm.Get(cg).expressions[0], cctx);
  mut_st->SetDeletedModificationCount(500);
  const auto gc2 =
      EstimateLogicalLeafCardinality(cm, cg, cm.Get(cg).expressions[0], cctx);
  ASSERT_TRUE(gc1 && gc2);
  EXPECT_GT(gc1->rows, gc2->rows);

  ASSERT_SUCCESS(tx.Abort());
}

TEST_F(ImplementationRulesTest,
       UnifiedHashJoinCostMatchesAcrossImplDphypAndFreeJoin) {
  const Schema lsc(
      "ul", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc(
      "ur", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Plan lp = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan rp = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const Expression eq_lr = MakeEq("ul", "k", "ur", "k");

  auto eval_impl = [&](double lr, double rr, double out_rows, size_t op_budget,
                       size_t dop) {
    Memo memo;
    memo.SetTableSchemas({{"ul", lsc}, {"ur", rsc}});
    const GroupId root = memo.Build({"ul", "ur"});
    const GroupId gl = memo.EnsureGroup({"ul"});
    const GroupId gr = memo.EnsureGroup({"ur"});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.join_type = 0;
    le.predicate = eq_lr;
    const std::vector<BestPlan> ch{
        BestPlan{.plan = lp, .estimated_rows = lr, .group = gl},
        BestPlan{.plan = rp, .estimated_rows = rr, .group = gr}};
    RuleContext rctx;
    rctx.operator_memory_budget_bytes = op_budget;
    rctx.effective_dop = dop;
    rctx.cardinality_override = out_rows;
    const auto alts =
        FindRule("hash_join")
            .Apply(memo, root, le, ch, PhysicalProperties{}, rctx);
    EXPECT_EQ(alts.size(), 1U);
    return alts.empty() ? -1.0 : alts[0].local_cost;
  };

  auto eval_dphyp = [&](double lr, double rr, double out_rows, size_t op_budget,
                        size_t dop) {
    Memo memo;
    memo.SetTableSchemas({{"ul", lsc}, {"ur", rsc}});
    memo.SetRelationRows({{"ul", lr}, {"ur", rr}});
    EXPECT_TRUE(
        memo.TryBuild({"ul", "ur"}, {{eq_lr, {"ul", "ur"}}}).HasValue());
    memo.SetJoinCardinalityCallback(
        [out_rows](const join_order::JoinCardinalityInput&) {
          return out_rows;
        });
    RuleContext rctx;
    rctx.operator_memory_budget_bytes = op_budget;
    rctx.effective_dop = dop;
    memo.SetJoinCostBudget(0, dop);
    memo.SetActiveRuleContext(&rctx);
    const auto res = memo.SolveJoinOrder({"ul", "ur"});
    memo.SetActiveRuleContext(nullptr);
    EXPECT_NE(res.root, nullptr);
    return res.root ? res.root->cost : -1.0;
  };

  const double expected_fit =
      cost_model::EstimateHashJoinCost(cost_model::HashJoinCostInput{
                                           .build_rows = 1000.0,
                                           .probe_rows = 1000.0,
                                           .build_row_bytes = 64.0,
                                           .probe_row_bytes = 64.0,
                                           .emit_rows = 3000.0,
                                           .mem_budget_bytes = 128.0 * 1024.0,
                                           .dop = 1,
                                       })
          .total;
  const double expected_spill =
      cost_model::EstimateHashJoinCost(cost_model::HashJoinCostInput{
                                           .build_rows = 1000.0,
                                           .probe_rows = 1000.0,
                                           .build_row_bytes = 64.0,
                                           .probe_row_bytes = 64.0,
                                           .emit_rows = 3000.0,
                                           .mem_budget_bytes = 48.0 * 1024.0,
                                           .dop = 1,
                                       })
          .total;

  // Narrow 2-column INT64 relations use the shared 64-byte floor across
  // ImplHashJoin and DPhyp (ImplHashJoin adds only its 1e-6 left-build
  // tie-breaker on equal-size inner joins).
  EXPECT_NEAR(eval_impl(1000.0, 1000.0, 3000.0, size_t{128} << 10, 1),
              expected_fit, 1e-5);
  EXPECT_DOUBLE_EQ(eval_dphyp(1000.0, 1000.0, 3000.0, size_t{128} << 10, 1),
                   expected_fit);
  EXPECT_NEAR(eval_impl(1000.0, 1000.0, 3000.0, size_t{48} << 10, 1),
              expected_spill, 1e-5);
  EXPECT_DOUBLE_EQ(eval_dphyp(1000.0, 1000.0, 3000.0, size_t{48} << 10, 1),
                   expected_spill);

  // Implicit global budget / 4 cap matches across ImplHashJoin, DPhyp, and
  // FreeJoin (192 KiB global limit -> 48 KiB effective operator budget).
  struct GlobalBudgetReset {
    ~GlobalBudgetReset() { QueryMemoryBudget::Global().ResetForTest(0); }
  } reset_budget;
  QueryMemoryBudget::Global().ResetForTest(size_t{192} << 10);
  EXPECT_NEAR(eval_impl(1000.0, 1000.0, 3000.0, 0, 1), expected_spill, 1e-5);
  EXPECT_DOUBLE_EQ(eval_dphyp(1000.0, 1000.0, 3000.0, 0, 1), expected_spill);

  struct StatsStubPlan final : public PlanBase {
    Schema sc;
    TableStatistics ts;
    StatsStubPlan(Schema s, TableStatistics t)
        : sc(std::move(s)), ts(std::move(t)) {}
    PlanKind NodeKind() const noexcept override { return PlanKind::kValues; }
    const Table* ScanSource() const override { return nullptr; }
    const Schema& GetSchema() const override { return sc; }
    const TableStatistics& GetStats() const override { return ts; }
    size_t AccessRowCount() const override { return ts.Rows(); }
    size_t EmitRowCount() const override { return ts.Rows(); }
    void Dump(std::ostream& o, int) const override { o << sc.Name(); }
    std::string ToString() const override { return std::string(sc.Name()); }
  };
  auto make_tri_leaf = [](const std::string& name, size_t rows) {
    const Schema sc(name, {Column("src", ValueType::kInt64),
                           Column("dst", ValueType::kInt64)});
    TableStatistics ts(sc);
    ts = ts.ScaleToRows(rows);
    return Plan(std::make_shared<StatsStubPlan>(sc, std::move(ts)));
  };
  const Plan e1 = make_tri_leaf("e1", 1000);
  const Plan e2 = make_tri_leaf("e2", 1000);
  const Plan e3 = make_tri_leaf("e3", 1000);
  const auto e12 = std::make_shared<ProductPlan>(
      e1, std::vector<ColumnName>{ColumnName("e1", "dst")}, e2,
      std::vector<ColumnName>{ColumnName("e2", "src")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  e12->ApplyJoinCardinality(1000, std::nullopt, std::nullopt, false, false);
  const Expression tri_pred = BinaryExpressionExp(
      MakeEq("e2", "dst", "e3", "src"), BinaryOperation::kAnd,
      MakeEq("e3", "dst", "e1", "src"));
  // Under 192 KiB global limit (48 KiB effective cap), resident tries exceed
  // the grant so both implicit and explicit FreeJoin reject identically.
  EXPECT_FALSE(TryBuildFreeJoinPlan(
                   e12, e3, tri_pred, 500.0, /*external_full_lp_ub=*/500.0,
                   std::nullopt, /*binary_dop_factor=*/1.0, false, std::nullopt,
                   nullptr, /*operator_memory_budget_bytes=*/0.0)
                   .has_value());
  EXPECT_FALSE(TryBuildFreeJoinPlan(e12, e3, tri_pred, 500.0,
                                    /*external_full_lp_ub=*/500.0, std::nullopt,
                                    /*binary_dop_factor=*/1.0, false,
                                    std::nullopt, nullptr,
                                    /*operator_memory_budget_bytes=*/
                                    static_cast<double>(size_t{48} << 10))
                   .has_value());
  // Under 2048 KiB global limit (512 KiB effective cap), FreeJoin fits and its
  // binary baseline equals 2 * EstimateHashJoinCost on the shared 64B floor.
  QueryMemoryBudget::Global().ResetForTest(size_t{2048} << 10);
  const auto fj_implicit = TryBuildFreeJoinPlan(
      e12, e3, tri_pred, 500.0, /*external_full_lp_ub=*/500.0, std::nullopt,
      /*binary_dop_factor=*/1.0, false, std::nullopt, nullptr,
      /*operator_memory_budget_bytes=*/0.0);
  QueryMemoryBudget::Global().ResetForTest(0);
  const auto fj_explicit = TryBuildFreeJoinPlan(
      e12, e3, tri_pred, 500.0, /*external_full_lp_ub=*/500.0, std::nullopt,
      /*binary_dop_factor=*/1.0, false, std::nullopt, nullptr,
      /*operator_memory_budget_bytes=*/static_cast<double>(size_t{512} << 10));
  ASSERT_TRUE(fj_implicit.has_value());
  ASSERT_TRUE(fj_explicit.has_value());
  EXPECT_DOUBLE_EQ(fj_implicit->binary_inter_cost,
                   fj_explicit->binary_inter_cost);
  const double expected_two_steps =
      2.0 *
      cost_model::EstimateHashJoinCost(cost_model::HashJoinCostInput{
                                           .build_rows = 1000.0,
                                           .probe_rows = 1000.0,
                                           .build_row_bytes = 64.0,
                                           .probe_row_bytes = 64.0,
                                           .emit_rows = 1000.0,
                                           .mem_budget_bytes = 512.0 * 1024.0,
                                           .dop = 1,
                                       })
          .total;
  EXPECT_DOUBLE_EQ(fj_implicit->binary_inter_cost, expected_two_steps);
}

TEST_F(ImplementationRulesTest,
       SharedCteConsumerAndAliasedScanUseMeasuredSelectivityAndSpoolCost) {
  const std::string tname = "o19_t_" + RandomString();
  {
    TransactionContext ctx = db_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db_->CreateTable(ctx, Schema(tname, {Column("k", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)})));
    for (int64_t i = 0; i < 1000; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(i % 100)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  {
    TransactionContext st_ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->RefreshStatistics(st_ctx, tname));
    ASSERT_SUCCESS(st_ctx.PreCommit());
  }
  TransactionContext rctx_tx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rctx_tx.GetTable(tname));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                        rctx_tx.GetStats(tname));
  Plan prod = std::make_shared<FullScanPlan>(*tbl, *st);
  const auto eq_lit = [](const std::string& rel, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(rel, "v")),
                               BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };
  const Expression broad = BinaryExpressionExp(
      ColumnValueExp(ColumnName("c", "k")), BinaryOperation::kLessThan,
      ConstantValueExp(Value(int64_t{800})));
  const Expression point = eq_lit("c", 7);
  const Expression false_pred = ConstantValueExp(Value(false));

  const auto eval_cte = [&](const Expression& pred) {
    Memo memo;
    const GroupId gc = memo.Build({"c"});
    memo.Get(gc).filter = pred;
    memo.Get(gc).filter_version = 1;
    std::unordered_map<plan_ir::CteId, cascades::ActiveCteState> active;
    active.emplace(0, cascades::ActiveCteState{.producer_plan = prod,
                                               .spool_read_cost = 125.0,
                                               .producer_rows = 1000.0});
    RuleContext ctx = RuleContext::Empty();
    ctx.active_ctes = &active;
    const LogicalExpression le{.operation = LogicalOperator::kCteConsumer,
                               .cte_name = "c",
                               .cte_id = 0};
    const auto alts =
        FindRule("cte").Apply(memo, gc, le, {}, PhysicalProperties{}, ctx);
    EXPECT_EQ(alts.size(), 1U);
    const auto leaf = EstimateLogicalLeafCardinality(memo, gc, le, ctx);
    EXPECT_TRUE(leaf.has_value());
    return std::pair{alts.empty() ? -1.0 : alts[0].estimated_rows,
                     leaf.has_value() ? leaf->rows : -1.0};
  };
  const auto eval_derived = [&](const Expression& pred, bool shared) {
    Memo memo;
    const GroupId gc = memo.Build({"c"});
    if (pred) {
      memo.Get(gc).filter = pred;
      memo.Get(gc).filter_version = 1;
    }
    auto rn = std::make_shared<RelationRenamePlan>(prod, "c", "");
    rn->SetSharedCte(shared);
    RuleContext ctx = RuleContext::Empty();
    const LogicalExpression le{.operation = LogicalOperator::kDerivedPlan,
                               .derived_plan = rn};
    const auto alts = FindRule("derived_plan")
                          .Apply(memo, gc, le, {}, PhysicalProperties{}, ctx);
    EXPECT_EQ(alts.size(), 1U);
    const auto leaf = EstimateLogicalLeafCardinality(memo, gc, le, ctx);
    EXPECT_TRUE(leaf.has_value());
    return std::tuple{alts.empty() ? -1.0 : alts[0].estimated_rows,
                      alts.empty() ? -1.0 : alts[0].local_cost,
                      leaf.has_value() ? leaf->rows : -1.0};
  };

  const auto [c_pt_alt, c_pt_leaf] = eval_cte(point);
  const auto [c_br_alt, c_br_leaf] = eval_cte(broad);
  const auto [c_fl_alt, c_fl_leaf] = eval_cte(false_pred);
  const auto [d_pt_alt, d_pt_cost, d_pt_leaf] = eval_derived(point, true);
  const auto [d_br_alt, d_br_cost, d_br_leaf] = eval_derived(broad, true);
  const auto [d_fl_alt, d_fl_cost, d_fl_leaf] = eval_derived(false_pred, true);
  const auto [d_plain_alt, d_plain_cost, d_plain_leaf] =
      eval_derived(nullptr, false);

  Memo alias_memo;
  const std::string alias = "__cte_sp_0_" + tname;
  const GroupId ga = alias_memo.Build({alias});
  alias_memo.Get(ga).filter = eq_lit(alias, 7);
  alias_memo.Get(ga).filter_version = 1;
  RuleContext scan_ctx;
  scan_ctx.tables[tname] = tbl;
  scan_ctx.statistics[tname] = st;
  const auto alias_leaf = EstimateLogicalLeafCardinality(
      alias_memo, ga,
      LogicalExpression{.operation = LogicalOperator::kScan, .table = tname},
      scan_ctx);

  EXPECT_DOUBLE_EQ(c_pt_alt, c_pt_leaf);
  EXPECT_LT(c_pt_alt, 50.0);
  EXPECT_DOUBLE_EQ(c_br_alt, c_br_leaf);
  EXPECT_GT(c_br_alt, 600.0);
  EXPECT_DOUBLE_EQ(c_fl_alt, 0.0);
  EXPECT_DOUBLE_EQ(c_fl_leaf, 0.0);
  EXPECT_DOUBLE_EQ(d_pt_alt, d_pt_leaf);
  EXPECT_LT(d_pt_alt, 50.0);
  EXPECT_DOUBLE_EQ(d_br_alt, d_br_leaf);
  EXPECT_GT(d_br_alt, 600.0);
  EXPECT_DOUBLE_EQ(d_fl_alt, 0.0);
  EXPECT_DOUBLE_EQ(d_fl_leaf, 0.0);
  EXPECT_LT(d_pt_cost, d_plain_cost * 0.5);
  EXPECT_GT(d_pt_cost, 0.0);
  ASSERT_TRUE(alias_leaf.has_value());
  EXPECT_LT(alias_leaf->rows, 50.0);
  EXPECT_GE(alias_leaf->rows, 1.0);
  ASSERT_SUCCESS(rctx_tx.Abort());
}

TEST_F(ImplementationRulesTest,
       SharedCteConsumerPostInAndGroupByBalancesAdjacentYears) {
  const std::string tname = "o19_yr_" + RandomString();
  const Schema sc(tname, {Column("k", ValueType::kInt64),
                          Column("d_year", ValueType::kInt64),
                          Column("v", ValueType::kInt64)});
  {
    TransactionContext ctx = db_->BeginContext();
    ASSERT_SUCCESS(db_->CreateTable(ctx, sc).GetStatus());
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }
  TransactionContext rctx_tx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rctx_tx.GetTable(tname));
  const auto i64 = [](int64_t v) { return Value(v); };
  ColumnStats k_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 1354000, 0, 500000, {}, {},
                                {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  ColumnStats yr_cs = ColumnStats::FromRawParts(
      ValueType::kInt64, 1354000, 0, 4,
      {HistogramBucket{i64(1998), i64(1999), 695000, 2, 330000, 365000},
       HistogramBucket{i64(2000), i64(2001), 659000, 2, 365000, 294000}},
      {}, {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  ColumnStats v_cs =
      ColumnStats::FromRawParts(ValueType::kInt64, 1354000, 0, 1000, {}, {}, {},
                                {}, 0.0, 0.0, 0.0, 8.0, 0, false, true);
  TableStatistics base_st(sc);
  base_st.Assign(1354000, {k_cs, yr_cs, v_cs});
  const Plan scan = std::make_shared<FullScanPlan>(*tbl, base_st);
  const Expression in_pred = InExpressionExp(
      ColumnValueExp(ColumnName(tname, "d_year")),
      {ConstantValueExp(i64(1999)), ConstantValueExp(i64(2000))});
  const Plan sel = std::make_shared<SelectionPlan>(scan, in_pred, base_st);
  AggregatePayload payload;
  payload.group_keys = {
      NamedExpression("k", ColumnValueExp(ColumnName(tname, "k"))),
      NamedExpression("d_year", ColumnValueExp(ColumnName(tname, "d_year")))};
  payload.aggregates = {NamedExpression(
      "total",
      AggregateExpressionExp(AggregationType::kSum,
                             ColumnValueExp(ColumnName(tname, "v")), false))};
  payload.estimated_groups = 1000000.0;
  const Plan agg = std::make_shared<HashAggregatePlan>(sel, std::move(payload));
  const auto eval_year = [&](int64_t year) {
    Memo memo;
    const GroupId gc = memo.Build({"yt"});
    memo.Get(gc).filter = BinaryExpressionExp(
        ColumnValueExp(ColumnName("yt", "d_year")), BinaryOperation::kEquals,
        ConstantValueExp(i64(year)));
    memo.Get(gc).filter_version = 1;
    std::unordered_map<plan_ir::CteId, cascades::ActiveCteState> active;
    active.emplace(0, cascades::ActiveCteState{.producer_plan = agg,
                                               .spool_read_cost = 100000.0,
                                               .producer_rows = 1000000.0});
    RuleContext ctx = RuleContext::Empty();
    ctx.active_ctes = &active;
    const LogicalExpression le{.operation = LogicalOperator::kCteConsumer,
                               .cte_name = "yt",
                               .cte_id = 0};
    const auto alts =
        FindRule("cte").Apply(memo, gc, le, {}, PhysicalProperties{}, ctx);
    EXPECT_EQ(alts.size(), 1U);
    const auto leaf = EstimateLogicalLeafCardinality(memo, gc, le, ctx);
    EXPECT_TRUE(leaf.has_value());
    return std::pair{alts.empty() ? -1.0 : alts[0].estimated_rows,
                     leaf.has_value() ? leaf->rows : -1.0};
  };

  const auto [alt_1999, leaf_1999] = eval_year(1999);
  const auto [alt_2000, leaf_2000] = eval_year(2000);

  EXPECT_DOUBLE_EQ(alt_1999, leaf_1999);
  EXPECT_DOUBLE_EQ(alt_2000, leaf_2000);
  EXPECT_NEAR(alt_1999 / 1000000.0, 330.0 / 624.0, 0.01);
  EXPECT_NEAR(alt_2000 / 1000000.0, 294.0 / 624.0, 0.01);
  ASSERT_EQ(agg->GetStats().Column(1).Histogram().size(), 2U);
  EXPECT_EQ(agg->GetStats().Column(1).Histogram()[1].lower_repeat,
            agg->GetStats().Column(1).Histogram()[1].count);
  ASSERT_SUCCESS(rctx_tx.Abort());
}

TEST_F(ImplementationRulesTest,
       PermutedStreamAggregateGuardsHavingColumnBinding) {
  const ImplementationRule& rule = FindRule("aggregation");
  const Schema in_sc("", {Column(ColumnName("a", "x"), ValueType::kInt64),
                          Column(ColumnName("b", "x"), ValueType::kInt64),
                          Column(ColumnName("b", "y"), ValueType::kInt64),
                          Column(ColumnName("a", "v"), ValueType::kInt64)});
  const Expression ax = ColumnValueExp(ColumnName("a", "x"));
  const Expression bx = ColumnValueExp(ColumnName("b", "x"));
  const Expression by = ColumnValueExp(ColumnName("b", "y"));
  const Expression av = ColumnValueExp(ColumnName("a", "v"));
  auto run_agg = [&](const Expression& second_key, const std::string& agg_alias,
                     const Expression& having_pred) {
    const Plan ordered = std::make_shared<BufferedSortPlan>(
        std::make_shared<ValuesPlan>(in_sc, std::vector<Row>{}),
        std::vector<SortKey>{
            SortKey{.expression = second_key,
                    .ascending = true,
                    .nulls_first = true},
            SortKey{.expression = ax, .ascending = true, .nulls_first = true}});
    Memo memo;
    const GroupId leaf = memo.Build({"a", "b"});
    const GroupId agg_g = memo.EnsureDerivedGroup({"a", "b"}, "agg_perm_hav");
    const std::vector<BestPlan> children{
        BestPlan{.plan = ordered, .estimated_rows = 200.0}};
    LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {leaf},
        .predicate = having_pred,
        .target_list = {NamedExpression(
            agg_alias, AggregateExpressionExp(AggregationType::kSum, av))},
        .grouping_sets = {ax, second_key}};
    return rule.Apply(memo, agg_g, le, children, PhysicalProperties{},
                      RuleContext::Empty());
  };
  auto has_stream = [](const std::vector<PlanAlternative>& alts) {
    return std::ranges::any_of(alts, [](const PlanAlternative& alt) {
      if (!alt.plan || alt.plan->NodeKind() != PlanKind::kProjection) {
        return false;
      }
      const Plan& inner =
          static_cast<const ProjectionPlan*>(alt.plan.get())->GetSource();
      return inner != nullptr &&
             inner->ToString().find("StreamAggregate") != std::string::npos;
    });
  };
  const Expression bare_having = BinaryExpressionExp(
      ColumnValueExp(ColumnName("", "x")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{5})));
  const Expression qual_having = BinaryExpressionExp(
      ax, BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{5})));
  const Expression outer_having = BinaryExpressionExp(
      ColumnValueExp(ColumnName("outer_t", "z")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{0})));
  const Expression subq_having = MakeExistsSubquery("", "x");

  EXPECT_FALSE(has_stream(run_agg(bx, "cnt", bare_having)));
  EXPECT_TRUE(has_stream(run_agg(bx, "cnt", qual_having)));
  EXPECT_TRUE(has_stream(run_agg(bx, "cnt", outer_having)));
  EXPECT_FALSE(has_stream(run_agg(bx, "cnt", subq_having)));
  EXPECT_FALSE(has_stream(run_agg(by, "X", subq_having)));
  EXPECT_TRUE(has_stream(run_agg(by, "cnt", subq_having)));
}

TEST_F(ImplementationRulesTest,
       HashAggregatePricesWorkingSetCacheMissesAndParallelMerge) {
  const std::string suffix = RandomString();
  const Schema sc(
      "ha_opt30_" + suffix,
      {Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("v", ValueType::kInt64, Constraint(Constraint::kNotNull))});
  Table tbl(sc, 1);
  auto eval = [&](size_t ndv, size_t dop, const std::string& tag) {
    TableStatistics st(sc);
    st.Assign(300000,
              {ColumnStats::FromRawParts(ValueType::kInt64, 300000, 0, ndv, {},
                                         {}, {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 300000, 0, 300000,
                                         {}, {}, {}, {}, 0.0)},
              /*layout_generation=*/1, /*is_measured=*/true);
    const Plan leaf = std::make_shared<FullScanPlan>(tbl, st);
    Memo memo;
    const GroupId gl = memo.Build({std::string(sc.Name())});
    const GroupId ga = memo.EnsureDerivedGroup({std::string(sc.Name())}, tag);
    const Expression gk = ColumnValueExp(ColumnName(sc.Name(), "k"));
    const LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gl},
        .target_list = {NamedExpression("k", gk),
                        NamedExpression("s", AggregateExpressionExp(
                                                 AggregationType::kSum,
                                                 ColumnValueExp(ColumnName(
                                                     sc.Name(), "v"))))},
        .grouping_sets = {gk}};
    RuleContext rctx;
    rctx.effective_dop = dop;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts =
        FindRule("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{
                       .plan = leaf, .estimated_rows = 300000.0, .group = gl}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts.front();
  };

  const PlanAlternative low_1t = eval(1000, 1, "agg");
  const PlanAlternative high_1t = eval(100000, 1, "agg");
  const PlanAlternative tiny_8t = eval(10, 8, "agg");
  const PlanAlternative low_8t = eval(1000, 8, "agg");
  const PlanAlternative pre_1t = eval(1000, 1, "eager_pre_agg:k");

  // Unused wide columns in the input schema must not inflate hash-table entry
  // width (`group_bytes`) or trip L2 cache-miss penalties on narrow keys.
  const Schema wsc(
      "ha_opt30_w_" + suffix,
      {Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("tag", ValueType::kVarChar),
       Column("v", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("pad", ValueType::kArray), Column("note", ValueType::kVarChar)});
  Table wtbl(wsc, 1);
  auto eval_wide = [&](const char* key_col, size_t ndv) {
    TableStatistics st(wsc);
    st.Assign(300000,
              {ColumnStats::FromRawParts(ValueType::kInt64, 300000, 0, ndv, {},
                                         {}, {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kVarChar, 300000, 0, ndv,
                                         {}, {}, {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 300000, 0, 300000,
                                         {}, {}, {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kArray, 300000, 0, 10, {},
                                         {}, {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kVarChar, 300000, 0, 300000,
                                         {}, {}, {}, {}, 0.0)},
              /*layout_generation=*/1, /*is_measured=*/true);
    const Plan leaf = std::make_shared<FullScanPlan>(wtbl, st);
    Memo memo;
    const GroupId gl = memo.Build({std::string(wsc.Name())});
    const GroupId ga =
        memo.EnsureDerivedGroup({std::string(wsc.Name())}, "agg");
    const Expression gk = ColumnValueExp(ColumnName(wsc.Name(), key_col));
    const LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gl},
        .target_list = {NamedExpression("k", gk),
                        NamedExpression("s", AggregateExpressionExp(
                                                 AggregationType::kSum,
                                                 ColumnValueExp(ColumnName(
                                                     wsc.Name(), "v"))))},
        .grouping_sets = {gk}};
    RuleContext rctx;
    rctx.effective_dop = 1;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    const auto alts =
        FindRule("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{
                       .plan = leaf, .estimated_rows = 300000.0, .group = gl}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts.front();
  };
  const PlanAlternative wide_k_low = eval_wide("k", 1000);
  const PlanAlternative wide_tag_low = eval_wide("tag", 1000);
  const PlanAlternative wide_k_high = eval_wide("k", 100000);

  EXPECT_DOUBLE_EQ(low_1t.cost_breakdown.spill_io, 0.0);
  EXPECT_DOUBLE_EQ(high_1t.cost_breakdown.spill_io, 0.0);
  EXPECT_DOUBLE_EQ(low_1t.cost_breakdown.mem_bw, 0.0);
  EXPECT_GT(high_1t.cost_breakdown.mem_bw, 0.0);
  EXPECT_GT(high_1t.local_cost, low_1t.local_cost);
  EXPECT_DOUBLE_EQ(wide_k_low.cost_breakdown.mem_bw, 0.0);
  EXPECT_DOUBLE_EQ(wide_k_low.local_cost, low_1t.local_cost);
  EXPECT_DOUBLE_EQ(wide_tag_low.cost_breakdown.mem_bw, 0.0);
  EXPECT_DOUBLE_EQ(wide_tag_low.local_cost, low_1t.local_cost);
  EXPECT_DOUBLE_EQ(wide_k_high.cost_breakdown.mem_bw,
                   high_1t.cost_breakdown.mem_bw);
  EXPECT_DOUBLE_EQ(tiny_8t.cost_breakdown.mem_bw, 0.0);
  EXPECT_DOUBLE_EQ(low_8t.cost_breakdown.mem_bw, 0.0);
  EXPECT_GT(low_8t.cost_breakdown.cpu, tiny_8t.cost_breakdown.cpu);
  EXPECT_GT(pre_1t.local_cost, low_1t.local_cost);
  EXPECT_TRUE(high_1t.cost_breakdown.IsFinite());
}

TEST_F(ImplementationRulesTest,
       EagerAggCostRejectsGroupExplosionAndPreservesStarFusion) {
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
    return std::make_shared<TableStatistics>(std::move(ts));
  };
  auto dump_plan = [](const std::optional<cascades::BestPlan>& best)
      -> std::optional<std::string> {
    if (!best.has_value() || !best->plan) {
      return std::nullopt;
    }
    std::ostringstream oss;
    best->plan->Dump(oss, 0);
    return oss.str();
  };
  auto has_partial_and_final = [](const std::string& text) {
    return text.find("PARTIAL") != std::string::npos &&
           text.find("FINAL") != std::string::npos;
  };
  // Dump plans while `rctx.tables` is alive: `FullScanPlan` holds a
  // non-owning `const Table&`.
  auto optimize_two_way = [&](size_t fact_rows, size_t yr_ndv, size_t dim_rows,
                              const ColumnName& gkey,
                              size_t dop) -> std::optional<std::string> {
    const std::string sfx = RandomString();
    TransactionContext tx = db_->BeginContext();
    const Schema fsc(
        "eo_f_" + sfx,
        {Column("yr", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("dim_id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("val", ValueType::kDouble, Constraint(Constraint::kNotNull))});
    const Schema dsc(
        "eo_d_" + sfx,
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("cat", ValueType::kInt64, Constraint(Constraint::kNotNull))});
    auto ft = db_->CreateTable(tx, fsc);
    auto dt = db_->CreateTable(tx, dsc);
    EXPECT_SUCCESS(ft.GetStatus());
    EXPECT_SUCCESS(dt.GetStatus());
    EXPECT_SUCCESS(tx.PreCommit());
    Memo memo;
    const GroupId gj = memo.Build(
        {"f", "d"}, {{MakeEq("f", "dim_id", "d", "id"), {"f", "d"}}});
    memo.SetTableSchemas({{"f", fsc}, {"d", dsc}});
    memo.SetTableUniqueKeys({{"d", {{"d.id"}}}});
    const GroupId root = memo.EnsureDerivedGroup({"f", "d"}, "agg");
    memo.AddExpression(
        root, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {gj},
                  .target_list = {
                      NamedExpression("g", ColumnValueExp(gkey)),
                      NamedExpression(
                          "s", AggregateExpressionExp(
                                   AggregationType::kSum,
                                   ColumnValueExp(ColumnName("f", "val"))))},
                  .grouping_sets = {ColumnValueExp(gkey)}});
    RuleContext rctx;
    rctx.tables = {{"f", std::make_shared<Table>(ft.Value())},
                   {"d", std::make_shared<Table>(dt.Value())}};
    rctx.statistics = {
        {"f", make_stats(fsc, fact_rows, {yr_ndv, dim_rows, fact_rows})},
        {"d", make_stats(dsc, dim_rows,
                         {dim_rows, std::min<size_t>(dim_rows, 10)})}};
    rctx.effective_dop = dop;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    cascades::SearchEngine search(std::move(memo),
                                  cascades::RuleSet::Default());
    auto best = search.Optimize(root, PhysicalProperties{},
                                DefaultImplementationRules(), rctx);
    return dump_plan(best);
  };
  auto optimize_three_way_star = [&]() -> std::optional<std::string> {
    const std::string sfx = RandomString();
    TransactionContext tx = db_->BeginContext();
    const Schema fsc(
        "es_f_" + sfx,
        {Column("yr", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("d1_id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("d2_id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         Column("val", ValueType::kDouble, Constraint(Constraint::kNotNull))});
    const Schema d1sc(
        "es_d1_" + sfx,
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("cat", ValueType::kInt64, Constraint(Constraint::kNotNull))});
    const Schema d2sc(
        "es_d2_" + sfx,
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("reg", ValueType::kInt64, Constraint(Constraint::kNotNull))});
    auto ft = db_->CreateTable(tx, fsc);
    auto d1t = db_->CreateTable(tx, d1sc);
    auto d2t = db_->CreateTable(tx, d2sc);
    EXPECT_SUCCESS(ft.GetStatus());
    EXPECT_SUCCESS(d1t.GetStatus());
    EXPECT_SUCCESS(d2t.GetStatus());
    EXPECT_SUCCESS(tx.PreCommit());
    Memo memo;
    const GroupId gj = memo.Build(
        {"f", "d1", "d2"}, {{MakeEq("f", "d1_id", "d1", "id"), {"f", "d1"}},
                            {MakeEq("f", "d2_id", "d2", "id"), {"f", "d2"}}});
    memo.SetTableSchemas({{"f", fsc}, {"d1", d1sc}, {"d2", d2sc}});
    memo.SetTableUniqueKeys({{"d1", {{"d1.id"}}}, {"d2", {{"d2.id"}}}});
    const GroupId root = memo.EnsureDerivedGroup({"f", "d1", "d2"}, "agg");
    const std::vector<Expression> gkeys{ColumnValueExp(ColumnName("d1", "cat")),
                                        ColumnValueExp(ColumnName("d2", "reg")),
                                        ColumnValueExp(ColumnName("f", "yr"))};
    memo.AddExpression(
        root, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {gj},
                  .target_list = {
                      NamedExpression("cat", gkeys[0]),
                      NamedExpression("reg", gkeys[1]),
                      NamedExpression("yr", gkeys[2]),
                      NamedExpression(
                          "s", AggregateExpressionExp(
                                   AggregationType::kSum,
                                   ColumnValueExp(ColumnName("f", "val"))))},
                  .grouping_sets = gkeys});
    RuleContext rctx;
    rctx.tables = {{"f", std::make_shared<Table>(ft.Value())},
                   {"d1", std::make_shared<Table>(d1t.Value())},
                   {"d2", std::make_shared<Table>(d2t.Value())}};
    rctx.statistics = {
        {"f", make_stats(fsc, 1000000, {6, 20000, 20000, 1000000})},
        {"d1", make_stats(d1sc, 20000, {20000, 5})},
        {"d2", make_stats(d2sc, 20000, {20000, 4})}};
    rctx.effective_dop = 4;
    rctx.operator_memory_budget_bytes = size_t{64} << 20;
    cascades::SearchEngine search(std::move(memo),
                                  cascades::RuleSet::Default());
    auto best = search.Optimize(root, PhysicalProperties{},
                                DefaultImplementationRules(), rctx);
    return dump_plan(best);
  };

  // Grouping by f.yr (10 groups) over a 50k-row dimension would explode
  // pre-agg groups to NDV(f.yr, f.dim_id) (~158k); reject eager agg.
  const std::optional<std::string> exploded =
      optimize_two_way(1000000, 10, 50000, ColumnName("f", "yr"), 4);
  // Multi-hop star join (120 final groups) must not split a 20k dimension
  // above pre-agg.
  const std::optional<std::string> star = optimize_three_way_star();
  // High-reduction (1000x) and non-expanding (P == G == 10k, 50x) joins keep
  // eager aggregation.
  const std::optional<std::string> valid_1000x =
      optimize_two_way(1000000, 10, 1000, ColumnName("d", "cat"), 4);
  const std::optional<std::string> valid_same_g =
      optimize_two_way(500000, 10, 10000, ColumnName("d", "id"), 4);

  ASSERT_TRUE(exploded.has_value());
  ASSERT_TRUE(star.has_value());
  ASSERT_TRUE(valid_1000x.has_value());
  ASSERT_TRUE(valid_same_g.has_value());
  EXPECT_FALSE(has_partial_and_final(*exploded)) << *exploded;
  EXPECT_FALSE(has_partial_and_final(*star)) << *star;
  EXPECT_TRUE(has_partial_and_final(*valid_1000x)) << *valid_1000x;
  EXPECT_TRUE(has_partial_and_final(*valid_same_g)) << *valid_same_g;
}

TEST_F(ImplementationRulesTest,
       EagerAggOverJoinPrunesNonReducingAndNearUniqueMemoSides) {
  auto explores_eager_single = [](double fact_ndv, bool with_filter) {
    Memo memo;
    const GroupId gj = memo.Build(
        {"f", "d"}, {{MakeEq("f", "dim_id", "d", "id"), {"f", "d"}}});
    memo.SetTableSchemas(
        {{"f", Schema("f", {Column("dim_id", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})},
         {"d", Schema("d", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("cat", ValueType::kInt64)})}});
    if (with_filter) {
      memo.Get(memo.EnsureGroup({"f"})).filter = BinaryExpressionExp(
          ColumnValueExp(ColumnName("f", "v")), BinaryOperation::kGreaterThan,
          ConstantValueExp(Value(int64_t{0})));
    }
    memo.SetRelationRows({{"f", 1000.0}, {"d", fact_ndv}});
    memo.SetUnfilteredRelationRows({{"f", 1000.0}, {"d", fact_ndv}});
    memo.SetColumnNdvs({{"f.dim_id", fact_ndv}, {"d.id", fact_ndv}});
    const GroupId root = memo.EnsureDerivedGroup({"f", "d"}, "agg");
    memo.AddExpression(
        root,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gj},
            .target_list = {
                NamedExpression("cat", ColumnValueExp(ColumnName("d", "cat"))),
                NamedExpression("s",
                                AggregateExpressionExp(
                                    AggregationType::kSum,
                                    ColumnValueExp(ColumnName("f", "v"))))},
            .grouping_sets = {ColumnValueExp(ColumnName("d", "cat"))}});
    cascades::SearchEngine search(std::move(memo),
                                  cascades::RuleSet::Default());
    search.ExploreForTest(root);
    return std::ranges::any_of(search.GetMemo().Get(root).expressions,
                               [&](const LogicalExpression& e) {
                                 return e.children.size() == 1 &&
                                        search.GetMemo()
                                            .Get(e.children[0])
                                            .tag.starts_with("eager_agg_join:");
                               });
  };
  auto explores_eager_two_sided = [](double rx, double nx, double ry,
                                     double ny) {
    Memo memo;
    const GroupId gj =
        memo.Build({"x", "y"}, {{MakeEq("x", "k", "y", "k"), {"x", "y"}}});
    memo.SetTableSchemas(
        {{"x", Schema("x", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})},
         {"y", Schema("y", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})}});
    memo.SetRelationRows({{"x", rx}, {"y", ry}});
    memo.SetUnfilteredRelationRows({{"x", rx}, {"y", ry}});
    memo.SetColumnNdvs({{"x.k", nx}, {"y.k", ny}});
    const GroupId root = memo.EnsureDerivedGroup({"x", "y"}, "agg");
    memo.AddExpression(
        root,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gj},
            .target_list = {
                NamedExpression("c", AggregateExpressionExp(
                                         AggregationType::kCount, nullptr)),
                NamedExpression("s",
                                AggregateExpressionExp(
                                    AggregationType::kSum,
                                    ColumnValueExp(ColumnName("x", "v"))))}});
    cascades::SearchEngine search(std::move(memo),
                                  cascades::RuleSet::Default());
    search.ExploreForTest(root);
    return std::ranges::any_of(
        search.GetMemo().Get(root).expressions,
        [&](const LogicalExpression& e) {
          return e.children.size() == 1 &&
                 (search.GetMemo()
                      .Get(e.children[0])
                      .tag.starts_with("eager_agg_join:") ||
                  search.GetMemo()
                      .Get(e.children[0])
                      .tag.starts_with("eager_final_agg:"));
        });
  };

  EXPECT_FALSE(explores_eager_single(600.0, /*with_filter=*/false));
  EXPECT_TRUE(explores_eager_single(200.0, /*with_filter=*/false));
  EXPECT_TRUE(explores_eager_single(600.0, /*with_filter=*/true));
  EXPECT_FALSE(explores_eager_two_sided(4608.0, 96.0, 96.0, 96.0));
  EXPECT_TRUE(explores_eager_two_sided(200.0, 5.0, 200.0, 4.0));
}

TEST_F(ImplementationRulesTest,
       HashJoinPrunesTransitiveKeysThroughAggMultiHopAndBothSides) {
  auto make_leaf = [](const std::string& name, std::vector<Column> cols) {
    return Plan(std::make_shared<ValuesPlan>(Schema(name, std::move(cols)),
                                             std::vector<Row>{}));
  };
  auto and_all = [](std::vector<Expression> parts) {
    Expression acc = std::move(parts.front());
    for (size_t i = 1; i < parts.size(); ++i) {
      acc = BinaryExpressionExp(std::move(acc), BinaryOperation::kAnd,
                                std::move(parts[i]));
    }
    return acc;
  };
  auto run_join =
      [](std::string_view rule_name, const Plan& lp, const Plan& rp,
         Expression pred, const std::string& lr, const std::string& rr,
         LogicalOperator op = LogicalOperator::kJoin, uint8_t jt = 0) {
        Memo memo;
        const GroupId root = memo.Build({lr, rr});
        const GroupId gl = memo.EnsureGroup({lr});
        const GroupId gr = memo.EnsureGroup({rr});
        LogicalExpression le = memo.Get(root).expressions.front();
        le.operation = op;
        le.join_type = jt;
        le.predicate = std::move(pred);
        const std::vector<BestPlan> ch{
            BestPlan{.plan = lp, .estimated_rows = 100.0, .group = gl},
            BestPlan{.plan = rp, .estimated_rows = 100.0, .group = gr}};
        return FindRule(rule_name).Apply(
            memo, root, le, ch, PhysicalProperties{}, RuleContext::Empty());
      };
  auto hash_keys = [&](const Plan& lp, const Plan& rp, Expression pred,
                       const std::string& lr = "l",
                       const std::string& rr = "r") -> size_t {
    const auto alts = run_join("hash_join", lp, rp, std::move(pred), lr, rr);
    if (alts.empty()) {
      return 0;
    }
    const auto* prod = dynamic_cast<const ProductPlan*>(alts[0].plan.get());
    return prod == nullptr ? size_t{0} : prod->LeftKeys().size();
  };

  const Plan t = make_leaf(
      "t", {Column("id", ValueType::kInt64), Column("yr", ValueType::kInt64)});
  const Plan mk = make_leaf("mk", {Column("movie_id", ValueType::kInt64)});
  const Plan mi = make_leaf("mi", {Column("movie_id", ValueType::kInt64)});
  const Plan a = make_leaf("a", {Column("k", ValueType::kInt64)});
  const Plan b = make_leaf("b", {Column("k", ValueType::kInt64)});
  const Plan c = make_leaf("c", {Column("k", ValueType::kInt64)});
  const Plan d = make_leaf("d", {Column("k", ValueType::kInt64)});
  const Plan x = make_leaf("x", {Column("z", ValueType::kInt64)});

  const Plan t_mk = std::make_shared<ProductPlan>(
      t, std::vector<ColumnName>{ColumnName("t", "id")}, mk,
      std::vector<ColumnName>{ColumnName("mk", "movie_id")});
  AggregatePayload pre_pl;
  pre_pl.group_keys = {
      NamedExpression("id", ColumnValueExp(ColumnName("t", "id"))),
      NamedExpression("movie_id", ColumnValueExp(ColumnName("mk", "movie_id"))),
      NamedExpression("yr", ColumnValueExp(ColumnName("t", "yr")))};
  pre_pl.aggregates = {NamedExpression(
      "$ea_cnt", AggregateExpressionExp(AggregationType::kCount, nullptr))};
  pre_pl.estimated_groups = 100.0;
  const Plan agg_t_mk =
      std::make_shared<HashAggregatePlan>(t_mk, std::move(pre_pl));

  const Expression j2_single = MakeEq("mi", "movie_id", "t", "id");
  const Expression j2_dup =
      and_all({j2_single, MakeEq("mi", "movie_id", "mk", "movie_id")});
  const auto j2_s_alts =
      run_join("hash_join", mi, agg_t_mk, j2_single, "mi", "agg");
  const auto j2_d_alts =
      run_join("hash_join", mi, agg_t_mk, j2_dup, "mi", "agg");
  const auto mj_alts =
      run_join("merge_join", mi, agg_t_mk, j2_dup, "mi", "agg");

  ASSERT_FALSE(j2_s_alts.empty());
  ASSERT_FALSE(j2_d_alts.empty());
  const auto* j2_prod =
      dynamic_cast<const ProductPlan*>(j2_d_alts[0].plan.get());
  ASSERT_NE(j2_prod, nullptr);
  EXPECT_EQ(j2_prod->LeftKeys().size(), 1U);
  EXPECT_DOUBLE_EQ(j2_d_alts[0].estimated_rows, j2_s_alts[0].estimated_rows);
  ASSERT_FALSE(mj_alts.empty());
  const auto* mj = dynamic_cast<const MergeJoinPlan*>(mj_alts[0].plan.get());
  ASSERT_NE(mj, nullptr);
  EXPECT_EQ(mj->LeftKeys().size(), 1U);

  // Multi-hop transitive 4-way chain ((a=b) JOIN c on b=c) JOIN d on a=d, c=d.
  const Plan ab = std::make_shared<ProductPlan>(
      a, std::vector<ColumnName>{ColumnName("a", "k")}, b,
      std::vector<ColumnName>{ColumnName("b", "k")});
  const Plan abc = std::make_shared<ProductPlan>(
      ab, std::vector<ColumnName>{ColumnName("b", "k")}, c,
      std::vector<ColumnName>{ColumnName("c", "k")});
  EXPECT_EQ(hash_keys(abc, d,
                      and_all({MakeEq("a", "k", "d", "k"),
                               MakeEq("c", "k", "d", "k")})),
            1U);

  // Simultaneous equivalence on both join sides: a=b in L, c=d in R.
  const Plan cd = std::make_shared<ProductPlan>(
      c, std::vector<ColumnName>{ColumnName("c", "k")}, d,
      std::vector<ColumnName>{ColumnName("d", "k")});
  EXPECT_EQ(hash_keys(ab, cd,
                      and_all({MakeEq("a", "k", "c", "k"),
                               MakeEq("b", "k", "d", "k")})),
            1U);

  // Same-join cross-side transitivity (4 edges on 2x2 cols -> 3 kept).
  const Plan lab = make_leaf(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Plan rcd = make_leaf(
      "r", {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const Expression cycle =
      and_all({MakeEq("l", "a", "r", "c"), MakeEq("l", "a", "r", "d"),
               MakeEq("l", "b", "r", "c"), MakeEq("l", "b", "r", "d")});
  EXPECT_EQ(hash_keys(lab, rcd, cycle), 3U);

  // Selection over CrossJoin, Sort, Distinct, Limit, MergeJoin, and preserved
  // outer-join sides.
  const Plan sel_ab = std::make_shared<SelectionPlan>(
      std::make_shared<ProductPlan>(a, b), MakeEq("a", "k", "b", "k"));
  const Plan sort_ab = std::make_shared<SortPlan>(
      ab, std::vector<SortKey>{SortKey{ColumnValueExp(ColumnName("a", "k")),
                                       true, std::nullopt}});
  const Plan dist_ab = std::make_shared<DistinctPlan>(ab);
  const Plan lim_ab = std::make_shared<LimitPlan>(ab, 10, 0);
  const Plan mj_ab = std::make_shared<MergeJoinPlan>(
      a, std::vector<ColumnName>{ColumnName("a", "k")}, b,
      std::vector<ColumnName>{ColumnName("b", "k")}, JoinKind::kInner);
  const Plan loj_pres = std::make_shared<ProductPlan>(
      ab, std::vector<ColumnName>{ColumnName("a", "k")}, x,
      std::vector<ColumnName>{ColumnName("x", "z")}, HashJoinMode::kInMemory,
      JoinKind::kLeftOuter);
  const Plan roj_pres = std::make_shared<ProductPlan>(
      x, std::vector<ColumnName>{ColumnName("x", "z")}, ab,
      std::vector<ColumnName>{ColumnName("a", "k")}, HashJoinMode::kInMemory,
      JoinKind::kRightOuter);
  const Expression ac_bc =
      and_all({MakeEq("a", "k", "c", "k"), MakeEq("b", "k", "c", "k")});
  EXPECT_EQ(hash_keys(sel_ab, c, ac_bc), 1U);
  EXPECT_EQ(hash_keys(sort_ab, c, ac_bc), 1U);
  EXPECT_EQ(hash_keys(dist_ab, c, ac_bc), 1U);
  EXPECT_EQ(hash_keys(lim_ab, c, ac_bc), 1U);
  EXPECT_EQ(hash_keys(mj_ab, c, ac_bc), 1U);
  EXPECT_EQ(hash_keys(loj_pres, c, ac_bc), 1U);
  EXPECT_EQ(hash_keys(roj_pres, c, ac_bc), 1U);

  // FreeJoin inner child sharing var 0 across a and b.
  const Schema ab_sc = a->GetSchema() + b->GetSchema();
  const Plan fj = std::make_shared<FreeJoinPlan>(
      std::vector<FreeJoinAtom>{FreeJoinAtom{.input = a,
                                             .key_vars = {0},
                                             .key_cols = {ColumnName("a", "k")},
                                             .key_types = {ValueType::kInt64},
                                             .key_is_unsigned = {0}},
                                FreeJoinAtom{.input = b,
                                             .key_vars = {0},
                                             .key_cols = {ColumnName("b", "k")},
                                             .key_types = {ValueType::kInt64},
                                             .key_is_unsigned = {0}}},
      std::vector<FreeJoinLevel>{
          FreeJoinLevel{.vars = {0}, .cover_atom = 0, .probe_atoms = {1}}},
      std::vector<FreeJoinOutputRef>{FreeJoinOutputRef{.atom = 0, .col = 0},
                                     FreeJoinOutputRef{.atom = 1, .col = 0}},
      1, nullptr, ab_sc, TableStatistics(ab_sc));
  EXPECT_EQ(hash_keys(fj, c, ac_bc), 1U);

  // Same exact DOUBLE kind and same explicit und:ci collation across all 3.
  const Plan da = make_leaf("a", {Column("k", ValueType::kDouble)});
  const Plan db_leaf = make_leaf("b", {Column("k", ValueType::kDouble)});
  const Plan dc = make_leaf("c", {Column("k", ValueType::kDouble)});
  const Plan dab = std::make_shared<ProductPlan>(
      da, std::vector<ColumnName>{ColumnName("a", "k")}, db_leaf,
      std::vector<ColumnName>{ColumnName("b", "k")});
  EXPECT_EQ(hash_keys(dab, dc, ac_bc), 1U);

  auto make_ci = [](const std::string& name) {
    Column col("k", ValueType::kVarChar);
    col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    return Plan(
        std::make_shared<ValuesPlan>(Schema(name, {col}), std::vector<Row>{}));
  };
  const Plan ci_ab = std::make_shared<ProductPlan>(
      make_ci("a"), std::vector<ColumnName>{ColumnName("a", "k")}, make_ci("b"),
      std::vector<ColumnName>{ColumnName("b", "k")});
  EXPECT_EQ(hash_keys(ci_ab, make_ci("c"), ac_bc), 1U);
}

TEST_F(ImplementationRulesTest, HashJoinPreservesNonTransitiveOuterAnd3VlKeys) {
  auto make_leaf = [](const std::string& name, std::vector<Column> cols) {
    return Plan(std::make_shared<ValuesPlan>(Schema(name, std::move(cols)),
                                             std::vector<Row>{}));
  };
  auto and_all = [](std::vector<Expression> parts) {
    Expression acc = std::move(parts.front());
    for (size_t i = 1; i < parts.size(); ++i) {
      acc = BinaryExpressionExp(std::move(acc), BinaryOperation::kAnd,
                                std::move(parts[i]));
    }
    return acc;
  };
  auto run_hj = [](const Plan& lp, const Plan& rp, Expression pred,
                   LogicalOperator op = LogicalOperator::kJoin, uint8_t jt = 0,
                   bool mark_null_aware = false) {
    Memo memo;
    const GroupId root = memo.Build({"l", "r"});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = op;
    le.join_type = jt;
    le.predicate = std::move(pred);
    le.mark_column = ColumnName("", "__mk");
    le.mark_null_aware = mark_null_aware;
    const std::vector<BestPlan> ch{
        BestPlan{.plan = lp, .estimated_rows = 100.0, .group = gl},
        BestPlan{.plan = rp, .estimated_rows = 100.0, .group = gr}};
    return FindRule("hash_join")
        .Apply(memo, root, le, ch, PhysicalProperties{}, RuleContext::Empty());
  };
  auto key_count = [&](const Plan& lp, const Plan& rp, Expression pred,
                       LogicalOperator op = LogicalOperator::kJoin,
                       uint8_t jt = 0, bool mark_null_aware = false) -> size_t {
    const auto alts = run_hj(lp, rp, std::move(pred), op, jt, mark_null_aware);
    if (alts.empty()) {
      return 0;
    }
    const auto* prod = dynamic_cast<const ProductPlan*>(alts[0].plan.get());
    return prod == nullptr ? size_t{0} : prod->LeftKeys().size();
  };

  const Plan a = make_leaf("a", {Column("k", ValueType::kInt64)});
  const Plan b = make_leaf("b", {Column("k", ValueType::kInt64)});
  const Plan c = make_leaf("c", {Column("k", ValueType::kInt64)});
  const Plan x = make_leaf("x", {Column("z", ValueType::kInt64)});
  const Plan ab = std::make_shared<ProductPlan>(
      a, std::vector<ColumnName>{ColumnName("a", "k")}, b,
      std::vector<ColumnName>{ColumnName("b", "k")});
  const Expression ac_bc =
      and_all({MakeEq("a", "k", "c", "k"), MakeEq("b", "k", "c", "k")});

  // Null-supplying sides of outer joins and FULL OUTER JOIN must NOT drop keys.
  const Plan loj_null_side = std::make_shared<ProductPlan>(
      x, std::vector<ColumnName>{ColumnName("x", "z")}, ab,
      std::vector<ColumnName>{ColumnName("a", "k")}, HashJoinMode::kInMemory,
      JoinKind::kLeftOuter);
  const Plan roj_null_side = std::make_shared<ProductPlan>(
      ab, std::vector<ColumnName>{ColumnName("a", "k")}, x,
      std::vector<ColumnName>{ColumnName("x", "z")}, HashJoinMode::kInMemory,
      JoinKind::kRightOuter);
  const Plan foj = std::make_shared<ProductPlan>(
      a, std::vector<ColumnName>{ColumnName("a", "k")}, b,
      std::vector<ColumnName>{ColumnName("b", "k")}, HashJoinMode::kInMemory,
      JoinKind::kFullOuter);
  EXPECT_EQ(key_count(loj_null_side, c, ac_bc), 2U);
  EXPECT_EQ(key_count(roj_null_side, c, ac_bc), 2U);
  EXPECT_EQ(key_count(foj, c, ac_bc), 2U);

  // IS NOT DISTINCT FROM (child or outer) must NOT drop keys.
  auto ns_ab = std::make_shared<ProductPlan>(
      a, std::vector<ColumnName>{ColumnName("a", "k")}, b,
      std::vector<ColumnName>{ColumnName("b", "k")});
  ns_ab->SetJoinNotes({true}, nullptr);
  EXPECT_EQ(key_count(ns_ab, c, ac_bc), 2U);
  const Expression ac_bc_ns = and_all(
      {MakeEq("a", "k", "c", "k", BinaryOperation::kIsNotDistinctFrom),
       MakeEq("b", "k", "c", "k", BinaryOperation::kIsNotDistinctFrom)});
  EXPECT_EQ(key_count(ab, c, ac_bc_ns), 2U);

  // Mismatched NUMERIC scale and FLOAT32 vs FLOAT64 must NOT drop keys.
  Column n2("k", ValueType::kNumeric);
  n2.SetNumericParameters(10, 2);
  Column n4("k", ValueType::kNumeric);
  n4.SetNumericParameters(10, 4);
  const Plan n_ab = std::make_shared<ProductPlan>(
      make_leaf("a", {n2}), std::vector<ColumnName>{ColumnName("a", "k")},
      make_leaf("b", {n4}), std::vector<ColumnName>{ColumnName("b", "k")});
  EXPECT_EQ(key_count(n_ab, make_leaf("c", {n2}), ac_bc), 2U);

  Column f32("k", ValueType::kDouble);
  f32.SetDeclaredNumericKind(DeclaredNumericKind::kFloat32);
  Column f64("k", ValueType::kDouble);
  const Plan f_ab = std::make_shared<ProductPlan>(
      make_leaf("a", {f32}), std::vector<ColumnName>{ColumnName("a", "k")},
      make_leaf("b", {f32}), std::vector<ColumnName>{ColumnName("b", "k")});
  EXPECT_EQ(key_count(f_ab, make_leaf("c", {f64}), ac_bc), 2U);

  // One-side-only equality (`b.x = b.y` without `a.x = a.y`) stays 2 keys.
  const Plan axy = make_leaf(
      "a", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Plan bxy = std::make_shared<SelectionPlan>(
      make_leaf("b", {Column("x", ValueType::kInt64),
                      Column("y", ValueType::kInt64)}),
      MakeEq("b", "x", "b", "y"));
  EXPECT_EQ(key_count(axy, bxy,
                      and_all({MakeEq("a", "x", "b", "x"),
                               MakeEq("a", "y", "b", "y")})),
            2U);

  // 3VL joins: child-proven strict equality IS preserved (unlocks 1-key NAA),
  // whereas cross-side 2x2 cycle on 2-valued LEFT OUTER/kMark drops to 3 keys
  // and 3VL kNullAwareAnti / null-aware kMark refuses cross-side dropping.
  EXPECT_EQ(key_count(ab, c, ac_bc, LogicalOperator::kAntiJoin,
                      static_cast<uint8_t>(JoinKind::kNullAwareAnti)),
            1U);
  const Plan lab = make_leaf(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Plan rcd = make_leaf(
      "r", {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const Expression cycle =
      and_all({MakeEq("l", "a", "r", "c"), MakeEq("l", "a", "r", "d"),
               MakeEq("l", "b", "r", "c"), MakeEq("l", "b", "r", "d")});
  EXPECT_EQ(key_count(lab, rcd, cycle, LogicalOperator::kOuterJoin, 0), 3U);
  EXPECT_EQ(key_count(lab, rcd, cycle, LogicalOperator::kJoin,
                      static_cast<uint8_t>(JoinKind::kMark),
                      /*mark_null_aware=*/false),
            3U);
  EXPECT_TRUE(run_hj(lab, rcd, cycle, LogicalOperator::kAntiJoin,
                     static_cast<uint8_t>(JoinKind::kNullAwareAnti))
                  .empty());
  const auto na_mark_alts = run_hj(lab, rcd, cycle, LogicalOperator::kJoin,
                                   static_cast<uint8_t>(JoinKind::kMark),
                                   /*mark_null_aware=*/true);
  ASSERT_EQ(na_mark_alts.size(), 1U);
  const auto* na_mark_prod =
      dynamic_cast<const ProductPlan*>(na_mark_alts[0].plan.get());
  ASSERT_NE(na_mark_prod, nullptr);
  EXPECT_TRUE(na_mark_prod->LeftKeys().empty());
  ASSERT_NE(na_mark_prod->ResidualNote(), nullptr);
  EXPECT_EQ(SplitConjuncts(na_mark_prod->ResidualNote()).size(), 4U);

  // Correlated null-aware kMark emits a 1-key hash join on the null-safe
  // correlation key and demotes plain `=` keys into ResidualNote(); keeping all
  // 4 cycle conjuncts (instead of 3) verifies `allow_cross_transitive ==
  // false`.
  const Plan l_corr = make_leaf(
      "l", {Column("corr", ValueType::kInt64), Column("a", ValueType::kInt64),
            Column("b", ValueType::kInt64)});
  const Plan r_corr = make_leaf(
      "r", {Column("corr", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("d", ValueType::kInt64)});
  const Expression corr_cycle = and_all(
      {MakeEq("l", "corr", "r", "corr", BinaryOperation::kIsNotDistinctFrom),
       MakeEq("l", "a", "r", "c"), MakeEq("l", "a", "r", "d"),
       MakeEq("l", "b", "r", "c"), MakeEq("l", "b", "r", "d")});
  const auto corr_mark_alts =
      run_hj(l_corr, r_corr, corr_cycle, LogicalOperator::kJoin,
             static_cast<uint8_t>(JoinKind::kMark),
             /*mark_null_aware=*/true);
  ASSERT_FALSE(corr_mark_alts.empty());
  const auto* corr_mark_prod =
      dynamic_cast<const ProductPlan*>(corr_mark_alts[0].plan.get());
  ASSERT_NE(corr_mark_prod, nullptr);
  EXPECT_EQ(corr_mark_prod->LeftKeys().size(), 1U);
  ASSERT_NE(corr_mark_prod->ResidualNote(), nullptr);
  EXPECT_EQ(SplitConjuncts(corr_mark_prod->ResidualNote()).size(), 4U);

  // IndexJoin with SetLookupRange: equality prefix (`k`) prunes 2 -> 1, while
  // the appended range-bound column (`x`) must NOT be treated as an equality.
  {
    TransactionContext wtx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(wtx, Schema("idx_r", {Column("k", ValueType::kInt64),
                                               Column("x", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(db_->CreateIndex(
        wtx, "idx_r",
        IndexSchema("idx_rkx", {0, 1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  TransactionContext rtx = db_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rtbl, rtx.GetTable("idx_r"));
  ASSERT_EQ(rtbl->IndexCount(), 1U);
  const Plan l_ij = make_leaf(
      "l", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Plan s_ij = make_leaf(
      "s", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const TableStatistics r_ij_ts(rtbl->GetSchema());
  auto ij = std::make_shared<ProductPlan>(
      l_ij, std::vector<ColumnName>{ColumnName("l", "k")}, *rtbl,
      rtbl->GetIndex(0), std::vector<ColumnName>{ColumnName("idx_r", "k")},
      r_ij_ts);
  ASSERT_TRUE(ij->SetLookupRange(1, ColumnName("l", "x"),
                                 ColumnName("idx_r", "x"),
                                 BinaryOperation::kLessThan));
  EXPECT_EQ(key_count(ij, s_ij,
                      and_all({MakeEq("l", "k", "s", "k"),
                               MakeEq("idx_r", "k", "s", "k")})),
            1U);
  EXPECT_EQ(key_count(ij, s_ij,
                      and_all({MakeEq("l", "x", "s", "x"),
                               MakeEq("idx_r", "x", "s", "x")})),
            2U);
  ASSERT_SUCCESS(rtx.Abort());
}

TEST_F(ImplementationRulesTest,
       AggregationPropagatesEquivalenceClassesAcrossGroupKeys) {
  Memo memo;
  const Schema st(
      "t", {Column("id", ValueType::kInt64), Column("yr", ValueType::kInt64)});
  const Schema smk("mk", {Column("movie_id", ValueType::kInt64)});
  memo.SetTableSchemas({{"t", st}, {"mk", smk}});
  (void)memo.Build({"t", "mk"});
  const GroupId gt = memo.EnsureGroup({"t"});
  const GroupId gmk = memo.EnsureGroup({"mk"});
  const GroupId gj = memo.EnsureDerivedGroup({"t", "mk"}, "j");
  ASSERT_TRUE(memo.AddExpression(
      gj, LogicalExpression{.operation = LogicalOperator::kJoin,
                            .children = {gt, gmk},
                            .predicate = MakeEq("t", "id", "mk", "movie_id")}));
  const std::vector<std::string> rels = {"t", "mk"};
  const auto& child_lp = memo.Get(gj).logical_properties;
  ASSERT_TRUE(child_lp.AreEqual("t.id", "mk.movie_id"));
  ASSERT_EQ(child_lp.typed_equivalence_classes.size(), 1U);
  const std::vector<cascades::LogicalChildView> kids{
      {.props = &child_lp, .relations = &rels}};

  // Implicit grouping keys (EagerAggOverJoin shape).
  const LogicalExpression eager_agg{
      .operation = LogicalOperator::kAggregation,
      .children = {gj},
      .target_list = {NamedExpression(
          "$cnt", AggregateExpressionExp(AggregationType::kCount, nullptr))},
      .grouping_sets = {ColumnValueExp(ColumnName("t", "id")),
                        ColumnValueExp(ColumnName("mk", "movie_id")),
                        ColumnValueExp(ColumnName("t", "yr"))}};
  const auto eager_lp = cascades::DeriveNodeLogicalProperties(
      memo, rels, Expression{}, eager_agg, kids);

  EXPECT_TRUE(eager_lp.AreEqual("t.id", "mk.movie_id"));
  EXPECT_FALSE(eager_lp.AreEqual("t.id", "t.yr"));
  ASSERT_EQ(eager_lp.typed_equivalence_classes.size(), 1U);
  EXPECT_EQ(eager_lp.typed_equivalence_classes[0].column_ids.size(), 2U);

  // Explicit aliased grouping keys propagate without stale ColumnIds.
  const LogicalExpression aliased_agg{
      .operation = LogicalOperator::kAggregation,
      .children = {gj},
      .target_list = {
          NamedExpression("gx", ColumnValueExp(ColumnName("t", "id"))),
          NamedExpression("gy", ColumnValueExp(ColumnName("mk", "movie_id")))},
      .grouping_sets = {ColumnValueExp(ColumnName("t", "id")),
                        ColumnValueExp(ColumnName("mk", "movie_id"))}};
  const auto aliased_lp = cascades::DeriveNodeLogicalProperties(
      memo, rels, Expression{}, aliased_agg, kids);

  EXPECT_TRUE(aliased_lp.AreEqual("gx", "gy"));
  ASSERT_EQ(aliased_lp.typed_equivalence_classes.size(), 1U);
  EXPECT_TRUE(aliased_lp.typed_equivalence_classes[0].column_ids.empty());

  // Duplicating one source column or mismatching grouping_sets stays empty.
  const LogicalExpression dup_agg{
      .operation = LogicalOperator::kAggregation,
      .children = {gj},
      .target_list = {
          NamedExpression("gx", ColumnValueExp(ColumnName("t", "id"))),
          NamedExpression("gy", ColumnValueExp(ColumnName("t", "id")))},
      .grouping_sets = {ColumnValueExp(ColumnName("t", "id")),
                        ColumnValueExp(ColumnName("t", "id"))}};
  const auto dup_lp = cascades::DeriveNodeLogicalProperties(
      memo, rels, Expression{}, dup_agg, kids);

  EXPECT_TRUE(dup_lp.equivalence_classes.empty());
  EXPECT_TRUE(dup_lp.typed_equivalence_classes.empty());

  LogicalExpression mismatched_agg = eager_agg;
  mismatched_agg.partition_by = {ColumnValueExp(ColumnName("t", "id"))};
  const auto mm_lp = cascades::DeriveNodeLogicalProperties(
      memo, rels, Expression{}, mismatched_agg, kids);

  EXPECT_TRUE(mm_lp.equivalence_classes.empty());
  EXPECT_TRUE(mm_lp.typed_equivalence_classes.empty());
}

TEST_F(ImplementationRulesTest,
       SurrogateDimDiscountRespectsL2BudgetAndExcludesParallelMerge) {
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
  auto agg_cpu = [&](size_t fact_rows, size_t dim_rows, size_t cat_ndv,
                     size_t op_budget, size_t dop, HashJoinMode mode) {
    const std::string sfx = RandomString();
    TransactionContext tx = db_->BeginContext();
    const Schema fsc("sd_f_" + sfx, {Column("dim_id", ValueType::kInt64),
                                     Column("val", ValueType::kInt64)});
    const Schema dsc("sd_d_" + sfx, {Column("id", ValueType::kInt64),
                                     Column("cat", ValueType::kVarChar)});
    auto ft = db_->CreateTable(tx, fsc);
    auto dt = db_->CreateTable(tx, dsc);
    EXPECT_SUCCESS(ft.GetStatus());
    EXPECT_SUCCESS(dt.GetStatus());
    EXPECT_SUCCESS(tx.PreCommit());
    const Plan f_scan = std::make_shared<RelationRenamePlan>(
        std::make_shared<FullScanPlan>(
            ft.Value(), make_stats(fsc, fact_rows, {dim_rows, fact_rows})),
        "f", std::string(fsc.Name()));
    const Plan d_scan = std::make_shared<RelationRenamePlan>(
        std::make_shared<FullScanPlan>(
            dt.Value(), make_stats(dsc, dim_rows, {dim_rows, cat_ndv})),
        "d", std::string(dsc.Name()));
    const Plan hj = std::make_shared<ProductPlan>(
        f_scan, std::vector<ColumnName>{ColumnName("f", "dim_id")}, d_scan,
        std::vector<ColumnName>{ColumnName("d", "id")}, mode, JoinKind::kInner,
        fact_rows);
    Memo memo;
    const GroupId gj = memo.Build({"f", "d"});
    const GroupId ga = memo.EnsureDerivedGroup({"f", "d"}, "agg");
    const Expression gk = ColumnValueExp(ColumnName("d", "cat"));
    const LogicalExpression le{
        .operation = LogicalOperator::kAggregation,
        .children = {gj},
        .target_list = {
            NamedExpression("cat", gk),
            NamedExpression("s", AggregateExpressionExp(
                                     AggregationType::kSum,
                                     ColumnValueExp(ColumnName("f", "val"))))},
        .grouping_sets = {gk}};
    RuleContext rctx;
    rctx.effective_dop = dop;
    rctx.operator_memory_budget_bytes = op_budget;
    const auto alts =
        FindRule("aggregation")
            .Apply(memo, ga, le,
                   {BestPlan{.plan = hj,
                             .estimated_rows = static_cast<double>(fact_rows),
                             .group = gj}},
                   PhysicalProperties{}, rctx);
    EXPECT_FALSE(alts.empty());
    return alts.empty() ? -1.0 : alts.front().cost_breakdown.cpu;
  };
  constexpr size_t kLargeBudget = size_t{64} << 20;

  // Build rows * 4B > 256 KiB (102K * 4B = 408 KiB) fails raw_ids reservation
  // even when distinct group count is tiny; dict+map overhead > 256 KiB (10K
  // distinct) and tight op_budget (128 KiB / 4 = 32 KiB) also fail closed.
  const double big_hi_mem = agg_cpu(1440000, 102000, 102000, kLargeBudget, 8,
                                    HashJoinMode::kInMemory);
  const double big_hi_hyb =
      agg_cpu(1440000, 102000, 102000, kLargeBudget, 8, HashJoinMode::kHybrid);
  const double big_lo_mem =
      agg_cpu(1440000, 102000, 10, kLargeBudget, 8, HashJoinMode::kInMemory);
  const double big_lo_hyb =
      agg_cpu(1440000, 102000, 10, kLargeBudget, 8, HashJoinMode::kHybrid);
  const double mid_hi_mem =
      agg_cpu(500000, 10000, 10000, kLargeBudget, 8, HashJoinMode::kInMemory);
  const double mid_hi_hyb =
      agg_cpu(500000, 10000, 10000, kLargeBudget, 8, HashJoinMode::kHybrid);
  const double tight_mem = agg_cpu(100000, 1000, 1000, size_t{128} << 10, 8,
                                   HashJoinMode::kInMemory);
  const double tight_hyb =
      agg_cpu(100000, 1000, 1000, size_t{128} << 10, 8, HashJoinMode::kHybrid);
  // Small fitting dimensions still earn the SurrogateDim discount, and the
  // discount is identical at NDV=10 and NDV=1000 (merge_cpu is excluded).
  const double fit_lo_mem =
      agg_cpu(100000, 1000, 10, kLargeBudget, 8, HashJoinMode::kInMemory);
  const double fit_lo_hyb =
      agg_cpu(100000, 1000, 10, kLargeBudget, 8, HashJoinMode::kHybrid);
  const double fit_hi_mem =
      agg_cpu(100000, 1000, 1000, kLargeBudget, 8, HashJoinMode::kInMemory);
  const double fit_hi_hyb =
      agg_cpu(100000, 1000, 1000, kLargeBudget, 8, HashJoinMode::kHybrid);
  // Without the phantom SurrogateDim discount on a 102K dimension, a 14x
  // non-expanding join (like TPC-DS q83 cr_items/sr_items) keeps EagerAgg.
  std::optional<std::string> q83_plan;
  {
    const std::string sfx = RandomString();
    TransactionContext tx = db_->BeginContext();
    const Schema fsc("q83_f_" + sfx, {Column("item_sk", ValueType::kInt64),
                                      Column("qty", ValueType::kInt64)});
    const Schema dsc("q83_d_" + sfx,
                     {Column("i_item_sk", ValueType::kInt64),
                      Column("i_item_id", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, ft, db_->CreateTable(tx, fsc));
    ASSIGN_OR_ASSERT_FAIL(Table, dt, db_->CreateTable(tx, dsc));
    ASSERT_SUCCESS(tx.PreCommit());
    Memo memo;
    const GroupId gj = memo.Build(
        {"f", "d"}, {{MakeEq("f", "item_sk", "d", "i_item_sk"), {"f", "d"}}});
    memo.SetTableSchemas({{"f", fsc}, {"d", dsc}});
    const GroupId root = memo.EnsureDerivedGroup({"f", "d"}, "agg");
    const Expression gk = ColumnValueExp(ColumnName("d", "i_item_id"));
    memo.AddExpression(
        root, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {gj},
                  .target_list = {
                      NamedExpression("item_id", gk),
                      NamedExpression(
                          "qty", AggregateExpressionExp(
                                     AggregationType::kSum,
                                     ColumnValueExp(ColumnName("f", "qty"))))},
                  .grouping_sets = {gk}});
    RuleContext rctx;
    rctx.tables = {{"f", std::make_shared<Table>(ft)},
                   {"d", std::make_shared<Table>(dt)}};
    rctx.statistics = {{"f", std::make_shared<TableStatistics>(
                                 make_stats(fsc, 1440000, {100000, 100}))},
                       {"d", std::make_shared<TableStatistics>(
                                 make_stats(dsc, 102000, {102000, 102000}))}};
    rctx.effective_dop = 8;
    rctx.operator_memory_budget_bytes = size_t{256} << 20;
    cascades::SearchEngine search(std::move(memo),
                                  cascades::RuleSet::Default());
    if (auto best = search.Optimize(root, PhysicalProperties{},
                                    DefaultImplementationRules(), rctx);
        best.has_value() && best->plan) {
      std::ostringstream oss;
      best->plan->Dump(oss, 0);
      q83_plan = oss.str();
    }
  }

  EXPECT_DOUBLE_EQ(big_hi_mem, big_hi_hyb);
  EXPECT_DOUBLE_EQ(big_lo_mem, big_lo_hyb);
  EXPECT_DOUBLE_EQ(mid_hi_mem, mid_hi_hyb);
  EXPECT_DOUBLE_EQ(tight_mem, tight_hyb);
  EXPECT_LT(fit_lo_mem, fit_lo_hyb);
  EXPECT_LT(fit_hi_mem, fit_hi_hyb);
  EXPECT_GT(fit_hi_hyb, fit_lo_hyb);
  EXPECT_NEAR(fit_lo_hyb - fit_lo_mem, fit_hi_hyb - fit_hi_mem, 1e-6);
  ASSERT_TRUE(q83_plan.has_value());
  EXPECT_NE(q83_plan->find("PARTIAL"), std::string::npos) << *q83_plan;
  EXPECT_NE(q83_plan->find("FINAL"), std::string::npos) << *q83_plan;
}

TEST_F(ImplementationRulesTest,
       HashJoinPreservesKeysWhenVarCharMayCarryRuntimeCollation) {
  const std::string sfx = RandomString();
  const std::string t_a = "rt_a_" + sfx;
  const std::string t_b = "rt_b_" + sfx;
  const std::string t_c = "rt_c_" + sfx;
  const std::string t_r = "rt_r_" + sfx;
  const std::string t_ci = "rt_ci_" + sfx;
  Column ci_s("s", ValueType::kVarChar);
  ci_s.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  {
    TransactionContext wtx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(wtx, Schema(t_a, {Column("flag", ValueType::kInt64),
                                           Column("s", ValueType::kVarChar),
                                           Column("s2", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db_->CreateTable(wtx, Schema(t_b, {Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db_->CreateTable(wtx, Schema(t_c, {Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db_->CreateTable(wtx, Schema(t_r, {Column("c1", ValueType::kVarChar),
                                           Column("c2", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(db_->CreateTable(wtx, Schema(t_ci, {ci_s})).GetStatus());
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  TransactionContext rtx = db_->BeginContext();
  auto make_scan = [&](const std::string& tbl_name, const std::string& alias) {
    auto tbl = rtx.GetTable(tbl_name);
    EXPECT_SUCCESS(tbl.GetStatus());
    auto stats = rtx.GetStats(tbl_name);
    EXPECT_SUCCESS(stats.GetStatus());
    const Plan raw =
        std::make_shared<FullScanPlan>(*tbl.Value(), *stats.Value());
    return Plan(std::make_shared<RelationRenamePlan>(raw, alias, tbl_name));
  };
  auto and_all = [](std::vector<Expression> parts) {
    Expression acc = std::move(parts.front());
    for (size_t i = 1; i < parts.size(); ++i) {
      acc = BinaryExpressionExp(std::move(acc), BinaryOperation::kAnd,
                                std::move(parts[i]));
    }
    return acc;
  };
  auto collate_exp = [](Expression expr, std::string_view spec) {
    return FunctionCallExp(
        "collate",
        {std::move(expr), ConstantValueExp(Value(std::string(spec)))});
  };
  auto join_keys = [](std::string_view rule_name, const Plan& lp,
                      const Plan& rp, Expression pred) -> size_t {
    Memo memo;
    const GroupId root = memo.Build({"l", "r"});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.predicate = std::move(pred);
    const std::vector<BestPlan> ch{
        BestPlan{.plan = lp, .estimated_rows = 100.0, .group = gl},
        BestPlan{.plan = rp, .estimated_rows = 100.0, .group = gr}};
    const auto alts = FindRule(rule_name).Apply(
        memo, root, le, ch, PhysicalProperties{}, RuleContext::Empty());
    if (alts.empty()) {
      return 0;
    }
    if (const auto* prod = dynamic_cast<const ProductPlan*>(alts[0].plan.get());
        prod != nullptr) {
      return prod->LeftKeys().size();
    }
    if (const auto* mj = dynamic_cast<const MergeJoinPlan*>(alts[0].plan.get());
        mj != nullptr) {
      return mj->LeftKeys().size();
    }
    return 0;
  };

  const Plan scan_a = make_scan(t_a, "a");
  const Plan scan_b = make_scan(t_b, "b");
  const Plan scan_c = make_scan(t_c, "c");
  const Plan scan_r = make_scan(t_r, "r");
  const Plan scan_ci_a = make_scan(t_ci, "a");
  const Plan scan_ci_b = make_scan(t_ci, "b");
  const Plan scan_ci_c = make_scan(t_ci, "c");
  const Expression flag_eq_1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "flag")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{1})));
  const Expression a_s = ColumnValueExp(ColumnName("a", "s"));
  const Expression ac_bc =
      and_all({MakeEq("a", "s", "c", "s"), MakeEq("b", "s", "c", "s")});
  const Expression bc_ac =
      and_all({MakeEq("b", "s", "c", "s"), MakeEq("a", "s", "c", "s")});

  // Counterexample 1: runtime und:ci hiding under static Collation::kNone via
  // IF, COALESCE, NULLIF, CAST, ValuesPlan, HashAggregate, and partial/final
  // aggregate state.
  const Plan proj_rt_ci = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a,
          std::vector<NamedExpression>{NamedExpression(
              "s", FunctionCallExp(
                       "if", {flag_eq_1, collate_exp(a_s, "und:ci"), a_s}))}),
      "a", "");
  ASSERT_EQ(proj_rt_ci->GetSchema().GetColumn(0).GetCollation(), 0U);
  const Plan join_rt_ci_b = std::make_shared<ProductPlan>(
      proj_rt_ci, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  AggregatePayload rt_agg_pl;
  rt_agg_pl.group_keys = {
      NamedExpression("as", ColumnValueExp(ColumnName("a", "s"))),
      NamedExpression("bs", ColumnValueExp(ColumnName("b", "s")))};
  rt_agg_pl.estimated_groups = 10.0;
  const Plan agg_rt_ci =
      std::make_shared<HashAggregatePlan>(join_rt_ci_b, std::move(rt_agg_pl));
  const Plan proj_coalesce_ci = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a, std::vector<NamedExpression>{NamedExpression(
                      "s", FunctionCallExp(
                               "coalesce",
                               {a_s, collate_exp(ConstantValueExp(Value("x")),
                                                 "und:ci")}))}),
      "a", "");
  ASSERT_EQ(proj_coalesce_ci->GetSchema().GetColumn(0).GetCollation(), 0U);
  const Plan proj_nullif_ci = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a,
          std::vector<NamedExpression>{NamedExpression(
              "s",
              FunctionCallExp(
                  "nullif", {FunctionCallExp(
                                 "coalesce",
                                 {a_s, collate_exp(ConstantValueExp(Value("x")),
                                                   "und:ci")}),
                             ConstantValueExp(Value("z"))}))}),
      "a", "");
  ASSERT_EQ(proj_nullif_ci->GetSchema().GetColumn(0).GetCollation(), 0U);
  const Plan proj_cast_ci = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a, std::vector<NamedExpression>{NamedExpression(
                      "s", std::make_shared<CastExpression>(
                               collate_exp(a_s, "und:ci"), "VARCHAR"))}),
      "a", "");
  ASSERT_EQ(proj_cast_ci->GetSchema().GetColumn(0).GetCollation(), 0U);
  const Plan vals_rt_ci = std::make_shared<ValuesPlan>(
      Schema("a", {Column("s", ValueType::kVarChar)}),
      std::vector<Row>{Row({Value("A").WithCollation(2)})});
  const Plan join_coalesce = std::make_shared<ProductPlan>(
      proj_coalesce_ci, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan join_nullif = std::make_shared<ProductPlan>(
      proj_nullif_ci, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan join_cast = std::make_shared<ProductPlan>(
      proj_cast_ci, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan join_vals_ci = std::make_shared<ProductPlan>(
      vals_rt_ci, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  auto partial_sa = std::make_shared<AggregateExpression>(
      AggregationType::kStringAgg, a_s, false);
  partial_sa->SetPartialMode(PartialAggMode::kPartial);
  const Plan partial_agg = std::make_shared<HashAggregatePlan>(
      scan_a,
      AggregatePayload{.group_keys = {},
                       .aggregates = {NamedExpression("st", partial_sa)},
                       .estimated_groups = 1.0});
  auto final_sa = std::make_shared<AggregateExpression>(
      AggregationType::kStringAgg, ColumnValueExp(ColumnName("", "st")), false);
  final_sa->SetPartialMode(PartialAggMode::kFinal);
  const Plan final_agg = std::make_shared<RelationRenamePlan>(
      std::make_shared<HashAggregatePlan>(
          partial_agg,
          AggregatePayload{.group_keys = {},
                           .aggregates = {NamedExpression("s", final_sa)},
                           .estimated_groups = 1.0}),
      "a", "");
  ASSERT_EQ(final_agg->GetSchema().GetColumn(0).Type(), ValueType::kVarChar);
  ASSERT_EQ(final_agg->GetSchema().GetColumn(0).GetCollation(), 0U);
  const Plan join_final_agg = std::make_shared<ProductPlan>(
      final_agg, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});

  // Counterexample 2: runtime binary under static kNone (could suppress
  // und:ci vs binary collation conflict), mixed UNION ALL under static und:ci,
  // and declared und:ci ValuesPlan carrying an untagged kNone cell.
  const Plan proj_rt_bin = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a,
          std::vector<NamedExpression>{NamedExpression(
              "s", FunctionCallExp(
                       "if", {flag_eq_1, collate_exp(a_s, "binary"), a_s}))}),
      "a", "");
  ASSERT_EQ(proj_rt_bin->GetSchema().GetColumn(0).GetCollation(), 0U);
  const Plan proj_rt_ci_c =
      std::make_shared<RelationRenamePlan>(proj_rt_ci, "c", "a");
  const Plan join_rt_bin_b = std::make_shared<ProductPlan>(
      proj_rt_bin, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan vals_rt_bin = std::make_shared<ValuesPlan>(
      Schema("a", {Column("s", ValueType::kVarChar)}),
      std::vector<Row>{Row({Value("a").WithCollation(1)})});
  const Plan join_vals_bin = std::make_shared<ProductPlan>(
      vals_rt_bin, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan union_ci_rt_bin = std::make_shared<RelationRenamePlan>(
      std::make_shared<SetOperationPlan>(
          std::vector<Plan>{scan_ci_a, proj_rt_bin},
          SetOperationKind::kUnionAll),
      "a", "");
  ASSERT_EQ(union_ci_rt_bin->GetSchema().GetColumn(0).GetCollation(),
            static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Plan join_union_ci_bin = std::make_shared<ProductPlan>(
      union_ci_rt_bin, std::vector<ColumnName>{ColumnName("a", "s")}, scan_ci_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan vals_ci_untagged = std::make_shared<ValuesPlan>(
      Schema("a", {ci_s}), std::vector<Row>{Row({Value("A")})});
  const Plan join_vals_ci_untagged = std::make_shared<ProductPlan>(
      vals_ci_untagged, std::vector<ColumnName>{ColumnName("a", "s")},
      scan_ci_b, std::vector<ColumnName>{ColumnName("b", "s")});

  // Counterexample 3: same-join cross_dsu 2x2 cycle with one runtime und:ci
  // column (`lp.a`) and one plain column (`lp.b`) must keep all 4 keys.
  const Plan lp_mixed = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a,
          std::vector<NamedExpression>{
              NamedExpression(
                  "a", FunctionCallExp(
                           "if", {flag_eq_1, collate_exp(a_s, "und:ci"), a_s})),
              NamedExpression("b", ColumnValueExp(ColumnName("a", "s2")))}),
      "lp", "");
  const Expression cycle_ab_first =
      and_all({MakeEq("lp", "a", "r", "c1"), MakeEq("lp", "a", "r", "c2"),
               MakeEq("lp", "b", "r", "c2"), MakeEq("lp", "b", "r", "c1")});
  const Expression cycle_b_first =
      and_all({MakeEq("lp", "b", "r", "c1"), MakeEq("lp", "b", "r", "c2"),
               MakeEq("lp", "a", "r", "c1"), MakeEq("lp", "a", "r", "c2")});

  // Opaque / fail-closed plans: DerivedInputPlan, ParameterSlot, and 3-atom
  // FreeJoin with a runtime-collated middle atom bridging two plain atoms.
  auto make_derived = [](const Schema& sc) {
    return Plan(std::make_shared<DerivedInputPlan>(
        nullptr,
        DerivedInputPlan::Properties{
            sc, TableStatistics(sc), 0, false, false, std::nullopt, {}, {}}));
  };
  const Plan derived_lp =
      make_derived(Schema("lp", {Column("a", ValueType::kVarChar),
                                 Column("b", ValueType::kVarChar)}));
  const Plan derived_a =
      make_derived(Schema("a", {Column("s", ValueType::kVarChar)}));
  const Plan join_derived = std::make_shared<ProductPlan>(
      derived_a, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan proj_param = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a,
          std::vector<NamedExpression>{NamedExpression(
              "s",
              FunctionCallExp("coalesce", {a_s, std::make_shared<ParameterSlot>(
                                                    0, Value("x"))}))}),
      "a", "");
  const Plan join_param = std::make_shared<ProductPlan>(
      proj_param, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan fj_mid_ci = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a,
          std::vector<NamedExpression>{NamedExpression(
              "s", FunctionCallExp(
                       "if", {flag_eq_1, collate_exp(a_s, "und:ci"), a_s}))}),
      "m", "");
  const Schema fj_out_sc = scan_a->GetSchema() + scan_b->GetSchema();
  const Plan fj_bridge_ci = std::make_shared<FreeJoinPlan>(
      std::vector<FreeJoinAtom>{FreeJoinAtom{.input = scan_a,
                                             .key_vars = {0},
                                             .key_cols = {ColumnName("a", "s")},
                                             .key_types = {ValueType::kVarChar},
                                             .key_is_unsigned = {0}},
                                FreeJoinAtom{.input = fj_mid_ci,
                                             .key_vars = {0},
                                             .key_cols = {ColumnName("m", "s")},
                                             .key_types = {ValueType::kVarChar},
                                             .key_is_unsigned = {0}},
                                FreeJoinAtom{.input = scan_b,
                                             .key_vars = {0},
                                             .key_cols = {ColumnName("b", "s")},
                                             .key_types = {ValueType::kVarChar},
                                             .key_is_unsigned = {0}}},
      std::vector<FreeJoinLevel>{
          FreeJoinLevel{.vars = {0}, .cover_atom = 0, .probe_atoms = {1, 2}}},
      std::vector<FreeJoinOutputRef>{FreeJoinOutputRef{.atom = 0, .col = 0},
                                     FreeJoinOutputRef{.atom = 0, .col = 1},
                                     FreeJoinOutputRef{.atom = 0, .col = 2},
                                     FreeJoinOutputRef{.atom = 2, .col = 0}},
      1, nullptr, fj_out_sc, TableStatistics(fj_out_sc));

  // Positive controls: plain uncollated VARCHAR base tables (including through
  // RelationRename, Projection, HashAggregate, UNION ALL, untagged ValuesPlan,
  // and pure base-table und:ci scans) still prune redundant keys.
  const Plan plain_proj_a = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a, std::vector<NamedExpression>{NamedExpression("s", a_s)}),
      "a", "");
  const Plan plain_ab = std::make_shared<ProductPlan>(
      plain_proj_a, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  AggregatePayload plain_agg_pl;
  plain_agg_pl.group_keys = {
      NamedExpression("as", ColumnValueExp(ColumnName("a", "s"))),
      NamedExpression("bs", ColumnValueExp(ColumnName("b", "s")))};
  plain_agg_pl.estimated_groups = 10.0;
  const Plan plain_agg_ab =
      std::make_shared<HashAggregatePlan>(plain_ab, std::move(plain_agg_pl));
  const Plan plain_lp = std::make_shared<RelationRenamePlan>(
      std::make_shared<ProjectionPlan>(
          scan_a,
          std::vector<NamedExpression>{
              NamedExpression("a", a_s),
              NamedExpression("b", ColumnValueExp(ColumnName("a", "s2")))}),
      "lp", "");
  const Plan plain_vals_a = std::make_shared<ValuesPlan>(
      Schema("a", {Column("s", ValueType::kVarChar)}),
      std::vector<Row>{Row({Value("abc")})});
  const Plan plain_vals_ab = std::make_shared<ProductPlan>(
      plain_vals_a, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan plain_union_a = std::make_shared<RelationRenamePlan>(
      std::make_shared<SetOperationPlan>(
          std::vector<Plan>{plain_proj_a, scan_b}, SetOperationKind::kUnionAll),
      "a", "");
  const Plan plain_union_ab = std::make_shared<ProductPlan>(
      plain_union_a, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan base_ci_ab = std::make_shared<ProductPlan>(
      scan_ci_a, std::vector<ColumnName>{ColumnName("a", "s")}, scan_ci_b,
      std::vector<ColumnName>{ColumnName("b", "s")});

  EXPECT_EQ(join_keys("hash_join", join_rt_ci_b, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_rt_ci_b, scan_c, bc_ac), 2U);
  EXPECT_EQ(join_keys("merge_join", join_rt_ci_b, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", agg_rt_ci, scan_c,
                      and_all({MakeEq("", "as", "c", "s"),
                               MakeEq("", "bs", "c", "s")})),
            2U);
  EXPECT_EQ(join_keys("hash_join", join_coalesce, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_nullif, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_cast, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_vals_ci, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_final_agg, scan_c, ac_bc), 2U);

  EXPECT_EQ(join_keys("hash_join", join_rt_bin_b, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_rt_bin_b, proj_rt_ci_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_vals_bin, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_union_ci_bin, scan_ci_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_vals_ci_untagged, scan_ci_c, ac_bc),
            2U);

  EXPECT_EQ(join_keys("hash_join", lp_mixed, scan_r, cycle_ab_first), 4U);
  EXPECT_EQ(join_keys("hash_join", lp_mixed, scan_r, cycle_b_first), 4U);
  EXPECT_EQ(join_keys("hash_join", derived_lp, scan_r, cycle_ab_first), 4U);
  EXPECT_EQ(join_keys("hash_join", join_derived, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_param, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", fj_bridge_ci, scan_c, ac_bc), 2U);

  EXPECT_EQ(join_keys("hash_join", plain_ab, scan_c, ac_bc), 1U);
  EXPECT_EQ(join_keys("merge_join", plain_ab, scan_c, ac_bc), 1U);
  EXPECT_EQ(join_keys("hash_join", plain_agg_ab, scan_c,
                      and_all({MakeEq("", "as", "c", "s"),
                               MakeEq("", "bs", "c", "s")})),
            1U);
  EXPECT_EQ(join_keys("hash_join", plain_lp, scan_r, cycle_ab_first), 3U);
  EXPECT_EQ(join_keys("hash_join", plain_vals_ab, scan_c, ac_bc), 1U);
  EXPECT_EQ(join_keys("hash_join", plain_union_ab, scan_c, ac_bc), 1U);
  EXPECT_EQ(join_keys("hash_join", base_ci_ab, scan_ci_c, ac_bc), 1U);
  rtx.Abort();
}

TEST_F(ImplementationRulesTest,
       ArrayConcatAndCollateContainersPreserveRuntimeCollationGuard) {
  const auto arr_exp = [](std::vector<Expression> elems) {
    return ArrayExpressionExp(std::move(elems), "STRING");
  };
  const auto offset0 = [](Expression arr) {
    return FunctionCallExp(
        "array_element_offset",
        {std::move(arr), ConstantValueExp(Value(int64_t{0}))});
  };
  const Expression lit_b = ConstantValueExp(Value("b"));
  const Expression arr_b = arr_exp({lit_b});
  const Expression ci_a =
      ApplyCollationSpec(ConstantValueExp(Value("a")), "und:ci");
  const Expression bin_a =
      ApplyCollationSpec(ConstantValueExp(Value("a")), "binary");
  const Expression concat_arr_ci =
      offset0(FunctionCallExp("concat", {arr_exp({ci_a}), arr_b}));
  const Expression concat_arr_bin =
      offset0(FunctionCallExp("concat", {arr_exp({bin_a}), arr_b}));
  const Expression pipe_col_arr = offset0(FunctionCallExp(
      "concat", {ColumnValueExp(ColumnName("t", "arr")), arr_b}));
  const Expression collate_arr_bin =
      offset0(ApplyCollationSpec(arr_exp({ci_a}), "binary"));
  const Expression concat_plain =
      FunctionCallExp("concat", {ColumnValueExp(ColumnName("t", "s")), lit_b});
  const Expression lower_ci = FunctionCallExp("lower", {ci_a});
  const Expression reverse_ci = FunctionCallExp("reverse", {ci_a});
  const Expression collate_plain_bin =
      ApplyCollationSpec(ColumnValueExp(ColumnName("t", "s")), "binary");
  const auto arr_col_carries = [](const ColumnName& col) {
    return col.name == "arr";
  };

  EXPECT_TRUE(ExpressionMayProduceCollation(
      concat_arr_ci, Collation::kCaseInsensitive, arr_col_carries));
  EXPECT_FALSE(ExpressionMayProduceCollation(concat_arr_ci, Collation::kBinary,
                                             arr_col_carries));
  EXPECT_TRUE(ExpressionMayProduceCollation(concat_arr_bin, Collation::kBinary,
                                            arr_col_carries));
  EXPECT_FALSE(ExpressionMayProduceCollation(
      concat_arr_bin, Collation::kCaseInsensitive, arr_col_carries));
  EXPECT_TRUE(ExpressionMayProduceCollation(
      pipe_col_arr, Collation::kCaseInsensitive, arr_col_carries));
  EXPECT_TRUE(ExpressionMayProduceCollation(pipe_col_arr, Collation::kBinary,
                                            arr_col_carries));
  EXPECT_TRUE(ExpressionMayProduceCollation(
      collate_arr_bin, Collation::kCaseInsensitive, arr_col_carries));
  EXPECT_TRUE(ExpressionMayProduceCollation(collate_arr_bin, Collation::kBinary,
                                            arr_col_carries));
  EXPECT_FALSE(ExpressionMayProduceCollation(
      concat_plain, Collation::kCaseInsensitive, arr_col_carries));
  EXPECT_FALSE(ExpressionMayProduceCollation(concat_plain, Collation::kBinary,
                                             arr_col_carries));
  EXPECT_FALSE(ExpressionMayProduceCollation(
      lower_ci, Collation::kCaseInsensitive, arr_col_carries));
  EXPECT_FALSE(ExpressionMayProduceCollation(
      reverse_ci, Collation::kCaseInsensitive, arr_col_carries));
  EXPECT_FALSE(ExpressionMayProduceCollation(
      collate_plain_bin, Collation::kCaseInsensitive, arr_col_carries));
  EXPECT_TRUE(ExpressionMayProduceCollation(
      collate_plain_bin, Collation::kBinary, arr_col_carries));

  const std::string sfx = RandomString();
  const std::string t_src = "ac_t_" + sfx;
  const std::string t_b = "ac_b_" + sfx;
  const std::string t_c = "ac_c_" + sfx;
  const std::string t_r = "ac_r_" + sfx;
  const std::string t_bin = "ac_bin_" + sfx;
  Column bin_s("s", ValueType::kVarChar);
  bin_s.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  {
    TransactionContext wtx = db_->BeginContext();
    ASSERT_SUCCESS(
        db_->CreateTable(wtx, Schema(t_src, {Column("s", ValueType::kVarChar),
                                             Column("arr", ValueType::kArray)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db_->CreateTable(wtx, Schema(t_b, {Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db_->CreateTable(wtx, Schema(t_c, {Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db_->CreateTable(wtx, Schema(t_r, {Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(db_->CreateIndex(
        wtx, t_r, IndexSchema("idx_ac_rs", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db_->CreateTable(wtx, Schema(t_bin, {bin_s})).GetStatus());
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  TransactionContext rtx = db_->BeginContext();
  auto make_scan = [&](const std::string& tbl_name, const std::string& alias) {
    auto tbl = rtx.GetTable(tbl_name);
    EXPECT_SUCCESS(tbl.GetStatus());
    auto stats = rtx.GetStats(tbl_name);
    EXPECT_SUCCESS(stats.GetStatus());
    const Plan raw =
        std::make_shared<FullScanPlan>(*tbl.Value(), *stats.Value());
    return Plan(std::make_shared<RelationRenamePlan>(raw, alias, tbl_name));
  };
  auto join_keys = [](std::string_view rule_name, const Plan& lp,
                      const Plan& rp, Expression pred) -> size_t {
    Memo memo;
    const GroupId root = memo.Build({"l", "r"});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    LogicalExpression le = memo.Get(root).expressions.front();
    le.operation = LogicalOperator::kJoin;
    le.predicate = std::move(pred);
    const std::vector<BestPlan> ch{
        BestPlan{.plan = lp, .estimated_rows = 100.0, .group = gl},
        BestPlan{.plan = rp, .estimated_rows = 100.0, .group = gr}};
    const auto alts = FindRule(rule_name).Apply(
        memo, root, le, ch, PhysicalProperties{}, RuleContext::Empty());
    if (alts.empty()) {
      return 0;
    }
    if (const auto* prod = dynamic_cast<const ProductPlan*>(alts[0].plan.get());
        prod != nullptr) {
      return prod->LeftKeys().size();
    }
    if (const auto* mj = dynamic_cast<const MergeJoinPlan*>(alts[0].plan.get());
        mj != nullptr) {
      return mj->LeftKeys().size();
    }
    return 0;
  };
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rtbl, rtx.GetTable(t_r));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, rstats,
                        rtx.GetStats(t_r));
  RuleContext idx_rctx;
  idx_rctx.tables = {{t_r, rtbl}};
  idx_rctx.statistics = {{t_r, rstats}};
  Memo idx_memo;
  const GroupId idx_root = idx_memo.Build({"l", t_r});
  const GroupId idx_gl = idx_memo.EnsureGroup({"l"});
  const GroupId idx_gr = idx_memo.EnsureGroup({t_r});
  const LogicalExpression idx_le{.operation = LogicalOperator::kSemiJoin,
                                 .children = {idx_gl, idx_gr},
                                 .predicate = MakeEq("l", "s", t_r, "s")};
  const auto uses_index_lookup = [&](const Plan& source) {
    const Plan left = std::make_shared<RelationRenamePlan>(source, "l", "");
    const Plan right = std::make_shared<FullScanPlan>(*rtbl, *rstats);
    const std::vector<BestPlan> ch{
        BestPlan{
            .plan = left, .cost = 10.0, .estimated_rows = 5.0, .group = idx_gl},
        BestPlan{.plan = right,
                 .cost = 10.0,
                 .estimated_rows = 50.0,
                 .group = idx_gr}};
    const auto alts = FindRule("index_join")
                          .Apply(idx_memo, idx_root, idx_le, ch,
                                 PhysicalProperties{}, idx_rctx);
    return std::ranges::any_of(alts, [](const PlanAlternative& alt) {
      const auto* join = dynamic_cast<const ProductPlan*>(alt.plan.get());
      return join != nullptr && join->RightIndex() != nullptr;
    });
  };

  const Plan scan_t = make_scan(t_src, "t");
  const Plan scan_b = make_scan(t_b, "b");
  const Plan scan_c = make_scan(t_c, "c");
  const Plan scan_bin_a = make_scan(t_bin, "a");
  const Plan scan_bin_b = make_scan(t_bin, "b");
  const Plan scan_bin_c = make_scan(t_bin, "c");
  const auto proj_a = [&](Expression expr) {
    return Plan(std::make_shared<RelationRenamePlan>(
        std::make_shared<ProjectionPlan>(
            scan_t, std::vector<NamedExpression>{NamedExpression(
                        "s", std::move(expr))}),
        "a", ""));
  };
  const Plan proj_concat_ci = proj_a(concat_arr_ci);
  const Plan proj_concat_bin = proj_a(concat_arr_bin);
  const Plan proj_arr_pipe = proj_a(pipe_col_arr);
  const Plan proj_collate_arr_bin = proj_a(collate_arr_bin);
  const Plan proj_concat_plain = proj_a(concat_plain);
  ASSERT_EQ(proj_concat_ci->GetSchema().GetColumn(0).Type(),
            ValueType::kVarChar);
  ASSERT_EQ(proj_concat_ci->GetSchema().GetColumn(0).GetCollation(), 0U);
  ASSERT_EQ(proj_concat_bin->GetSchema().GetColumn(0).GetCollation(), 0U);
  ASSERT_EQ(proj_arr_pipe->GetSchema().GetColumn(0).GetCollation(), 0U);
  ASSERT_EQ(proj_collate_arr_bin->GetSchema().GetColumn(0).GetCollation(), 0U);
  ASSERT_EQ(proj_concat_plain->GetSchema().GetColumn(0).GetCollation(), 0U);

  const Plan join_concat_ci = std::make_shared<ProductPlan>(
      proj_concat_ci, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan join_concat_bin = std::make_shared<ProductPlan>(
      proj_concat_bin, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan join_arr_pipe = std::make_shared<ProductPlan>(
      proj_arr_pipe, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan union_bin_collate_arr = std::make_shared<RelationRenamePlan>(
      std::make_shared<SetOperationPlan>(
          std::vector<Plan>{scan_bin_a, proj_collate_arr_bin},
          SetOperationKind::kUnionAll),
      "a", "");
  ASSERT_EQ(union_bin_collate_arr->GetSchema().GetColumn(0).GetCollation(),
            static_cast<uint8_t>(Collation::kBinary));
  const Plan join_union_bin_collate_arr = std::make_shared<ProductPlan>(
      union_bin_collate_arr, std::vector<ColumnName>{ColumnName("a", "s")},
      scan_bin_b, std::vector<ColumnName>{ColumnName("b", "s")});
  const Plan join_concat_plain = std::make_shared<ProductPlan>(
      proj_concat_plain, std::vector<ColumnName>{ColumnName("a", "s")}, scan_b,
      std::vector<ColumnName>{ColumnName("b", "s")});
  const Expression ac_bc =
      BinaryExpressionExp(MakeEq("a", "s", "c", "s"), BinaryOperation::kAnd,
                          MakeEq("b", "s", "c", "s"));

  EXPECT_EQ(join_keys("hash_join", join_concat_ci, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("merge_join", join_concat_ci, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_concat_bin, scan_c, ac_bc), 2U);
  EXPECT_EQ(join_keys("hash_join", join_arr_pipe, scan_c, ac_bc), 2U);
  EXPECT_EQ(
      join_keys("hash_join", join_union_bin_collate_arr, scan_bin_c, ac_bc),
      2U);
  EXPECT_FALSE(uses_index_lookup(proj_concat_ci));
  EXPECT_FALSE(uses_index_lookup(proj_collate_arr_bin));
  EXPECT_EQ(join_keys("hash_join", join_concat_plain, scan_c, ac_bc), 1U);
  EXPECT_TRUE(uses_index_lookup(proj_concat_plain));
  rtx.Abort();
}

}  // namespace
}  // namespace tinylamb
