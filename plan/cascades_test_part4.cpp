/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <atomic>
#include <string_view>

#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/statement_deadline.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/ce_feedback.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "index/index.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "plan/cascades_test.hpp"
#include "plan/empty_plan.hpp"
#include "plan/free_join_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/ir/column_id.hpp"
#include "plan/join_ce.hpp"
#include "plan/join_order/dphyp.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/matview_match.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/normalize/pass_manager.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "plan/order_util.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/search/order_fsm.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/vector_search_plan.hpp"
#include "plan/window_plan.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/stats/extended_stats.hpp"
#include "table/stats/lp_bound.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/constraint.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"

namespace tinylamb::cascades {

TEST(CascadesTest, RecursiveTerminationNonDepthPredicateStays) {
  // A predicate over anything but the depth column would change the
  // fixpoint if pushed (the filtered rows feed later iterations), so the
  // rule must keep the Selection.
  Memo memo;
  (void)memo.Build({"rec_table"});
  const GroupId cte_group = memo.EnsureDerivedGroup({"rec_table"}, "cte_grp2");
  LogicalExpression cte{.operation = LogicalOperator::kRecursiveCte,
                        .cte_name = "rec_table"};
  cte.depth_spec =
      RecursiveDepthSpec{.column = "n", .lower = 0, .upper = 1 << 20};
  memo.AddExpression(cte_group, cte);

  const GroupId sel_group = memo.EnsureDerivedGroup({"rec_table"}, "sel_cte2");
  Expression term_pred = BinaryExpressionExp(
      ColumnValueExp("rec_table.v"), BinaryOperation::kLessThan,
      ConstantValueExp(Value(int64_t{100})));
  memo.AddExpression(sel_group,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {cte_group},
                                       .predicate = term_pred});

  const auto norm = RunRbo(memo, sel_group);
  EXPECT_EQ(norm.total_rewrites, 0U);
  EXPECT_FALSE(RboPassFired(norm, "simplify_setops_unnest_cte"));
  const auto& exprs = memo.Get(norm.root).expressions;
  for (const auto& expr : exprs) {
    EXPECT_NE(expr.operation, LogicalOperator::kRecursiveCte)
        << "non-depth predicate must not fold into the recursive leaf";
  }
}

TEST(CascadesTest, InListToSemiJoin) {
  Memo memo;
  const GroupId scan = memo.Build({"t1"});
  const GroupId sel_group = memo.EnsureDerivedGroup({"t1"}, "in_list_sel");

  const Expression eq1 =
      BinaryExpressionExp(ColumnValueExp("t1.id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  const Expression eq2 =
      BinaryExpressionExp(ColumnValueExp("t1.id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{2})));
  const Expression eq3 =
      BinaryExpressionExp(ColumnValueExp("t1.id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{3})));

  const Expression or_pred =
      BinaryExpressionExp(BinaryExpressionExp(eq1, BinaryOperation::kOr, eq2),
                          BinaryOperation::kOr, eq3);

  memo.AddExpression(sel_group,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {scan},
                                       .predicate = or_pred});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(sel_group);

  const auto& exprs = search.GetMemo().Get(sel_group).expressions;
  bool found_semi = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kSemiJoin &&
        expr.children.size() == 2) {
      found_semi = true;
      break;
    }
  }
  EXPECT_TRUE(found_semi);
}

TEST(CascadesTest, InListToSemiJoinSupportsLargeInExpAndScanFilter) {
  const Schema sc(
      "t1", {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const auto make_in = [](size_t n, bool with_null) {
    std::vector<Expression> items;
    items.reserve(n + (with_null ? 1U : 0U));
    for (size_t i = 0; i < n; ++i) {
      items.push_back(ConstantValueExp(Value(static_cast<int64_t>(i + 1))));
    }
    if (with_null) {
      items.push_back(ConstantValueExp(Value()));
    }
    return InExpressionExp(ColumnValueExp(ColumnName("t1", "id")),
                           std::move(items));
  };
  const auto has_semi = [](const Memo& m, GroupId g) {
    return std::ranges::any_of(
        m.Get(g).expressions, [](const LogicalExpression& e) {
          return e.operation == LogicalOperator::kSemiJoin &&
                 e.children.size() == 2;
        });
  };

  // < 3 non-null elements on kInExp is skipped.
  {
    Memo m;
    m.SetTableSchemas({{"t1", sc}});
    const GroupId scan = m.Build({"t1"});
    const GroupId sel = m.EnsureDerivedGroup({"t1"}, "small_in");
    m.AddExpression(sel,
                    LogicalExpression{.operation = LogicalOperator::kSelection,
                                      .children = {scan},
                                      .predicate = make_in(2, true)});
    SearchEngine se(std::move(m), RuleSet::Default());
    se.ExploreForTest(sel);
    EXPECT_FALSE(has_semi(se.GetMemo(), sel));
  }

  // 3..15 non-null elements (closing the or_equalities_to_in gap) fire
  // in_list_to_semi_join.
  for (size_t n : {size_t{3}, size_t{7}, size_t{15}}) {
    Memo m;
    m.SetTableSchemas({{"t1", sc}});
    const GroupId scan = m.Build({"t1"});
    const GroupId sel = m.EnsureDerivedGroup({"t1"}, "mid_in");
    m.AddExpression(sel,
                    LogicalExpression{.operation = LogicalOperator::kSelection,
                                      .children = {scan},
                                      .predicate = make_in(n, true)});
    SearchEngine se(std::move(m), RuleSet::Default());
    se.ExploreForTest(sel);
    EXPECT_TRUE(se.AppliedRuleNames().contains("in_list_to_semi_join"))
        << "n=" << n;
    EXPECT_TRUE(has_semi(se.GetMemo(), sel)) << "n=" << n;
  }

  // >= 16 non-null elements (plus NULL) with a safe residual on kScan filter.
  {
    Memo m;
    m.SetTableSchemas({{"t1", sc}});
    const Expression pred = BinaryExpressionExp(
        make_in(16, true), BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("t1", "v")),
                            BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0}))));
    const GroupId scan = m.Build({"t1"}, {{pred, {"t1"}}});
    SearchEngine se(std::move(m), RuleSet::Default());
    se.ExploreForTest(scan);
    EXPECT_TRUE(se.AppliedRuleNames().contains("in_list_to_semi_join"));
    EXPECT_TRUE(has_semi(se.GetMemo(), scan));
    bool saw_16_rows = false;
    bool saw_residual_base = false;
    for (const auto& e : se.GetMemo().Get(scan).expressions) {
      if (e.operation != LogicalOperator::kSemiJoin) {
        continue;
      }
      const Group& lg = se.GetMemo().Get(e.children[0]);
      const Group& rg = se.GetMemo().Get(e.children[1]);
      if (lg.tag.starts_with("in_list_base:") && lg.filter &&
          lg.filter->ToString().find("t1.v") != std::string::npos) {
        saw_residual_base = true;
      }
      for (const auto& ve : rg.expressions) {
        if (ve.operation == LogicalOperator::kValues &&
            ve.ValuesRows().size() == 16U) {
          saw_16_rows = true;
        }
      }
    }
    EXPECT_TRUE(saw_16_rows);
    EXPECT_TRUE(saw_residual_base);
  }
}

TEST(CascadesTest, EagerDistinctBelowJoinHandlesArbitraryDepthAndFiveKeys) {
  const Schema f_sc(
      "f", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("k3", ValueType::kInt64), Column("k4", ValueType::kInt64),
            Column("k5", ValueType::kInt64)});
  const Schema d1_sc(
      "d1", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
             Column("x", ValueType::kInt64)});
  const Schema d2_sc(
      "d2", {Column("k3", ValueType::kInt64), Column("k4", ValueType::kInt64)});
  const Schema d3_sc("d3", {Column("k5", ValueType::kInt64)});
  const auto eq = [](const char* ls, const char* ln, const char* rs,
                     const char* rn) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(ls, ln)),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName(rs, rn)));
  };
  Memo m;
  m.SetTableSchemas({{"f", f_sc}, {"d1", d1_sc}, {"d2", d2_sc}, {"d3", d3_sc}});
  (void)m.Build({"f", "d1", "d2", "d3"});
  const GroupId gf = m.EnsureGroup({"f"});
  const GroupId gd1 = m.EnsureGroup({"d1"});
  const GroupId gd2 = m.EnsureGroup({"d2"});
  const GroupId gd3 = m.EnsureGroup({"d3"});
  const GroupId j1 = m.EnsureDerivedGroup({"f", "d1"}, "j1");
  m.AddExpression(j1, LogicalExpression{
                          .operation = LogicalOperator::kJoin,
                          .children = {gf, gd1},
                          .predicate = BinaryExpressionExp(
                              eq("f", "k1", "d1", "k1"), BinaryOperation::kAnd,
                              eq("f", "k2", "d1", "k2"))});
  const GroupId j2 = m.EnsureDerivedGroup({"f", "d1", "d2"}, "j2");
  m.AddExpression(j2, LogicalExpression{
                          .operation = LogicalOperator::kJoin,
                          .children = {j1, gd2},
                          .predicate = BinaryExpressionExp(
                              eq("f", "k3", "d2", "k3"), BinaryOperation::kAnd,
                              eq("f", "k4", "d2", "k4"))});
  const GroupId j3 = m.EnsureDerivedGroup({"f", "d1", "d2", "d3"}, "j3");
  m.AddExpression(j3,
                  LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {j2, gd3},
                                    .predicate = eq("f", "k5", "d3", "k5")});
  const GroupId pg = m.EnsureDerivedGroup({"f", "d1", "d2", "d3"}, "proj");
  m.AddExpression(
      pg, LogicalExpression{.operation = LogicalOperator::kProjection,
                            .children = {j3},
                            .target_list = {NamedExpression(
                                "x", ColumnValueExp(ColumnName("d1", "x")))}});
  const GroupId dg = m.EnsureDerivedGroup({"f", "d1", "d2", "d3"}, "dist");
  m.AddExpression(dg, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                        .children = {pg}});

  RuleSet only_eager;
  for (const Rule& r : RuleSet::Default().Rules()) {
    if (r.Name() == "eager_distinct_below_join") {
      only_eager.Add(r);
    }
  }
  SearchEngine se(std::move(m), only_eager);
  se.ExploreForTest(dg);

  bool saw_five_key_fact = false;
  for (GroupId gid = 0; gid < se.GetMemo().GroupCount(); ++gid) {
    const Group& grp = se.GetMemo().Get(gid);
    if (grp.tag.starts_with("eager_distinct_fact_proj:") &&
        grp.relations == std::vector<std::string>{"f"}) {
      for (const auto& e : grp.expressions) {
        if (e.operation == LogicalOperator::kProjection &&
            e.target_list.size() == 5U) {
          saw_five_key_fact = true;
        }
      }
    }
  }
  EXPECT_TRUE(saw_five_key_fact);
}

TEST(CascadesTest, EquijoinSelectivityBackoff) {
  EXPECT_NEAR(EstimateEquijoinSelectivity({}), 1.0, 1e-12);
  EXPECT_NEAR(EstimateEquijoinSelectivity({0.01}), 0.01, 1e-12);
  const double two_keys = EstimateEquijoinSelectivity({0.1, 0.01});
  EXPECT_NEAR(two_keys, 0.01 * std::sqrt(0.1), 1e-12);
  EXPECT_LT(two_keys, 0.01);
  EXPECT_GT(two_keys, 0.001);
  const double three_keys = EstimateEquijoinSelectivity({0.5, 0.2, 0.1});
  EXPECT_NEAR(three_keys, 0.1 * std::sqrt(0.2) * std::pow(0.5, 0.25), 1e-12);
}

TEST(CascadesTest, MemorySpillCostModel) {
  MemoryBudget budget;
  budget.max_memory_bytes = 1024.0 * 1024.0;
  budget.row_size_bytes = 128.0;
  budget.io_spill_cost_multiplier = 3.0;

  const double no_spill =
      EstimateMemorySpillCost(OperatorCostKind::kSort, 1000.0, budget);
  EXPECT_NEAR(no_spill, 0.0, 1e-6);

  const double spill_sort =
      EstimateMemorySpillCost(OperatorCostKind::kSort, 20000.0, budget);
  EXPECT_GT(spill_sort, 0.0);

  const double spill_hash =
      EstimateMemorySpillCost(OperatorCostKind::kHashJoin, 20000.0, budget);
  EXPECT_GT(spill_hash, 0.0);
}

TEST(CascadesTest, MemorySpillCostNonFiniteGuard) {
  MemoryBudget budget;
  budget.max_memory_bytes = 1024.0 * 1024.0;
  budget.row_size_bytes = 128.0;
  budget.io_spill_cost_multiplier = 3.0;
  const double nan_val = std::numeric_limits<double>::quiet_NaN();
  const double inf_val = std::numeric_limits<double>::infinity();

  const double nan_rows_cost =
      EstimateMemorySpillCost(OperatorCostKind::kSort, nan_val, budget);
  const double inf_rows_cost =
      EstimateMemorySpillCost(OperatorCostKind::kHashJoin, inf_val, budget);
  MemoryBudget zero_budget = budget;
  zero_budget.max_memory_bytes = 0.0;
  const double zero_budget_cost =
      EstimateMemorySpillCost(OperatorCostKind::kSort, 100.0, zero_budget);
  MemoryBudget inf_budget = budget;
  inf_budget.max_memory_bytes = inf_val;
  const double inf_budget_cost =
      EstimateMemorySpillCost(OperatorCostKind::kSort, 100.0, inf_budget);

  EXPECT_TRUE(std::isfinite(nan_rows_cost));
  EXPECT_GT(nan_rows_cost, 0.0);
  EXPECT_TRUE(std::isfinite(inf_rows_cost));
  EXPECT_GT(inf_rows_cost, 0.0);
  EXPECT_TRUE(std::isfinite(zero_budget_cost));
  EXPECT_GT(zero_budget_cost, 0.0);
  EXPECT_DOUBLE_EQ(inf_budget_cost, 0.0);
}

TEST(CascadesTest, AggregateUnionTranspose) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId union_all =
      memo.EnsureDerivedGroup({"t1", "t2"}, "union_all_input");
  memo.AddExpression(
      union_all,
      LogicalExpression{
          .operation = LogicalOperator::kUnionAll,
          .children = {left, right},
          .target_list = {NamedExpression("val", ColumnValueExp("val")),
                          NamedExpression("cnt", ColumnValueExp("cnt"))},
          .output_schema = Schema("u", {Column("val", ValueType::kInt64),
                                        Column("cnt", ValueType::kInt64)})});

  const GroupId agg_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "agg_over_union");
  memo.AddExpression(
      agg_group,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {union_all},
          .target_list = {
              NamedExpression("min_val",
                              AggregateExpressionExp(AggregationType::kMin,
                                                     ColumnValueExp("val"))),
              NamedExpression("cnt_total",
                              AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("cnt")))},
          .output_schema =
              Schema("out", {Column("min_val", ValueType::kInt64),
                             Column("cnt_total", ValueType::kInt64)})});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(agg_group);

  const auto& exprs = search.GetMemo().Get(agg_group).expressions;
  bool found_transposed = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kAggregation &&
        expr.children.size() == 1 && expr.children[0] != union_all) {
      const auto& child_exprs =
          search.GetMemo().Get(expr.children[0]).expressions;
      for (const auto& c_expr : child_exprs) {
        if (c_expr.operation == LogicalOperator::kUnionAll &&
            c_expr.children.size() == 2) {
          found_transposed = true;
          break;
        }
      }
    }
  }
  EXPECT_TRUE(found_transposed);
}

TEST(CascadesTest, WindowPartitionFilterPushdownUsesCanonicalRule) {
  Memo memo;
  (void)memo.Build({"t1"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("part", ValueType::kInt64),
                            Column("val", ValueType::kInt64)})}});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId win_group = memo.EnsureDerivedGroup({"t1"}, "win_node");
  memo.AddExpression(
      win_group,
      LogicalExpression{
          .operation = LogicalOperator::kWindow,
          .children = {scan},
          .target_list = {NamedExpression(
              "rn", WindowFunctionCallExp("row_number", {},
                                          {ColumnValueExp("t1.part")}, {}))},
          .output_schema = Schema("t1", {Column("part", ValueType::kInt64),
                                         Column("val", ValueType::kInt64)}),
          .partition_by = {ColumnValueExp("t1.part")}});

  const GroupId sel_group = memo.EnsureDerivedGroup({"t1"}, "sel_over_win");
  memo.AddExpression(
      sel_group,
      LogicalExpression{.operation = LogicalOperator::kSelection,
                        .children = {win_group},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp("t1.part"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{10})))});

  normalize::RboOptions opts;
  opts.disabled_passes = {"push_filter_to_scan"};
  const auto norm = RunRbo(memo, sel_group, opts);
  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_win_over_sel = false;
  for (const auto& expr : exprs) {
    if (expr.operation == LogicalOperator::kWindow &&
        expr.children.size() == 1 && expr.children[0] != win_group &&
        expr.children[0] != scan) {
      const auto& c_exprs = memo.Get(expr.children[0]).expressions;
      for (const auto& ce : c_exprs) {
        if (ce.operation == LogicalOperator::kSelection &&
            ce.children.size() == 1 && ce.children[0] == scan) {
          found_win_over_sel = true;
          break;
        }
      }
    }
  }
  EXPECT_TRUE(found_win_over_sel);
}

TEST(CascadesTest, PkUniqueDistinctElimination) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  memo.AddExpression(
      scan,
      LogicalExpression{.operation = LogicalOperator::kScan,
                        .table = "t1",
                        .output_schema = Schema(
                            "t1", {Column("id", ValueType::kInt64,
                                          Constraint(Constraint::kPrimaryKey)),
                                   Column("name", ValueType::kVarChar)})});

  const GroupId distinct_group =
      memo.EnsureDerivedGroup({"t1"}, "distinct_on_pk");
  memo.AddExpression(
      distinct_group,
      LogicalExpression{
          .operation = LogicalOperator::kDistinct,
          .children = {scan},
          .target_list = {NamedExpression("id", ColumnValueExp("t1.id")),
                          NamedExpression("name", ColumnValueExp("t1.name"))},
          .output_schema =
              Schema("t1", {Column("id", ValueType::kInt64),
                            Column("name", ValueType::kVarChar)})});

  const auto norm = RunRbo(memo, distinct_group);
  EXPECT_TRUE(RboPassFired(norm, "eliminate_redundant_distinct"));

  const auto& exprs = memo.Get(norm.root).expressions;
  bool found_eliminated = false;
  for (const auto& expr : exprs) {
    EXPECT_NE(expr.operation, LogicalOperator::kDistinct);
    if (expr.operation == LogicalOperator::kScan) {
      found_eliminated = true;
    }
  }
  EXPECT_TRUE(found_eliminated);
}

TEST(CascadesTest, AuditUnknownRelationConjunctRemainsResidual) {
  for (bool disjunction : {false, true}) {
    Memo memo;
    const GroupId input = memo.Build({"a", "b"});
    const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "audit_selection");
    Expression predicate = EqExp("outside.x", Value(1));
    if (disjunction) {
      predicate = BinaryExpressionExp(
          BinaryExpressionExp(predicate, BinaryOperation::kAnd,
                              EqExp("a.x", Value(1))),
          BinaryOperation::kOr,
          BinaryExpressionExp(EqExp("outside.x", Value(2)),
                              BinaryOperation::kAnd, EqExp("a.x", Value(2))));
    }
    ASSERT_TRUE(
        memo.AddExpression(root, {.operation = LogicalOperator::kSelection,
                                  .children = {input},
                                  .predicate = predicate}));
    for (bool isolate_split : {true, false}) {
      Memo run_memo = memo;
      normalize::RboOptions opts;
      if (isolate_split) {
        opts.disabled_passes = {"simplify_selections_and_joins"};
      }
      const auto norm = RunRbo(run_memo, root, opts);
      EXPECT_FALSE(run_memo.ContainsRelation({"outside"}));
      bool found_residual = false;
      for (const LogicalExpression& expr :
           run_memo.Get(norm.root).expressions) {
        const bool allowed_op =
            expr.operation == LogicalOperator::kSelection ||
            (!isolate_split && expr.operation == LogicalOperator::kJoin);
        if (!allowed_op || !expr.predicate || !*expr.predicate) {
          continue;
        }
        const std::string pred_str = (*expr.predicate)->ToString();
        if (pred_str.find("outside.x") != std::string::npos &&
            (!disjunction || pred_str.find("a.x") != std::string::npos)) {
          found_residual = true;
          break;
        }
      }
      EXPECT_TRUE(found_residual)
          << "Residual predicate over unknown relation was dropped"
          << " (isolate_split=" << isolate_split << ")";
    }
  }
}

TEST(CascadesTest, SetOperationRuleOnlyTargetsDistinctVariants) {
  const auto& rules = RuleSet::Default().Rules();

  auto rule = std::ranges::find_if(rules, [](const Rule& r) {
    return r.Name() == "setop_to_existence_join";
  });

  ASSERT_NE(rule, rules.end());
  EXPECT_TRUE(rule->MayApply(LogicalOperator::kIntersect));
  EXPECT_TRUE(rule->MayApply(LogicalOperator::kExcept));
  EXPECT_FALSE(rule->MayApply(LogicalOperator::kIntersectAll));
  EXPECT_FALSE(rule->MayApply(LogicalOperator::kExceptAll));
}

TEST(CascadesTest, AuditJoinInferenceDoesNotStrengthenBranchLocalScans) {
  for (bool inequality : {false, true}) {
    Memo memo;
    (void)memo.Build({"a", "b"});
    memo.SetTableSchemas(
        {{"a", Schema("a", {Column("x", ValueType::kInt64)})},
         {"b", Schema("b", {Column("x", ValueType::kInt64)})}});
    const auto a = memo.EnsureGroup({"a"});
    const auto b = memo.EnsureGroup({"b"});
    const auto branch = memo.EnsureDerivedGroup({"a", "b"}, "branch");
    memo.Get(branch).branch_local = true;
    memo.MergeScanFilter(
        a, BinaryExpressionExp(ColumnValueExp("a.x"),
                               inequality ? BinaryOperation::kGreaterThan
                                          : BinaryOperation::kEquals,
                               ConstantValueExp(Value(10))));
    ASSERT_TRUE(memo.AddExpression(
        branch, {.operation = LogicalOperator::kJoin,
                 .children = {a, b},
                 .predicate = BinaryExpressionExp(ColumnValueExp("a.x"),
                                                  BinaryOperation::kEquals,
                                                  ColumnValueExp("b.x"))}));
    const auto norm =
        RunRbo(memo, branch, {}, /*allow_strengthen_base_scans=*/true);
    EXPECT_TRUE(RboPassFired(norm, "tree_equivalence_propagate"));
    EXPECT_FALSE(memo.Get(b).filter);
    const Group& out = memo.Get(norm.root);
    ASSERT_FALSE(out.expressions.empty());
    ASSERT_EQ(out.expressions.front().children.size(), 2U);
    const GroupId derived_b_id = out.expressions.front().children[1];
    EXPECT_NE(derived_b_id, b);
    const Group& derived_b = memo.Get(derived_b_id);
    EXPECT_TRUE(derived_b.branch_local);
    EXPECT_TRUE(derived_b.filter != nullptr);
  }
}

TEST(CascadesTest, SplitSelectionOverJoinPushesConjunctsOfBothSides) {
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("z", ValueType::kInt64)})}});
  const GroupId selection = memo.EnsureDerivedGroup({"a", "b"}, "selection");
  LogicalExpression expression;
  expression.operation = LogicalOperator::kSelection;
  expression.children = {root};
  expression.predicate = BinaryExpressionExp(
      EqExp("a.x", Value(1)), BinaryOperation::kAnd, EqExp("b.z", Value(2)));
  ASSERT_TRUE(memo.AddExpression(selection, expression));
  const auto norm = RunRbo(memo, selection);

  EXPECT_TRUE(RboPassFired(norm, "push_filter_to_scan"));
  const Group& out = memo.Get(norm.root);
  ASSERT_FALSE(out.expressions.empty());
  const LogicalExpression& root_expr = out.expressions.front();
  EXPECT_NE(root_expr.operation, LogicalOperator::kSelection);
  bool filter_a = false;
  bool filter_b = false;
  for (const GroupId child : root_expr.children) {
    const Group& candidate = memo.Get(child);
    if (!candidate.filter) {
      continue;
    }
    if (candidate.relations == std::vector<std::string>{"a"}) {
      EXPECT_EQ(candidate.filter->ToString(),
                EqExp("a.x", Value(1))->ToString());
      filter_a = true;
    }
    if (candidate.relations == std::vector<std::string>{"b"}) {
      EXPECT_EQ(candidate.filter->ToString(),
                EqExp("b.z", Value(2))->ToString());
      filter_b = true;
    }
  }
  EXPECT_TRUE(filter_a);
  EXPECT_TRUE(filter_b);
}

TEST(CascadesTest, SplitJoinSelectionResolvesOnlyUniqueUnqualifiedColumns) {
  Memo memo;
  const GroupId root = memo.Build({"a", "b"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64),
                                           Column("z", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("z", ValueType::kInt64)})}});
  const GroupId a = memo.EnsureGroup({"a"});
  const GroupId b = memo.EnsureGroup({"b"});
  const GroupId selection = memo.EnsureDerivedGroup({"a", "b"}, "selection");
  ASSERT_TRUE(memo.AddExpression(
      selection, {.operation = LogicalOperator::kSelection,
                  .children = {root},
                  .predicate = BinaryExpressionExp(EqExp("x", Value(1)),
                                                   BinaryOperation::kAnd,
                                                   EqExp("z", Value(2)))}));
  normalize::RboOptions opts;
  opts.disabled_passes = {"simplify_selections_and_joins"};
  const auto norm =
      RunRbo(memo, selection, opts, /*allow_strengthen_base_scans=*/true);

  EXPECT_TRUE(RboPassFired(norm, "push_filter_to_scan"));
  ASSERT_TRUE(memo.Get(a).filter);
  EXPECT_EQ(memo.Get(a).filter->ToString(), EqExp("a.x", Value(1))->ToString());
  EXPECT_FALSE(memo.Get(b).filter);
  const Group& out = memo.Get(norm.root);
  ASSERT_FALSE(out.expressions.empty());
  const LogicalExpression& rem = out.expressions.front();
  ASSERT_EQ(rem.operation, LogicalOperator::kSelection);
  ASSERT_TRUE(rem.predicate.has_value());
  EXPECT_EQ((*rem.predicate)->ToString(), EqExp("z", Value(2))->ToString());
}

TEST(CascadesTest, PushSelectionThroughProjectionRewritesPredicate) {
  // The Selection references the projection's output alias; the pushed
  // Selection below must reference the underlying column instead.
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64)})}});
  const GroupId proj_group = memo.EnsureDerivedGroup({"a"}, "proj");
  ASSERT_TRUE(memo.AddExpression(
      proj_group, LogicalExpression{.operation = LogicalOperator::kProjection,
                                    .children = {scan},
                                    .target_list = {NamedExpression(
                                        "alias", ColumnValueExp("a.x"))}}));
  const GroupId root = memo.EnsureDerivedGroup({"a"}, "filter");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {proj_group},
                              .predicate = EqExp("alias", Value(1))}));
  normalize::RboOptions opts;
  opts.disabled_passes = {"push_filter_to_scan"};
  const auto norm = RunRbo(memo, root, opts);
  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));

  const bool found = std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kProjection ||
            expression.children.size() != 1) {
          return false;
        }
        return std::ranges::any_of(
            memo.Get(expression.children.front()).expressions,
            [&](const LogicalExpression& child) {
              return child.operation == LogicalOperator::kSelection &&
                     child.predicate.has_value() &&
                     (*child.predicate)->ToString() ==
                         EqExp("a.x", Value(1))->ToString();
            });
      });
  EXPECT_TRUE(found);
}

TEST(CascadesTest, PushSelectionThroughAggregationFiltersGroupingKeys) {
  // A conjunct over a grouping output moves below the aggregation; the
  // aggregation still applies to the filtered input.
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64),
                                           Column("y", ValueType::kInt64)})}});
  const GroupId agg_group = memo.EnsureDerivedGroup({"a"}, "agg");
  ASSERT_TRUE(memo.AddExpression(
      agg_group,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {scan},
          .target_list = {
              NamedExpression("k", ColumnValueExp("a.x")),
              NamedExpression(
                  "s", AggregateExpressionExp(AggregationType::kSum,
                                              ColumnValueExp("a.y"), false))},
          .grouping_sets = {ColumnValueExp("a.x")}}));
  const GroupId root = memo.EnsureDerivedGroup({"a"}, "filter");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {agg_group},
                              .predicate = EqExp("k", Value(1))}));
  normalize::RboOptions opts;
  opts.disabled_passes = {"push_filter_to_scan"};
  const auto norm = RunRbo(memo, root, opts);
  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));

  const bool found = std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kAggregation ||
            expression.children.size() != 1) {
          return false;
        }
        return std::ranges::any_of(
            memo.Get(expression.children.front()).expressions,
            [&](const LogicalExpression& child) {
              return child.operation == LogicalOperator::kSelection &&
                     child.predicate.has_value() &&
                     (*child.predicate)->ToString() ==
                         EqExp("a.x", Value(1))->ToString();
            });
      });
  EXPECT_TRUE(found);
}

TEST(CascadesTest, PushFilterThroughLeftJoinLeftSide) {
  // A predicate that only references left-side columns may filter the left
  // input before the outer join; unmatched left rows are still NULL-padded.
  Memo memo;
  (void)memo.Build({"a", "b"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("y", ValueType::kInt64)})}});
  const GroupId join_group = memo.EnsureDerivedGroup({"a", "b"}, "outer-join");
  ASSERT_TRUE(memo.AddExpression(
      join_group, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                    .children = {memo.EnsureGroup({"a"}),
                                                 memo.EnsureGroup({"b"})},
                                    .join_type = 0}));
  const GroupId selection = memo.EnsureDerivedGroup({"a", "b"}, "filter");
  const Expression predicate = EqExp("a.x", Value(1));
  ASSERT_TRUE(memo.AddExpression(
      selection, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {join_group},
                                   .predicate = predicate}));
  normalize::RboOptions opts;
  opts.disabled_passes = {"push_filter_to_scan"};
  const auto norm = RunRbo(memo, selection, opts);
  EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));

  const bool found = std::ranges::any_of(
      memo.Get(norm.root).expressions, [&](const LogicalExpression& join) {
        if (join.operation != LogicalOperator::kOuterJoin ||
            join.children.size() != 2) {
          return false;
        }
        return std::ranges::any_of(
            memo.Get(join.children[0]).expressions,
            [](const LogicalExpression& left) {
              return left.operation == LogicalOperator::kSelection &&
                     left.predicate.has_value() &&
                     (*left.predicate)->ToString() ==
                         EqExp("a.x", Value(1))->ToString();
            });
      });
  EXPECT_TRUE(found);
}

TEST(CascadesTest, PushProjectionThroughAggregationMovesProjectionBelow) {
  // Prune aggregate inputs while retaining the output projection and aliases.
  // The aggregate reads a non-base input (here a kDistinct), whose columns
  // scan projections cannot narrow.
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId dist = memo.EnsureDerivedGroup({"a"}, "dist");
  ASSERT_TRUE(memo.AddExpression(
      dist, LogicalExpression{.operation = LogicalOperator::kDistinct,
                              .children = {scan}}));
  const GroupId agg_group = memo.EnsureDerivedGroup({"a"}, "agg");
  ASSERT_TRUE(memo.AddExpression(
      agg_group, LogicalExpression{.operation = LogicalOperator::kAggregation,
                                   .children = {dist},
                                   .target_list = {NamedExpression(
                                       "k", ColumnValueExp("a.x"))},
                                   .grouping_sets = {ColumnValueExp("a.x")}}));
  const GroupId root = memo.EnsureDerivedGroup({"a"}, "proj");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{
                .operation = LogicalOperator::kProjection,
                .children = {agg_group},
                .target_list = {NamedExpression("k", ColumnValueExp("k"))}}));
  const auto norm = RunRbo(memo, root);
  EXPECT_TRUE(RboPassFired(norm, "simplify_projections"));

  const bool found = std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kProjection ||
            expression.children.size() != 1 ||
            expression.children[0] == agg_group) {
          return false;
        }
        for (const auto& aggregate :
             memo.Get(expression.children[0]).expressions) {
          if (aggregate.operation != LogicalOperator::kAggregation ||
              aggregate.children.size() != 1) {
            continue;
          }
          for (const auto& child :
               memo.Get(aggregate.children[0]).expressions) {
            if (child.operation == LogicalOperator::kProjection &&
                child.children == std::vector<GroupId>{dist}) {
              return true;
            }
          }
        }
        return false;
      });
  EXPECT_TRUE(found);
}

TEST(CascadesTest, PushProjectionThroughAggregationSkipsBaseScanChild) {
  // Over a (filtered) base scan, scan projections already narrow the columns,
  // so no pass-through projection is inserted between the scan and the
  // aggregate (which would block executor scan->sink fast paths).
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId agg_group = memo.EnsureDerivedGroup({"a"}, "agg");
  ASSERT_TRUE(memo.AddExpression(
      agg_group, LogicalExpression{.operation = LogicalOperator::kAggregation,
                                   .children = {scan},
                                   .target_list = {NamedExpression(
                                       "k", ColumnValueExp("a.x"))},
                                   .grouping_sets = {ColumnValueExp("a.x")}}));
  const GroupId root = memo.EnsureDerivedGroup({"a"}, "proj");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{
                .operation = LogicalOperator::kProjection,
                .children = {agg_group},
                .target_list = {NamedExpression("k", ColumnValueExp("k"))}}));

  const auto norm = RunRbo(memo, root);

  for (GroupId g = 0; g < memo.GroupCount(); ++g) {
    for (const auto& expression : memo.Get(g).expressions) {
      if (expression.operation != LogicalOperator::kAggregation) {
        continue;
      }
      for (const GroupId child : expression.children) {
        for (const auto& below : memo.Get(child).expressions) {
          EXPECT_NE(below.operation, LogicalOperator::kProjection);
        }
      }
    }
  }
  (void)norm;
}

TEST(CascadesTest, MergeSelectionsFlattensBothPredicates) {
  // merge_selections flattens Selection(p2, Selection(p1, X)) into a
  // single Selection(p1 AND p2, X) so the residual chain collapses.
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId inner = memo.EnsureDerivedGroup({"a"}, "selection");
  ASSERT_TRUE(memo.AddExpression(
      inner, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {scan},
                               .predicate = EqExp("a.x", Value(1))}));
  const GroupId outer = memo.EnsureDerivedGroup({"a"}, "selection2");
  ASSERT_TRUE(memo.AddExpression(
      outer, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {inner},
                               .predicate = EqExp("a.y", Value(2))}));
  normalize::RboOptions opts;
  opts.disabled_passes = {"push_filter_to_scan"};
  const auto norm = RunRbo(memo, outer, opts);
  EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));

  const bool found = std::ranges::any_of(
      memo.Get(norm.root).expressions,
      [&](const LogicalExpression& expression) {
        if (expression.operation != LogicalOperator::kSelection ||
            expression.children != std::vector<GroupId>{scan} ||
            !expression.predicate.has_value()) {
          return false;
        }
        const std::string merged = (*expression.predicate)->ToString();
        return merged.find(EqExp("a.x", Value(1))->ToString()) !=
                   std::string::npos &&
               merged.find(EqExp("a.y", Value(2))->ToString()) !=
                   std::string::npos;
      });
  EXPECT_TRUE(found);
}

// Note: contradiction detection and join elimination effectiveness are
// tested via compliance tests (optimizer_null_uniqueness, star_schema, etc.).

TEST(CascadesTest, TopNLimitHintPropagation) {
  // TopN(limit=3, offset=2) should propagate limit_hint=5 to child.
  Memo memo;
  const GroupId scan = memo.Build({"a"});
  const GroupId topn = memo.EnsureDerivedGroup({"a"}, "topn");
  LogicalExpression expression;
  expression.operation = LogicalOperator::kTopN;
  expression.children = {scan};
  expression.target_list = {NamedExpression("k", ColumnValueExp("a.id"))};
  expression.sort_ascending = {true};
  expression.sort_nulls_first = {false};
  expression.limit_count = 3;
  expression.limit_offset = 2;
  ASSERT_TRUE(memo.AddExpression(topn, expression));

  PhysicalProperties required;
  required.require_row_position = true;
  std::vector<PhysicalProperties> child_requirements =
      SearchEngine::RequiredChildProperties(expression, required);

  ASSERT_EQ(child_requirements.size(), 1U);
  EXPECT_EQ(child_requirements[0].limit_hint, 5U);
  EXPECT_FALSE(child_requirements[0].ordering.empty());
}

// ====================================================================
// D5 counterexample tests: verify that dangerous rules have proper gate
// conditions and do NOT fire when preconditions are not met.
// ====================================================================

TEST(CascadesTest, PushDownLimitThroughJoinSkipsNonUniqueJoin) {
  // D5 counterexample: push_down_limit_through_join must NOT push LIMIT
  // into a join when the join key is not unique on the inner side.
  // A many-to-many join with LIMIT can return wrong row counts.
  Memo memo;
  (void)memo.Build({"orders", "items"});
  const GroupId left = memo.EnsureGroup({"orders"});
  const GroupId right = memo.EnsureGroup({"items"});
  const GroupId join_group = memo.EnsureDerivedGroup({"orders", "items"}, "j");
  // orders.item_id = items.id — items.id is NOT unique (many orders per item)
  ASSERT_TRUE(memo.AddExpression(
      join_group, LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {left, right},
                                    .predicate = BinaryExpressionExp(
                                        ColumnValueExp("orders.item_id"),
                                        BinaryOperation::kEquals,
                                        ColumnValueExp("items.id"))}));
  const GroupId limit_group = memo.EnsureDerivedGroup({"orders", "items"}, "l");
  ASSERT_TRUE(memo.AddExpression(
      limit_group, LogicalExpression{.operation = LogicalOperator::kLimit,
                                     .children = {join_group},
                                     .limit_count = 5,
                                     .limit_offset = 0}));
  const auto norm = RunRbo(memo, limit_group);
  EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_join"));

  const auto join_has_limited_child = [&](GroupId jid) {
    return std::ranges::any_of(
        memo.Get(jid).expressions, [&](const LogicalExpression& expr) {
          if (expr.operation != LogicalOperator::kJoin) {
            return false;
          }
          for (GroupId child : expr.children) {
            for (const LogicalExpression& cexpr : memo.Get(child).expressions) {
              if (cexpr.operation == LogicalOperator::kLimit) {
                return true;
              }
            }
          }
          return false;
        });
  };
  bool limit_pushed = join_has_limited_child(norm.root);
  for (const LogicalExpression& expr : memo.Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kLimit &&
        expr.children.size() == 1) {
      limit_pushed = limit_pushed || join_has_limited_child(expr.children[0]);
    }
  }
  EXPECT_FALSE(limit_pushed);

  // Relaxed Stage 1b contract: non-unique LEFT JOIN caps L to (count + offset)
  // while retaining the outer Limit whenever ON is pure and non-throwing, and
  // still refuses a potentially-throwing ON predicate.
  const auto run_left_limit = [](Expression on_pred, bool expect_pushed) {
    Memo lm;
    (void)lm.Build({"orders", "items"});
    lm.SetTableSchemas(
        {{"orders", Schema("orders", {Column("item_id", ValueType::kInt64)})},
         {"items", Schema("items", {Column("id", ValueType::kInt64)})}});
    const GroupId l = lm.EnsureGroup({"orders"});
    const GroupId r = lm.EnsureGroup({"items"});
    const GroupId oj = lm.EnsureDerivedGroup({"orders", "items"}, "oj");
    ASSERT_TRUE(lm.AddExpression(
        oj, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                              .children = {l, r},
                              .predicate = std::move(on_pred),
                              .join_type = 0}));
    const GroupId lim = lm.EnsureDerivedGroup({"orders", "items"}, "lim");
    ASSERT_TRUE(lm.AddExpression(
        lim, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {oj},
                               .limit_count = 5,
                               .limit_offset = 2}));
    const auto lnorm = RunRbo(lm, lim);
    EXPECT_EQ(RboPassFired(lnorm, "push_limit_topn_through_join"),
              expect_pushed);
    ASSERT_FALSE(lm.Get(lnorm.root).expressions.empty());
    const LogicalExpression& outer = lm.Get(lnorm.root).expressions.front();
    ASSERT_EQ(outer.operation, LogicalOperator::kLimit);
    EXPECT_EQ(outer.limit_count, 5U);
    EXPECT_EQ(outer.limit_offset, 2U);
    ASSERT_EQ(outer.children.size(), 1U);
    ASSERT_FALSE(lm.Get(outer.children[0]).expressions.empty());
    const LogicalExpression& oj_out = lm.Get(outer.children[0]).expressions[0];
    ASSERT_EQ(oj_out.operation, LogicalOperator::kOuterJoin);
    ASSERT_EQ(oj_out.children.size(), 2U);
    if (expect_pushed) {
      ASSERT_FALSE(lm.Get(oj_out.children[0]).expressions.empty());
      const LogicalExpression& lcap = lm.Get(oj_out.children[0]).expressions[0];
      EXPECT_EQ(lcap.operation, LogicalOperator::kLimit);
      EXPECT_EQ(lcap.limit_count, 7U);
      EXPECT_EQ(lcap.limit_offset, 0U);
      EXPECT_EQ(lcap.children, std::vector<GroupId>{l});
    } else {
      EXPECT_EQ(oj_out.children[0], l);
    }
  };
  run_left_limit(
      BinaryExpressionExp(ColumnValueExp("orders.item_id"),
                          BinaryOperation::kEquals, ColumnValueExp("items.id")),
      /*expect_pushed=*/true);
  run_left_limit(BinaryExpressionExp(
                     BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                                         BinaryOperation::kDivide,
                                         ColumnValueExp("orders.item_id")),
                     BinaryOperation::kEquals, ColumnValueExp("items.id")),
                 /*expect_pushed=*/false);
}

TEST(CascadesTest, DistinctIdempotentAggregateEliminationStripsMinMaxDistinct) {
  Memo memo;
  (void)memo.Build({"t1"});
  const GroupId scan = memo.EnsureGroup({"t1"});
  const GroupId agg_group = memo.EnsureDerivedGroup({"t1"}, "agg");
  memo.AddExpression(
      agg_group,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {scan},
          .target_list = {NamedExpression("mn", AggregateExpressionExp(
                                                    AggregationType::kMin,
                                                    ColumnValueExp("t1.v"),
                                                    /*distinct=*/true)),
                          NamedExpression("sm", AggregateExpressionExp(
                                                    AggregationType::kSum,
                                                    ColumnValueExp("t1.v"),
                                                    /*distinct=*/true))},
          .grouping_sets = {ColumnValueExp("t1.k")}});

  const auto norm = RunRbo(memo, agg_group);
  EXPECT_TRUE(RboPassFired(norm, "simplify_aggregates"));

  const bool found_stripped = std::ranges::any_of(
      memo.Get(norm.root).expressions, [](const LogicalExpression& expr) {
        if (expr.operation != LogicalOperator::kAggregation ||
            expr.target_list.size() != 2) {
          return false;
        }
        const auto& mn =
            expr.target_list[0].expression->AsAggregateExpression();
        const auto& sm =
            expr.target_list[1].expression->AsAggregateExpression();
        return !mn.Distinct() && sm.Distinct();
      });
  EXPECT_TRUE(found_stripped);
}

TEST(CascadesTest, InnerJoinToSemiJoinForIdempotentAggsAndRefusesSum) {
  auto check_for_agg_type = [](AggregationType type, bool distinct) {
    Memo memo;
    (void)memo.Build({"l", "r"});
    memo.SetTableSchemas(
        {{"l", Schema("l", {Column("id", ValueType::kInt64),
                            Column("dept", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})},
         {"r", Schema("r", {Column("id", ValueType::kInt64)})}});
    const GroupId left = memo.EnsureGroup({"l"});
    const GroupId right = memo.EnsureGroup({"r"});
    const GroupId join_group = memo.EnsureDerivedGroup({"l", "r"}, "j");
    memo.AddExpression(
        join_group,
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .children = {left, right},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("l.id"), BinaryOperation::kEquals,
                              ColumnValueExp("r.id"))});
    const GroupId agg_group = memo.EnsureDerivedGroup({"l", "r"}, "agg");
    memo.AddExpression(
        agg_group, LogicalExpression{
                       .operation = LogicalOperator::kAggregation,
                       .children = {join_group},
                       .target_list = {
                           NamedExpression("k", ColumnValueExp("l.dept")),
                           NamedExpression("a", AggregateExpressionExp(
                                                    type, ColumnValueExp("l.v"),
                                                    distinct))},
                       .grouping_sets = {ColumnValueExp("l.dept")}});
    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(agg_group);
    return std::ranges::any_of(
        search.GetMemo().Get(agg_group).expressions,
        [&](const LogicalExpression& expr) {
          if (expr.operation != LogicalOperator::kAggregation ||
              expr.children.size() != 1) {
            return false;
          }
          return std::ranges::any_of(
              search.GetMemo().Get(expr.children[0]).expressions,
              [](const LogicalExpression& c) {
                return c.operation == LogicalOperator::kSemiJoin;
              });
        });
  };
  EXPECT_TRUE(check_for_agg_type(AggregationType::kMax, false));
  EXPECT_TRUE(check_for_agg_type(AggregationType::kCount, true));
  EXPECT_FALSE(check_for_agg_type(AggregationType::kSum, false));
}

TEST(CascadesTest, HavingExtremumBoundPushdownFiresForIntAndRefusesDoubleNaN) {
  auto run_for_type = [](ValueType col_type, const Value& bound_val) {
    Memo memo;
    (void)memo.Build({"t1"});
    memo.SetTableSchemas({{"t1", Schema("t1", {Column("k", ValueType::kInt64),
                                               Column("v", col_type)})}});
    const GroupId scan = memo.EnsureGroup({"t1"});
    const GroupId agg_group = memo.EnsureDerivedGroup({"t1"}, "agg");
    memo.AddExpression(
        agg_group,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {scan},
            .target_list = {NamedExpression("k", ColumnValueExp("t1.k")),
                            NamedExpression("mx", AggregateExpressionExp(
                                                      AggregationType::kMax,
                                                      ColumnValueExp("t1.v")))},
            .grouping_sets = {ColumnValueExp("t1.k")}});
    const GroupId having_group = memo.EnsureDerivedGroup({"t1"}, "having");
    memo.AddExpression(
        having_group,
        LogicalExpression{
            .operation = LogicalOperator::kSelection,
            .children = {agg_group},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("", "mx")),
                BinaryOperation::kGreaterThan, ConstantValueExp(bound_val))});
    normalize::RboOptions opts;
    opts.disabled_passes = {"push_filter_to_scan"};
    const auto norm = RunRbo(memo, having_group, opts);
    const std::string expected_bound = bound_val.AsString();
    return std::ranges::any_of(
        memo.Get(norm.root).expressions, [&](const LogicalExpression& sel) {
          if (sel.operation != LogicalOperator::kSelection ||
              sel.children.size() != 1) {
            return false;
          }
          return std::ranges::any_of(
              memo.Get(sel.children[0]).expressions,
              [&](const LogicalExpression& agg) {
                if (agg.operation != LogicalOperator::kAggregation ||
                    agg.children.size() != 1) {
                  return false;
                }
                const Group& pushed_group = memo.Get(agg.children[0]);
                if (!pushed_group.tag.starts_with("sel-having-extremum:")) {
                  return false;
                }
                return std::ranges::any_of(
                    pushed_group.expressions,
                    [&](const LogicalExpression& pushed_sel) {
                      if (pushed_sel.operation != LogicalOperator::kSelection ||
                          !pushed_sel.predicate || !*pushed_sel.predicate) {
                        return false;
                      }
                      const std::string pred_str =
                          (*pushed_sel.predicate)->ToString();
                      return pred_str.find("t1.v") != std::string::npos &&
                             pred_str.find(expected_bound) != std::string::npos;
                    });
              });
        });
  };
  EXPECT_TRUE(run_for_type(ValueType::kInt64, Value(int64_t{100})));
  EXPECT_FALSE(run_for_type(ValueType::kDouble, Value(100.0)));
}

TEST(CascadesTest, OuterToInnerOnHavingDemotesStrictAggAndRefusesCountStar) {
  auto run_test = [](bool include_count_star) {
    Memo memo;
    (void)memo.Build({"l", "r"});
    const GroupId left = memo.EnsureGroup({"l"});
    const GroupId right = memo.EnsureGroup({"r"});
    const GroupId outer_group = memo.EnsureDerivedGroup({"l", "r"}, "outer");
    memo.AddExpression(
        outer_group,
        LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                          .children = {left, right},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("l.id"), BinaryOperation::kEquals,
                              ColumnValueExp("r.id")),
                          .join_type = 0});
    std::vector<NamedExpression> targets = {
        NamedExpression("dept", ColumnValueExp("l.dept")),
        NamedExpression("avg_v",
                        AggregateExpressionExp(AggregationType::kAvg,
                                               ColumnValueExp("r.v")))};
    if (include_count_star) {
      targets.emplace_back(
          "cnt", AggregateExpressionExp(AggregationType::kCount, nullptr));
    }
    const GroupId agg_group = memo.EnsureDerivedGroup({"l", "r"}, "agg");
    memo.AddExpression(
        agg_group,
        LogicalExpression{.operation = LogicalOperator::kAggregation,
                          .children = {outer_group},
                          .target_list = std::move(targets),
                          .grouping_sets = {ColumnValueExp("l.dept")}});
    const GroupId having_group = memo.EnsureDerivedGroup({"l", "r"}, "having");
    memo.AddExpression(
        having_group,
        LogicalExpression{
            .operation = LogicalOperator::kSelection,
            .children = {agg_group},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("", "avg_v")),
                BinaryOperation::kGreaterThan, ConstantValueExp(Value(10.0)))});
    const auto norm = RunRbo(memo, having_group);
    EXPECT_EQ(RboPassFired(norm, "outer_join_reduce_tree"),
              !include_count_star);
    return std::ranges::any_of(
        memo.Get(norm.root).expressions, [&](const LogicalExpression& sel) {
          if (sel.operation != LogicalOperator::kSelection ||
              sel.children.size() != 1) {
            return false;
          }
          return std::ranges::any_of(
              memo.Get(sel.children[0]).expressions,
              [&](const LogicalExpression& agg) {
                return agg.operation == LogicalOperator::kAggregation &&
                       agg.children.size() == 1 &&
                       memo.Get(agg.children[0])
                           .tag.starts_with("demoted_outer_having:");
              });
        });
  };
  EXPECT_TRUE(run_test(/*include_count_star=*/false));
  EXPECT_FALSE(run_test(/*include_count_star=*/true));
}

// NOLINTNEXTLINE(misc-use-anonymous-namespace): test helper is file-local.
static bool OffersEagerAggregation(AggregationType aggregate,
                                   std::string_view grouping_column) {
  Memo memo;
  const GroupId join_root = memo.Build(
      {"sales", "dept"}, {{BinaryExpressionExp(ColumnValueExp("sales.dept_id"),
                                               BinaryOperation::kEquals,
                                               ColumnValueExp("dept.id")),
                           {"sales", "dept"}}});
  memo.SetTableSchemas(
      {{"sales", Schema("sales", {Column("dept_id", ValueType::kInt64),
                                  Column("amt", ValueType::kInt64),
                                  Column("region", ValueType::kVarChar)})},
       {"dept", Schema("dept", {Column("id", ValueType::kInt64,
                                       Constraint(Constraint::kPrimaryKey)),
                                Column("region", ValueType::kVarChar)})}});
  const GroupId agg_group = memo.EnsureDerivedGroup({"sales", "dept"}, "agg");
  memo.AddExpression(
      agg_group,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {join_root},
          .target_list = {
              NamedExpression("region", ColumnValueExp(grouping_column)),
              NamedExpression("measure",
                              AggregateExpressionExp(
                                  aggregate, ColumnValueExp("sales.amt"))),
              NamedExpression("n", AggregateExpressionExp(
                                       AggregationType::kCount, nullptr))},
          .grouping_sets = {ColumnValueExp(grouping_column)}});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(agg_group);

  const bool found_two_stage = std::ranges::any_of(
      search.GetMemo().Get(agg_group).expressions,
      [&](const LogicalExpression& expr) {
        if (expr.operation != LogicalOperator::kAggregation ||
            expr.children.size() != 1) {
          return false;
        }
        const Group& child_g = search.GetMemo().Get(expr.children[0]);
        if (!child_g.tag.starts_with("eager_agg_join:")) {
          return false;
        }
        return std::ranges::any_of(
            child_g.expressions, [&](const LogicalExpression& j) {
              return j.operation == LogicalOperator::kJoin &&
                     j.children.size() == 2 &&
                     search.GetMemo()
                         .Get(j.children[0])
                         .tag.starts_with("eager_pre_agg:");
            });
      });
  return found_two_stage;
}

TEST(CascadesTest, EagerAggregationOverJoinPushesTwoStagePreAgg) {
  EXPECT_TRUE(OffersEagerAggregation(AggregationType::kMax, "sales.region"));
  // Cross-table GROUP BY on `dept.region` with aggregates strictly on `sales`
  // pre-aggregates `sales` on `sales.dept_id` and re-aggregates on
  // `dept.region`.
  EXPECT_TRUE(OffersEagerAggregation(AggregationType::kMax, "dept.region"));
}

TEST(CascadesTest, EagerAggregationPushesPartialSumWithUniqueJoinPartner) {
  EXPECT_TRUE(OffersEagerAggregation(AggregationType::kSum, "sales.region"));
}

TEST(CascadesTest, OuterJoinRightSelfEqualityDoesNotCertifyLeftCandidateKey) {
  // Lean audit (`cpp_outerJoin_selfEq_candidateKey_bug`): `L LEFT JOIN R ON
  // R.pk = R.col` matches EVERY row of R where `pk = col` for each row of L,
  // multiplying L's rows even though `R.pk` is PRIMARY KEY on R.
  Memo memo;
  (void)memo.Build({"l", "r"});
  const GroupId left_scan = memo.EnsureGroup({"l"});
  const GroupId right_scan = memo.EnsureGroup({"r"});
  memo.SetTableSchemas(
      {{"l", Schema("l", {Column("id", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey))})},
       {"r", Schema("r", {Column("pk", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey)),
                          Column("col", ValueType::kInt64)})}});

  const GroupId oj_group = memo.EnsureDerivedGroup({"l", "r"}, "oj_self_eq");
  memo.AddExpression(
      oj_group,
      LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                        .children = {left_scan, right_scan},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp("r.pk"), BinaryOperation::kEquals,
                            ColumnValueExp("r.col")),
                        .join_type = 0});
  const GroupId proj_group = memo.EnsureDerivedGroup({"l", "r"}, "proj_l_id");
  memo.AddExpression(
      proj_group, LogicalExpression{.operation = LogicalOperator::kProjection,
                                    .children = {oj_group},
                                    .target_list = {NamedExpression(
                                        "id", ColumnValueExp("l.id"))}});
  const GroupId dist_group = memo.EnsureDerivedGroup({"l", "r"}, "dist_l_id");
  memo.AddExpression(dist_group,
                     LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {proj_group}});

  // Keep the unused outer join intact so this test specifically exercises
  // `oj_group.logical_properties.candidate_keys` and
  // `eliminate_redundant_distinct` over a fan-out LEFT JOIN.
  normalize::RboOptions rbo_opts;
  rbo_opts.disabled_passes = {"simplify_selections_and_joins"};
  const auto norm = RunRbo(memo, dist_group, rbo_opts);
  EXPECT_FALSE(RboPassFired(norm, "eliminate_redundant_distinct"));
  memo.EnsureLogicalProperties(oj_group);
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(norm.root);

  EXPECT_TRUE(
      search.GetMemo().Get(oj_group).logical_properties.candidate_keys.empty());
  for (const LogicalExpression& expr :
       search.GetMemo().Get(norm.root).expressions) {
    EXPECT_NE(expr.operation, LogicalOperator::kProjection)
        << "DISTINCT was unsoundly eliminated over fan-out LEFT JOIN";
  }
}

TEST(CascadesTest,
     PushSelectionThroughAggregationKeepsGroupingSetsAndSkipsScalar) {
  // Lean audit (`cpp_push_sel_through_agg_drops_grouping_bug`):
  // 1) Grouped aggregation must retain `grouping_sets` and `predicate` when a
  //    grouping-key selection pushes below it.
  // 2) Ungrouped scalar aggregation must NOT push `Selection` below it, since
  //    scalar aggregation emits 1 row on empty input instead of 0 rows.
  {
    Memo memo;
    const GroupId scan = memo.Build({"t"});
    memo.SetTableSchemas(
        {{"t", Schema("t", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})}});
    const GroupId agg_group = memo.EnsureDerivedGroup({"t"}, "grouped_agg");
    memo.AddExpression(
        agg_group,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {scan},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("", "s")),
                BinaryOperation::kGreaterThan, ConstantValueExp(Value(0))),
            .target_list = {NamedExpression("k", ColumnValueExp("t.k")),
                            NamedExpression("s", AggregateExpressionExp(
                                                     AggregationType::kSum,
                                                     ColumnValueExp("t.v")))},
            .grouping_sets = {ColumnValueExp("t.k")}});
    const GroupId sel_group = memo.EnsureDerivedGroup({"t"}, "sel_over_agg");
    memo.AddExpression(
        sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                     .children = {agg_group},
                                     .predicate = BinaryExpressionExp(
                                         ColumnValueExp(ColumnName("", "k")),
                                         BinaryOperation::kGreaterThan,
                                         ConstantValueExp(Value(10)))});

    normalize::RboOptions opts;
    opts.disabled_passes = {"push_filter_to_scan"};
    const auto norm = RunRbo(memo, sel_group, opts);
    EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));

    bool found_pushed = false;
    for (const LogicalExpression& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kAggregation &&
          expr.children.size() == 1 &&
          memo.Get(expr.children[0]).tag.starts_with("sel-below-agg:")) {
        found_pushed = true;
        EXPECT_EQ(expr.grouping_sets.size(), 1U);
        EXPECT_TRUE(expr.predicate.has_value());
      }
    }
    EXPECT_TRUE(found_pushed);
  }
  {
    Memo memo;
    const GroupId scan = memo.Build({"t"});
    const GroupId agg_group = memo.EnsureDerivedGroup({"t"}, "scalar_agg");
    memo.AddExpression(
        agg_group,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {scan},
            .target_list = {
                NamedExpression("one", ConstantValueExp(Value(int64_t{1}))),
                NamedExpression("c", AggregateExpressionExp(
                                         AggregationType::kCount, nullptr))}});
    const GroupId sel_group =
        memo.EnsureDerivedGroup({"t"}, "sel_over_scalar_agg");
    memo.AddExpression(
        sel_group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                     .children = {agg_group},
                                     .predicate = BinaryExpressionExp(
                                         ColumnValueExp(ColumnName("", "one")),
                                         BinaryOperation::kEquals,
                                         ConstantValueExp(Value(int64_t{2})))});

    normalize::RboOptions opts;
    opts.disabled_passes = {"push_filter_to_scan"};
    const auto norm = RunRbo(memo, sel_group, opts);
    EXPECT_FALSE(RboPassFired(norm, "push_filter_through_ops"));

    for (const LogicalExpression& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kAggregation &&
          expr.children.size() == 1) {
        EXPECT_FALSE(
            memo.Get(expr.children[0]).tag.starts_with("sel-below-agg:"))
            << "Selection pushed below ungrouped scalar Aggregation";
      }
    }
  }
}

TEST(CascadesTest, DistinctOverGroupByRefusesWhenComputedGroupingKeyDropped) {
  // Lean audit (`cpp_distinct_over_group_by_skips_expr_key_bug`): when GROUP BY
  // contains an unprojected computed expression `t.b + 1`, two distinct groups
  // can share the projected plain column `t.a`, so DISTINCT must stay.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId agg_group = memo.EnsureDerivedGroup({"t"}, "agg_expr_key");
  memo.AddExpression(
      agg_group,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {scan},
          .target_list = {NamedExpression("a", ColumnValueExp("t.a"))},
          .grouping_sets = {
              ColumnValueExp("t.a"),
              BinaryExpressionExp(ColumnValueExp("t.b"), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1})))}});
  const GroupId dist_group =
      memo.EnsureDerivedGroup({"t"}, "dist_over_expr_key");
  memo.AddExpression(dist_group,
                     LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {agg_group}});

  // Keep the unused outer join intact so this test specifically exercises
  // `oj_group.logical_properties.candidate_keys` and
  // `eliminate_redundant_distinct` over a fan-out LEFT JOIN.
  normalize::RboOptions rbo_opts;
  rbo_opts.disabled_passes = {"simplify_selections_and_joins"};
  const auto norm = RunRbo(memo, dist_group, rbo_opts);
  EXPECT_FALSE(RboPassFired(norm, "eliminate_redundant_distinct"));
  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(norm.root);

  for (const LogicalExpression& expr :
       search.GetMemo().Get(norm.root).expressions) {
    if (expr.operation == LogicalOperator::kAggregation) {
      // `distinct_and_group_by_interchange` may rewrite Distinct(Agg) only if
      // it groups by `a` ABOVE `agg_group`, never directly over `scan`!
      EXPECT_NE(expr.children[0], scan) << "distinct_over_group_by unsoundly "
                                           "dropped DISTINCT over unprojected "
                                           "computed GROUP BY key";
    }
  }
  for (const LogicalExpression& expr :
       search.GetMemo().Get(agg_group).expressions) {
    EXPECT_NE(expr.operation, LogicalOperator::kDistinct)
        << "distinct_and_group_by_interchange unsoundly replaced GROUP BY(a, "
           "b+1) with Distinct(Project(a))";
  }
}

TEST(CascadesTest,
     AggregateUnionTransposeRefusesCompoundAggAndPreservesOuterHaving) {
  // Lean audit (`cpp_agg_union_compound_sum_plus_one_bug` &
  // `cpp_agg_union_having_pushed_to_branch_bug`):
  // 1) `SUM(x) + 1` is NOT a homomorphism over UNION ALL and must not push.
  // 2) `SUM(x)` with outer `HAVING` pushes per-branch `SUM` WITHOUT `HAVING`
  //    and retains `HAVING` on the final outer `Aggregation`.
  const auto run_union_agg = [](const Expression& target_expr,
                                std::optional<Expression> having) {
    Memo memo;
    (void)memo.Build({"t1", "t2"});
    const GroupId s1 = memo.EnsureGroup({"t1"});
    const GroupId s2 = memo.EnsureGroup({"t2"});
    const GroupId u_group = memo.EnsureDerivedGroup({"t1", "t2"}, "u");
    memo.AddExpression(
        u_group, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                   .children = {s1, s2},
                                   .target_list = {NamedExpression(
                                       "x", ColumnValueExp("x"))}});
    const GroupId agg_group =
        memo.EnsureDerivedGroup({"t1", "t2"}, "agg_over_u");
    memo.AddExpression(
        agg_group,
        LogicalExpression{.operation = LogicalOperator::kAggregation,
                          .children = {u_group},
                          .predicate = std::move(having),
                          .target_list = {NamedExpression("s", target_expr)}});
    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(agg_group);
    return std::make_pair(std::move(search), agg_group);
  };

  {
    const Expression sum_plus_one = BinaryExpressionExp(
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x")),
        BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1})));
    auto [search, agg_group] = run_union_agg(sum_plus_one, std::nullopt);
    for (const LogicalExpression& expr :
         search.GetMemo().Get(agg_group).expressions) {
      if (expr.operation == LogicalOperator::kAggregation &&
          expr.children.size() == 1) {
        EXPECT_FALSE(search.GetMemo()
                         .Get(expr.children[0])
                         .tag.starts_with("union_all_pushed_aggs:"))
            << "Compound SUM(x)+1 was unsoundly transposed below UNION ALL";
      }
    }
  }
  {
    const Expression plain_min =
        AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("x"));
    const Expression having_gt_5 = BinaryExpressionExp(
        ColumnValueExp(ColumnName("", "s")), BinaryOperation::kGreaterThan,
        ConstantValueExp(Value(int64_t{5})));
    auto [search, agg_group] = run_union_agg(plain_min, having_gt_5);
    bool found_pushed = false;
    for (const LogicalExpression& expr :
         search.GetMemo().Get(agg_group).expressions) {
      if (expr.operation == LogicalOperator::kAggregation &&
          expr.children.size() == 1 &&
          search.GetMemo()
              .Get(expr.children[0])
              .tag.starts_with("union_all_pushed_aggs:")) {
        found_pushed = true;
        EXPECT_TRUE(expr.predicate.has_value())
            << "Outer HAVING was dropped on final re-aggregation";
        for (const LogicalExpression& u :
             search.GetMemo().Get(expr.children[0]).expressions) {
          if (u.operation == LogicalOperator::kUnionAll) {
            for (const GroupId branch_g : u.children) {
              for (const LogicalExpression& branch_agg :
                   search.GetMemo().Get(branch_g).expressions) {
                if (branch_agg.operation == LogicalOperator::kAggregation) {
                  EXPECT_FALSE(branch_agg.predicate.has_value())
                      << "HAVING must never be pushed to individual UNION ALL "
                         "branches";
                }
              }
            }
          }
        }
      }
    }
    EXPECT_TRUE(found_pushed);
  }
}

TEST(CascadesTest, IntersectAndExceptRefuseDoubleNaNAndComputedBranchAlias) {
  // Lean audit (`cpp_intersect_except_nan_isNotDistinctFrom_bug` &
  // `cpp_intersect_computed_alias_bug`):
  // 1) SetOperationExecutor treats NaN == NaN, whereas IS NOT DISTINCT FROM
  //    evaluates NaN vs NaN to FALSE; DOUBLE columns must not rewrite to
  //    SemiJoin/AntiJoin.
  // 2) A branch projecting `t1.a + 10 AS a` must not resolve to base `t1.a`.
  {
    Memo memo;
    (void)memo.Build({"t1", "t2"});
    const GroupId left = memo.EnsureGroup({"t1"});
    const GroupId right = memo.EnsureGroup({"t2"});
    const GroupId intersect_double =
        memo.EnsureDerivedGroup({"t1", "t2"}, "intersect_double");
    memo.AddExpression(
        intersect_double,
        LogicalExpression{
            .operation = LogicalOperator::kIntersect,
            .children = {left, right},
            .output_schema = Schema("t1", {Column("d", ValueType::kDouble)})});
    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(intersect_double);
    for (const auto& expr :
         search.GetMemo().Get(intersect_double).expressions) {
      EXPECT_NE(expr.operation, LogicalOperator::kDistinct)
          << "DOUBLE INTERSECT was unsoundly rewritten to IS NOT DISTINCT FROM "
             "SemiJoin (breaks NaN == NaN)";
    }
  }
  {
    Memo memo;
    (void)memo.Build({"t1", "t2"});
    const GroupId s1 = memo.EnsureGroup({"t1"});
    const GroupId s2 = memo.EnsureGroup({"t2"});
    const GroupId left_proj = memo.EnsureDerivedGroup({"t1"}, "left_computed");
    memo.AddExpression(
        left_proj,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {s1},
            .target_list = {NamedExpression(
                "a", BinaryExpressionExp(
                         ColumnValueExp("t1.a"), BinaryOperation::kAdd,
                         ConstantValueExp(Value(int64_t{10}))))},
            .output_schema = Schema("", {Column("a", ValueType::kInt64)})});
    const GroupId intersect_comp =
        memo.EnsureDerivedGroup({"t1", "t2"}, "intersect_computed");
    memo.AddExpression(
        intersect_comp,
        LogicalExpression{
            .operation = LogicalOperator::kIntersect,
            .children = {left_proj, s2},
            .output_schema = Schema("", {Column("a", ValueType::kInt64)})});
    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(intersect_comp);
    for (const auto& expr : search.GetMemo().Get(intersect_comp).expressions) {
      EXPECT_NE(expr.operation, LogicalOperator::kDistinct)
          << "Computed branch projection was falsely equated on base column";
    }
  }
}

TEST(CascadesTest,
     RedundantJoinPredicateEliminationKeepsUnconstrainedSelfEquality) {
  // Lean audit (`cpp_redundant_join_eq_drops_self_eq_null_bug`):
  // `t1.x = t1.x` rejects NULL and NaN on `t1.x`; union-find must not delete it
  // when `t1.x` has not appeared in any kept equality edge.
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  memo.SetTableSchemas(
      {{"t1", Schema("t1", {Column("id", ValueType::kInt64),
                            Column("v", ValueType::kInt64),
                            Column("x", ValueType::kInt64)})},
       {"t2", Schema("t2", {Column("id", ValueType::kInt64)})}});
  const GroupId left = memo.EnsureGroup({"t1"});
  const GroupId right = memo.EnsureGroup({"t2"});
  const GroupId join_group = memo.EnsureDerivedGroup({"t1", "t2"}, "join_3");
  const Expression pred = CombineConjuncts({
      BinaryExpressionExp(ColumnValueExp("t1.id"), BinaryOperation::kEquals,
                          ColumnValueExp("t2.id")),
      BinaryExpressionExp(ColumnValueExp("t1.v"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryExpressionExp(ColumnValueExp("t1.x"), BinaryOperation::kEquals,
                          ColumnValueExp("t1.x")),
  });
  memo.AddExpression(join_group,
                     LogicalExpression{.operation = LogicalOperator::kJoin,
                                       .children = {left, right},
                                       .predicate = pred});

  {
    const normalize::RboOptions opts{
        .disabled_passes = {"push_filter_to_scan"}};
    const auto norm = RunRbo(memo, join_group, opts);
    EXPECT_FALSE(RboPassFired(norm, "tree_equivalence_propagate"));
    for (const LogicalExpression& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kJoin && expr.predicate &&
          *expr.predicate) {
        EXPECT_NE((*expr.predicate)->ToString().find("t1.x = t1.x"),
                  std::string::npos)
            << "Unconstrained self-equality `t1.x = t1.x` was unsoundly "
               "dropped";
      }
    }
  }
  {
    const auto norm = RunRbo(memo, join_group);
    EXPECT_FALSE(RboPassFired(norm, "tree_equivalence_propagate"));
    bool preserved = false;
    for (const LogicalExpression& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kJoin &&
          expr.children.size() == 2) {
        if (const Expression& lf = memo.Get(expr.children[0]).filter; lf) {
          const std::string ls = lf->ToString();
          if (ls.find("t1.x = t1.x") != std::string::npos ||
              ls.find("(IS NOT NULL t1.x)") != std::string::npos) {
            preserved = true;
          }
        }
      }
    }
    EXPECT_TRUE(preserved) << "t1.x = t1.x must survive on the pushed t1 scan";
  }
}

TEST(CascadesTest,
     EliminateSortUnderAggregationPreservesHavingAndRefusesNestedStringAgg) {
  // Lean audit (`cpp_elim_sort_under_agg_drops_having_bug`):
  // 1) Lowered Aggregation must retain `.predicate` (`HAVING`).
  // 2) Nested order-sensitive aggregates (`COALESCE(STRING_AGG(v), '')`) must
  //    keep the input `Sort`.
  {
    Memo memo;
    const GroupId scan = memo.Build({"t"});
    const GroupId sort_g = memo.EnsureDerivedGroup({"t"}, "sort_g");
    memo.AddExpression(sort_g,
                       LogicalExpression{.operation = LogicalOperator::kSort,
                                         .children = {scan},
                                         .target_list = {NamedExpression(
                                             "x", ColumnValueExp("t.x"))},
                                         .sort_ascending = {true}});
    const GroupId agg_g = memo.EnsureDerivedGroup({"t"}, "agg_with_having");
    memo.AddExpression(
        agg_g,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {sort_g},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("", "s")),
                BinaryOperation::kGreaterThan, ConstantValueExp(Value(10))),
            .target_list = {NamedExpression(
                "s", AggregateExpressionExp(AggregationType::kSum,
                                            ColumnValueExp("t.v")))},
            .grouping_sets = {ColumnValueExp("t.k")}});
    const auto norm = RunRbo(memo, agg_g);
    EXPECT_TRUE(RboPassFired(norm, "simplify_sorts_and_limits"));
    bool found_lowered = false;
    for (const auto& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kAggregation &&
          expr.children.size() == 1 && expr.children[0] == scan) {
        found_lowered = true;
        EXPECT_TRUE(expr.predicate.has_value())
            << "HAVING predicate was dropped when eliminating Sort";
      }
    }
    EXPECT_TRUE(found_lowered);
  }
  {
    Memo memo;
    const GroupId scan = memo.Build({"t"});
    const GroupId sort_g = memo.EnsureDerivedGroup({"t"}, "sort_nested_str");
    memo.AddExpression(sort_g,
                       LogicalExpression{.operation = LogicalOperator::kSort,
                                         .children = {scan},
                                         .target_list = {NamedExpression(
                                             "x", ColumnValueExp("t.x"))},
                                         .sort_ascending = {true}});
    const GroupId agg_g = memo.EnsureDerivedGroup({"t"}, "agg_nested_str");
    const Expression nested_string_agg = FunctionCallExp(
        "coalesce", {AggregateExpressionExp(AggregationType::kStringAgg,
                                            ColumnValueExp("t.v")),
                     ConstantValueExp(Value(""))});
    memo.AddExpression(
        agg_g, LogicalExpression{
                   .operation = LogicalOperator::kAggregation,
                   .children = {sort_g},
                   .target_list = {NamedExpression("ok", nested_string_agg)}});
    const auto norm = RunRbo(memo, agg_g);
    EXPECT_FALSE(RboPassFired(norm, "simplify_sorts_and_limits"));
    for (const auto& expr : memo.Get(norm.root).expressions) {
      EXPECT_FALSE(expr.operation == LogicalOperator::kAggregation &&
                   expr.children.size() == 1 && expr.children[0] == scan)
          << "Nested STRING_AGG lost its input Sort";
    }
  }
}

TEST(CascadesTest, InListToSemiJoinSeparatesSemicolonConstantFingerprints) {
  // Lean audit (`cpp_in_list_fingerprint_collision_bug`):
  // `['a;b', 'c', 'd']` and `['a', 'b;c', 'd']` must map to distinct Values
  // groups instead of colliding on `'a;b;c;d;'`.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const auto make_or = [](const char* v1, const char* v2, const char* v3) {
    return BinaryExpressionExp(
        BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                                ConstantValueExp(Value(v1))),
            BinaryOperation::kOr,
            BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                                ConstantValueExp(Value(v2)))),
        BinaryOperation::kOr,
        BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(v3))));
  };
  const GroupId sel1 = memo.EnsureDerivedGroup({"t"}, "sel_in_1");
  const GroupId sel2 = memo.EnsureDerivedGroup({"t"}, "sel_in_2");
  memo.AddExpression(sel1,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {scan},
                                       .predicate = make_or("a;b", "c", "d")});
  memo.AddExpression(sel2,
                     LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {scan},
                                       .predicate = make_or("a", "b;c", "d")});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(sel1);
  search.ExploreForTest(sel2);

  GroupId values1 = kInvalidGroup;
  GroupId values2 = kInvalidGroup;
  for (const auto& e : search.GetMemo().Get(sel1).expressions) {
    if (e.operation == LogicalOperator::kSemiJoin && e.children.size() == 2) {
      values1 = e.children[1];
    }
  }
  for (const auto& e : search.GetMemo().Get(sel2).expressions) {
    if (e.operation == LogicalOperator::kSemiJoin && e.children.size() == 2) {
      values2 = e.children[1];
    }
  }
  ASSERT_NE(values1, kInvalidGroup);
  ASSERT_NE(values2, kInvalidGroup);
  EXPECT_NE(values1, values2)
      << "Distinct string IN-lists collided onto the same Memo Values group";
}

TEST(CascadesTest, WindowRulesRespectMixedPartitionsContiguousOrderAndStars) {
  // M1a: `push_selection_through_window` must NOT push `t.p = 1` below a
  // mixed-spec kWindow node `[SUM(t.x) OVER (PARTITION BY t.p), SUM(t.y) OVER
  // (PARTITION BY t.q)]`.
  {
    Memo memo;
    const GroupId scan = memo.Build({"t"});
    const Expression w_p =
        WindowFunctionCallExp("sum", {ColumnValueExp(ColumnName("t", "x"))},
                              {ColumnValueExp(ColumnName("t", "p"))}, {});
    const Expression w_q =
        WindowFunctionCallExp("sum", {ColumnValueExp(ColumnName("t", "y"))},
                              {ColumnValueExp(ColumnName("t", "q"))}, {});
    const GroupId win = memo.EnsureDerivedGroup({"t"}, "mixed_win");
    memo.AddExpression(
        win, LogicalExpression{
                 .operation = LogicalOperator::kWindow,
                 .children = {scan},
                 .target_list = {NamedExpression("s1", w_p),
                                 NamedExpression("s2", w_q)},
                 .partition_by = {ColumnValueExp(ColumnName("t", "p"))}});
    const GroupId sel = memo.EnsureDerivedGroup({"t"}, "sel_over_mixed_win");
    memo.AddExpression(
        sel, LogicalExpression{
                 .operation = LogicalOperator::kSelection,
                 .children = {win},
                 .predicate = BinaryExpressionExp(
                     ColumnValueExp(ColumnName("t", "p")),
                     BinaryOperation::kEquals, ConstantValueExp(Value(1)))});
    const auto norm = RunRbo(memo, sel);
    EXPECT_FALSE(RboPassFired(norm, "push_filter_through_ops"));
    for (const auto& expr : memo.Get(norm.root).expressions) {
      EXPECT_NE(expr.operation, LogicalOperator::kWindow)
          << "Selection on t.p was pushed below mixed PARTITION BY (t.p, t.q)";
    }
  }

  // M1b: `split_window` on non-contiguous `[w0(p), w1(q), w2(p)]` must split
  // into 3 contiguous levels so output column order `[..., w0, w1, w2]` is
  // preserved (grouping `[w0, w2]` then `[w1]` would swap w1 and w2).
  {
    Memo memo;
    const GroupId scan = memo.Build({"t"});
    const Expression w0 =
        WindowFunctionCallExp("sum", {ColumnValueExp(ColumnName("t", "x"))},
                              {ColumnValueExp(ColumnName("t", "p"))}, {});
    const Expression w1 =
        WindowFunctionCallExp("sum", {ColumnValueExp(ColumnName("t", "y"))},
                              {ColumnValueExp(ColumnName("t", "q"))}, {});
    const Expression w2 =
        WindowFunctionCallExp("count", {ColumnValueExp(ColumnName("t", "x"))},
                              {ColumnValueExp(ColumnName("t", "p"))}, {});
    const GroupId win = memo.EnsureDerivedGroup({"t"}, "noncontig_win");
    memo.AddExpression(
        win, LogicalExpression{
                 .operation = LogicalOperator::kWindow,
                 .children = {scan},
                 .target_list = {NamedExpression("w0", w0),
                                 NamedExpression("w1", w1),
                                 NamedExpression("w2", w2)},
                 .partition_by = {ColumnValueExp(ColumnName("t", "p"))}});
    const auto norm = RunRbo(memo, win);
    EXPECT_TRUE(RboPassFired(norm, "simplify_and_schedule_windows"));
    bool found_w2_outer = false;
    for (const auto& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kWindow &&
          expr.target_list.size() == 1) {
        EXPECT_EQ(expr.target_list[0].name, "w2")
            << "Non-contiguous split_window permuted trailing output column";
        found_w2_outer = (expr.target_list[0].name == "w2");
      }
    }
    EXPECT_TRUE(found_w2_outer);
  }

  // M1c: `no_op_window_elimination` must NOT bypass a Window under `SELECT *`.
  {
    Memo memo;
    const GroupId scan = memo.Build({"t"});
    const Expression w0 = WindowFunctionCallExp("row_number", {}, {}, {});
    const GroupId win = memo.EnsureDerivedGroup({"t"}, "win_under_star");
    memo.AddExpression(
        win, LogicalExpression{.operation = LogicalOperator::kWindow,
                               .children = {scan},
                               .target_list = {NamedExpression("w0", w0)}});
    const GroupId proj = memo.EnsureDerivedGroup({"t"}, "proj_star");
    memo.AddExpression(
        proj,
        LogicalExpression{.operation = LogicalOperator::kProjection,
                          .children = {win},
                          .target_list = {NamedExpression(
                              "*", ColumnValueExp(ColumnName("", "*")))}});
    const auto norm = RunRbo(memo, proj);
    EXPECT_FALSE(RboPassFired(norm, "simplify_and_schedule_windows"));
    for (const auto& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kProjection &&
          expr.children.size() == 1) {
        EXPECT_NE(expr.children[0], scan)
            << "SELECT * bypassed Window and dropped window output columns";
      }
    }
  }
}

TEST(CascadesTest, PushProjectionThroughAggregationKeepsHavingColumns) {
  // M2 (`cpp_push_proj_through_agg_prunes_having_col_bug`):
  // `SELECT t.g FROM (SELECT t.g, COUNT(*) FROM t GROUP BY t.g HAVING
  // SUM(t.secret) > 10)` must retain `t.secret` in `proj_below`.
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId dist = memo.EnsureDerivedGroup({"t"}, "dist_t");
  memo.AddExpression(dist,
                     LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {scan}});
  const GroupId agg = memo.EnsureDerivedGroup({"t"}, "agg_with_having");
  const Expression having = BinaryExpressionExp(
      AggregateExpressionExp(AggregationType::kSum,
                             ColumnValueExp(ColumnName("t", "secret")), false),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(10)));
  memo.AddExpression(
      agg, LogicalExpression{
               .operation = LogicalOperator::kAggregation,
               .children = {dist},
               .predicate = having,
               .target_list = {
                   NamedExpression("g", ColumnValueExp(ColumnName("t", "g"))),
                   NamedExpression(
                       "cnt", AggregateExpressionExp(AggregationType::kCount,
                                                     nullptr, false))},
               .grouping_sets = {ColumnValueExp(ColumnName("t", "g"))}});
  const GroupId outer_proj = memo.EnsureDerivedGroup({"t"}, "outer_proj_g");
  memo.AddExpression(
      outer_proj,
      LogicalExpression{.operation = LogicalOperator::kProjection,
                        .children = {agg},
                        .target_list = {NamedExpression(
                            "g", ColumnValueExp(ColumnName("", "g")))}});

  const auto norm = RunRbo(memo, outer_proj);
  EXPECT_TRUE(RboPassFired(norm, "simplify_projections"));

  bool checked_pruned_agg = false;
  for (const auto& expr : memo.Get(norm.root).expressions) {
    if (expr.operation != LogicalOperator::kProjection ||
        expr.children.size() != 1 || expr.children[0] == agg) {
      continue;
    }
    for (const auto& cand_agg : memo.Get(expr.children[0]).expressions) {
      if (cand_agg.operation != LogicalOperator::kAggregation ||
          cand_agg.children.size() != 1 || cand_agg.children[0] == dist) {
        continue;
      }
      for (const auto& below : memo.Get(cand_agg.children[0]).expressions) {
        if (below.operation == LogicalOperator::kProjection) {
          checked_pruned_agg = true;
          const bool keeps_secret = std::ranges::any_of(
              below.target_list, [](const NamedExpression& t) {
                return t.expression && t.expression->ToString().find(
                                           "secret") != std::string::npos;
              });
          EXPECT_TRUE(keeps_secret)
              << "push_projection_through_aggregation pruned HAVING column "
                 "t.secret";
        }
      }
    }
  }
  EXPECT_TRUE(checked_pruned_agg);
}

TEST(CascadesTest,
     UnnestFilterPushdownBlocksDefaultAliasAndThrowingPredicates) {
  // M3a & M3b (`cpp_unnest_alias_and_empty_array_throw_bugs`):
  // 1. Default empty `unnest_alias` names its output `"unnest"` and must block
  //    pushing `WHERE unnest > 0`.
  // 2. Potentially-throwing `WHERE 10 / t.x > 1` must not push below UNNEST
  //    (empty arrays on `t.x = 0` would otherwise raise division by zero).
  Memo memo;
  const GroupId scan = memo.Build({"t"});
  const GroupId unnest_grp = memo.EnsureDerivedGroup({"t"}, "unnest_no_alias");
  memo.AddExpression(
      unnest_grp,
      LogicalExpression{.operation = LogicalOperator::kUnnest,
                        .children = {scan},
                        .predicate = ColumnValueExp(ColumnName("t", "arr")),
                        .unnest_alias = ""});

  const GroupId sel_default_alias =
      memo.EnsureDerivedGroup({"t"}, "sel_default_unnest_col");
  memo.AddExpression(
      sel_default_alias,
      LogicalExpression{
          .operation = LogicalOperator::kSelection,
          .children = {unnest_grp},
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("", "unnest")),
              BinaryOperation::kGreaterThan, ConstantValueExp(Value(0)))});

  const GroupId sel_throwing =
      memo.EnsureDerivedGroup({"t"}, "sel_throwing_over_unnest");
  memo.AddExpression(
      sel_throwing,
      LogicalExpression{
          .operation = LogicalOperator::kSelection,
          .children = {unnest_grp},
          .predicate = BinaryExpressionExp(
              BinaryExpressionExp(ConstantValueExp(Value(10)),
                                  BinaryOperation::kDivide,
                                  ColumnValueExp(ColumnName("t", "x"))),
              BinaryOperation::kGreaterThan, ConstantValueExp(Value(1)))});

  const auto norm_alias = RunRbo(memo, sel_default_alias);
  const auto norm_throwing = RunRbo(memo, sel_throwing);
  EXPECT_FALSE(RboPassFired(norm_alias, "push_filter_through_ops"));
  EXPECT_FALSE(RboPassFired(norm_throwing, "push_filter_through_ops"));

  for (const auto& e : memo.Get(norm_alias.root).expressions) {
    EXPECT_NE(e.operation, LogicalOperator::kUnnest)
        << "Predicate referencing default `unnest` column pushed below Unnest";
  }
  for (const auto& e : memo.Get(norm_throwing.root).expressions) {
    EXPECT_NE(e.operation, LogicalOperator::kUnnest)
        << "Throwing division predicate pushed below Unnest";
  }
}

TEST(CascadesTest, DynamicFilterAndParameterSlotsPreserveSemantics) {
  // M6 (`cpp_parameter_slot_freeze_bug`):
  // A `Selection` whose predicate is an unbound/false `ParameterSlot` must NOT
  // collapse into `kEmpty`.
  {
    Memo memo;
    const GroupId scan = memo.Build({"t"});
    const Expression slot = std::make_shared<ParameterSlot>(0, Value());
    const GroupId sel = memo.EnsureDerivedGroup({"t"}, "sel_param");
    memo.AddExpression(
        sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {scan},
                               .predicate = slot});
    const auto norm = RunRbo(memo, sel);
    EXPECT_FALSE(RboPassFired(norm, "simplify_selections_and_joins"));
    const Group& out = memo.Get(norm.root);
    ASSERT_FALSE(out.expressions.empty());
    for (const auto& e : out.expressions) {
      EXPECT_NE(e.operation, LogicalOperator::kEmpty)
          << "ParameterSlot selection froze to kEmpty at compile time";
    }
    EXPECT_TRUE(out.filter != nullptr || out.expressions.front().operation ==
                                             LogicalOperator::kSelection);
  }
}

TEST(CascadesTest, TpcdsDisjointUnionGroupByBypassAndNullTagGuard) {
  // 1) Pairwise-distinct non-NULL constant tags ('store', 'web') push full
  //    Aggregation (even AVG + HAVING) directly into branches and emit
  //    kUnionAll at the root without an outer re-aggregation
  //    (`disjoint_union_group_by_bypass_sound`).
  {
    Memo memo;
    (void)memo.Build({"s", "w"});
    const GroupId gs = memo.EnsureGroup({"s"});
    const GroupId gw = memo.EnsureGroup({"w"});
    const GroupId ps = memo.EnsureDerivedGroup({"s"}, "proj_s");
    memo.AddExpression(
        ps,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {gs},
            .target_list = {
                NamedExpression("ch", ConstantValueExp(Value("store"))),
                NamedExpression("k", ColumnValueExp(ColumnName("s", "k"))),
                NamedExpression("v", ColumnValueExp(ColumnName("s", "v")))}});
    const GroupId pw = memo.EnsureDerivedGroup({"w"}, "proj_w");
    memo.AddExpression(
        pw,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {gw},
            .target_list = {
                NamedExpression("ch", ConstantValueExp(Value("web"))),
                NamedExpression("k", ColumnValueExp(ColumnName("w", "k"))),
                NamedExpression("v", ColumnValueExp(ColumnName("w", "v")))}});
    const GroupId u = memo.EnsureDerivedGroup({"s", "w"}, "u_disjoint");
    memo.AddExpression(
        u, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                             .children = {ps, pw}});
    const GroupId agg = memo.EnsureDerivedGroup({"s", "w"}, "agg_disjoint");
    memo.AddExpression(
        agg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {u},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("", "avg_v")),
                BinaryOperation::kGreaterThan, ConstantValueExp(Value(10))),
            .target_list = {
                NamedExpression("ch", ColumnValueExp(ColumnName("", "ch"))),
                NamedExpression("k", ColumnValueExp(ColumnName("", "k"))),
                NamedExpression(
                    "avg_v", AggregateExpressionExp(
                                 AggregationType::kAvg,
                                 ColumnValueExp(ColumnName("", "v")), false))},
            .grouping_sets = {ColumnValueExp(ColumnName("", "ch")),
                              ColumnValueExp(ColumnName("", "k"))}});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(agg);

    bool found_direct_union = false;
    for (const auto& e : search.GetMemo().Get(agg).expressions) {
      if (e.operation == LogicalOperator::kUnionAll && e.children.size() == 2) {
        found_direct_union = true;
        break;
      }
    }
    EXPECT_TRUE(found_direct_union);
  }

  // 2) NULL constant tags (`agg_union_null_tag_collision_bug`) or colliding
  //    tags MUST NOT bypass outer re-aggregation!
  {
    Memo memo;
    (void)memo.Build({"s", "w"});
    const GroupId gs = memo.EnsureGroup({"s"});
    const GroupId gw = memo.EnsureGroup({"w"});
    const GroupId ps = memo.EnsureDerivedGroup({"s"}, "proj_s_null");
    memo.AddExpression(
        ps,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {gs},
            .target_list = {
                NamedExpression("ch", ConstantValueExp(Value())),
                NamedExpression("v", ColumnValueExp(ColumnName("s", "v")))}});
    const GroupId pw = memo.EnsureDerivedGroup({"w"}, "proj_w_null");
    memo.AddExpression(
        pw,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {gw},
            .target_list = {
                NamedExpression("ch", ConstantValueExp(Value())),
                NamedExpression("v", ColumnValueExp(ColumnName("w", "v")))}});
    const GroupId u = memo.EnsureDerivedGroup({"s", "w"}, "u_null_tag");
    memo.AddExpression(
        u, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                             .children = {ps, pw}});
    const GroupId agg = memo.EnsureDerivedGroup({"s", "w"}, "agg_null_tag");
    memo.AddExpression(
        agg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {u},
            .target_list = {
                NamedExpression("ch", ColumnValueExp(ColumnName("", "ch"))),
                NamedExpression(
                    "avg_v", AggregateExpressionExp(
                                 AggregationType::kAvg,
                                 ColumnValueExp(ColumnName("", "v")), false))},
            .grouping_sets = {ColumnValueExp(ColumnName("", "ch"))}});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(agg);
    for (const auto& e : search.GetMemo().Get(agg).expressions) {
      EXPECT_NE(e.operation, LogicalOperator::kUnionAll)
          << "NULL tags collided in GROUP BY yet bypassed re-aggregation!";
    }
  }
}

TEST(CascadesTest,
     TpcdsOuterToAntiThroughInnerAndSelfJoinWindowAndEagerDistinct) {
  // 1) `outer_to_anti_join_through_inner_join`:
  //    Selection(Join(LeftOuterJoin(A, B, a.id = b.id), C, a.dt = c.dt), b.id
  //    IS NULL)
  //    -> AntiJoin(Join(A, C, a.dt = c.dt), B, a.id = b.id)
  {
    Memo memo;
    (void)memo.Build({"a", "b", "c"});
    memo.SetTableSchemas(
        {{"a", Schema("a", {Column("id", ValueType::kInt64),
                            Column("dt", ValueType::kInt64)})},
         {"b", Schema("b", {Column("id", ValueType::kInt64)})},
         {"c", Schema("c", {Column("dt", ValueType::kInt64)})}});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId gc = memo.EnsureGroup({"c"});
    const GroupId ab = memo.EnsureDerivedGroup({"a", "b"}, "loj_ab");
    memo.AddExpression(
        ab, Memo::NewOuterJoin(
                ga, gb,
                BinaryExpressionExp(ColumnValueExp(ColumnName("a", "id")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("b", "id"))),
                0));
    const GroupId abc = memo.EnsureDerivedGroup({"a", "b", "c"}, "join_abc");
    memo.AddExpression(
        abc, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {ab, gc},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("a", "dt")),
                                   BinaryOperation::kEquals,
                                   ColumnValueExp(ColumnName("c", "dt")))});
    const GroupId sel = memo.EnsureDerivedGroup({"a", "b", "c"}, "sel_anti");
    memo.AddExpression(
        sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {abc},
                               .predicate = UnaryExpressionExp(
                                   ColumnValueExp(ColumnName("b", "id")),
                                   UnaryOperation::kIsNull)});

    const auto norm = RunRbo(memo, sel);
    EXPECT_TRUE(RboPassFired(norm, "outer_to_anti"));
    bool found_anti = false;
    for (const auto& e : memo.Get(norm.root).expressions) {
      if (e.operation == LogicalOperator::kAntiJoin && e.children.size() == 2 &&
          e.children[1] == gb) {
        found_anti = true;
        break;
      }
    }
    EXPECT_TRUE(found_anti);
  }

  // 2) `self_join_agg_to_window`:
  //    Projection(Selection(Join(Scan(sales_1), Agg(Scan(sales_2))),
  //    sales_1.v > avg_v)) -> Projection(Selection(sales_1.g IS NOT NULL AND
  //    sales_1.v > $win, Window(Scan(sales_1))))
  {
    Memo memo;
    (void)memo.Build({"sales_1", "sales_2"});
    // The rewrite proves same-table through the catalog-published schemas:
    // both aliases resolve to the physical table `sales`.
    const Schema sales_schema("sales", {Column("g", ValueType::kInt64),
                                        Column("v", ValueType::kInt64),
                                        Column("id", ValueType::kInt64)});
    memo.SetTableSchemas(
        {{"sales_1", sales_schema}, {"sales_2", sales_schema}});
    const GroupId gs = memo.EnsureGroup({"sales_1"});
    const GroupId gb_scan = memo.EnsureGroup({"sales_2"});
    const GroupId gb_agg = memo.EnsureDerivedGroup({"sales_2"}, "b_agg");
    memo.AddExpression(
        gb_agg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gb_scan},
            .target_list = {
                NamedExpression("g",
                                ColumnValueExp(ColumnName("sales_2", "g"))),
                NamedExpression(
                    "avg_v",
                    AggregateExpressionExp(
                        AggregationType::kAvg,
                        ColumnValueExp(ColumnName("sales_2", "v")), false))},
            .grouping_sets = {ColumnValueExp(ColumnName("sales_2", "g"))}});
    const GroupId j =
        memo.EnsureDerivedGroup({"sales_1", "sales_2"}, "sb_join");
    memo.AddExpression(
        j, LogicalExpression{.operation = LogicalOperator::kJoin,
                             .children = {gs, gb_agg},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("sales_1", "g")),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("sales_2", "g")))});
    const GroupId sel =
        memo.EnsureDerivedGroup({"sales_1", "sales_2"}, "sb_sel");
    memo.AddExpression(
        sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {j},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("sales_1", "v")),
                                   BinaryOperation::kGreaterThan,
                                   ColumnValueExp(ColumnName("", "avg_v")))});
    const GroupId proj =
        memo.EnsureDerivedGroup({"sales_1", "sales_2"}, "sb_proj");
    memo.AddExpression(
        proj, LogicalExpression{
                  .operation = LogicalOperator::kProjection,
                  .children = {sel},
                  .target_list = {NamedExpression(
                      "id", ColumnValueExp(ColumnName("sales_1", "id")))}});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(proj);
    bool found_win_alt = false;
    for (const auto& pe : search.GetMemo().Get(proj).expressions) {
      if (pe.operation == LogicalOperator::kProjection &&
          pe.children.size() == 1 &&
          search.GetMemo()
              .Get(pe.children[0])
              .tag.starts_with("self_join_win_sel:")) {
        found_win_alt = true;
        break;
      }
    }
    EXPECT_TRUE(found_win_alt);
  }

  // 2b) `self_join_agg_to_window` must NOT fire for distinct real tables
  //     whose names differ only by an "_N" suffix: the catalog proof (not
  //     alias-stripping) is what decides same-table, and firing would both
  //     misread `orders_1` rows as `orders` and violate the group's
  //     relation set.
  {
    Memo memo;
    (void)memo.Build({"orders", "orders_1"});
    const Schema orders_schema("orders", {Column("g", ValueType::kInt64),
                                          Column("v", ValueType::kInt64),
                                          Column("id", ValueType::kInt64)});
    const Schema orders1_schema("orders_1", {Column("g", ValueType::kInt64),
                                             Column("v", ValueType::kInt64),
                                             Column("id", ValueType::kInt64)});
    memo.SetTableSchemas(
        {{"orders", orders_schema}, {"orders_1", orders1_schema}});
    const GroupId gs = memo.EnsureGroup({"orders"});
    const GroupId gb_scan = memo.EnsureGroup({"orders_1"});
    const GroupId gb_agg = memo.EnsureDerivedGroup({"orders_1"}, "b_agg");
    memo.AddExpression(
        gb_agg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gb_scan},
            .target_list = {
                NamedExpression("g",
                                ColumnValueExp(ColumnName("orders_1", "g"))),
                NamedExpression(
                    "avg_v",
                    AggregateExpressionExp(
                        AggregationType::kAvg,
                        ColumnValueExp(ColumnName("orders_1", "v")), false))},
            .grouping_sets = {ColumnValueExp(ColumnName("orders_1", "g"))}});
    const GroupId j =
        memo.EnsureDerivedGroup({"orders", "orders_1"}, "distinct_selfjoin");
    memo.AddExpression(
        j, LogicalExpression{.operation = LogicalOperator::kJoin,
                             .children = {gs, gb_agg},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("orders", "g")),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("orders_1", "g")))});
    const GroupId sel = memo.EnsureDerivedGroup({"orders", "orders_1"},
                                                "distinct_selfjoin_sel");
    memo.AddExpression(
        sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {j},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("orders", "v")),
                                   BinaryOperation::kGreaterThan,
                                   ColumnValueExp(ColumnName("", "avg_v")))});
    const GroupId proj = memo.EnsureDerivedGroup({"orders", "orders_1"},
                                                 "distinct_selfjoin_proj");
    memo.AddExpression(
        proj, LogicalExpression{
                  .operation = LogicalOperator::kProjection,
                  .children = {sel},
                  .target_list = {NamedExpression(
                      "id", ColumnValueExp(ColumnName("orders", "id")))}});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(proj);  // must not abort and must not add the rewrite
    for (const auto& pe : search.GetMemo().Get(proj).expressions) {
      if (pe.operation == LogicalOperator::kProjection &&
          pe.children.size() == 1) {
        EXPECT_FALSE(search.GetMemo()
                         .Get(pe.children[0])
                         .tag.starts_with("self_join_win_sel:"))
            << "distinct real tables must not collapse into a window scan";
      }
    }
  }

  // 3) `eager_distinct_fact_keys_before_join`:
  //    Distinct(Projection_{d1.c, d2.dt}(Join(Join(f, d1), d2)))
  //    adds an alternative with `Distinct(Projection_{f.k1, f.k2}(f))`!
  {
    Memo memo;
    (void)memo.Build({"f", "d1", "d2"});
    memo.SetTableSchemas(
        {{"f", Schema("f", {Column("c_sk", ValueType::kInt64),
                            Column("d_sk", ValueType::kInt64)})},
         {"d1", Schema("d1", {Column("c_sk", ValueType::kInt64),
                              Column("name", ValueType::kVarChar)})},
         {"d2", Schema("d2", {Column("d_sk", ValueType::kInt64),
                              Column("dt", ValueType::kInt64)})}});
    const GroupId gf = memo.EnsureGroup({"f"});
    const GroupId gd1 = memo.EnsureGroup({"d1"});
    const GroupId gd2 = memo.EnsureGroup({"d2"});
    const GroupId j1 = memo.EnsureDerivedGroup({"f", "d1"}, "j1");
    memo.AddExpression(
        j1, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {gf, gd1},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("f", "c_sk")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("d1", "c_sk")))});
    const GroupId j2 = memo.EnsureDerivedGroup({"f", "d1", "d2"}, "j2");
    memo.AddExpression(
        j2, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {j1, gd2},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("f", "d_sk")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("d2", "d_sk")))});
    const GroupId proj = memo.EnsureDerivedGroup({"f", "d1", "d2"}, "proj_dim");
    memo.AddExpression(
        proj, LogicalExpression{
                  .operation = LogicalOperator::kProjection,
                  .children = {j2},
                  .target_list = {
                      NamedExpression("name",
                                      ColumnValueExp(ColumnName("d1", "name"))),
                      NamedExpression(
                          "dt", ColumnValueExp(ColumnName("d2", "dt")))}});
    const GroupId dist = memo.EnsureDerivedGroup({"f", "d1", "d2"}, "dist_dim");
    memo.AddExpression(
        dist, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                .children = {proj}});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(dist);
    bool found_eager_dist = false;
    for (size_t gid = 0; gid < search.GetMemo().GroupCount(); ++gid) {
      if (search.GetMemo()
              .Get(static_cast<GroupId>(gid))
              .tag.starts_with("eager_distinct_fact:")) {
        found_eager_dist = true;
        break;
      }
    }
    EXPECT_TRUE(found_eager_dist);
  }
}

TEST(CascadesTest, JoinPredicateTransitivityAndRedundancySkipMixedCollation) {
  Column ci_b("b", ValueType::kVarChar);
  ci_b.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  std::unordered_map<std::string, Schema> schemas;
  schemas.emplace("t1", Schema("t1", {Column("a", ValueType::kVarChar)}));
  schemas.emplace("t2", Schema("t2", {ci_b}));
  schemas.emplace("t3", Schema("t3", {Column("c", ValueType::kVarChar)}));

  {
    Memo memo;
    (void)memo.Build({"t1", "t2", "t3"});
    memo.SetTableSchemas(schemas);
    const GroupId g1 = memo.EnsureGroup({"t1"});
    const GroupId g2 = memo.EnsureGroup({"t2"});
    const GroupId g3 = memo.EnsureGroup({"t3"});
    ASSERT_TRUE(memo.MergeScanFilter(g1, EqExp("t1.a", Value("A"))));
    const Expression eq1 = BinaryExpressionExp(
        ColumnValueExp(ColumnName("t1", "a")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("t2", "b")));
    const Expression eq2 = BinaryExpressionExp(
        ColumnValueExp(ColumnName("t2", "b")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("t3", "c")));
    const GroupId j12 = memo.EnsureDerivedGroup({"t1", "t2"}, "mixed_j12");
    memo.AddExpression(j12,
                       LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {g1, g2},
                                         .predicate = eq1});
    const GroupId root =
        memo.EnsureDerivedGroup({"t1", "t2", "t3"}, "mixed_j123");
    memo.AddExpression(root,
                       LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {j12, g3},
                                         .predicate = eq2});

    const auto norm =
        RunRbo(memo, root, {}, /*allow_strengthen_base_scans=*/true);

    EXPECT_FALSE(RboPassFired(norm, "tree_equivalence_propagate"));
    EXPECT_FALSE(memo.Get(g2).filter);
    EXPECT_FALSE(memo.Get(g3).filter);
    for (const LogicalExpression& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kJoin && expr.predicate &&
          *expr.predicate) {
        const std::string pred = (*expr.predicate)->ToString();
        EXPECT_EQ(pred.find("t1.a = t3.c"), std::string::npos) << pred;
        EXPECT_EQ(pred.find("t3.c = t1.a"), std::string::npos) << pred;
      }
    }
  }

  {
    Memo memo;
    (void)memo.Build({"t1", "t2", "t3"});
    memo.SetTableSchemas(schemas);
    const GroupId j12 = memo.EnsureGroup({"t1", "t2"});
    const GroupId g3 = memo.EnsureGroup({"t3"});
    const GroupId root =
        memo.EnsureDerivedGroup({"t1", "t2", "t3"}, "mixed_cycle");
    const Expression eq1 = BinaryExpressionExp(
        ColumnValueExp(ColumnName("t1", "a")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("t2", "b")));
    const Expression eq2 = BinaryExpressionExp(
        ColumnValueExp(ColumnName("t2", "b")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("t3", "c")));
    const Expression eq3 = BinaryExpressionExp(
        ColumnValueExp(ColumnName("t1", "a")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("t3", "c")));
    memo.AddExpression(
        root, LogicalExpression{
                  .operation = LogicalOperator::kJoin,
                  .children = {j12, g3},
                  .predicate = BinaryExpressionExp(
                      BinaryExpressionExp(eq1, BinaryOperation::kAnd, eq2),
                      BinaryOperation::kAnd, eq3)});

    const auto norm = RunRbo(memo, root);

    EXPECT_FALSE(RboPassFired(norm, "tree_equivalence_propagate"));
    for (const LogicalExpression& expr : memo.Get(norm.root).expressions) {
      if (expr.operation == LogicalOperator::kJoin && expr.predicate &&
          *expr.predicate) {
        const std::string pred = (*expr.predicate)->ToString();
        EXPECT_TRUE(pred.find("t1.a = t3.c") != std::string::npos ||
                    pred.find("t3.c = t1.a") != std::string::npos)
            << pred;
      }
    }
  }
}

TEST(CascadesTest, InferredInequalityPushdownSkipsMixedCollation) {
  Column ci_y("y", ValueType::kVarChar);
  ci_y.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Memo memo;
  (void)memo.Build({"a", "b"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kVarChar)})},
                        {"b", Schema("b", {ci_y})}});
  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});
  memo.MergeScanFilter(
      ga, BinaryExpressionExp(ColumnValueExp(ColumnName("a", "x")),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(std::string("B")))));
  const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "mixed_ineq_join");
  memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {ga, gb},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("a", "x")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("b", "y")))});

  const auto norm =
      RunRbo(memo, root, {}, /*allow_strengthen_base_scans=*/true);

  EXPECT_FALSE(RboPassFired(norm, "tree_equivalence_propagate"));
  const Expression b_filter = memo.Get(gb).filter;
  EXPECT_FALSE(b_filter) << b_filter->ToString();
}

TEST(CascadesTest, AggregateUnionTransposeRefusesInt64Sum) {
  Memo memo;
  (void)memo.Build({"t1", "t2"});
  const GroupId s1 = memo.EnsureGroup({"t1"});
  const GroupId s2 = memo.EnsureGroup({"t2"});
  const GroupId u_group = memo.EnsureDerivedGroup({"t1", "t2"}, "u");
  memo.AddExpression(
      u_group,
      LogicalExpression{
          .operation = LogicalOperator::kUnionAll,
          .children = {s1, s2},
          .target_list = {NamedExpression("x", ColumnValueExp("x"))},
          .output_schema = Schema("u", {Column("x", ValueType::kInt64)})});
  const GroupId agg_group =
      memo.EnsureDerivedGroup({"t1", "t2"}, "agg_sum_over_u");
  memo.AddExpression(
      agg_group,
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {u_group},
          .target_list = {NamedExpression(
              "s", AggregateExpressionExp(AggregationType::kSum,
                                          ColumnValueExp("x")))},
          .output_schema = Schema("out", {Column("s", ValueType::kInt64)})});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(agg_group);

  for (const LogicalExpression& expr :
       search.GetMemo().Get(agg_group).expressions) {
    if (expr.operation == LogicalOperator::kAggregation &&
        expr.children.size() == 1) {
      EXPECT_FALSE(search.GetMemo()
                       .Get(expr.children[0])
                       .tag.starts_with("union_all_pushed_aggs:"));
    }
  }
}

TEST(CascadesTest, DistinctEagerOverJoinAndFactJoinSkipCollatedColumn) {
  Column ci_name("name", ValueType::kVarChar);
  ci_name.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));

  {
    Memo memo;
    (void)memo.Build({"l", "r"});
    memo.SetTableSchemas(
        {{"l", Schema("l", {Column("id", ValueType::kInt64), ci_name})},
         {"r", Schema("r", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("y", ValueType::kInt64)})}});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    const GroupId join_g = memo.EnsureGroup({"l", "r"});
    memo.AddExpression(
        join_g, LogicalExpression{.operation = LogicalOperator::kJoin,
                                  .children = {gl, gr},
                                  .predicate = BinaryExpressionExp(
                                      ColumnValueExp(ColumnName("l", "id")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("r", "id")))});
    const GroupId dist_g = memo.EnsureDerivedGroup({"l", "r"}, "dist_ci");
    memo.AddExpression(
        dist_g, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                  .children = {join_g}});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(dist_g);

    for (size_t gid = 0; gid < search.GetMemo().GroupCount(); ++gid) {
      EXPECT_FALSE(search.GetMemo()
                       .Get(static_cast<GroupId>(gid))
                       .tag.starts_with("distinct_eager:l:"));
    }
  }

  {
    Memo memo;
    (void)memo.Build({"f", "d1", "d2"});
    memo.SetTableSchemas(
        {{"f", Schema("f", {ci_name, Column("d_sk", ValueType::kInt64)})},
         {"d1", Schema("d1", {Column("name", ValueType::kVarChar)})},
         {"d2", Schema("d2", {Column("d_sk", ValueType::kInt64),
                              Column("dt", ValueType::kInt64)})}});
    const GroupId gf = memo.EnsureGroup({"f"});
    const GroupId gd1 = memo.EnsureGroup({"d1"});
    const GroupId gd2 = memo.EnsureGroup({"d2"});
    const GroupId j1 = memo.EnsureDerivedGroup({"f", "d1"}, "j1");
    memo.AddExpression(
        j1, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {gf, gd1},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("f", "name")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("d1", "name")))});
    const GroupId j2 = memo.EnsureDerivedGroup({"f", "d1", "d2"}, "j2");
    memo.AddExpression(
        j2, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {j1, gd2},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("f", "d_sk")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("d2", "d_sk")))});
    const GroupId proj =
        memo.EnsureDerivedGroup({"f", "d1", "d2"}, "proj_dim_ci");
    memo.AddExpression(
        proj, LogicalExpression{
                  .operation = LogicalOperator::kProjection,
                  .children = {j2},
                  .target_list = {
                      NamedExpression("name",
                                      ColumnValueExp(ColumnName("d1", "name"))),
                      NamedExpression(
                          "dt", ColumnValueExp(ColumnName("d2", "dt")))}});
    const GroupId dist =
        memo.EnsureDerivedGroup({"f", "d1", "d2"}, "dist_dim_ci");
    memo.AddExpression(
        dist, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                .children = {proj}});

    SearchEngine search(std::move(memo), RuleSet::Default());
    search.ExploreForTest(dist);

    for (size_t gid = 0; gid < search.GetMemo().GroupCount(); ++gid) {
      EXPECT_FALSE(search.GetMemo()
                       .Get(static_cast<GroupId>(gid))
                       .tag.starts_with("eager_distinct_fact:"));
    }
  }
}

TEST(CascadesTest, StructOrderingComparisonIsNotSafeExtendedExpr) {
  Memo memo;
  (void)memo.Build({"st"});
  memo.SetTableSchemas(
      {{"st", Schema("st", {Column("s1", ValueType::kStruct),
                            Column("s2", ValueType::kStruct),
                            Column("k", ValueType::kInt64)})}});

  const Expression col_lt_col = BinaryExpressionExp(
      ColumnValueExp(ColumnName("st", "s1")), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("st", "s2")));
  const Expression col_lt_const = BinaryExpressionExp(
      ColumnValueExp(ColumnName("st", "s1")), BinaryOperation::kLessThan,
      ConstantValueExp(Value::Struct({{"a", Value(int64_t{1})}})));
  const Expression col_eq_col = BinaryExpressionExp(
      ColumnValueExp(ColumnName("st", "s1")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("st", "s2")));
  const Expression int_lt_const = BinaryExpressionExp(
      ColumnValueExp(ColumnName("st", "k")), BinaryOperation::kLessThan,
      ConstantValueExp(Value(int64_t{5})));

  EXPECT_FALSE(rule_detail::SafePlannerExpression(memo, col_lt_col));
  EXPECT_FALSE(rule_detail::SafePlannerExpression(memo, col_lt_const));
  EXPECT_FALSE(rule_detail::SafePlannerExpression(memo, col_eq_col));
  EXPECT_TRUE(rule_detail::SafePlannerExpression(memo, int_lt_const));
}

TEST(CascadesTest,
     LpBoundRespectsEnvDisableZeroAndAvoidsFalseScaledUpperBound) {
  // Build skewed stats: 2,000 rows where hot key 1 appears 500 times and 1,500
  // other distinct keys appear once each.
  const Schema sa(
      "a", {Column("k", ValueType::kInt64), Column("flag", ValueType::kInt64)});
  const Schema sb(
      "b", {Column("k", ValueType::kInt64), Column("flag", ValueType::kInt64)});
  StreamingStatsCollector col_a(sa);
  StreamingStatsCollector col_b(sb);
  for (int i = 0; i < 500; ++i) {
    col_a.AddRow(Row({Value(int64_t{1}), Value(int64_t{1})}));
    col_b.AddRow(Row({Value(int64_t{1}), Value(int64_t{1})}));
  }
  for (int i = 2; i <= 1501; ++i) {
    col_a.AddRow(Row({Value(int64_t{i}), Value(int64_t{0})}));
    col_b.AddRow(Row({Value(int64_t{i}), Value(int64_t{0})}));
  }
  auto stats_a = std::make_shared<TableStatistics>(sa);
  stats_a->Assign(static_cast<size_t>(col_a.RowCount()), col_a.FinishStats());
  auto stats_b = std::make_shared<TableStatistics>(sb);
  stats_b->Assign(static_cast<size_t>(col_b.RowCount()), col_b.FinishStats());

  // ScaleCardinality(500) linearly shrinks degree_l2_norm_ from ~501 to ~125
  // and clears MCVs, even though a correlated predicate (flag = 1) retains all
  // 500 copies of hot key 1 (so true join cardinality is 500 * 500 = 250,000,
  // far above the bogus 125 * 125 = 15,625 scaled-L2 bound).
  const TableStatistics scaled_a = stats_a->ScaleCardinality(500);
  ASSERT_LT(scaled_a.Column(0).DegreeL2Norm(), 150.0);

  auto tbl_a = std::make_shared<Table>(sa, 1);
  auto tbl_b = std::make_shared<Table>(sb, 2);

  auto optimize_filtered_join =
      [&](const std::optional<std::string>& disable_env) {
        const ScopedEnvVar env("TINYLAMB_DISABLE_LPBOUND",
                               disable_env ? disable_env->c_str() : nullptr);
        Memo memo;
        (void)memo.Build({"a", "b"});
        memo.SetTableSchemas({{"a", sa}, {"b", sb}});
        const GroupId scan_a = memo.EnsureGroup({"a"});
        const GroupId scan_b = memo.EnsureGroup({"b"});
        const GroupId sel_a = memo.EnsureDerivedGroup({"a"}, "filt_a");
        const GroupId sel_b = memo.EnsureDerivedGroup({"b"}, "filt_b");
        const GroupId join_g = memo.EnsureDerivedGroup({"a", "b"}, "filt_j");
        memo.AddExpression(
            sel_a,
            LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {scan_a},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("a", "flag")),
                                  BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{1})))});
        memo.AddExpression(
            sel_b,
            LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {scan_b},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("b", "flag")),
                                  BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{1})))});
        memo.AddExpression(
            join_g,
            LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {sel_a, sel_b},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("a", "k")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("b", "k")))});

        RuleContext ctx;
        ctx.tables = {{"a", tbl_a}, {"b", tbl_b}};
        ctx.statistics = {{"a", stats_a}, {"b", stats_b}};
        const RuleSet empty_rules;
        SearchEngine search(std::move(memo), empty_rules);
        return search.Optimize(join_g, PhysicalProperties{},
                               tinylamb::DefaultImplementationRules(), ctx);
      };

  const auto best_unset = optimize_filtered_join(std::nullopt);
  const auto best_zero = optimize_filtered_join("0");
  const auto best_false = optimize_filtered_join("false");
  const auto best_disabled = optimize_filtered_join("1");

  ASSERT_TRUE(best_unset.has_value());
  ASSERT_TRUE(best_zero.has_value());
  ASSERT_TRUE(best_false.has_value());
  ASSERT_TRUE(best_disabled.has_value());
  if (!best_unset || !best_zero || !best_false || !best_disabled) {
    return;
  }
  EXPECT_DOUBLE_EQ(best_zero->estimated_rows, best_unset->estimated_rows);
  EXPECT_DOUBLE_EQ(best_false->estimated_rows, best_unset->estimated_rows);
  // Must not collapse to the false scaled-L2 bound (~15,625) when MCVs were
  // stripped by ScaleCardinality on filtered inputs.
  EXPECT_DOUBLE_EQ(best_unset->estimated_rows, best_disabled->estimated_rows);
}

TEST(CascadesTest, SpillCostScalesSubQuadraticallyAndIsMonotone) {
  const MemoryBudget budget{.max_memory_bytes = 64.0 * 1024.0 * 1024.0,
                            .row_size_bytes = 128.0};
  const double m = budget.max_memory_bytes / budget.row_size_bytes;

  for (const OperatorCostKind kind :
       {OperatorCostKind::kHashJoin, OperatorCostKind::kSort}) {
    const double s_below = EstimateMemorySpillCost(kind, 0.9 * m, budget);
    const double s_exact = EstimateMemorySpillCost(kind, 1.0 * m, budget);
    const double s_just_over = EstimateMemorySpillCost(kind, 1.01 * m, budget);
    const double s_2x = EstimateMemorySpillCost(kind, 2.0 * m, budget);
    const double s_10x = EstimateMemorySpillCost(kind, 10.0 * m, budget);
    const double s_100x = EstimateMemorySpillCost(kind, 100.0 * m, budget);
    const double s_1000x = EstimateMemorySpillCost(kind, 1000.0 * m, budget);

    EXPECT_DOUBLE_EQ(s_below, 0.0);
    EXPECT_DOUBLE_EQ(s_exact, 0.0);
    EXPECT_GT(s_just_over, 0.0);
    EXPECT_LT(s_just_over, s_2x);
    EXPECT_LT(s_2x, s_10x);
    EXPECT_LT(s_10x, s_100x);
    EXPECT_LT(s_100x, s_1000x);
    EXPECT_LT(s_1000x / s_100x, 20.0);
  }
}

TEST(CascadesTest,
     CompositeKeyEquiJoinBackoffReducesSelectivityAndRespectsUniqueIndex) {
  const Schema sa(
      "a", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  const Schema sb(
      "b", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  StreamingStatsCollector col_a(sa);
  StreamingStatsCollector col_b(sb);
  for (int i = 0; i < 1000; ++i) {
    col_a.AddRow(Row({Value(int64_t{i % 10}), Value(int64_t{(i / 10) % 10})}));
    col_b.AddRow(Row({Value(int64_t{i % 10}), Value(int64_t{(i / 10) % 10})}));
  }
  auto stats_a = std::make_shared<TableStatistics>(sa);
  stats_a->Assign(static_cast<size_t>(col_a.RowCount()), col_a.FinishStats());
  auto stats_b = std::make_shared<TableStatistics>(sb);
  stats_b->Assign(static_cast<size_t>(col_b.RowCount()), col_b.FinishStats());
  auto tbl_a = std::make_shared<Table>(sa, 1);
  auto tbl_b = std::make_shared<Table>(sb, 2);

  auto optimize_join = [&](const std::shared_ptr<Table>& right_table,
                           const std::shared_ptr<TableStatistics>& right_stats,
                           const Expression& predicate) {
    Memo memo;
    (void)memo.Build({"a", "b"});
    memo.SetTableSchemas({{"a", sa}, {"b", sb}});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId join_g = memo.EnsureDerivedGroup({"a", "b"}, "comp_join");
    memo.AddExpression(join_g,
                       LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {ga, gb},
                                         .predicate = predicate});
    RuleContext ctx;
    ctx.tables = {{"a", tbl_a}, {"b", right_table}};
    ctx.statistics = {{"a", stats_a}, {"b", right_stats}};
    const RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);
    return search.Optimize(join_g, PhysicalProperties{},
                           tinylamb::DefaultImplementationRules(), ctx);
  };

  const Expression eq1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "k1")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "k1")));
  const Expression eq2 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "k2")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "k2")));
  const Expression comp_pred =
      BinaryExpressionExp(eq1, BinaryOperation::kAnd, eq2);

  const auto single_best = optimize_join(tbl_b, stats_b, eq1);
  const auto comp_best = optimize_join(tbl_b, stats_b, comp_pred);

  ASSERT_TRUE(single_best.has_value());
  ASSERT_TRUE(comp_best.has_value());
  if (!single_best || !comp_best) {
    return;
  }
  EXPECT_LT(comp_best->estimated_rows, single_best->estimated_rows * 0.5);
  EXPECT_GT(comp_best->estimated_rows, 5000.0);

  const std::string db_prefix = "cascades_comp_uniq_" + RandomString();
  auto db = Database::Create(db_prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, created_b, db->CreateTable(ctx, sb));
    for (int i = 0; i < 100; ++i) {
      ASSERT_SUCCESS(created_b
                         .Insert(ctx.txn_, Row({Value(int64_t{i % 10}),
                                                Value(int64_t{(i / 10) % 10})}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(
        db->CreateIndex(ctx, "b", IndexSchema("uniq_b_k1k2", {0, 1}, {})));
    ASSERT_SUCCESS(db->RefreshStatistics(ctx, "b"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, uniq_b, ctx.GetTable("b"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, uniq_stats_b,
                          ctx.GetStats("b"));

    const auto uniq_best = optimize_join(uniq_b, uniq_stats_b, comp_pred);

    ASSERT_TRUE(uniq_best.has_value());
    if (!uniq_best) {
      return;
    }
    EXPECT_GE(uniq_best->estimated_rows, 999.0);
    EXPECT_LE(uniq_best->estimated_rows, 5000.0);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->DeleteAll();
}

TEST(CascadesTest,
     EnumerateJoinGroupGeneratesBothOrientationsForThreeAndFourTables) {
  for (const std::vector<std::string>& relations :
       {std::vector<std::string>{"a", "b", "c"},
        std::vector<std::string>{"a", "b", "c", "d"}}) {
    std::vector<ConjunctInfo> conjuncts;
    for (size_t i = 0; i + 1 < relations.size(); ++i) {
      conjuncts.push_back(
          {BinaryExpressionExp(ColumnValueExp(relations[i] + ".x"),
                               BinaryOperation::kEquals,
                               ColumnValueExp(relations[i + 1] + ".x")),
           {relations[i], relations[i + 1]}});
    }
    Memo memo;
    const GroupId root = memo.Build(relations, conjuncts);
    RuleSet rules = RuleSet::Default();
    SearchEngine search(std::move(memo), rules);

    search.ExploreForTest(root);

    const plan_ir::RelBitSet a_bits = search.GetMemo().RelBits({"a"});
    bool saw_a_on_left = false;
    bool saw_a_on_right = false;
    for (const LogicalExpression& expr :
         search.GetMemo().Get(root).expressions) {
      if (expr.operation != LogicalOperator::kJoin ||
          expr.children.size() != 2) {
        continue;
      }
      if (search.GetMemo().Get(expr.children[0]).rel_bits.Intersects(a_bits)) {
        saw_a_on_left = true;
      }
      if (search.GetMemo().Get(expr.children[1]).rel_bits.Intersects(a_bits)) {
        saw_a_on_right = true;
      }
    }
    EXPECT_TRUE(saw_a_on_left) << "size=" << relations.size();
    EXPECT_TRUE(saw_a_on_right) << "size=" << relations.size();
  }
}

TEST(CascadesTest, SignedUnsignedEquiJoinProducesValidPhysicalPlan) {
  Column signed_k("k", ValueType::kInt64);
  Column unsigned_k("k", ValueType::kInt64);
  unsigned_k.SetUnsigned(true);
  const Schema ss("s", {signed_k, Column("sv", ValueType::kInt64)});
  const Schema su("u", {unsigned_k, Column("uv", ValueType::kInt64)});
  auto stats_s = std::make_shared<TableStatistics>(ss);
  stats_s->Assign(100, {ColumnStats(), ColumnStats()});
  auto stats_u = std::make_shared<TableStatistics>(su);
  stats_u->Assign(100, {ColumnStats(), ColumnStats()});
  auto tbl_s = std::make_shared<Table>(ss, 1);
  auto tbl_u = std::make_shared<Table>(su, 2);
  const Expression pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("s", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("u", "k")));

  for (const LogicalOperator op :
       {LogicalOperator::kJoin, LogicalOperator::kOuterJoin,
        LogicalOperator::kSemiJoin, LogicalOperator::kAntiJoin}) {
    Memo memo;
    (void)memo.Build({"s", "u"});
    memo.SetTableSchemas({{"s", ss}, {"u", su}});
    const GroupId gs = memo.EnsureGroup({"s"});
    const GroupId gu = memo.EnsureGroup({"u"});
    const GroupId root = memo.EnsureDerivedGroup(
        {"s", "u"}, "mixed_sign_" + std::to_string(static_cast<int>(op)));
    LogicalExpression expr{.operation = op, .children = {gs, gu}};
    expr.predicate = pred;
    if (op == LogicalOperator::kOuterJoin) {
      expr.join_type = 0;  // LEFT OUTER
    }
    memo.AddExpression(root, std::move(expr));
    RuleContext ctx;
    ctx.tables = {{"s", tbl_s}, {"u", tbl_u}};
    ctx.statistics = {{"s", stats_s}, {"u", stats_u}};
    const RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);

    const auto best =
        search.Optimize(root, PhysicalProperties{},
                        tinylamb::DefaultImplementationRules(), ctx);

    ASSERT_TRUE(best.has_value()) << "op=" << static_cast<int>(op);
    if (!best) {
      return;
    }
    ASSERT_NE(best->plan, nullptr) << "op=" << static_cast<int>(op);
  }
}

TEST(CascadesTest, OperatorMemoryBudgetAndSchemaWidthSteerSortWindowAndJoin) {
  const std::string db_name = "opt04_budget_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext setup = db->BeginContext();
  Column vec_col("emb", ValueType::kBytes);
  vec_col.SetVectorDimension(1536);  // 6160 B/row (> 90x the 64B default)
  const Schema narrow_schema("narrow_t", {Column("id", ValueType::kInt64),
                                          Column("v", ValueType::kInt64)});
  const Schema wide_schema("wide_t",
                           {Column("id", ValueType::kInt64), vec_col});
  ASSERT_SUCCESS(db->CreateTable(setup, narrow_schema).GetStatus());
  ASSERT_SUCCESS(db->CreateTable(setup, wide_schema).GetStatus());
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext ctx_tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, narrow_tbl,
                        ctx_tx.GetTable("narrow_t"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, wide_tbl,
                        ctx_tx.GetTable("wide_t"));
  auto narrow_stats = std::make_shared<TableStatistics>(narrow_schema);
  narrow_stats->Assign(
      50000, {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64)});
  auto wide_stats = std::make_shared<TableStatistics>(wide_schema);
  wide_stats->Assign(
      50000, {ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kBytes)});

  EXPECT_EQ(EstimateSchemaRowBytes(narrow_schema, 64), 64U);
  EXPECT_GT(EstimateSchemaRowBytes(wide_schema, 64), 6000U);

  auto optimize_sort =
      [&](const std::string& table_name, std::shared_ptr<Table> tbl,
          std::shared_ptr<TableStatistics> st, size_t budget_bytes) -> Plan {
    Memo memo;
    const GroupId scan = memo.Build({table_name});
    const GroupId sort_grp = memo.EnsureDerivedGroup({table_name}, "sort_opt4");
    memo.AddExpression(
        sort_grp, LogicalExpression{
                      .operation = LogicalOperator::kSort,
                      .children = {scan},
                      .target_list = {NamedExpression(
                          "id", ColumnValueExp(ColumnName(table_name, "id")))},
                      .sort_ascending = {true}});
    RuleContext rc;
    rc.tables = {{table_name, std::move(tbl)}};
    rc.statistics = {{table_name, std::move(st)}};
    rc.operator_memory_budget_bytes = budget_bytes;
    RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);
    const auto best =
        search.Optimize(sort_grp, PhysicalProperties{},
                        tinylamb::DefaultImplementationRules(), rc);
    return best ? best->plan : nullptr;
  };

  // 50,000 narrow rows (~3.2 MiB): external merge under 1 MiB, buffered under
  // 16 MiB.
  const Plan narrow_small_budget =
      optimize_sort("narrow_t", narrow_tbl, narrow_stats, size_t{1} << 20);
  const Plan narrow_large_budget =
      optimize_sort("narrow_t", narrow_tbl, narrow_stats, size_t{16} << 20);
  // 50,000 wide VECTOR(1536) rows (~308 MiB): external merge even under 16 MiB,
  // buffered under 1 GiB.
  const Plan wide_mid_budget =
      optimize_sort("wide_t", wide_tbl, wide_stats, size_t{16} << 20);
  const Plan wide_huge_budget =
      optimize_sort("wide_t", wide_tbl, wide_stats, size_t{1} << 30);

  EXPECT_NE(
      std::dynamic_pointer_cast<ExternalMergeSortPlan>(narrow_small_budget),
      nullptr);
  EXPECT_NE(std::dynamic_pointer_cast<BufferedSortPlan>(narrow_large_budget),
            nullptr);
  EXPECT_NE(std::dynamic_pointer_cast<ExternalMergeSortPlan>(wide_mid_budget),
            nullptr);
  EXPECT_NE(std::dynamic_pointer_cast<BufferedSortPlan>(wide_huge_budget),
            nullptr);

  // HashJoin deterministically switches kInMemory vs kHybrid from B_op.
  auto optimize_join_mode = [&](size_t budget_bytes) -> HashJoinMode {
    Memo memo;
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("narrow_t", "id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("wide_t", "id")));
    const GroupId root =
        memo.Build({"narrow_t", "wide_t"}, {{eq, {"narrow_t", "wide_t"}}});
    RuleContext rc;
    rc.tables = {{"narrow_t", narrow_tbl}, {"wide_t", wide_tbl}};
    rc.statistics = {{"narrow_t", narrow_stats}, {"wide_t", wide_stats}};
    rc.operator_memory_budget_bytes = budget_bytes;
    ImplementationRuleSet rules = tinylamb::DefaultImplementationRules();
    rules.Remove("merge_join");
    rules.Remove("index_join");
    rules.Remove("nested_loop_join");
    RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);
    const auto best = search.Optimize(root, PhysicalProperties{}, rules, rc);
    EXPECT_TRUE(best.has_value());
    const auto prod = std::dynamic_pointer_cast<ProductPlan>(best->plan);
    EXPECT_NE(prod, nullptr);
    return prod->GetHashJoinMode();
  };

  EXPECT_EQ(optimize_join_mode(size_t{1} << 20), HashJoinMode::kHybrid);
  EXPECT_EQ(optimize_join_mode(size_t{1} << 30), HashJoinMode::kInMemory);
  ASSERT_SUCCESS(ctx_tx.Abort());
}

TEST(CascadesTest, DphypEnumeratesTwentyTableChainAndStarWithoutCrossProducts) {
  auto run_topology = [](bool is_star) {
    constexpr size_t kTables = 20;
    std::vector<std::string> relations;
    relations.reserve(kTables);
    std::vector<ConjunctInfo> conjuncts;
    conjuncts.reserve(kTables - 1);
    for (size_t i = 0; i < kTables; ++i) {
      relations.push_back("r" + std::to_string(i));
    }
    for (size_t i = 1; i < kTables; ++i) {
      const std::string& lhs = is_star ? relations[0] : relations[i - 1];
      const std::string& rhs = relations[i];
      conjuncts.push_back(ConjunctInfo{
          .conjunct = BinaryExpressionExp(
              ColumnValueExp(ColumnName(lhs, "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName(rhs, "id"))),
          .relations = {lhs, rhs}});
    }
    Memo memo;
    const GroupId root = memo.Build(relations, conjuncts);
    RuleSet rules;
    rules.Add(RuleSet::Default().Rules().front());  // join_enumeration only
    for (const Rule& r : RuleSet::Default().Rules()) {
      if (r.Name() == "join_commutativity") {
        rules.Add(r);
      }
    }
    SearchEngine search(std::move(memo), rules);
    search.ExploreForTest(root);

    const Memo& explored = search.GetMemo();
    EXPECT_TRUE(explored.JoinEnumerationClaimed(root));
    if (!is_star) {
      EXPECT_EQ(explored.ExpressionCount(root), (kTables - 1) * 2U);
    } else {
      // A 20-table star has 2^19 + 19 connected subgraphs (> 256), so it
      // bypasses TryEmitTreeCuts and routes straight to RelDpHypSolver instead
      // of hitting the Memo group cap mid-BFS.
      EXPECT_GE(explored.ExpressionCount(root), 2U);
      EXPECT_LE(explored.ExpressionCount(root), (kTables - 1) * 2U);
    }
    for (const LogicalExpression& expr : explored.Get(root).expressions) {
      ASSERT_EQ(expr.operation, LogicalOperator::kJoin);
      ASSERT_EQ(expr.children.size(), 2U);
      const plan_ir::RelBitSet& left_bits =
          explored.Get(expr.children[0]).rel_bits;
      const plan_ir::RelBitSet& right_bits =
          explored.Get(expr.children[1]).rel_bits;
      EXPECT_TRUE(explored.InducedSubgraphConnected(left_bits));
      EXPECT_TRUE(explored.InducedSubgraphConnected(right_bits));
      EXPECT_TRUE(
          explored.CutConnected(left_bits, left_bits.Union(right_bits)));
    }
  };

  run_topology(/*is_star=*/false);
  run_topology(/*is_star=*/true);
}

TEST(CascadesTest, BranchAndBoundMatchesExhaustiveCostAndPrunesBranches) {
  const std::string db_name = "opt15_bnb_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  constexpr size_t kTables = 6;
  // Three large tail tables sharing low-NDV `id` behind a selective `v` join
  // force the tail subplan (t3 JOIN t4 JOIN t5) to feed a huge intermediate
  // into its second join, exceeding the best full-plan cost without relying on
  // redundant derived probe groups.
  const std::array<size_t, kTables> row_counts{10, 25, 50, 50000, 50000, 50000};
  std::vector<std::string> relations;
  std::vector<ConjunctInfo> conjuncts;
  TransactionContext setup = db->BeginContext();
  for (size_t i = 0; i < kTables; ++i) {
    const std::string name = "t" + std::to_string(i);
    relations.push_back(name);
    ASSERT_SUCCESS(
        db->CreateTable(setup, Schema(name, {Column("id", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)}))
            .GetStatus());
    if (i > 0) {
      const std::string prev = "t" + std::to_string(i - 1);
      const std::string col = (i == 3) ? "v" : "id";
      conjuncts.push_back(ConjunctInfo{
          .conjunct = BinaryExpressionExp(
              ColumnValueExp(ColumnName(prev, col)), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName(name, col))),
          .relations = {prev, name}});
    }
  }
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext ctx_tx = db->BeginContext();
  RuleContext rc;
  rc.operator_memory_budget_bytes = size_t{64} << 20;
  for (size_t i = 0; i < kTables; ++i) {
    const std::string& name = relations[i];
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx_tx.GetTable(name));
    auto st = std::make_shared<TableStatistics>(tbl->GetSchema());
    const size_t rows = row_counts[i];
    const size_t id_ndv = (i >= 3) ? 10U : rows;
    st->Assign(rows, {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0,
                                                id_ndv, {}, {}, {}, {}, 0.0),
                      ColumnStats::FromRawParts(ValueType::kInt64, rows, 0,
                                                rows, {}, {}, {}, {}, 0.0)});
    rc.tables.emplace(name, std::move(tbl));
    rc.statistics.emplace(name, std::move(st));
  }

  auto run_search = [&](bool enable_bnb, size_t* pruned_out,
                        size_t* steps_out) -> double {
    Memo memo;
    const GroupId root = memo.Build(relations, conjuncts);
    SearchEngine search(std::move(memo), RuleSet::Default());
    search.SetBranchAndBoundForTest(enable_bnb);
    const auto best = search.Optimize(
        root, PhysicalProperties{}, tinylamb::DefaultImplementationRules(), rc);
    EXPECT_TRUE(best.has_value());
    *pruned_out = search.PrunedBranchesForTest();
    *steps_out = search.OptimizeStepsForTest();
    return best ? best->cost : -1.0;
  };

  size_t bnb_pruned = 0;
  size_t bnb_steps = 0;
  size_t full_pruned = 0;
  size_t full_steps = 0;
  const double bnb_cost = run_search(true, &bnb_pruned, &bnb_steps);
  const double full_cost = run_search(false, &full_pruned, &full_steps);

  EXPECT_DOUBLE_EQ(bnb_cost, full_cost);
  EXPECT_GT(bnb_pruned, 0U);
  EXPECT_EQ(full_pruned, 0U);
  EXPECT_LE(bnb_steps, full_steps);
  ASSERT_SUCCESS(ctx_tx.Abort());
}

TEST(CascadesTest, PrefixHashDedupRejectsDuplicatesAndHonorsCap) {
  Memo memo(/*expression_cap=*/16);
  (void)memo.Build({"a", "b"});
  const GroupId a = memo.EnsureGroup({"a"});
  const GroupId b = memo.EnsureGroup({"b"});
  const GroupId g = memo.EnsureDerivedGroup({"a", "b"}, "dedup_bucket_test");

  size_t inserted = 0;
  for (int i = 0; i < 32; ++i) {
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kEquals,
        ConstantValueExp(Value(int64_t{i % 8})));
    if (memo.AddExpression(
            g, LogicalExpression{.operation = LogicalOperator::kJoin,
                                 .children = {a, b},
                                 .predicate = pred})) {
      ++inserted;
    }
  }

  EXPECT_EQ(inserted, 8U);
  EXPECT_EQ(memo.ExpressionCount(g), 8U);
  EXPECT_FALSE(memo.Degraded());
}

TEST(CascadesTest, InferJoinPredicatesRepropagatesAfterScanFilterVersionBump) {
  Memo memo;
  const Expression eq = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "id")));
  const Expression f1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{10})));
  const GroupId root = memo.Build(
      {"a", "b"}, {ConjunctInfo{.conjunct = eq, .relations = {"a", "b"}},
                   ConjunctInfo{.conjunct = f1, .relations = {"a"}}});
  memo.SetTableSchemas({{"a", Schema("a", {Column("id", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("id", ValueType::kInt64)})}});

  const auto norm1 =
      RunRbo(memo, root, {}, /*allow_strengthen_base_scans=*/true);
  EXPECT_TRUE(RboPassFired(norm1, "tree_equivalence_propagate"));

  const GroupId gb = memo.EnsureGroup({"b"});
  ASSERT_TRUE(memo.Get(gb).filter);
  EXPECT_NE(memo.Get(gb).filter->ToString().find("10"), std::string::npos);

  const GroupId ga = memo.EnsureGroup({"a"});
  const Expression f2 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kLessThan,
      ConstantValueExp(Value(int64_t{50})));
  ASSERT_TRUE(memo.MergeScanFilter(ga, f2));

  const auto norm2 =
      RunRbo(memo, norm1.root, {}, /*allow_strengthen_base_scans=*/true);
  EXPECT_TRUE(RboPassFired(norm2, "tree_equivalence_propagate"));

  ASSERT_TRUE(memo.Get(gb).filter);
  EXPECT_NE(memo.Get(gb).filter->ToString().find("50"), std::string::npos);
}

TEST(CascadesTest,
     TransitiveEquivalenceClosureAndDynamicBudgetAndPruningBound) {
  // 1. Transitive closure in DeriveLogicalProperties: a.k = b.k AND b.k = c.k
  //    implies AreEqual(a.k, c.k).
  {
    Memo memo;
    const Expression eq_ab = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "k")));
    const Expression eq_bc = BinaryExpressionExp(
        ColumnValueExp(ColumnName("b", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("c", "k")));
    const GroupId root =
        memo.Build({"a", "b", "c"}, {{eq_ab, {"a", "b"}}, {eq_bc, {"b", "c"}}});
    memo.DeriveLogicalProperties(root);
    EXPECT_TRUE(memo.Get(root).logical_properties.AreEqual("a.k", "c.k"));
  }

  // 2. Dynamic search budget scales with query complexity and reports
  //    truncation when explicit tight budget is exhausted.
  {
    auto make_stub = []() -> Plan {
      return std::make_shared<ValuesPlan>(Schema("stub", {}),
                                          std::vector<Row>{});
    };
    Memo small_memo;
    const GroupId small_root = small_memo.Build({"a"});
    SearchEngine small_search(small_memo, RuleSet::Default());
    auto dummy_impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                          const std::vector<BestPlan>&,
                          const PhysicalProperties&,
                          const RuleContext&) -> std::vector<PlanAlternative> {
      if (e.operation == LogicalOperator::kScan) {
        return {PlanAlternative{
            .plan = make_stub(), .local_cost = 1.0, .estimated_rows = 1.0}};
      }
      return {};
    };
    auto small_best = small_search.Optimize(small_root, PhysicalProperties{},
                                            dummy_impl, RuleContext{});
    ASSERT_TRUE(small_best.has_value());
    EXPECT_EQ(small_search.EffectiveStepBudget(), 4096U);
    EXPECT_TRUE(small_search.TruncationReason().empty());

    Memo join_memo;
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "k")));
    const GroupId join_root =
        join_memo.Build({"a", "b", "c"}, {{eq, {"a", "b"}}});
    SearchEngine join_search(join_memo, RuleSet::Default());
    join_search.SetStepBudget(1);
    (void)join_search.Optimize(join_root, PhysicalProperties{}, dummy_impl,
                               RuleContext{});
    EXPECT_TRUE(join_search.BudgetExhausted());
    EXPECT_EQ(join_search.TruncationReason(), "step_budget_exhausted");
  }

  // 3. Branch-and-bound does not prune a join whose right child has cost 90
  //    when an alternative overrides child cost to left(20) + lookup(10) = 30
  //    against an existing best of 100.
  {
    auto make_stub = []() -> Plan {
      return std::make_shared<ValuesPlan>(Schema("stub", {}),
                                          std::vector<Row>{});
    };
    Memo memo;
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("r", "k")));
    const GroupId root = memo.Build({"l", "r"}, {{eq, {"l", "r"}}});
    auto impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                    const std::vector<BestPlan>& kids,
                    const PhysicalProperties&,
                    const RuleContext&) -> std::vector<PlanAlternative> {
      if (e.operation == LogicalOperator::kScan) {
        const double cost = e.table == "l" ? 20.0 : 90.0;
        return {PlanAlternative{
            .plan = make_stub(), .local_cost = cost, .estimated_rows = 10.0}};
      }
      if (e.operation == LogicalOperator::kJoin && kids.size() == 2) {
        return {
            PlanAlternative{
                .plan = make_stub(), .local_cost = 0.0, .estimated_rows = 10.0},
            PlanAlternative{.plan = make_stub(),
                            .local_cost = 10.0,
                            .estimated_rows = 10.0,
                            .child_cost_override = kids[0].cost},
        };
      }
      return {};
    };
    const RuleSet empty_rules;
    SearchEngine exhaustive(memo, empty_rules);
    exhaustive.SetBranchAndBoundForTest(false);
    auto exact =
        exhaustive.Optimize(root, PhysicalProperties{}, impl, RuleContext{});
    ASSERT_TRUE(exact.has_value());

    SearchEngine bounded(memo, empty_rules);
    bounded.SetBranchAndBoundForTest(true);
    auto bb = bounded.Optimize(root, PhysicalProperties{}, impl, RuleContext{});
    ASSERT_TRUE(bb.has_value());
    EXPECT_DOUBLE_EQ(bb->cost, exact->cost);
    EXPECT_DOUBLE_EQ(bb->cost, 30.0);
  }
}

TEST(CascadesTest, UniqueNotNullAndRequiredOrderingEnforcerAndLimitOverrideBB) {
  // 1. Nullable UNIQUE must not become a candidate key, while NOT NULL UNIQUE
  //    must be collected in DeriveLogicalProperties.
  {
    Memo memo;
    Column nullable_u("u_null", ValueType::kInt64,
                      Constraint(Constraint::kUnique));
    Column notnull_u("u_nn", ValueType::kInt64,
                     Constraint(Constraint::kUnique));
    notnull_u.SetNotNull(true);
    Schema sc("u_tbl", {nullable_u, notnull_u});
    memo.SetTableSchemas({{"u_tbl", sc}});
    const GroupId g = memo.Build({"u_tbl"}, {});
    memo.DeriveLogicalProperties(g);
    const auto& lp = memo.Get(g).logical_properties;
    EXPECT_FALSE(lp.IsUniqueOn({"u_tbl.u_null"}));
    EXPECT_TRUE(lp.IsUniqueOn({"u_tbl.u_nn"}));
  }

  // 2. ordering_required=true materializes a SortPlan enforcer on unordered
  //    candidates and compares against naturally ordered candidates.
  {
    Schema sc("t", {Column("k", ValueType::kInt64)});
    Plan unordered = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId root = memo.Build({"t"}, {});
    auto impl = [&](GroupId, const Memo&, const LogicalExpression&,
                    const std::vector<BestPlan>&, const PhysicalProperties&,
                    const RuleContext&) -> std::vector<PlanAlternative> {
      return {PlanAlternative{
          .plan = unordered, .local_cost = 10.0, .estimated_rows = 100.0}};
    };
    PhysicalProperties req;
    req.ordering = {ColumnName("t", "k")};
    req.sort_ascending = {true};
    req.ordering_required = true;
    const RuleSet empty_rules;
    SearchEngine engine(memo, empty_rules);
    auto best = engine.Optimize(root, req, impl, RuleContext{});
    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan->NodeKind(), PlanKind::kSort);
    EXPECT_GT(best->cost, 10.0);
    EXPECT_GT(engine.QueryComplexityScoreForTest(), 0U);
  }

  // 3. Composite NOT NULL UNIQUE key registered via SetTableUniqueKeys.
  {
    Memo memo;
    Column c1("a", ValueType::kInt64);
    Column c2("b", ValueType::kInt64);
    c1.SetNotNull(true);
    c2.SetNotNull(true);
    memo.SetTableSchemas({{"cu", Schema("cu", {c1, c2})}});
    memo.SetTableUniqueKeys({{"cu", {{"a", "b"}}}});
    const GroupId g = memo.Build({"cu"}, {});
    memo.DeriveLogicalProperties(g);
    const auto& lp = memo.Get(g).logical_properties;
    EXPECT_FALSE(lp.IsUniqueOn({"cu.a"}));
    EXPECT_TRUE(lp.IsUniqueOn({"cu.a", "cu.b"}));
  }

  // 4. Limit(Sort -> TopN) child_cost_override under Branch-and-Bound must
  //    match exhaustive optimal cost even when Sort alone exceeds best_score.
  {
    Schema sc("t", {Column("k", ValueType::kInt64)});
    Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    Memo memo;
    const GroupId g_scan = memo.Build({"t"}, {});
    const GroupId g_sort = memo.EnsureDerivedGroup({"t"}, "sort_bb");
    memo.AddExpression(g_sort,
                       LogicalExpression{
                           .operation = LogicalOperator::kSort,
                           .children = {g_scan},
                           .target_list = {NamedExpression(
                               "k", ColumnValueExp(ColumnName("t", "k")))},
                           .sort_ascending = {true},
                       });
    const GroupId g_lim = memo.EnsureDerivedGroup({"t"}, "lim_bb");
    // Alternative 0: cheap dummy limit with cost 50.
    memo.AddExpression(g_lim, LogicalExpression{
                                  .operation = LogicalOperator::kScan,
                                  .table = "t",
                              });
    // Alternative 1: Limit(Sort(Scan)) where Scan=10, Sort=80 (total 90 > 50),
    // but TopN override drops Sort cost and pays Scan(10) + TopN(15) = 25.
    memo.AddExpression(g_lim, LogicalExpression{
                                  .operation = LogicalOperator::kLimit,
                                  .children = {g_sort},
                                  .limit_count = 5,
                              });
    auto impl = [&](GroupId g, const Memo&, const LogicalExpression& e,
                    const std::vector<BestPlan>& kids,
                    const PhysicalProperties&,
                    const RuleContext&) -> std::vector<PlanAlternative> {
      if (g == g_lim && e.operation == LogicalOperator::kScan) {
        return {PlanAlternative{
            .plan = leaf, .local_cost = 50.0, .estimated_rows = 5.0}};
      }
      if (e.operation == LogicalOperator::kScan) {
        return {PlanAlternative{
            .plan = leaf, .local_cost = 10.0, .estimated_rows = 100.0}};
      }
      if (e.operation == LogicalOperator::kSort) {
        return {PlanAlternative{
            .plan = leaf, .local_cost = 80.0, .estimated_rows = 100.0}};
      }
      if (e.operation == LogicalOperator::kLimit) {
        return {PlanAlternative{.plan = leaf,
                                .local_cost = 15.0,
                                .estimated_rows = 5.0,
                                .child_cost_override = kids[0].children_cost}};
      }
      return {};
    };
    const RuleSet empty_rules;
    SearchEngine exhaust(memo, empty_rules);
    exhaust.SetBranchAndBoundForTest(false);
    auto best_ex = exhaust.Optimize(g_lim, PhysicalProperties{}, impl, {});
    SearchEngine bb(memo, empty_rules);
    bb.SetBranchAndBoundForTest(true);
    auto best_bb = bb.Optimize(g_lim, PhysicalProperties{}, impl, {});
    ASSERT_TRUE(best_ex.has_value());
    ASSERT_TRUE(best_bb.has_value());
    EXPECT_DOUBLE_EQ(best_ex->cost, 25.0);
    EXPECT_DOUBLE_EQ(best_bb->cost, 25.0);
  }

  // 5. Pattern::MatchAll enumerates multiple grandchild bindings instead of
  //    stopping at the first matching child expression.
  {
    Memo memo;
    (void)memo.Build({"a", "b", "c"}, {});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId gc = memo.EnsureGroup({"c"});
    const GroupId gab = memo.EnsureGroup({"a", "b"});
    memo.AddExpression(gab, memo.NewJoin(ga, gb));
    memo.AddExpression(gab, memo.NewJoin(gb, ga));
    const GroupId gabc = memo.EnsureGroup({"a", "b", "c"});
    memo.AddExpression(gabc, memo.NewJoin(gab, gc));

    const Pattern pat =
        dsl::Join(dsl::Join(dsl::Any("x"), dsl::Any("y")), dsl::Any("z"));
    const auto all =
        pat.MatchAll(memo, gabc, memo.Get(gabc).expressions.back());
    ASSERT_EQ(all.size(), 2U);
    EXPECT_NE(all[0].at("x"), all[1].at("x"));
  }
}

TEST(CascadesTest, ApplyDecorrelateToJoinTransformsUncorrelatedApplyOnly) {
  Memo memo;
  const GroupId a = memo.Build({"a", "b"}, {});
  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});
  (void)a;

  // Uncorrelated kApply(a, b) with predicate a.k = b.k -> kJoin.
  const Expression pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "k")));
  const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "test_apply");
  memo.AddExpression(root, LogicalExpression{
                               .operation = LogicalOperator::kApply,
                               .children = {ga, gb},
                               .predicate = pred,
                           });
  const auto norm = RunRbo(memo, root);
  EXPECT_TRUE(RboPassFired(norm, "apply_decorrelate"));
  const auto& exprs = memo.Get(norm.root).expressions;
  EXPECT_TRUE(std::ranges::any_of(exprs, [](const LogicalExpression& e) {
    return e.operation == LogicalOperator::kJoin;
  }));

  // Correlated kApply where inner scan filter references outer 'a' is now
  // unnested via Neumann D-Join pushdown (replacing kApply with a domain join),
  // whereas a volatile correlated inner still fails closed and stays kApply.
  Memo corr_memo;
  (void)corr_memo.Build({"a", "b"}, {});
  corr_memo.SetTableSchemas(
      {{"a", Schema("a", {Column("k", ValueType::kInt64)})},
       {"b", Schema("b", {Column("k", ValueType::kInt64),
                          Column("v", ValueType::kInt64)})}});
  const GroupId cga = corr_memo.EnsureGroup({"a"});
  const GroupId cgb = corr_memo.EnsureDerivedGroup({"b"}, "corr_inner");
  corr_memo.Get(cgb).filter = pred;
  corr_memo.AddExpression(cgb, LogicalExpression{
                                   .operation = LogicalOperator::kScan,
                                   .table = "b",
                               });
  const GroupId croot =
      corr_memo.EnsureDerivedGroup({"a", "b"}, "test_corr_apply");
  corr_memo.AddExpression(croot, LogicalExpression{
                                     .operation = LogicalOperator::kApply,
                                     .children = {cga, cgb},
                                 });
  const auto cnorm = RunRbo(corr_memo, croot);
  EXPECT_TRUE(RboPassFired(cnorm, "apply_decorrelate"));
  const auto& cexprs = corr_memo.Get(cnorm.root).expressions;
  EXPECT_FALSE(std::ranges::any_of(cexprs, [](const LogicalExpression& e) {
    return e.operation == LogicalOperator::kApply;
  }));

  // Volatile correlated inner (RAND()) fails closed and remains kApply.
  Memo vol_memo;
  (void)vol_memo.Build({"a", "b"}, {});
  vol_memo.SetTableSchemas(
      {{"a", Schema("a", {Column("k", ValueType::kInt64)})},
       {"b", Schema("b", {Column("k", ValueType::kInt64),
                          Column("v", ValueType::kInt64)})}});
  const GroupId vga = vol_memo.EnsureGroup({"a"});
  const GroupId vgb = vol_memo.EnsureDerivedGroup({"b"}, "vol_inner");
  vol_memo.Get(vgb).filter =
      BinaryExpressionExp(pred, BinaryOperation::kAnd,
                          BinaryExpressionExp(FunctionCallExp("RAND", {}),
                                              BinaryOperation::kLessThan,
                                              ConstantValueExp(Value(0.5))));
  vol_memo.AddExpression(vgb, LogicalExpression{
                                  .operation = LogicalOperator::kScan,
                                  .table = "b",
                              });
  const GroupId vroot =
      vol_memo.EnsureDerivedGroup({"a", "b"}, "test_vol_apply");
  vol_memo.AddExpression(vroot, LogicalExpression{
                                    .operation = LogicalOperator::kApply,
                                    .children = {vga, vgb},
                                });
  const auto vnorm = RunRbo(vol_memo, vroot);
  EXPECT_FALSE(RboPassFired(vnorm, "apply_decorrelate"));
  const auto& vexprs = vol_memo.Get(vnorm.root).expressions;
  EXPECT_FALSE(std::ranges::any_of(vexprs, [](const LogicalExpression& e) {
    return e.operation == LogicalOperator::kJoin ||
           e.operation == LogicalOperator::kCrossJoin;
  }));

  // Phase 10.2: correlated Selection beneath kApply is pulled up by
  // apply_pushdown_selection and then decorrelated into kSemiJoin.
  {
    Memo m2;
    (void)m2.Build({"a", "b"}, {});
    m2.SetTableSchemas({{"a", Schema("a", {Column("k", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("k", ValueType::kInt64),
                                           Column("v", ValueType::kInt64)})}});
    const GroupId g_a = m2.EnsureGroup({"a"});
    const GroupId g_b = m2.EnsureGroup({"b"});
    const Expression local_pred = BinaryExpressionExp(
        ColumnValueExp(ColumnName("b", "v")), BinaryOperation::kGreaterThan,
        ConstantValueExp(Value(int64_t{10})));
    const Expression both_pred =
        BinaryExpressionExp(pred, BinaryOperation::kAnd, local_pred);
    const GroupId g_sel = m2.EnsureDerivedGroup({"b"}, "corr_sel_inner");
    m2.AddExpression(g_sel, LogicalExpression{
                                .operation = LogicalOperator::kSelection,
                                .children = {g_b},
                                .predicate = both_pred,
                            });
    const GroupId g_app = m2.EnsureDerivedGroup({"a", "b"}, "corr_semi_apply");
    LogicalExpression app_le;
    app_le.operation = LogicalOperator::kApply;
    app_le.join_type = static_cast<uint8_t>(JoinKind::kSemi);
    app_le.children = {g_a, g_sel};
    app_le.correlated_columns = {ColumnName("a", "k")};
    m2.AddExpression(g_app, app_le);

    LogicalExpression app_no_corr = app_le;
    app_no_corr.correlated_columns.clear();
    EXPECT_NE(app_le.Fingerprint(), app_no_corr.Fingerprint());

    const auto norm2 = RunRbo(m2, g_app);
    EXPECT_TRUE(RboPassFired(norm2, "apply_decorrelate"));
    const auto& out_exprs = m2.Get(norm2.root).expressions;
    // Wave D Neumann-Kemper decorrelation pulls `a.k = b.k` into the SemiJoin
    // predicate while leaving local `b.v > 10` below it.
    const auto semi_it =
        std::ranges::find_if(out_exprs, [](const LogicalExpression& e) {
          return e.operation == LogicalOperator::kSemiJoin;
        });
    ASSERT_NE(semi_it, out_exprs.end());
    ASSERT_TRUE(semi_it->predicate.has_value());
    EXPECT_NE((*semi_it->predicate)->ToString().find("a.k"), std::string::npos);
    EXPECT_NE((*semi_it->predicate)->ToString().find("b.k"), std::string::npos);
    EXPECT_TRUE(semi_it->correlated_columns.empty());
  }
}

TEST(CascadesTest, FixedStepBudgetBoundaryAndRuleOrderReversalAndF2Oracle) {
  // 1. Fixed step budget boundary: just-before vs just-after cutoff both
  //    produce legal plans with valid costs.
  {
    Schema sa("a", {Column("k", ValueType::kInt64)});
    Schema sb("b", {Column("k", ValueType::kInt64)});
    Plan pa = std::make_shared<ValuesPlan>(sa, std::vector<Row>{});
    Plan pb = std::make_shared<ValuesPlan>(sb, std::vector<Row>{});
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "k")));
    auto run_with_budget = [&](size_t budget) {
      Memo memo;
      memo.SetTableSchemas({{"a", sa}, {"b", sb}});
      const GroupId root =
          memo.Build({"a", "b"}, {ConjunctInfo{eq, {"a", "b"}}});
      SearchEngine eng(memo, RuleSet::Default());
      eng.SetStepBudget(budget);
      auto impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                      const std::vector<BestPlan>& kids,
                      const PhysicalProperties&,
                      const RuleContext&) -> std::vector<PlanAlternative> {
        if (e.operation == LogicalOperator::kScan) {
          return {PlanAlternative{.plan = e.table == "a" ? pa : pb,
                                  .local_cost = 5.0,
                                  .estimated_rows = 10.0}};
        }
        if (e.operation == LogicalOperator::kJoin && kids.size() == 2) {
          return {PlanAlternative{.plan = kids[0].plan,
                                  .local_cost = 10.0,
                                  .estimated_rows = 10.0}};
        }
        return {};
      };
      return eng.Optimize(root, PhysicalProperties{}, impl, RuleContext{});
    };
    const auto tight = run_with_budget(1);
    const auto full = run_with_budget(1024);
    ASSERT_TRUE(tight.has_value());
    ASSERT_TRUE(full.has_value());
    EXPECT_DOUBLE_EQ(tight->cost, full->cost);
  }

  // 2. Rule-order reversal: reversing Default() rules must not mix a tagged
  //    outer-join child group into base inner-join enumeration.
  {
    Memo m1, m2;
    (void)m1.Build({"a", "b", "c"}, {});
    (void)m2.Build({"a", "b", "c"}, {});
    const GroupId o1 = m1.EnsureDerivedGroup({"a", "b"}, "outer_branch");
    m1.AddExpression(
        o1, LogicalExpression{
                .operation = LogicalOperator::kOuterJoin,
                .children = {m1.EnsureGroup({"a"}), m1.EnsureGroup({"b"})},
                .join_type = 0,
            });
    const GroupId r1 = m1.EnsureDerivedGroup({"a", "b", "c"}, "top_branch");
    m1.AddExpression(r1, LogicalExpression{
                             .operation = LogicalOperator::kJoin,
                             .children = {o1, m1.EnsureGroup({"c"})},
                         });
    const GroupId o2 = m2.EnsureDerivedGroup({"a", "b"}, "outer_branch");
    m2.AddExpression(
        o2, LogicalExpression{
                .operation = LogicalOperator::kOuterJoin,
                .children = {m2.EnsureGroup({"a"}), m2.EnsureGroup({"b"})},
                .join_type = 0,
            });
    const GroupId r2 = m2.EnsureDerivedGroup({"a", "b", "c"}, "top_branch");
    m2.AddExpression(r2, LogicalExpression{
                             .operation = LogicalOperator::kJoin,
                             .children = {o2, m2.EnsureGroup({"c"})},
                         });
    RuleSet rev;
    const auto& def_rules = RuleSet::Default().Rules();
    for (auto it = def_rules.rbegin(); it != def_rules.rend(); ++it) {
      rev.Add(*it);
    }
    SearchEngine e1(m1, RuleSet::Default());
    e1.ExploreForTest(r1);
    SearchEngine e2(m2, rev);
    e2.ExploreForTest(r2);
    EXPECT_FALSE(e1.GetMemo().JoinEnumerationClaimed(r1));
    EXPECT_FALSE(e2.GetMemo().JoinEnumerationClaimed(r2));
  }

  // 3. F2 all-permutations oracle for a pure 3-way ternary hyperedge.
  {
    const Expression ternary = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("a", "k")),
                            BinaryOperation::kAdd,
                            ColumnValueExp(ColumnName("b", "k"))),
        BinaryOperation::kEquals, ColumnValueExp(ColumnName("c", "k")));
    Memo memo;
    const GroupId root =
        memo.Build({"a", "b", "c"}, {ConjunctInfo{ternary, {"a", "b", "c"}}});
    SearchEngine eng(memo, RuleSet::Default());
    eng.ExploreForTest(root);
    EXPECT_FALSE(eng.GetMemo().HasBinarySpanningGraph());
    // All 3 bipartitions {a}|{b,c}, {b}|{a,c}, {c}|{a,b} must be present.
    std::unordered_set<GroupId> left_children;
    for (const LogicalExpression& e : eng.GetMemo().Get(root).expressions) {
      if ((e.operation == LogicalOperator::kJoin ||
           e.operation == LogicalOperator::kCrossJoin) &&
          e.children.size() == 2) {
        left_children.insert(e.children[0]);
      }
    }
    EXPECT_GE(left_children.size(), 3U);
  }
}

TEST(CascadesTest, PushEquivalenceClassPreservesDisjointClasses) {
  Memo memo;
  ASSERT_TRUE(memo.TryBuild({"a", "b", "c", "d"}).HasValue());
  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});
  const GroupId gc = memo.EnsureGroup({"c"});
  const GroupId gd = memo.EnsureGroup({"d"});
  const GroupId jab = memo.EnsureDerivedGroup({"a", "b"}, "jab");
  memo.AddExpression(
      jab, LogicalExpression{.operation = LogicalOperator::kJoin,
                             .children = {ga, gb},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("a", "k")),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("b", "k")))});
  const GroupId jcd = memo.EnsureDerivedGroup({"c", "d"}, "jcd");
  memo.AddExpression(
      jcd, LogicalExpression{.operation = LogicalOperator::kJoin,
                             .children = {gc, gd},
                             .predicate = BinaryExpressionExp(
                                 ColumnValueExp(ColumnName("c", "k")),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("d", "k")))});
  const GroupId root = memo.EnsureDerivedGroup({"a", "b", "c", "d"}, "jall");
  memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {jab, jcd},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("a", "v")),
                                  BinaryOperation::kGreaterThan,
                                  ColumnValueExp(ColumnName("c", "v")))});

  memo.DeriveLogicalProperties(jab);
  memo.DeriveLogicalProperties(jcd);
  memo.DeriveLogicalProperties(root);

  const auto& props = memo.Get(root).logical_properties;
  EXPECT_TRUE(props.AreEqual("a.k", "b.k"));
  EXPECT_TRUE(props.AreEqual("c.k", "d.k"));
}

TEST(CascadesTest, EagerAggOverJoinRefusesRightAndFullOuterJoin) {
  auto run_outer = [](uint8_t join_type) {
    Schema fact_sc("fact",
                   {Column(ColumnName("fact", "k"), ValueType::kInt64),
                    Column(ColumnName("fact", "g"), ValueType::kInt64),
                    Column(ColumnName("fact", "v"), ValueType::kInt64)});
    Schema dim_sc("dim", {Column(ColumnName("dim", "k"), ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey))});
    Memo memo;
    (void)memo.TryBuild({"fact", "dim"});
    memo.SetTableSchemas({{"fact", fact_sc}, {"dim", dim_sc}});
    const GroupId gf = memo.EnsureGroup({"fact"});
    const GroupId gd = memo.EnsureGroup({"dim"});
    memo.DeriveLogicalProperties(gf);
    memo.DeriveLogicalProperties(gd);
    const GroupId gj = memo.EnsureDerivedGroup({"fact", "dim"}, "oj");
    memo.AddExpression(
        gj, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                              .children = {gf, gd},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("fact", "k")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("dim", "k"))),
                              .join_type = join_type});
    const GroupId root = memo.EnsureDerivedGroup({"fact", "dim"}, "agg");
    memo.AddExpression(
        root, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {gj},
                  .target_list = {
                      {"g", ColumnValueExp(ColumnName("fact", "g"))},
                      {"c", AggregateExpressionExp(
                                AggregationType::kCount,
                                ColumnValueExp(ColumnName("fact", "v")))}},
                  .grouping_sets = {ColumnValueExp(ColumnName("fact", "g"))}});
    SearchEngine eng(std::move(memo), RuleSet::Default());
    eng.ExploreForTest(root);
    bool found_eager = false;
    for (const LogicalExpression& e : eng.GetMemo().Get(root).expressions) {
      if (e.operation == LogicalOperator::kAggregation &&
          e.children.size() == 1) {
        const std::string& ctag = eng.GetMemo().Get(e.children[0]).tag;
        if (ctag.starts_with("eager_agg_join:") ||
            ctag.starts_with("eager_agg_left_join:")) {
          found_eager = true;
        }
      }
    }
    return found_eager;
  };
  EXPECT_TRUE(run_outer(0));   // LEFT OUTER with unique right key: allowed
  EXPECT_FALSE(run_outer(1));  // RIGHT OUTER: must be refused
  EXPECT_FALSE(run_outer(2));  // FULL OUTER: must be refused
}

TEST(CascadesTest, SelfJoinOccurrenceQualifiedLogicalProperties) {
  Column pk_col(ColumnName("t", "id"), ValueType::kInt64,
                Constraint(Constraint::kPrimaryKey));
  Column uniq_nullable(ColumnName("t", "u"), ValueType::kInt64,
                       Constraint(Constraint::kUnique));
  Schema phys_schema("t", {pk_col, uniq_nullable});

  Memo memo;
  ASSERT_TRUE(memo.TryBuild({"a", "b"}).HasValue());
  memo.SetTableSchemas({{"a", phys_schema}, {"b", phys_schema}});
  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});

  memo.DeriveLogicalProperties(ga);
  memo.DeriveLogicalProperties(gb);

  const auto& pa = memo.Get(ga).logical_properties;
  const auto& pb = memo.Get(gb).logical_properties;
  EXPECT_TRUE(pa.IsNotNull("a.id"));
  EXPECT_FALSE(pa.IsNotNull("t.id"));
  EXPECT_TRUE(pb.IsNotNull("b.id"));
  EXPECT_FALSE(pb.IsNotNull("t.id"));
  EXPECT_TRUE(pa.IsUniqueOn({"a.id"}));
  EXPECT_FALSE(pa.IsUniqueOn({"a.u"}));
  EXPECT_TRUE(pb.IsUniqueOn({"b.id"}));
  EXPECT_FALSE(pb.IsUniqueOn({"b.u"}));
}

TEST(CascadesTest, CardinalityOracleOverridesEstimatedRows) {
  const std::string db_name = "oracle_ce_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  TransactionContext setup = db->BeginContext();
  const Schema sc("t", {Column(ColumnName("t", "id"), ValueType::kInt64)});
  ASSERT_SUCCESS(db->CreateTable(setup, sc).GetStatus());
  ASSERT_SUCCESS(setup.PreCommit());

  TransactionContext ctx_tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx_tx.GetTable("t"));
  auto st = std::make_shared<TableStatistics>(sc);
  st->Assign(1000, {ColumnStats(ValueType::kInt64)});

  Memo memo;
  const auto root_or = memo.TryBuild({"t"});
  ASSERT_TRUE(root_or.HasValue());
  const GroupId root = root_or.Value();

  RuleContext rc;
  rc.tables = {{"t", tbl}};
  rc.statistics = {{"t", st}};
  rc.cardinality_oracle =
      [](const std::vector<std::string>& rels) -> std::optional<double> {
    if (rels.size() == 1 && rels[0] == "t") {
      return 42.0;
    }
    return std::nullopt;
  };
  RuleSet empty_rules;
  SearchEngine search(std::move(memo), empty_rules);
  const auto best = search.Optimize(root, PhysicalProperties{},
                                    tinylamb::DefaultImplementationRules(), rc);

  ASSERT_TRUE(best.has_value());
  EXPECT_DOUBLE_EQ(best->estimated_rows, 42.0);
}

TEST(CascadesTest, RelBitSetSupportsOver64RelationsAndSetOperations) {
  plan_ir::RelBitSet a;
  a.Set(0);
  a.Set(63);
  EXPECT_EQ(a.PopCount(), 2U);
  EXPECT_TRUE(a.Test(0));
  EXPECT_TRUE(a.Test(63));
  EXPECT_FALSE(a.Test(64));

  plan_ir::RelBitSet b;
  b.Set(64);
  b.Set(129);
  EXPECT_TRUE(a.Disjoint(b));

  const plan_ir::RelBitSet u = a.Union(b);
  EXPECT_EQ(u.PopCount(), 4U);
  EXPECT_TRUE(a.IsSubsetOf(u));
  EXPECT_TRUE(b.IsSubsetOf(u));
  EXPECT_EQ(u.Intersect(b), b);
  EXPECT_EQ(u.Intersect(a), a);
  EXPECT_NE(u.Hash(), a.Hash());
}

TEST(CascadesTest, OrderingFsmProvesConstantsEquivalenceAndFunctionalDeps) {
  constexpr plan_ir::ColumnId kTc{1};
  constexpr plan_ir::ColumnId kAId{2};
  constexpr plan_ir::ColumnId kBId{3};
  constexpr plan_ir::ColumnId kAName{4};
  ColumnOrderingEquivalenceSet fsm;
  fsm.AddConstant(kTc);
  fsm.AddEquivalence(kAId, kBId);
  fsm.AddFunctionalDep({.determinant = {kAId}, .dependent = {kAName}});

  const std::vector<ColumnOrderKeySpec> prov = {
      {.column = kBId, .ascending = true, .nulls_first = true}};
  const std::vector<ColumnOrderKeySpec> req = {
      {.column = kTc, .ascending = false},
      {.column = kAId, .ascending = true, .nulls_first = true},
      {.column = kAName, .ascending = false}};
  EXPECT_TRUE(fsm.Satisfies(prov, req));

  const std::vector<ColumnOrderKeySpec> bad_dir = {
      {.column = kAId, .ascending = false}};
  EXPECT_FALSE(fsm.Satisfies(prov, bad_dir));

  const std::vector<ColumnOrderKeySpec> bad_coll = {
      {.column = kAId,
       .ascending = true,
       .collation = Collation::kCaseInsensitive}};
  EXPECT_FALSE(fsm.Satisfies(prov, bad_coll));
}

TEST(CascadesTest, NormalizationPassManagerConvergesAndVerifies) {
  normalize::PassManager<int> pm;
  pm.AddPass("halve", [](int& x) -> StatusOr<size_t> {
    if (x > 1) {
      x /= 2;
      return size_t{1};
    }
    return size_t{0};
  });
  pm.SetVerifier([](const int& x) -> Status {
    return x > 0 ? Status::kSuccess : Status::kCorrupt;
  });

  int v = 16;
  const auto st = pm.Run(v, 10);
  ASSERT_TRUE(st.HasValue());
  EXPECT_EQ(v, 1);
  ASSERT_EQ(st.Value().size(), 1U);
  EXPECT_EQ(st.Value()[0].rewrites, 4U);
}

namespace {

plan_ir::RelBitSet Mask64ToRelBitSet(uint64_t mask) {
  plan_ir::RelBitSet bs;
  while (mask != 0) {
    const size_t b = static_cast<size_t>(std::countr_zero(mask));
    mask &= (mask - 1U);
    bs.Set(b);
  }
  return bs;
}

}  // namespace

TEST(CascadesTest, DpHypFindsOptimalJoinOrderAndRespectsConflictRules) {
  using join_order::detail::RelBitSetToMask64;
  // 4-table chain: R0(100000) -- R1(1000) -- R2(10) -- R3(10000)
  // Optimal order must join small R2(10) with R1(1000) before huge R0/R3.
  join_order::RelHyperGraph g;
  g.num_relations = 4;
  g.base_rows = {100000.0, 1000.0, 10.0, 10000.0};
  g.edges = {
      {.left = Mask64ToRelBitSet(1ULL << 0),
       .right = Mask64ToRelBitSet(1ULL << 1),
       .selectivity = 0.001},
      {.left = Mask64ToRelBitSet(1ULL << 1),
       .right = Mask64ToRelBitSet(1ULL << 2),
       .selectivity = 0.01},
      {.left = Mask64ToRelBitSet(1ULL << 2),
       .right = Mask64ToRelBitSet(1ULL << 3),
       .selectivity = 0.001},
  };
  join_order::RelDpHypSolver solver(g);
  const auto res = solver.Solve();
  ASSERT_NE(res.root, nullptr);
  EXPECT_EQ(RelBitSetToMask64(res.root->rels), (1ULL << 4) - 1);
  EXPECT_FALSE(res.truncated);
  EXPECT_GT(res.pairs_evaluated, 0U);

  // CD-C conflict rule: R0 LEFT JOIN (R1 INNER JOIN R2) — edge (R0, R1)
  // requires R2 to already be joined with R1 before R0 joins.
  join_order::RelHyperGraph outer_g;
  outer_g.num_relations = 3;
  outer_g.base_rows = {100.0, 100.0, 100.0};
  outer_g.edges = {
      {.left = Mask64ToRelBitSet(1ULL << 1),
       .right = Mask64ToRelBitSet(1ULL << 2),
       .selectivity = 0.1},
      {.left = Mask64ToRelBitSet(1ULL << 0),
       .right = Mask64ToRelBitSet(1ULL << 1),
       .kind = JoinKind::kLeftOuter,
       .rules = {{.trigger = Mask64ToRelBitSet(1ULL << 1),
                  .required = Mask64ToRelBitSet((1ULL << 1) | (1ULL << 2))}},
       .selectivity = 0.1},
  };
  join_order::RelDpHypSolver outer_solver(outer_g);
  const auto outer_res = outer_solver.Solve();
  ASSERT_NE(outer_res.root, nullptr);
  EXPECT_EQ(RelBitSetToMask64(outer_res.root->rels), 0b111ULL);
  EXPECT_EQ(outer_res.root->kind, JoinKind::kLeftOuter);
  ASSERT_NE(outer_res.root->right, nullptr);
  EXPECT_EQ(RelBitSetToMask64(outer_res.root->right->rels), 0b110ULL);

  // 18-table chain solved via RelDpHypSolver fallback when pair budget is tiny.
  join_order::RelHyperGraph big;
  big.num_relations = 18;
  big.base_rows.assign(18, 100.0);
  for (size_t i = 0; i + 1 < 18; ++i) {
    big.edges.push_back({.left = Mask64ToRelBitSet(1ULL << i),
                         .right = Mask64ToRelBitSet(1ULL << (i + 1)),
                         .selectivity = 0.1});
  }
  join_order::DpHypOptions tight;
  tight.max_pairs = 4;
  tight.max_visits = join_order::RelDpHypSolver::DefaultMaxVisits(4);
  join_order::RelDpHypSolver big_solver(big, tight);
  const auto big_res = big_solver.Solve();
  ASSERT_NE(big_res.root, nullptr);
  EXPECT_EQ(RelBitSetToMask64(big_res.root->rels), (1ULL << 18) - 1);
  EXPECT_TRUE(big_res.truncated);

  // Phase 5A: 100-table synthetic join graph solved by LinDP without 63-table
  // bitmask cap.
  join_order::LargeJoinGraph huge;
  huge.num_relations = 100;
  huge.base_rows.assign(100, 100.0);
  for (size_t i = 0; i + 1 < 100; ++i) {
    huge.edges.push_back({.left = i, .right = i + 1, .selectivity = 0.05});
  }
  const auto huge_root = join_order::SolveLargeJoinGraph(huge);
  ASSERT_NE(huge_root, nullptr);
  size_t leaf_count = 0;
  std::function<void(const std::shared_ptr<join_order::LinDpNode>&)> count_fn =
      [&](const std::shared_ptr<join_order::LinDpNode>& n) {
        if (!n) return;
        if (n->rel_idx >= 0) {
          ++leaf_count;
          return;
        }
        count_fn(n->left);
        count_fn(n->right);
      };
  count_fn(huge_root);
  EXPECT_EQ(leaf_count, 100U);
  EXPECT_TRUE(std::isfinite(huge_root->cost));
}

TEST(CascadesTest, ExtendedStatsAndMultiWayLpBoundAndFactorJoin) {
  // Exact FD (degree=1.0) eliminates double-counting; independent (degree=0.0)
  // multiplies selectivities.
  EXPECT_DOUBLE_EQ(stats::ExtendedStats::CombineWithDependency(0.1, 0.2, 1.0),
                   0.1);
  EXPECT_DOUBLE_EQ(stats::ExtendedStats::CombineWithDependency(0.1, 0.2, 0.0),
                   0.02);

  // Exact LpBound: binary join bounded by Cauchy-Schwarz L2*L2 when tighter
  // than L1*Linf; unexact norms must return nullopt.
  const std::vector<stats::JoinKeyNorms> exact_2 = {
      {.l1 = 100.0, .l2 = 20.0, .linf = 10.0, .exact_upper = true},
      {.l1 = 100.0, .l2 = 20.0, .linf = 10.0, .exact_upper = true},
  };
  const auto bound2 = stats::ComputeExactLpUpperBound(exact_2);
  ASSERT_TRUE(bound2.has_value());
  EXPECT_DOUBLE_EQ(*bound2, 400.0);

  const std::vector<stats::JoinKeyNorms> sampled_2 = {
      {.l1 = 100.0, .l2 = 20.0, .linf = 10.0, .exact_upper = false},
      {.l1 = 100.0, .l2 = 20.0, .linf = 10.0, .exact_upper = true},
  };
  EXPECT_FALSE(stats::ComputeExactLpUpperBound(sampled_2).has_value());

  // Generalized Holder DP over p in {1, 2, 4, inf}:
  // K=3 with (2, 4, 4): 1/2 + 1/4 + 1/4 = 1.
  const std::vector<stats::JoinKeyNorms> h3 = {
      {.l1 = 1000.0, .l2 = 10.0, .linf = 10.0, .exact_upper = true, .l4 = 5.0},
      {.l1 = 1000.0, .l2 = 50.0, .linf = 50.0, .exact_upper = true, .l4 = 4.0},
      {.l1 = 1000.0, .l2 = 50.0, .linf = 50.0, .exact_upper = true, .l4 = 4.0},
  };
  const auto b3 = stats::ComputeExactLpUpperBound(h3);
  ASSERT_TRUE(b3.has_value());
  EXPECT_GE(*b3, 160.0);
  EXPECT_LE(*b3, 160.001);

  // K=4 with (4, 4, 4, 4): 4 * (1/4) = 1.
  const std::vector<stats::JoinKeyNorms> h4(4, {.l1 = 1000.0,
                                                .l2 = 100.0,
                                                .linf = 100.0,
                                                .exact_upper = true,
                                                .l4 = 3.0});
  const auto b4 = stats::ComputeExactLpUpperBound(h4);
  ASSERT_TRUE(b4.has_value());
  EXPECT_GE(*b4, 81.0);
  EXPECT_LE(*b4, 81.001);

  // linf_exact_upper alone (without full exact_upper) yields sound L1 * Linf.
  const std::vector<stats::JoinKeyNorms> linf_only = {
      {.l1 = 50.0,
       .l2 = 0.0,
       .linf = 2.0,
       .exact_upper = false,
       .l4 = 0.0,
       .linf_exact_upper = true},
      {.l1 = 40.0,
       .l2 = 0.0,
       .linf = 3.0,
       .exact_upper = false,
       .l4 = 0.0,
       .linf_exact_upper = true},
  };
  const auto bl = stats::ComputeExactLpUpperBound(linf_only);
  ASSERT_TRUE(bl.has_value());
  EXPECT_GE(*bl, 80.0);
  EXPECT_LE(*bl, 80.001);
}

TEST(CascadesTest, LpBoundQueryCyclicTriangleBagSoundAndPrivateKey) {
  // Unique triangle R(a,b), S(b,c), T(a,c) of size n=100 -> AGM n^1.5 = 1000.
  stats::LpBoundQuery tri;
  tri.num_vars = 3;
  tri.num_rels = 3;
  tri.rel_l1 = {100.0, 100.0, 100.0};
  tri.rel_key_masks = {0b011U, 0b110U, 0b101U};
  tri.constraints = {
      {0, 0b011U, 0, 1.0}, {1, 0b110U, 0, 1.0}, {2, 0b101U, 0, 1.0}};
  const auto tri_b = stats::ComputeLpBoundQueryUpperBound(tri);
  ASSERT_TRUE(tri_b.has_value());
  EXPECT_GE(*tri_b, 1000.0);
  EXPECT_LE(*tri_b, 1001.0);

  // Bag triangle with linf(pair)=2 -> sqrt(100^3 * 2^3) = 2000*sqrt(2) ~=
  // 2828.43.
  stats::LpBoundQuery bag2 = tri;
  bag2.constraints = {
      {0, 0b011U, 0, 2.0}, {1, 0b110U, 0, 2.0}, {2, 0b101U, 0, 2.0}};
  const auto bag2_b = stats::ComputeLpBoundQueryUpperBound(bag2);
  ASSERT_TRUE(bag2_b.has_value());
  EXPECT_GE(*bag2_b, 2828.4);
  EXPECT_LE(*bag2_b, 2830.0);

  // Bag-semantics triangle with n duplicate copies of (1,1): bound MUST >= n^3.
  stats::LpBoundQuery bag_tri;
  bag_tri.num_vars = 3;
  bag_tri.num_rels = 3;
  bag_tri.rel_l1 = {10.0, 10.0, 10.0};
  bag_tri.rel_key_masks = {0b011U, 0b110U, 0b101U};
  const auto bag_b = stats::ComputeLpBoundQueryUpperBound(bag_tri);
  ASSERT_TRUE(bag_b.has_value());
  EXPECT_GE(*bag_b, 1000.0);

  // Extra private key var: R(a,b,x) has n copies of (1,1,x_i) (so (a,b,x) is
  // unique, linf(a,b,x)=1, but linf(a,b)=n!). S(b,c) & T(a,c) have n copies of
  // (1, c_i) unique. True join size = n^2. Bound MUST be >= n^2 (NOT n^1.5!).
  stats::LpBoundQuery priv;
  priv.num_vars = 4;
  priv.num_rels = 3;
  priv.rel_l1 = {100.0, 100.0, 100.0};
  priv.rel_key_masks = {0b1011U, 0b0110U, 0b0101U};
  priv.constraints = {
      {0, 0b1011U, 0, 1.0}, {1, 0b0110U, 0, 1.0}, {2, 0b0101U, 0, 1.0}};
  const auto priv_b = stats::ComputeLpBoundQueryUpperBound(priv);
  ASSERT_TRUE(priv_b.has_value());
  EXPECT_GE(*priv_b, 10000.0);

  // 4-cycle C4: R(a,b), S(b,c), T(c,d), U(d,a), all unique of size 100 -> n^2.
  stats::LpBoundQuery c4;
  c4.num_vars = 4;
  c4.num_rels = 4;
  c4.rel_l1 = {100.0, 100.0, 100.0, 100.0};
  c4.rel_key_masks = {0b0011U, 0b0110U, 0b1100U, 0b1001U};
  c4.constraints = {{0, 0b0011U, 0, 1.0},
                    {1, 0b0110U, 0, 1.0},
                    {2, 0b1100U, 0, 1.0},
                    {3, 0b1001U, 0, 1.0}};
  const auto c4_b = stats::ComputeLpBoundQueryUpperBound(c4);
  ASSERT_TRUE(c4_b.has_value());
  EXPECT_GE(*c4_b, 10000.0);
  EXPECT_LE(*c4_b, 10010.0);

  // Cross-joined relation multiplies bound by its l1.
  stats::LpBoundQuery cross = tri;
  cross.num_rels = 4;
  cross.rel_l1[3] = 7.0;
  cross.rel_key_masks[3] = 0;
  const auto cross_b = stats::ComputeLpBoundQueryUpperBound(cross);
  ASSERT_TRUE(cross_b.has_value());
  EXPECT_GE(*cross_b, 7000.0);
  EXPECT_LE(*cross_b, 7007.0);

  // Shannon LP beats AGM on triangle with small L_2 degree norm on a single
  // key: R(a,b), S(b,c), T(a,c) all l1=100, unique, plus linf(R|a)=1,
  // l2(S|b)=10, linf(T|a,c)=1 -> R ⋈ S <= 100*linf(R|b)=10000, while Shannon LP
  // uses h(a)+h(b|a) and l2/linf to get <= 1000 (here R|a unique gives 100).
  stats::LpBoundQuery tight_tri = tri;
  tight_tri.constraints.push_back({0, 0b001U, 0, 1.0});
  tight_tri.constraints.push_back({1, 0b010U, 0, 1.0});
  const auto tt_b = stats::ComputeLpBoundQueryUpperBound(tight_tri);
  ASSERT_TRUE(tt_b.has_value());
  EXPECT_GE(*tt_b, 100.0);
  EXPECT_LE(*tt_b, 100.1);

  // Zero-row relation yields 0.0.
  stats::LpBoundQuery empty = tri;
  empty.rel_l1[1] = 0.0;
  const auto eb = stats::ComputeLpBoundQueryUpperBound(empty);
  ASSERT_TRUE(eb.has_value());
  EXPECT_DOUBLE_EQ(*eb, 0.0);
}

TEST(CascadesTest, CeFeedbackCacheScopesByLayoutGenerationAndBoundsLru) {
  feedback::CeFeedbackCache cache(/*max_entries=*/2);
  cache.Record({.plan_signature = 1, .layout_generation = 10}, 100.0, 500.0);
  cache.Record({.plan_signature = 1, .layout_generation = 10}, 100.0, 700.0);
  const auto obs = cache.Lookup({.plan_signature = 1, .layout_generation = 10});
  ASSERT_TRUE(obs.has_value());
  EXPECT_DOUBLE_EQ(obs->observed_rows, 600.0);
  EXPECT_EQ(obs->sample_count, 2U);

  // LayoutGeneration change invalidates automatically.
  EXPECT_FALSE(
      cache.Lookup({.plan_signature = 1, .layout_generation = 11}).has_value());

  // Bounded LRU evicts oldest entry.
  cache.Record({.plan_signature = 2, .layout_generation = 10}, 50.0, 60.0);
  cache.Record({.plan_signature = 3, .layout_generation = 10}, 50.0, 70.0);
  EXPECT_EQ(cache.Size(), 2U);
  EXPECT_FALSE(
      cache.Lookup({.plan_signature = 1, .layout_generation = 10}).has_value());
}

TEST(CascadesTest,
     CeFeedbackTemplateGeneralizesAcrossLiteralsWithShrinkageAndSnapshot) {
  const std::vector<feedback::RelationInstance> inst{
      {.alias = "t", .physical_table = "orders", .layout_generation = 42}};
  const auto eq_int = [](std::string_view col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(std::string(col)),
                               BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };

  // Same literal shape (`t.a = <INT64>`) produces identical template keys.
  const std::vector<Expression> p10{eq_int("t.a", 10)};
  const std::vector<Expression> p11{eq_int("t.a", 11)};
  const auto t10 = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), inst, p10);
  const auto t11 = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), inst, p11);
  ASSERT_TRUE(t10.has_value());
  ASSERT_TRUE(t11.has_value());
  EXPECT_EQ(*t10, *t11);

  // Literal-free predicates return nullopt (exact key already generalizes).
  const std::vector<Expression> empty_preds{};
  EXPECT_FALSE(
      feedback::BuildTemplateFeedbackKey(
          static_cast<uint8_t>(LogicalOperator::kScan), inst, empty_preds)
          .has_value());

  // NULL, NaN vs finite double, and collation domains stay distinct.
  const std::vector<Expression> p_null{
      BinaryExpressionExp(ColumnValueExp("t.a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value()))};
  EXPECT_FALSE(feedback::BuildTemplateFeedbackKey(
                   static_cast<uint8_t>(LogicalOperator::kScan), inst, p_null)
                   .has_value());
  Value ci_str("abc");
  ci_str.SetCollation(2);
  const std::vector<Expression> p_bin_str{
      BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("abc")))};
  const std::vector<Expression> p_ci_str{
      BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                          ConstantValueExp(ci_str))};
  const auto tbin = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), inst, p_bin_str);
  const auto tci = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), inst, p_ci_str);
  ASSERT_TRUE(tbin.has_value());
  ASSERT_TRUE(tci.has_value());
  EXPECT_NE(*tbin, *tci);
  const std::vector<Expression> p_dbl{
      BinaryExpressionExp(ColumnValueExp("t.d"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1.5)))};
  const std::vector<Expression> p_nan{BinaryExpressionExp(
      ColumnValueExp("t.d"), BinaryOperation::kEquals,
      ConstantValueExp(Value(std::numeric_limits<double>::quiet_NaN())))};
  const auto tdbl = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), inst, p_dbl);
  const auto tnan = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), inst, p_nan);
  ASSERT_TRUE(tdbl.has_value());
  ASSERT_TRUE(tnan.has_value());
  EXPECT_NE(*tdbl, *tnan);

  // Bounded damping/shrinkage, noise deadzone, table invalidation, snapshot.
  feedback::CeFeedbackCache cache(/*max_entries=*/4);
  cache.SyncSchemaEpoch(7);
  const std::vector<std::string> tbls{"orders"};
  // Underestimated 10x (est=10, obs=100): first sample shrinks smoothly.
  cache.RecordTemplate(*t10, 10.0, 100.0, feedback::ObservationKind::kComplete,
                       tbls);
  EXPECT_EQ(cache.TemplateSize(), 1U);
  const auto m1 = cache.LookupTemplateMultiplier(*t11);
  ASSERT_TRUE(m1.has_value());
  EXPECT_GT(*m1, 2.5);
  EXPECT_LT(*m1, 4.0);  // Bayesian shrinkage (w=0.5) dampens single sample.
  // Second consistent observation increases confidence toward full ratio.
  cache.RecordTemplate(*t11, 10.0, 100.0, feedback::ObservationKind::kComplete,
                       tbls);
  const auto m2 = cache.LookupTemplateMultiplier(*t11);
  ASSERT_TRUE(m2.has_value());
  EXPECT_GT(*m2, *m1);
  EXPECT_LT(*m2, 10.0);

  // Noise deadzone suppresses trivial <33% jitter.
  cache.RecordTemplate(*tdbl, 100.0, 110.0,
                       feedback::ObservationKind::kComplete, tbls);
  EXPECT_FALSE(cache.LookupTemplateMultiplier(*tdbl).has_value());

  // ExportSnapshot / ImportSnapshot preserves both exact and template entries
  // and enforces SchemaEpoch compatibility.
  const auto exact10 = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), inst, p10);
  ASSERT_TRUE(exact10.has_value());
  cache.Record(*exact10, 10.0, 100.0, feedback::ObservationKind::kComplete,
               tbls);
  const feedback::CeFeedbackSnapshot snap = cache.ExportSnapshot();

  feedback::CeFeedbackCache restored(/*max_entries=*/4);
  restored.SyncSchemaEpoch(7);
  EXPECT_TRUE(restored.ImportSnapshot(snap));
  ASSERT_TRUE(restored.Peek(*exact10).has_value());
  EXPECT_DOUBLE_EQ(restored.Peek(*exact10)->observed_rows, 100.0);
  ASSERT_TRUE(restored.PeekTemplateMultiplier(*t11).has_value());
  EXPECT_DOUBLE_EQ(*restored.PeekTemplateMultiplier(*t11), *m2);

  feedback::CeFeedbackCache wrong_epoch(/*max_entries=*/4);
  wrong_epoch.SyncSchemaEpoch(8);
  EXPECT_FALSE(wrong_epoch.ImportSnapshot(snap));
  EXPECT_EQ(wrong_epoch.Size(), 0U);
  EXPECT_EQ(wrong_epoch.TemplateSize(), 0U);

  // Table invalidation removes both exact and template entries together.
  EXPECT_TRUE(restored.InvalidateTable("orders"));
  EXPECT_EQ(restored.Size(), 0U);
  EXPECT_EQ(restored.TemplateSize(), 0U);
}

TEST(CascadesTest, DpHypSolverStarChainRehashAndDisconnectedGoo) {
  using join_order::detail::RelBitSetToMask64;
  join_order::RelHyperGraph star;
  star.num_relations = 4;
  star.base_rows = {1000.0, 10.0, 20.0, 30.0};
  star.edges = {
      {.left = Mask64ToRelBitSet(1ULL),
       .right = Mask64ToRelBitSet(2ULL),
       .selectivity = 0.01},
      {.left = Mask64ToRelBitSet(1ULL),
       .right = Mask64ToRelBitSet(4ULL),
       .selectivity = 0.01},
      {.left = Mask64ToRelBitSet(1ULL),
       .right = Mask64ToRelBitSet(8ULL),
       .selectivity = 0.01},
  };
  const auto star_res = join_order::RelDpHypSolver(star).Solve();
  ASSERT_NE(star_res.root, nullptr);
  EXPECT_FALSE(star_res.truncated);
  EXPECT_EQ(RelBitSetToMask64(star_res.root->rels), 0xFULL);

  // Chain 0 - 2 - 1 with very cheap (1, 2) join must discover ({0}, {1, 2}).
  join_order::RelHyperGraph chain;
  chain.num_relations = 3;
  chain.base_rows = {10000.0, 10.0, 10.0};
  chain.edges = {
      {.left = Mask64ToRelBitSet(1ULL),
       .right = Mask64ToRelBitSet(4ULL),
       .selectivity = 0.5},
      {.left = Mask64ToRelBitSet(4ULL),
       .right = Mask64ToRelBitSet(2ULL),
       .selectivity = 0.001},
  };
  const auto chain_res = join_order::RelDpHypSolver(chain).Solve();
  ASSERT_NE(chain_res.root, nullptr);
  ASSERT_NE(chain_res.root->left, nullptr);
  ASSERT_NE(chain_res.root->right, nullptr);
  EXPECT_FALSE(chain_res.truncated);
  const uint64_t cl = RelBitSetToMask64(chain_res.root->left->rels);
  const uint64_t cr = RelBitSetToMask64(chain_res.root->right->rels);
  EXPECT_TRUE((cl == 1ULL && cr == 6ULL) || (cl == 6ULL && cr == 1ULL));

  // 8-table clique forces many dp_ rehashes inside EmitCsgCmp without UB.
  join_order::RelHyperGraph clique;
  clique.num_relations = 8;
  clique.base_rows.assign(8, 50.0);
  for (unsigned i = 0; i < 8; ++i) {
    for (unsigned j = i + 1; j < 8; ++j) {
      clique.edges.push_back({.left = Mask64ToRelBitSet(1ULL << i),
                              .right = Mask64ToRelBitSet(1ULL << j),
                              .selectivity = 0.05});
    }
  }
  const auto clique_res = join_order::RelDpHypSolver(clique).Solve();
  ASSERT_NE(clique_res.root, nullptr);
  EXPECT_FALSE(clique_res.truncated);
  EXPECT_EQ(RelBitSetToMask64(clique_res.root->rels), 0xFFULL);

  // Disconnected GOO fallback joins the smallest rows * rows pair first.
  join_order::RelHyperGraph disc;
  disc.num_relations = 3;
  disc.base_rows = {1000.0, 2.0, 3.0};
  const auto disc_res = join_order::RelDpHypSolver(disc).Solve();
  ASSERT_NE(disc_res.root, nullptr);
  ASSERT_NE(disc_res.root->left, nullptr);
  ASSERT_NE(disc_res.root->right, nullptr);
  const uint64_t dl = RelBitSetToMask64(disc_res.root->left->rels);
  const uint64_t dr = RelBitSetToMask64(disc_res.root->right->rels);
  EXPECT_TRUE((dl == 1ULL && dr == 6ULL) || (dl == 6ULL && dr == 1ULL));
}

TEST(CascadesTest, EquijoinSelectivityNaNAndAuxRelAndTryAddGuards) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const double sel =
      EstimateEquijoinSelectivity({nan, 0.2, inf, -1.0, 0.5, nan, 2.0});
  EXPECT_TRUE(std::isfinite(sel));
  EXPECT_GE(sel, 0.0);
  EXPECT_LE(sel, 1.0);

  Memo memo;
  const GroupId root = memo.Build(
      {"a", "b"},
      {{BinaryExpressionExp(ColumnValueExp("a.id"), BinaryOperation::kEquals,
                            ColumnValueExp("b.id")),
        {"a", "b"}}});
  ASSERT_TRUE(memo.InducedSubgraphConnected(memo.Get(root).rel_bits));
  ASSERT_TRUE(memo.HasBinarySpanningGraph());
  ASSERT_TRUE(memo.RegisterAuxRelation("$sub_0"));
  EXPECT_TRUE(memo.InducedSubgraphConnected(memo.Get(root).rel_bits));
  EXPECT_TRUE(memo.HasBinarySpanningGraph());

  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});
  EXPECT_FALSE(
      memo.TryAddExpression(
              root, LogicalExpression{.operation = LogicalOperator::kJoin,
                                      .children = {ga}})
          .HasValue());
  EXPECT_FALSE(
      memo.TryAddExpression(
              root, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                      .children = {root, gb}})
          .HasValue());
  EXPECT_FALSE(
      memo.TryAddExpression(
              root, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                      .children = {ga, root}})
          .HasValue());
}

TEST(CascadesTest, SetopEmptyIdentityAndPushProjThroughUnionSchema) {
  Memo memo;
  (void)memo.Build({"a", "b", "c"});
  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});
  const GroupId empty_a = memo.EnsureDerivedGroup({"a"}, "empty_a");
  const Expression af = EqExp("a.x", Value(int64_t{7}));
  ASSERT_TRUE(memo.MergeScanFilter(ga, af));
  ASSERT_TRUE(memo.AddExpression(
      empty_a, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                 .children = {ga}}));

  const GroupId u = memo.EnsureDerivedGroup({"a"}, "u_empty");
  ASSERT_TRUE(memo.AddExpression(
      u, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                           .children = {ga, empty_a}}));
  const GroupId ex3 = memo.EnsureDerivedGroup({"a", "b"}, "ex3");
  ASSERT_TRUE(memo.AddExpression(
      ex3, LogicalExpression{.operation = LogicalOperator::kExcept,
                             .children = {ga, gb, empty_a}}));

  const auto norm_u = RunRbo(memo, u);
  const auto norm_ex3 = RunRbo(memo, ex3);
  EXPECT_TRUE(RboPassFired(norm_u, "simplify_setops_unnest_cte"));
  EXPECT_TRUE(RboPassFired(norm_ex3, "simplify_setops_unnest_cte"));

  // `a` had a scan filter `a.x = 7`; collapsing `u` must not emit an
  // unfiltered bare kScan of `a`.
  const Group& ug = memo.Get(norm_u.root);
  bool saw_scan = false;
  for (const auto& e : ug.expressions) {
    if (e.operation == LogicalOperator::kScan) {
      saw_scan = true;
      EXPECT_TRUE(ug.filter != nullptr);
    }
  }
  EXPECT_TRUE(saw_scan);

  // `A EXCEPT B EXCEPT EMPTY` must keep `B` (never collapse directly to `A`).
  bool kept_ab_except = false;
  for (const auto& e : memo.Get(norm_ex3.root).expressions) {
    EXPECT_NE(e.operation, LogicalOperator::kScan);
    if (e.operation == LogicalOperator::kExcept && e.children.size() == 2 &&
        e.children[0] == ga && e.children[1] == gb) {
      kept_ab_except = true;
    }
  }
  EXPECT_TRUE(kept_ab_except);

  // RulePushProjThroughUnion preserves output_schema on the rewritten union.
  Memo pm;
  (void)pm.Build({"a", "b"});
  pm.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64),
                                         Column("y", ValueType::kInt64)})},
                      {"b", Schema("b", {Column("x", ValueType::kInt64),
                                         Column("y", ValueType::kInt64)})}});
  const GroupId pu = pm.EnsureDerivedGroup({"a", "b"}, "pu");
  ASSERT_TRUE(pm.AddExpression(
      pu, LogicalExpression{
              .operation = LogicalOperator::kUnionAll,
              .children = {pm.EnsureGroup({"a"}), pm.EnsureGroup({"b"})},
              .output_schema = Schema("", {Column("x", ValueType::kInt64),
                                           Column("y", ValueType::kInt64)})}));
  const Schema proj_sc("", {Column("x", ValueType::kInt64)});
  const GroupId pp = pm.EnsureDerivedGroup({"a", "b"}, "pp");
  ASSERT_TRUE(pm.AddExpression(
      pp, LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {pu},
              .target_list = {NamedExpression("x", ColumnValueExp("x"))},
              .output_schema = proj_sc}));
  const auto norm_pp = RunRbo(pm, pp);
  EXPECT_TRUE(RboPassFired(norm_pp, "simplify_projections"));
  bool saw_union_with_schema = false;
  for (const auto& e : pm.Get(norm_pp.root).expressions) {
    if (e.operation == LogicalOperator::kUnionAll) {
      EXPECT_EQ(e.output_schema.ColumnCount(), 1U);
      saw_union_with_schema = e.output_schema.ColumnCount() == 1U;
    }
  }
  EXPECT_TRUE(saw_union_with_schema);
}

TEST(CascadesTest, MarkAndSingleJoinAreNotRewrittenAsInnerJoin) {
  for (const JoinKind kind : {JoinKind::kMark, JoinKind::kSingle}) {
    const auto jt = static_cast<uint8_t>(kind);
    Memo memo;
    (void)memo.Build({"l", "r"});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    const GroupId gr_empty = memo.EnsureDerivedGroup({"r"}, "r_empty");
    ASSERT_TRUE(memo.AddExpression(
        gr_empty, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                    .children = {gr}}));

    const GroupId g_eq = memo.EnsureDerivedGroup({"l", "r"}, "ms_eq");
    ASSERT_TRUE(memo.AddExpression(
        g_eq,
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .children = {gl, gr},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("l.id"), BinaryOperation::kEquals,
                              ColumnValueExp("r.id")),
                          .join_type = jt}));
    const GroupId g_nopred = memo.EnsureDerivedGroup({"l", "r"}, "ms_np");
    ASSERT_TRUE(memo.AddExpression(
        g_nopred, LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {gl, gr},
                                    .join_type = jt}));
    const GroupId g_false = memo.EnsureDerivedGroup({"l", "r"}, "ms_false");
    ASSERT_TRUE(memo.AddExpression(
        g_false, LogicalExpression{.operation = LogicalOperator::kJoin,
                                   .children = {gl, gr},
                                   .predicate = ConstantValueExp(Value(false)),
                                   .join_type = jt}));
    const GroupId g_er = memo.EnsureDerivedGroup({"l", "r"}, "ms_er");
    ASSERT_TRUE(memo.AddExpression(
        g_er, LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {gl, gr_empty},
                                .join_type = jt}));

    std::vector<GroupId> norm_roots;
    norm_roots.reserve(4);
    for (const GroupId gid : {g_eq, g_nopred, g_false, g_er}) {
      const auto norm = RunRbo(memo, gid);
      if (kind == JoinKind::kSingle && gid == g_er) {
        // Post-unnest SingleJoin(l, kEmpty) safely reduces to LeftOuter(ON
        // TRUE) (never to inner/cross/empty) because RHS has at most 1 row.
        EXPECT_EQ(norm.total_rewrites, 1U);
        EXPECT_TRUE(std::ranges::any_of(
            memo.Get(norm.root).expressions, [](const LogicalExpression& e) {
              return e.operation == LogicalOperator::kOuterJoin &&
                     e.join_type == 0 && e.predicate.has_value() &&
                     *e.predicate != nullptr;
            }));
      } else {
        EXPECT_EQ(norm.total_rewrites, 0U);
      }
      norm_roots.push_back(norm.root);
    }
    SearchEngine search(std::move(memo), RuleSet::Default());
    for (const GroupId gid : norm_roots) {
      search.ExploreForTest(gid);
      for (const auto& e : search.GetMemo().Get(gid).expressions) {
        EXPECT_NE(e.operation, LogicalOperator::kCrossJoin);
        EXPECT_NE(e.operation, LogicalOperator::kEmpty);
        if (e.operation == LogicalOperator::kJoin && e.children.size() == 2) {
          EXPECT_EQ(e.join_type, jt);
          EXPECT_EQ(e.children[0], gl);
        }
      }
    }
  }
}

TEST(CascadesTest, SplitSelectionAndInferJoinPredicatesRespectBarriers) {
  auto check_barrier = [](LogicalOperator barrier_op) {
    Memo memo;
    (void)memo.Build({"a", "b"});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId bar = memo.EnsureDerivedGroup({"a"}, "bar");
    if (barrier_op == LogicalOperator::kWindow) {
      ASSERT_TRUE(memo.AddExpression(
          bar,
          LogicalExpression{.operation = LogicalOperator::kWindow,
                            .children = {ga},
                            .target_list = {NamedExpression(
                                "rn", PrefixWindowCall("ROW_NUMBER", {}))}}));
    } else if (barrier_op == LogicalOperator::kAggregation) {
      ASSERT_TRUE(memo.AddExpression(
          bar, LogicalExpression{.operation = LogicalOperator::kAggregation,
                                 .children = {ga},
                                 .target_list = {NamedExpression(
                                     "id", ColumnValueExp("a.id"))},
                                 .grouping_sets = {ColumnValueExp("a.id")}}));
    } else {
      ASSERT_TRUE(memo.AddExpression(
          bar, LogicalExpression{.operation = LogicalOperator::kLimit,
                                 .children = {ga},
                                 .limit_count = 5}));
    }
    const GroupId j = memo.EnsureDerivedGroup({"a", "b"}, "j");
    ASSERT_TRUE(memo.AddExpression(
        j,
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .children = {bar, gb},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("a.id"), BinaryOperation::kEquals,
                              ColumnValueExp("b.id"))}));
    const GroupId sel = memo.EnsureDerivedGroup({"a", "b"}, "sel");
    ASSERT_TRUE(memo.AddExpression(
        sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {j},
                               .predicate = EqExp("a.x", Value(int64_t{1}))}));
    const auto norm =
        RunRbo(memo, sel, {}, /*allow_strengthen_base_scans=*/true);
    EXPECT_FALSE(RboPassFired(norm, "push_filter_to_scan"))
        << static_cast<int>(barrier_op);
    EXPECT_EQ(memo.Get(ga).filter, nullptr) << static_cast<int>(barrier_op);
  };
  check_barrier(LogicalOperator::kWindow);
  check_barrier(LogicalOperator::kAggregation);
  check_barrier(LogicalOperator::kLimit);

  // infer_join_predicates must not push inferred predicates into a scan below
  // an outer join.
  Memo om;
  (void)om.Build({"a", "b", "c"});
  om.SetTableSchemas({{"a", Schema("a", {Column("id", ValueType::kInt64)})},
                      {"b", Schema("b", {Column("id", ValueType::kInt64)})},
                      {"c", Schema("c", {Column("id", ValueType::kInt64)})}});
  const GroupId ga = om.EnsureGroup({"a"});
  const GroupId gb = om.EnsureGroup({"b"});
  const GroupId gc = om.EnsureGroup({"c"});
  ASSERT_TRUE(om.MergeScanFilter(gc, EqExp("c.id", Value(int64_t{5}))));
  const GroupId oj = om.EnsureDerivedGroup({"a", "b"}, "oj");
  ASSERT_TRUE(om.AddExpression(
      oj,
      LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                        .children = {ga, gb},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp("a.id"), BinaryOperation::kEquals,
                            ColumnValueExp("b.id")),
                        .join_type = 0}));
  const GroupId top = om.EnsureDerivedGroup({"a", "b", "c"}, "top");
  ASSERT_TRUE(om.AddExpression(
      top, LogicalExpression{
               .operation = LogicalOperator::kJoin,
               .children = {oj, gc},
               .predicate = BinaryExpressionExp(
                   BinaryExpressionExp(ColumnValueExp("b.id"),
                                       BinaryOperation::kEquals,
                                       ColumnValueExp("c.id")),
                   BinaryOperation::kAnd, EqExp("c.id", Value(int64_t{5})))}));
  // Disable outer_join_reduce_tree so `oj` remains an outer join instead of
  // being top-down reduced by `b.id = c.id`; infer_join_predicates must not
  // push across a live outer join barrier.
  normalize::RboOptions barrier_opts;
  barrier_opts.disabled_passes = {"outer_join_reduce_tree"};
  const auto onorm =
      RunRbo(om, top, barrier_opts, /*allow_strengthen_base_scans=*/true);
  EXPECT_FALSE(RboPassFired(onorm, "tree_equivalence_propagate"));
  EXPECT_EQ(om.Get(gb).filter, nullptr);
}

TEST(CascadesTest, LogicalRulesGuardVolatilityAndErrorSafety) {
  const Expression rand_e = FunctionCallExp("rand", {});
  const Expression div_x =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide, ColumnValueExp("t.x"));
  const Expression rand_pred = BinaryExpressionExp(
      rand_e, BinaryOperation::kGreaterThan, ConstantValueExp(Value(0.5)));
  const Expression div_pred = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide, ColumnValueExp("x")),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));

  // merge_projections: reject RAND() dup, 1/x drop, non-strict CASE, and
  // shadowed-alias type mismatch preceding a throwing inner output.
  auto try_merge = [](std::vector<NamedExpression> inner_tl,
                      std::vector<NamedExpression> outer_tl) {
    const Schema tsc("t", {Column(ColumnName("t", "x"), ValueType::kInt64),
                           Column(ColumnName("t", "y"), ValueType::kInt64),
                           Column(ColumnName("t", "s"), ValueType::kVarChar)});
    const ScopedActiveRewriteSchema guard(&tsc);
    Memo m;
    const GroupId s = m.Build({"t"});
    m.SetTableSchemas({{"t", tsc}});
    const GroupId ip = m.EnsureDerivedGroup({"t"}, "ip");
    m.AddExpression(ip,
                    LogicalExpression{.operation = LogicalOperator::kProjection,
                                      .children = {s},
                                      .target_list = std::move(inner_tl)});
    const GroupId op = m.EnsureDerivedGroup({"t"}, "op");
    m.AddExpression(op,
                    LogicalExpression{.operation = LogicalOperator::kProjection,
                                      .children = {ip},
                                      .target_list = std::move(outer_tl)});
    const auto norm = RunRbo(m, op);
    return std::ranges::any_of(
        m.Get(norm.root).expressions, [&](const LogicalExpression& e) {
          return e.operation == LogicalOperator::kProjection &&
                 e.children.size() == 1 && e.children[0] == s;
        });
  };
  EXPECT_FALSE(try_merge(
      {NamedExpression("r", rand_e)},
      {NamedExpression(
          "s", BinaryExpressionExp(ColumnValueExp("r"), BinaryOperation::kAdd,
                                   ColumnValueExp("r")))}));
  EXPECT_FALSE(
      try_merge({NamedExpression("d", div_x)},
                {NamedExpression("k", ConstantValueExp(Value(int64_t{1})))}));
  EXPECT_FALSE(try_merge(
      {NamedExpression("d", div_x),
       NamedExpression("y", ColumnValueExp("t.y"))},
      {NamedExpression(
          "c", CaseExpressionExp(
                   {{EqExp("y", Value(int64_t{1})), ColumnValueExp("d")}},
                   ConstantValueExp(Value(int64_t{0}))))}));
  EXPECT_FALSE(try_merge(
      {NamedExpression("d", div_x),
       NamedExpression("y", ColumnValueExp("t.y"))},
      {NamedExpression(
          "c", BinaryExpressionExp(
                   BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                       BinaryOperation::kDivide,
                                       ColumnValueExp("y")),
                   BinaryOperation::kAdd, ColumnValueExp("d")))}));
  EXPECT_FALSE(try_merge(
      {NamedExpression("x", ColumnValueExp("t.s")),
       NamedExpression("u2",
                       BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                           BinaryOperation::kDivide,
                                           ColumnValueExp("t.y")))},
      {NamedExpression("eq", EqExp("x", Value(int64_t{1}))),
       NamedExpression("u2", ColumnValueExp("u2"))}));

  // push_selection_through_projection: reject RAND()/1/x, keep output_schema.
  for (const Expression& bad : {rand_pred, div_pred}) {
    Memo m;
    const GroupId s = m.Build({"t"});
    m.SetTableSchemas({{"t", Schema("t", {Column("x", ValueType::kInt64)})}});
    const GroupId p = m.EnsureDerivedGroup({"t"}, "p");
    m.AddExpression(
        p, LogicalExpression{
               .operation = LogicalOperator::kProjection,
               .children = {s},
               .target_list = {NamedExpression("x", ColumnValueExp("t.x"))}});
    const GroupId sel = m.EnsureDerivedGroup({"t"}, "sel");
    m.AddExpression(sel,
                    LogicalExpression{.operation = LogicalOperator::kSelection,
                                      .children = {p},
                                      .predicate = bad});
    const auto norm = RunRbo(m, sel);
    EXPECT_FALSE(RboPassFired(norm, "push_filter_through_ops"));
    for (const auto& e : m.Get(norm.root).expressions) {
      EXPECT_NE(e.operation, LogicalOperator::kProjection);
    }
  }
  {
    Memo m;
    const GroupId s = m.Build({"t"});
    m.SetTableSchemas({{"t", Schema("t", {Column("x", ValueType::kInt64)})}});
    const Schema psc("", {Column("x", ValueType::kInt64)});
    const GroupId p = m.EnsureDerivedGroup({"t"}, "p");
    m.AddExpression(
        p, LogicalExpression{
               .operation = LogicalOperator::kProjection,
               .children = {s},
               .target_list = {NamedExpression("x", ColumnValueExp("t.x"))},
               .output_schema = psc});
    const GroupId sel = m.EnsureDerivedGroup({"t"}, "sel");
    m.AddExpression(
        sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {p},
                               .predicate = EqExp("x", Value(int64_t{3}))});
    const auto norm = RunRbo(m, sel);
    EXPECT_TRUE(RboPassFired(norm, "push_filter_through_ops"));
    bool saw_proj = false;
    for (const auto& e : m.Get(norm.root).expressions) {
      if (e.operation == LogicalOperator::kProjection) {
        EXPECT_EQ(e.output_schema.ColumnCount(), 1U);
        saw_proj = true;
      }
    }
    EXPECT_TRUE(saw_proj);
  }

  // push_filter_through_distinct, RulePushFilterPastSetop, RuleFullOuterDecomp,
  // RulePushFilterThroughLeftJoin, RuleTopNPushThroughProj, NoOpWinElim.
  {
    Memo m;
    const GroupId s = m.Build({"t"});
    m.SetTableSchemas({{"t", Schema("t", {Column("x", ValueType::kInt64)})}});
    const GroupId d = m.EnsureDerivedGroup({"t"}, "d");
    m.AddExpression(d,
                    LogicalExpression{.operation = LogicalOperator::kDistinct,
                                      .children = {s}});
    const GroupId sel = m.EnsureDerivedGroup({"t"}, "sel");
    m.AddExpression(sel,
                    LogicalExpression{.operation = LogicalOperator::kSelection,
                                      .children = {d},
                                      .predicate = rand_pred});
    const auto norm = RunRbo(m, sel);
    EXPECT_FALSE(RboPassFired(norm, "push_filter_through_ops"));
    for (const auto& e : m.Get(norm.root).expressions) {
      EXPECT_NE(e.operation, LogicalOperator::kDistinct);
    }
  }
  {
    Memo m;
    (void)m.Build({"a", "b"});
    m.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64)})},
                       {"b", Schema("b", {Column("x", ValueType::kInt64)})}});
    const GroupId u = m.EnsureDerivedGroup({"a", "b"}, "u");
    m.AddExpression(
        u, LogicalExpression{
               .operation = LogicalOperator::kUnionAll,
               .children = {m.EnsureGroup({"a"}), m.EnsureGroup({"b"})}});
    const GroupId sel = m.EnsureDerivedGroup({"a", "b"}, "sel");
    m.AddExpression(
        sel, LogicalExpression{
                 .operation = LogicalOperator::kSelection,
                 .children = {u},
                 .predicate = BinaryExpressionExp(
                     BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                         BinaryOperation::kDivide,
                                         ColumnValueExp("x")),
                     BinaryOperation::kGreaterThan,
                     ConstantValueExp(Value(int64_t{0})))});
    const auto norm = RunRbo(m, sel);
    EXPECT_FALSE(RboPassFired(norm, "push_filter_through_ops"));
    for (const auto& e : m.Get(norm.root).expressions) {
      EXPECT_NE(e.operation, LogicalOperator::kUnionAll);
    }
  }
  {
    Memo m;
    (void)m.Build({"a", "b"});
    m.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64)})},
                       {"b", Schema("b", {Column("x", ValueType::kInt64)})}});
    const GroupId pa = m.EnsureDerivedGroup({"a"}, "pa");
    m.AddExpression(
        pa,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {m.EnsureGroup({"a"})},
            .target_list = {NamedExpression("x", ColumnValueExp("a.x")),
                            NamedExpression("r", rand_e)},
            .output_schema = Schema("a", {Column("x", ValueType::kInt64),
                                          Column("r", ValueType::kDouble)})});
    const GroupId fo = m.EnsureDerivedGroup({"a", "b"}, "fo");
    m.AddExpression(fo, LogicalExpression{
                            .operation = LogicalOperator::kOuterJoin,
                            .children = {pa, m.EnsureGroup({"b"})},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp("a.x"), BinaryOperation::kEquals,
                                ColumnValueExp("b.x")),
                            .join_type = 2});
    SearchEngine eng(std::move(m), RuleSet::Default());
    eng.ExploreForTest(fo);
    for (const auto& e : eng.GetMemo().Get(fo).expressions) {
      EXPECT_NE(e.operation, LogicalOperator::kUnionAll);
    }
  }
  {
    Memo m;
    const GroupId s = m.Build({"t"});
    const GroupId p = m.EnsureDerivedGroup({"t"}, "p");
    m.AddExpression(
        p, LogicalExpression{
               .operation = LogicalOperator::kProjection,
               .children = {s},
               .target_list = {NamedExpression("x", ColumnValueExp("t.x")),
                               NamedExpression("d", div_x)}});
    const GroupId tn = m.EnsureDerivedGroup({"t"}, "tn");
    m.AddExpression(tn, LogicalExpression{.operation = LogicalOperator::kTopN,
                                          .children = {p},
                                          .target_list = {NamedExpression(
                                              "", ColumnValueExp("x"))},
                                          .sort_ascending = {true},
                                          .limit_count = 5});
    const auto norm = RunRbo(m, tn);
    EXPECT_FALSE(RboPassFired(norm, "push_limit_topn_through_proj"));
    for (const auto& e : m.Get(norm.root).expressions) {
      EXPECT_NE(e.operation, LogicalOperator::kProjection);
    }
  }
  auto win_dropped = [](const Expression& wcall) {
    Memo m;
    const GroupId s = m.Build({"t"});
    m.SetTableSchemas({{"t", Schema("t", {Column("x", ValueType::kInt64)})}});
    const GroupId w = m.EnsureDerivedGroup({"t"}, "w");
    m.AddExpression(
        w, LogicalExpression{.operation = LogicalOperator::kWindow,
                             .children = {s},
                             .target_list = {NamedExpression("wv", wcall)}});
    const GroupId p = m.EnsureDerivedGroup({"t"}, "p");
    m.AddExpression(
        p, LogicalExpression{
               .operation = LogicalOperator::kProjection,
               .children = {w},
               .target_list = {NamedExpression("x", ColumnValueExp("t.x"))}});
    const auto norm = RunRbo(m, p);
    return std::ranges::any_of(
        m.Get(norm.root).expressions, [&](const LogicalExpression& e) {
          return e.operation == LogicalOperator::kProjection &&
                 e.children.size() == 1 && e.children[0] == s;
        });
  };
  EXPECT_TRUE(win_dropped(PrefixWindowCall("ROW_NUMBER", {})));
  EXPECT_FALSE(win_dropped(PrefixWindowCall("SUM", {ColumnValueExp("t.x")})));
  EXPECT_FALSE(win_dropped(
      PrefixWindowCall("NTILE", {ConstantValueExp(Value(int64_t{0}))})));
  EXPECT_FALSE(win_dropped(PrefixWindowCall("MIN", {rand_e})));
  const std::vector<WindowOrderTerm> ord_x{
      WindowOrderTerm{.expression = ColumnValueExp("t.x"), .ascending = true}};
  EXPECT_FALSE(win_dropped(PrefixWindowCall(
      "LEAD", {ColumnValueExp("t.x"), ConstantValueExp(Value())}, {}, ord_x)));
  EXPECT_FALSE(win_dropped(PrefixWindowCall("RANK", {})));
  EXPECT_TRUE(win_dropped(PrefixWindowCall(
      "LEAD", {ColumnValueExp("t.x"), ConstantValueExp(Value(int64_t{1}))}, {},
      ord_x)));
  {
    auto range_off =
        PrefixWindowCall("COUNT", {ColumnValueExp("t.x")}, {}, ord_x, true);
    range_off->frame_unit = WindowFrameUnit::kRange;
    range_off->frame_start.type = WindowFrameBoundType::kOffsetPreceding;
    range_off->frame_start.offset = ConstantValueExp(Value(int64_t{1}));
    EXPECT_FALSE(win_dropped(range_off));
  }
  {
    Memo m;
    const GroupId s = m.Build({"t"});
    const GroupId tn = m.EnsureDerivedGroup({"t"}, "tn_noties");
    m.AddExpression(
        tn, {.operation = LogicalOperator::kTopN,
             .children = {s},
             .target_list = {NamedExpression("", ColumnValueExp("t.x"))},
             .sort_ascending = {true},
             .limit_count = 3,
             .with_ties = false});
    const GroupId tn_ties = m.EnsureDerivedGroup({"t"}, "tn_ties");
    m.AddExpression(
        tn_ties, {.operation = LogicalOperator::kTopN,
                  .children = {s},
                  .target_list = {NamedExpression("", ColumnValueExp("t.x"))},
                  .sort_ascending = {true},
                  .limit_count = 3,
                  .with_ties = true});
    const GroupId dp_val = m.EnsureDerivedGroup({"t"}, "dp_val");
    const Plan vp = std::make_shared<ValuesPlan>(
        Schema("t", {Column("x", ValueType::kInt64)}), std::vector<Row>{});
    m.AddExpression(dp_val, {.operation = LogicalOperator::kDerivedPlan,
                             .derived_plan = vp});
    const GroupId dp_opaque = m.EnsureDerivedGroup({"t"}, "dp_opaque");
    const Plan sp = std::make_shared<SelectionPlan>(
        vp, EqExp("x", Value(int64_t{1})), vp->GetStats());
    m.AddExpression(dp_opaque, {.operation = LogicalOperator::kDerivedPlan,
                                .derived_plan = sp});
    EXPECT_TRUE(rule_detail::GroupSubtreeHasVolatileOrSample(m, tn));
    EXPECT_FALSE(rule_detail::GroupSubtreeHasVolatileOrSample(m, tn_ties));
    EXPECT_FALSE(rule_detail::GroupSubtreeHasVolatileOrSample(m, dp_val));
    EXPECT_TRUE(rule_detail::GroupSubtreeHasVolatileOrSample(m, dp_opaque));
  }
}

TEST(CascadesTest, ConstUnnestToValsBoundsGenerateSeriesAndGuardsLeftJoin) {
  auto folds_to_values = [](Expression arr, uint8_t join_type = 0) {
    Memo m;
    const GroupId d = m.EnsureDerivedGroup({}, "d");
    m.AddExpression(
        d, LogicalExpression{.operation = LogicalOperator::kDummyScan});
    const GroupId u = m.EnsureDerivedGroup({}, "u");
    m.AddExpression(u, LogicalExpression{.operation = LogicalOperator::kUnnest,
                                         .children = {d},
                                         .predicate = std::move(arr),
                                         .join_type = join_type,
                                         .unnest_alias = "x"});
    const auto norm = RunRbo(m, u);
    return std::ranges::any_of(m.Get(norm.root).expressions,
                               [](const LogicalExpression& e) {
                                 return e.operation == LogicalOperator::kValues;
                               });
  };

  EXPECT_FALSE(folds_to_values(FunctionCallExp(
      "GENERATE_SERIES", {ConstantValueExp(Value(int64_t{1})),
                          ConstantValueExp(Value(int64_t{1000000000000LL}))})));
  EXPECT_FALSE(folds_to_values(FunctionCallExp(
      "GENERATE_SERIES",
      {ConstantValueExp(Value(int64_t{1})), FunctionCallExp("rand", {})})));
  EXPECT_FALSE(folds_to_values(ConstantValueExp(Value::Array({}, "INT64")),
                               /*join_type=*/1));
  EXPECT_TRUE(folds_to_values(FunctionCallExp(
      "GENERATE_SERIES", {ConstantValueExp(Value(int64_t{1})),
                          ConstantValueExp(Value(int64_t{5}))})));
}

TEST(CascadesTest,
     SoundnessGuardsShadowingCanonicalizeCastRecSelfJoinDisjointAndParam) {
  // OutputMatchesColumn alias shadowing: SELECT y AS z, x AS y -> outer y is x.
  {
    Memo m;
    const GroupId s = m.Build({"t"});
    m.SetTableSchemas({{"t", Schema("t", {Column("x", ValueType::kInt64),
                                          Column("y", ValueType::kInt64)})}});
    const GroupId ip = m.EnsureDerivedGroup({"t"}, "ip");
    m.AddExpression(
        ip, LogicalExpression{
                .operation = LogicalOperator::kProjection,
                .children = {s},
                .target_list = {NamedExpression("z", ColumnValueExp("t.y")),
                                NamedExpression("y", ColumnValueExp("t.x"))}});
    const GroupId op = m.EnsureDerivedGroup({"t"}, "op");
    m.AddExpression(
        op, LogicalExpression{
                .operation = LogicalOperator::kProjection,
                .children = {ip},
                .target_list = {NamedExpression("out", ColumnValueExp("y"))}});
    const auto norm = RunRbo(m, op);
    EXPECT_TRUE(RboPassFired(norm, "simplify_projections"));
    bool saw_merged = false;
    for (const auto& e : m.Get(norm.root).expressions) {
      if (e.operation == LogicalOperator::kProjection &&
          e.children.size() == 1 && e.children[0] == s) {
        saw_merged = true;
        ASSERT_EQ(e.target_list.size(), 1U);
        EXPECT_EQ(e.target_list[0].expression->ToString(), "t.x");
      }
    }
    EXPECT_TRUE(saw_merged);
  }

  // CanonicalizeConjuncts preserves short-circuit guard & does not fold
  // `1/0 = 1 AND FALSE` to FALSE.
  {
    const Schema sc("t", {Column(ColumnName("t", "x"), ValueType::kInt64)});
    const ScopedActiveRewriteSchema guard(&sc);
    const Expression nz =
        BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kNotEquals,
                            ConstantValueExp(Value(int64_t{0})));
    const Expression div = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                            BinaryOperation::kDivide, ColumnValueExp("t.x")),
        BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{1})));
    const std::string txt =
        rule_detail::CanonicalizeConjuncts(
            BinaryExpressionExp(nz, BinaryOperation::kAnd, div))
            ->ToString();
    EXPECT_LT(txt.find("t.x != 0"), txt.find("10 / t.x")) << txt;

    const Expression div0_eq = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                            BinaryOperation::kDivide,
                            ConstantValueExp(Value(int64_t{0}))),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    const Expression c = rule_detail::CanonicalizeConjuncts(BinaryExpressionExp(
        div0_eq, BinaryOperation::kAnd, ConstantValueExp(Value(false))));
    EXPECT_NE(c->Type(), TypeTag::kConstantValue) << c->ToString();

    const Expression null_and_div0 =
        rule_detail::CanonicalizeConjuncts(BinaryExpressionExp(
            ConstantValueExp(Value()), BinaryOperation::kAnd, div0_eq));
    EXPECT_NE(null_and_div0->Type(), TypeTag::kConstantValue)
        << null_and_div0->ToString();

    const Expression contra_and_div0 =
        rule_detail::CanonicalizeConjuncts(BinaryExpressionExp(
            BinaryExpressionExp(EqExp("t.x", Value(int64_t{1})),
                                BinaryOperation::kAnd,
                                EqExp("t.x", Value(int64_t{2}))),
            BinaryOperation::kAnd, div0_eq));
    EXPECT_NE(contra_and_div0->Type(), TypeTag::kConstantValue)
        << contra_and_div0->ToString();

    const Expression false_and_div0 =
        rule_detail::CanonicalizeConjuncts(BinaryExpressionExp(
            ConstantValueExp(Value(false)), BinaryOperation::kAnd, div0_eq));
    EXPECT_EQ(false_and_div0->Type(), TypeTag::kConstantValue)
        << false_and_div0->ToString();
  }

  // RecTermPredPush rejects UINT64_MAX bound (negative as signed int64_t).
  {
    Memo m;
    (void)m.Build({"rec"});
    const GroupId cg = m.EnsureDerivedGroup({"rec"}, "cg");
    LogicalExpression cte{.operation = LogicalOperator::kRecursiveCte,
                          .cte_name = "rec"};
    cte.depth_spec =
        RecursiveDepthSpec{.column = "n", .lower = 0, .upper = 1000};
    m.AddExpression(cg, cte);
    const GroupId sg = m.EnsureDerivedGroup({"rec"}, "sg");
    m.AddExpression(
        sg, LogicalExpression{
                .operation = LogicalOperator::kSelection,
                .children = {cg},
                .predicate = BinaryExpressionExp(
                    ColumnValueExp("rec.n"), BinaryOperation::kLessThan,
                    ConstantValueExp(Value(int64_t{-1}).WithUnsigned()))});
    const auto norm = RunRbo(m, sg);
    EXPECT_FALSE(RboPassFired(norm, "simplify_setops_unnest_cte"));
    for (const auto& e : m.Get(norm.root).expressions) {
      EXPECT_NE(e.operation, LogicalOperator::kRecursiveCte);
    }
  }

  // RuleSelfJoinElim rejects empty target_list and bare `*`.
  for (const bool use_star : {false, true}) {
    Memo m;
    (void)m.Build({"t1_1", "t1_2"});
    const Schema keyed("t1", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey))});
    m.SetTableSchemas({{"t1_1", keyed}, {"t1_2", keyed}});
    const GroupId lg = m.EnsureDerivedGroup({"t1_1"}, "l");
    const GroupId rg_ = m.EnsureDerivedGroup({"t1_2"}, "r");
    m.AddExpression(lg, {.operation = LogicalOperator::kScan, .table = "t1"});
    m.AddExpression(rg_, {.operation = LogicalOperator::kScan, .table = "t1"});
    const GroupId jg = m.EnsureDerivedGroup({"t1_1", "t1_2"}, "j");
    std::vector<NamedExpression> tl;
    if (use_star) {
      tl.emplace_back("", ColumnValueExp(ColumnName("", "*")));
    }
    m.AddExpression(jg, {.operation = LogicalOperator::kJoin,
                         .children = {lg, rg_},
                         .predicate = BinaryExpressionExp(
                             ColumnValueExp(ColumnName("t1_1", "id")),
                             BinaryOperation::kEquals,
                             ColumnValueExp(ColumnName("t1_2", "id"))),
                         .target_list = std::move(tl)});
    const auto norm = RunRbo(m, jg);
    EXPECT_FALSE(RboPassFired(norm, "simplify_selections_and_joins"));
    for (const auto& e : m.Get(norm.root).expressions) {
      EXPECT_NE(e.operation, LogicalOperator::kScan) << use_star;
    }
  }

  // DisjointUnionAggBypass must not double-project `x + 1 AS x`.
  {
    Memo m;
    (void)m.Build({"t1", "t2"});
    const GroupId p1 = m.EnsureDerivedGroup({"t1"}, "p1");
    const GroupId p2 = m.EnsureDerivedGroup({"t2"}, "p2");
    m.AddExpression(
        p1, {.operation = LogicalOperator::kProjection,
             .children = {m.EnsureGroup({"t1"})},
             .target_list = {
                 NamedExpression("tag", ConstantValueExp(Value(int64_t{1}))),
                 NamedExpression(
                     "x", BinaryExpressionExp(
                              ColumnValueExp("t1.x"), BinaryOperation::kAdd,
                              ConstantValueExp(Value(int64_t{1}))))}});
    m.AddExpression(
        p2, {.operation = LogicalOperator::kProjection,
             .children = {m.EnsureGroup({"t2"})},
             .target_list = {
                 NamedExpression("tag", ConstantValueExp(Value(int64_t{2}))),
                 NamedExpression(
                     "x", BinaryExpressionExp(
                              ColumnValueExp("t2.x"), BinaryOperation::kAdd,
                              ConstantValueExp(Value(int64_t{1}))))}});
    const GroupId u = m.EnsureDerivedGroup({"t1", "t2"}, "u");
    m.AddExpression(
        u, {.operation = LogicalOperator::kUnionAll, .children = {p1, p2}});
    const GroupId ag = m.EnsureDerivedGroup({"t1", "t2"}, "ag");
    m.AddExpression(
        ag, {.operation = LogicalOperator::kAggregation,
             .children = {u},
             .target_list = {NamedExpression("tag", ColumnValueExp("tag")),
                             NamedExpression("s", AggregateExpressionExp(
                                                      AggregationType::kSum,
                                                      ColumnValueExp("x")))},
             .grouping_sets = {ColumnValueExp("tag")}});
    SearchEngine eng(std::move(m), RuleSet::Default());
    eng.ExploreForTest(ag);
    bool saw_bypass = false;
    for (const auto& e : eng.GetMemo().Get(ag).expressions) {
      if (e.operation != LogicalOperator::kUnionAll) continue;
      saw_bypass = true;
      for (const GroupId cid : e.children) {
        for (const auto& be : eng.GetMemo().Get(cid).expressions) {
          if (be.operation == LogicalOperator::kAggregation) {
            EXPECT_EQ(be.target_list[1].expression->ToString().find('+'),
                      std::string::npos)
                << be.target_list[1].expression->ToString();
          }
        }
      }
    }
    EXPECT_TRUE(saw_bypass);
  }

  // HavingConjunctRejectsUnmatchedGroup fails closed on ParameterSlot.
  {
    const Expression slot =
        std::make_shared<ParameterSlot>(0, Value(int64_t{1}));
    const Expression h = BinaryExpressionExp(
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("r.id")),
        BinaryOperation::kGreaterThan, slot);
    EXPECT_FALSE(rule_detail::HavingConjunctRejectsUnmatchedGroup(h));
  }

  // Eliminating a TRUE selection over a filtered kDerivedPlan preserves its
  // scan_filter on the imported root (even when multi-relation, via wrapper).
  {
    Memo m;
    (void)m.Build({"a", "b"});
    const GroupId src = m.EnsureDerivedGroup({"a", "b"}, "src_dp");
    const Plan vp = std::make_shared<ValuesPlan>(
        Schema("a", {Column("x", ValueType::kInt64)}), std::vector<Row>{});
    m.AddExpression(
        src, {.operation = LogicalOperator::kDerivedPlan, .derived_plan = vp});
    m.Get(src).filter = EqExp("a.x", Value(int64_t{1}));
    const GroupId sel = m.EnsureDerivedGroup({"a", "b"}, "sel_true_dp");
    m.AddExpression(sel, {.operation = LogicalOperator::kSelection,
                          .children = {src},
                          .predicate = ConstantValueExp(Value(true))});
    ASSIGN_OR_ASSERT_FAIL(normalize::NormalizedMemoRoot, norm,
                          normalize::NormalizeMemoRoot(m, sel));
    EXPECT_TRUE(RboPassFired(norm, "simplify_selections_and_joins"));
    const Group& rg = m.Get(norm.root);
    ASSERT_FALSE(rg.expressions.empty());
    const Expression surviving =
        rg.filter ? rg.filter
                  : (rg.expressions.front().operation ==
                                 LogicalOperator::kSelection &&
                             rg.expressions.front().predicate.has_value()
                         ? *rg.expressions.front().predicate
                         : nullptr);
    ASSERT_NE(surviving, nullptr);
    EXPECT_NE(surviving->ToString().find("a.x"), std::string::npos);
    EXPECT_NE(surviving->ToString().find("1"), std::string::npos);
  }
}

TEST(CascadesTest, CardinalityOracleAndCeFeedbackAffectLocalCostAndExplain) {
  const std::string db_name = "ce_fb_cost_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, tbl,
        db->CreateTable(w, Schema("Items", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})));
    for (int i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({Value(i), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext st = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(st, "Items"));
    ASSERT_SUCCESS(st.PreCommit());
  }

  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("Items"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Items"));
  RuleContext base_rc;
  base_rc.transaction = &ctx;
  base_rc.tables = {{"it", tbl}};
  base_rc.statistics = {{"it", stats}};

  auto run_scan = [&](const RuleContext& rc, bool sample_barrier = false,
                      Expression filter = nullptr) {
    Memo m;
    const GroupId g = m.Build({"it"});
    if (filter) {
      (void)m.MergeScanFilter(g, std::move(filter));
    }
    m.Get(g).sample_barrier = sample_barrier;
    const RuleSet empty_rules;
    SearchEngine eng(std::move(m), empty_rules);
    return eng.Optimize(g, PhysicalProperties{}, DefaultImplementationRules(),
                        rc);
  };

  const auto plain = run_scan(base_rc);
  ASSERT_TRUE(plain.has_value());

  // cardinality_oracle changes local_cost and populates estimated_rows.
  RuleContext oracle_rc = base_rc;
  oracle_rc.cardinality_oracle = [](const std::vector<std::string>&) {
    return std::optional<double>(50000.0);
  };
  const auto with_oracle = run_scan(oracle_rc);
  ASSERT_TRUE(with_oracle.has_value());
  EXPECT_GT(with_oracle->cost, plain->cost);
  ASSERT_TRUE(with_oracle->plan->ExplainInfo().estimated_rows.has_value());
  EXPECT_DOUBLE_EQ(*with_oracle->plan->ExplainInfo().estimated_rows, 50000.0);

  // CeFeedbackCache canonical key: aliased `it=Items` -> `items#0`.
  feedback::CeFeedbackCache cache;
  const std::vector<feedback::RelationInstance> single_inst{
      {.alias = "it",
       .physical_table = "Items",
       .layout_generation = tbl->LayoutGeneration()}};
  const auto scan_key = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), single_inst, {});
  ASSERT_TRUE(scan_key.has_value());
  cache.Record(*scan_key, 10.0, 40000.0);
  const Expression filt = EqExp("it.k", Value(int64_t{3}));
  const std::vector<Expression> filt_vec{filt};
  const auto fscan_key = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), single_inst, filt_vec);
  ASSERT_TRUE(fscan_key.has_value());
  cache.Record(*fscan_key, 1.0, 1234.0);

  RuleContext fb_rc = base_rc;
  fb_rc.ce_feedback = &cache;
  const auto with_fb = run_scan(fb_rc);
  ASSERT_TRUE(with_fb.has_value());
  EXPECT_GT(with_fb->cost, plain->cost);
  EXPECT_DOUBLE_EQ(with_fb->estimated_rows, 40000.0);

  const auto with_fb_filt = run_scan(fb_rc, false, filt);
  ASSERT_TRUE(with_fb_filt.has_value());
  EXPECT_DOUBLE_EQ(with_fb_filt->estimated_rows, 1234.0);

  // kSelection hits CeFeedbackCache unless sample_barrier is set on the group.
  {
    const Expression spred = EqExp("it.v", Value(int64_t{5}));
    const std::vector<Expression> spred_vec{spred};
    const auto skey = feedback::BuildCanonicalFeedbackKey(
        static_cast<uint8_t>(LogicalOperator::kSelection), single_inst,
        spred_vec);
    ASSERT_TRUE(skey.has_value());
    feedback::CeFeedbackCache sel_cache;
    sel_cache.Record(*skey, 1.0, 3210.0);
    RuleContext src = base_rc;
    src.ce_feedback = &sel_cache;
    auto run_sel = [&](bool barrier) {
      Memo sm;
      const GroupId g = sm.Build({"it"});
      const GroupId sg = sm.EnsureDerivedGroup({"it"}, "sel_fb");
      (void)sm.AddExpression(sg, {.operation = LogicalOperator::kSelection,
                                  .children = {g},
                                  .predicate = spred});
      sm.Get(sg).sample_barrier = barrier;
      const RuleSet empty_rules;
      SearchEngine seng(std::move(sm), empty_rules);
      return seng.Optimize(sg, PhysicalProperties{},
                           DefaultImplementationRules(), src);
    };
    const auto sel_hit = run_sel(false);
    const auto sel_skip = run_sel(true);
    ASSERT_TRUE(sel_hit.has_value());
    ASSERT_TRUE(sel_skip.has_value());
    EXPECT_DOUBLE_EQ(sel_hit->estimated_rows, 3210.0);
    EXPECT_NE(sel_skip->estimated_rows, 3210.0);
  }

  // kJoin canonical key joins sorted/deduped conjuncts with "\x1f".
  {
    const Expression c1 = BinaryExpressionExp(
        ColumnValueExp("a.k"), BinaryOperation::kEquals, ColumnValueExp("b.k"));
    const Expression c2 = BinaryExpressionExp(
        ColumnValueExp("a.v"), BinaryOperation::kEquals, ColumnValueExp("b.v"));
    const std::vector<feedback::RelationInstance> jinst{
        {.alias = "x",
         .physical_table = "Items",
         .layout_generation = tbl->LayoutGeneration()},
        {.alias = "y",
         .physical_table = "Items",
         .layout_generation = tbl->LayoutGeneration()}};
    const std::vector<Expression> jconjs{
        BinaryExpressionExp(ColumnValueExp("y.k"), BinaryOperation::kEquals,
                            ColumnValueExp("x.k")),
        BinaryExpressionExp(ColumnValueExp("x.v"), BinaryOperation::kEquals,
                            ColumnValueExp("y.v"))};
    const auto jkey = feedback::BuildCanonicalFeedbackKey(
        static_cast<uint8_t>(LogicalOperator::kJoin), jinst, jconjs);
    ASSERT_TRUE(jkey.has_value());
    cache.Record(*jkey, 10.0, 7777.0);
    RuleContext jrc;
    jrc.transaction = &ctx;
    jrc.tables = {{"a", tbl}, {"b", tbl}};
    jrc.statistics = {{"a", stats}, {"b", stats}};
    jrc.ce_feedback = &cache;
    Memo jm;
    const GroupId jg =
        jm.Build({"a", "b"}, {{c2, {"a", "b"}}, {c1, {"a", "b"}}});
    const RuleSet empty_rules;
    SearchEngine jeng(std::move(jm), empty_rules);
    const auto jbest = jeng.Optimize(jg, PhysicalProperties{},
                                     DefaultImplementationRules(), jrc);
    ASSERT_TRUE(jbest.has_value());
    EXPECT_DOUBLE_EQ(jbest->estimated_rows, 7777.0);

    // Under default rules, push_projection_through_join (join-project-join:)
    // must inherit base cardinality so upward CE feedback cannot be dodged via
    // a tagged clone.
    Memo pm;
    const GroupId pjg =
        pm.Build({"a", "b"}, {{c2, {"a", "b"}}, {c1, {"a", "b"}}});
    const GroupId pg = pm.EnsureDerivedGroup({"a", "b"}, "project");
    (void)pm.AddExpression(
        pg, {.operation = LogicalOperator::kProjection,
             .children = {pjg},
             .target_list = {NamedExpression("ak", ColumnValueExp("a.k")),
                             NamedExpression("bk", ColumnValueExp("b.k"))}});
    SearchEngine peng(std::move(pm), RuleSet::Default());
    peng.ExploreForTest(pg);
    bool saw_proj_join = false;
    for (GroupId gid = 0; gid < peng.GetMemo().GroupCount(); ++gid) {
      const Group& grp = peng.GetMemo().Get(gid);
      if (grp.tag.starts_with("join-project-join:")) {
        saw_proj_join = true;
        EXPECT_TRUE(grp.HasBaseCardinality()) << grp.tag;
      }
    }
    EXPECT_TRUE(saw_proj_join);
    const auto pbest = peng.Optimize(pg, PhysicalProperties{},
                                     DefaultImplementationRules(), jrc);
    ASSERT_TRUE(pbest.has_value());
    EXPECT_DOUBLE_EQ(pbest->estimated_rows, 7777.0);

    // A tagged non-base-cardinality join (e.g. ojoin_limited_left:) must NOT
    // receive base-join feedback, even after push_projection_through_join.
    Memo lm;
    (void)lm.Build({"a", "b"}, {{c2, {"a", "b"}}, {c1, {"a", "b"}}});
    const GroupId la = lm.EnsureGroup({"a"});
    const GroupId lb = lm.EnsureGroup({"b"});
    const GroupId lj =
        lm.EnsureDerivedGroup({"a", "b"}, "ojoin_limited_left:test");
    (void)lm.AddExpression(
        lj, {.operation = LogicalOperator::kJoin,
             .children = {la, lb},
             .predicate = BinaryExpressionExp(c1, BinaryOperation::kAnd, c2)});
    const GroupId lp = lm.EnsureDerivedGroup({"a", "b"}, "lim_project");
    (void)lm.AddExpression(
        lp, {.operation = LogicalOperator::kProjection,
             .children = {lj},
             .target_list = {NamedExpression("ak", ColumnValueExp("a.k")),
                             NamedExpression("bk", ColumnValueExp("b.k"))}});
    SearchEngine leng(std::move(lm), RuleSet::Default());
    leng.ExploreForTest(lp);
    for (GroupId gid = 0; gid < leng.GetMemo().GroupCount(); ++gid) {
      const Group& grp = leng.GetMemo().Get(gid);
      if (grp.tag.starts_with("join-project-join:")) {
        EXPECT_FALSE(grp.HasBaseCardinality()) << grp.tag;
      }
    }
    const auto lbest = leng.Optimize(lp, PhysicalProperties{},
                                     DefaultImplementationRules(), jrc);
    ASSERT_TRUE(lbest.has_value());
    EXPECT_NE(lbest->estimated_rows, 7777.0);
  }

  // Non-inner join (kAntiJoin) must not feed output-row cardinality_override
  // into ProductPlan's match_rows (which would invert 0 -> left_rows).
  {
    const ImplementationRule* anti_rule = nullptr;
    for (const auto& r : DefaultImplementationRules().Rules()) {
      if (r.Name() == "hash_join") {
        anti_rule = &r;
        break;
      }
    }
    ASSERT_NE(anti_rule, nullptr);
    Memo am;
    (void)am.Build({"a", "b"});
    const GroupId ga = am.EnsureGroup({"a"});
    const GroupId gb = am.EnsureGroup({"b"});
    const GroupId gag = am.EnsureDerivedGroup({"a", "b"}, "aj");
    const LogicalExpression ale{
        .operation = LogicalOperator::kAntiJoin,
        .children = {ga, gb},
        .predicate =
            BinaryExpressionExp(ColumnValueExp("a.k"), BinaryOperation::kEquals,
                                ColumnValueExp("b.k"))};
    const Plan pa = std::make_shared<ValuesPlan>(
        Schema("a", {Column("k", ValueType::kInt64)}),
        std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})});
    const Plan pb = std::make_shared<ValuesPlan>(
        Schema("b", {Column("k", ValueType::kInt64)}),
        std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})});
    RuleContext arc;
    arc.transaction = &ctx;
    const auto base_alts =
        anti_rule->Apply(am, gag, ale,
                         {BestPlan{.plan = pa, .estimated_rows = 100.0},
                          BestPlan{.plan = pb, .estimated_rows = 100.0}},
                         PhysicalProperties{}, arc);
    arc.cardinality_override = 0.0;
    const auto ov_alts =
        anti_rule->Apply(am, gag, ale,
                         {BestPlan{.plan = pa, .estimated_rows = 100.0},
                          BestPlan{.plan = pb, .estimated_rows = 100.0}},
                         PhysicalProperties{}, arc);
    ASSERT_FALSE(base_alts.empty());
    ASSERT_FALSE(ov_alts.empty());
    EXPECT_EQ(ov_alts.front().plan->EmitRowCount(),
              base_alts.front().plan->EmitRowCount());
  }

  // Memo::Degraded() surfaces in SearchIncomplete() and fallback_reason.
  {
    Memo dm(/*expression_cap=*/4);
    const GroupId g = dm.Build({"it"});
    const GroupId cap_g = dm.EnsureDerivedGroup({"it"}, "cap");
    for (int i = 0; i < 8; ++i) {
      (void)dm.TryAddExpression(
          cap_g, {.operation = LogicalOperator::kSelection,
                  .children = {g},
                  .predicate = EqExp("it.k", Value(int64_t{i}))});
    }
    ASSERT_TRUE(dm.Degraded());
    const RuleSet empty_rules;
    SearchEngine deng(std::move(dm), empty_rules);
    const auto dbest = deng.Optimize(g, PhysicalProperties{},
                                     DefaultImplementationRules(), base_rc);
    ASSERT_TRUE(dbest.has_value());
    EXPECT_TRUE(dbest->plan->SearchIncomplete());
    EXPECT_EQ(dbest->plan->ExplainInfo().fallback_reason, "memo_degraded");
  }

  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, JoinCeUnmeasuredEquiKeysUseBoundedSelectivity) {
  const Schema sa("a", {Column("k", ValueType::kInt64)});
  const Schema sb("b", {Column("k", ValueType::kInt64)});
  const Schema su("u", {Column("k", ValueType::kInt64,
                               Constraint(Constraint::kPrimaryKey))});
  auto ta = std::make_shared<Table>(sa, 1);
  auto tb = std::make_shared<Table>(sb, 2);
  auto tu = std::make_shared<Table>(su, 3);
  auto unmeas_a = std::make_shared<TableStatistics>(sa);
  unmeas_a->Assign(1000, {ColumnStats(ValueType::kInt64)}, 0, false);
  auto unmeas_b = std::make_shared<TableStatistics>(sb);
  unmeas_b->Assign(500, {ColumnStats(ValueType::kInt64)}, 0, false);
  auto unmeas_u = std::make_shared<TableStatistics>(su);
  unmeas_u->Assign(500, {ColumnStats(ValueType::kInt64)}, 0, false);
  auto meas_b = std::make_shared<TableStatistics>(sb);
  meas_b->Assign(500,
                 {ColumnStats::FromRawParts(ValueType::kInt64, 500, 0, 250, {},
                                            {}, {}, {}, 0.0)},
                 0, true);

  const auto run_join = [&](const std::string& rname, const Schema& rsc,
                            const std::shared_ptr<Table>& rt,
                            const std::shared_ptr<TableStatistics>& rst) {
    Memo memo;
    (void)memo.Build({"a", rname});
    memo.SetTableSchemas({{"a", sa}, {rname, rsc}});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gr = memo.EnsureGroup({rname});
    const GroupId jg = memo.EnsureDerivedGroup({"a", rname}, "j");
    memo.AddExpression(
        jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {ga, gr},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("a", "k")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName(rname, "k")))});
    RuleContext ctx;
    ctx.tables = {{"a", ta}, {rname, rt}};
    ctx.statistics = {{"a", unmeas_a}, {rname, rst}};
    const RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);
    return search.Optimize(jg, PhysicalProperties{},
                           DefaultImplementationRules(), ctx);
  };

  const auto both_unmeas = run_join("b", sb, tb, unmeas_b);
  const auto one_meas = run_join("b", sb, tb, meas_b);
  const auto uniq_unmeas = run_join("u", su, tu, unmeas_u);

  ASSERT_TRUE(both_unmeas.has_value());
  ASSERT_TRUE(one_meas.has_value());
  ASSERT_TRUE(uniq_unmeas.has_value());
  EXPECT_DOUBLE_EQ(both_unmeas->estimated_rows, 5000.0);
  EXPECT_DOUBLE_EQ(one_meas->estimated_rows, 2000.0);
  EXPECT_DOUBLE_EQ(uniq_unmeas->estimated_rows, 500.0);
}

TEST(CascadesTest, JoinCePkFkUsesBaseDomainNdvAndCompositeDropsFakeFloor) {
  const Schema dim_sc("dim", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey))});
  const Schema fact_sc("fact", {Column("dim_id", ValueType::kInt64)});
  auto dim_tbl = std::make_shared<Table>(dim_sc, 1);
  auto fact_tbl = std::make_shared<Table>(fact_sc, 2);
  fact_tbl->SetForeignKeys({TableForeignKey{.name = {},
                                            .child_columns = {"dim_id"},
                                            .parent_table = "dim",
                                            .parent_columns = {"id"},
                                            .enforced = true}});
  auto dim_st = std::make_shared<TableStatistics>(dim_sc);
  dim_st->Assign(
      10,
      {ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true, false,
                                 /*base_domain_ndv=*/1000)},
      0, true);
  auto fact_st = std::make_shared<TableStatistics>(fact_sc);
  fact_st->Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 95, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true, false,
                                 /*base_domain_ndv=*/1000)},
      0, true);
  Memo memo;
  (void)memo.Build({"fact", "dim"});
  memo.SetTableSchemas({{"fact", fact_sc}, {"dim", dim_sc}});
  const GroupId gf = memo.EnsureGroup({"fact"});
  const GroupId gd = memo.EnsureGroup({"dim"});
  const GroupId jg = memo.EnsureDerivedGroup({"fact", "dim"}, "pkfk");
  memo.AddExpression(
      jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                            .children = {gf, gd},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("fact", "dim_id")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("dim", "id")))});
  RuleContext ctx;
  ctx.tables = {{"fact", fact_tbl}, {"dim", dim_tbl}};
  ctx.statistics = {{"fact", fact_st}, {"dim", dim_st}};
  const RuleSet empty_rules;
  SearchEngine search(std::move(memo), empty_rules);

  const auto pkfk = search.Optimize(jg, PhysicalProperties{},
                                    DefaultImplementationRules(), ctx);

  ASSERT_TRUE(pkfk.has_value());
  EXPECT_DOUBLE_EQ(pkfk->estimated_rows, 1.0);

  const auto run_pkfk_bounds = [&](int64_t lo, int64_t hi) {
    auto ds = std::make_shared<TableStatistics>(dim_sc);
    ds->Assign(
        1,
        {ColumnStats::FromRawParts(
            ValueType::kInt64, 1, 0, 1, {},
            {ValueFrequency{.value = Value(lo), .count = 1}},
            {ValueFrequency{.value = Value(hi), .count = 1}}, {}, 0.0, 0.0, 0.0,
            8.0, 0, false, true, false, /*base_domain_ndv=*/1000)},
        0, true);
    auto fs = std::make_shared<TableStatistics>(fact_sc);
    fs->Assign(
        100,
        {ColumnStats::FromRawParts(
            ValueType::kInt64, 100, 0, 1, {},
            {ValueFrequency{.value = Value(lo), .count = 1}},
            {ValueFrequency{.value = Value(hi), .count = 1}}, {}, 0.0, 0.0, 0.0,
            8.0, 0, false, true, false, /*base_domain_ndv=*/1000)},
        0, true);
    Memo pm;
    (void)pm.Build({"fact", "dim"});
    pm.SetTableSchemas({{"fact", fact_sc}, {"dim", dim_sc}});
    const GroupId pg = pm.EnsureDerivedGroup({"fact", "dim"}, "pkfk_b");
    pm.AddExpression(
        pg, LogicalExpression{
                .operation = LogicalOperator::kJoin,
                .children = {pm.EnsureGroup({"fact"}), pm.EnsureGroup({"dim"})},
                .predicate = BinaryExpressionExp(
                    ColumnValueExp(ColumnName("fact", "dim_id")),
                    BinaryOperation::kEquals,
                    ColumnValueExp(ColumnName("dim", "id")))});
    RuleContext pctx;
    pctx.tables = {{"fact", fact_tbl}, {"dim", dim_tbl}};
    pctx.statistics = {{"fact", fs}, {"dim", ds}};
    SearchEngine ps(std::move(pm), empty_rules);
    return ps.Optimize(pg, PhysicalProperties{}, DefaultImplementationRules(),
                       pctx);
  };
  const auto unpinned = run_pkfk_bounds(1, 100);
  const auto pinned = run_pkfk_bounds(5, 5);
  ASSERT_TRUE(unpinned && pinned);
  EXPECT_DOUBLE_EQ(unpinned->estimated_rows, 1.0);
  EXPECT_DOUBLE_EQ(pinned->estimated_rows, 100.0);

  const Schema sa(
      "a", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  const Schema sb(
      "b", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  auto ta = std::make_shared<Table>(sa, 3);
  auto tb = std::make_shared<Table>(sb, 4);
  auto sta = std::make_shared<TableStatistics>(sa);
  auto stb = std::make_shared<TableStatistics>(sb);
  sta->Assign(100,
              {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                         {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                         {}, {}, 0.0)},
              0, true);
  stb->Assign(100,
              {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                         {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                         {}, {}, 0.0)},
              0, true);
  Memo cm;
  (void)cm.Build({"a", "b"});
  cm.SetTableSchemas({{"a", sa}, {"b", sb}});
  const GroupId ga = cm.EnsureGroup({"a"});
  const GroupId gb = cm.EnsureGroup({"b"});
  const GroupId cg = cm.EnsureDerivedGroup({"a", "b"}, "nonuniq_comp");
  cm.AddExpression(
      cg, LogicalExpression{
              .operation = LogicalOperator::kJoin,
              .children = {ga, gb},
              .predicate = BinaryExpressionExp(
                  BinaryExpressionExp(ColumnValueExp(ColumnName("a", "k1")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("b", "k1"))),
                  BinaryOperation::kAnd,
                  BinaryExpressionExp(ColumnValueExp(ColumnName("a", "k2")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("b", "k2"))))});
  RuleContext cctx;
  cctx.tables = {{"a", ta}, {"b", tb}};
  cctx.statistics = {{"a", sta}, {"b", stb}};
  SearchEngine csearch(std::move(cm), empty_rules);

  const auto comp = csearch.Optimize(cg, PhysicalProperties{},
                                     DefaultImplementationRules(), cctx);

  ASSERT_TRUE(comp.has_value());
  EXPECT_LT(comp->estimated_rows, 50.0);
}

namespace {

// A 73000-day calendar (`yr = sk / 365`, `dom = sk % 30`) referenced by a fact
// table whose keys cover only the 1825 days [4000, 5825), 10 rows per day and
// every fifth row NULL. Returns the PK-FK join estimate under `dim_filter`.
double CalendarFactJoinRows(const Expression& dim_filter) {
  const Schema dim_sc(
      "cal",
      {Column("sk", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("yr", ValueType::kInt64), Column("dom", ValueType::kInt64)});
  const Schema fact_sc("sales", {Column("day", ValueType::kInt64)});
  auto dim_tbl = std::make_shared<Table>(dim_sc, 1);
  auto fact_tbl = std::make_shared<Table>(fact_sc, 2);
  fact_tbl->SetForeignKeys({TableForeignKey{.name = {},
                                            .child_columns = {"day"},
                                            .parent_table = "cal",
                                            .parent_columns = {"sk"},
                                            .enforced = false}});
  StreamingStatsCollector dim_rows(dim_sc);
  auto dim_sample = std::make_shared<RowSampleData>();
  for (int64_t sk = 0; sk < 73000; ++sk) {
    const Row row({Value(sk), Value(sk / 365), Value(sk % 30)});
    dim_rows.AddRow(row);
    if (sk % 18 == 0) {
      dim_sample->rows.push_back(row);
    }
  }
  auto dim_st = std::make_shared<TableStatistics>(dim_sc);
  dim_st->Assign(73000, dim_rows.FinishStats(), 0, true, std::move(dim_sample));
  StreamingStatsCollector fact_rows(fact_sc);
  for (int64_t i = 0; i < 22810; ++i) {
    fact_rows.AddRow(
        Row({i % 5 == 4 ? Value() : Value(int64_t{4000} + (i % 1825))}));
  }
  auto fact_st = std::make_shared<TableStatistics>(fact_sc);
  fact_st->Assign(22810, fact_rows.FinishStats(), 0, true);
  Memo memo;
  (void)memo.Build({"sales", "cal"});
  memo.SetTableSchemas({{"sales", fact_sc}, {"cal", dim_sc}});
  const GroupId gf = memo.EnsureGroup({"sales"});
  const GroupId gd = memo.EnsureGroup({"cal"});
  memo.Get(gd).filter = dim_filter;
  const GroupId jg = memo.EnsureDerivedGroup({"sales", "cal"}, "cal_overlap");
  memo.AddExpression(
      jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                            .children = {gf, gd},
                            .predicate = BinaryExpressionExp(
                                ColumnValueExp(ColumnName("sales", "day")),
                                BinaryOperation::kEquals,
                                ColumnValueExp(ColumnName("cal", "sk")))});
  RuleContext ctx;
  ctx.tables = {{"sales", fact_tbl}, {"cal", dim_tbl}};
  ctx.statistics = {{"sales", fact_st}, {"cal", dim_st}};
  const RuleSet empty_rules;
  SearchEngine search(std::move(memo), empty_rules);
  const auto best = search.Optimize(jg, PhysicalProperties{},
                                    DefaultImplementationRules(), ctx);
  return best.has_value() ? best->estimated_rows
                          : std::numeric_limits<double>::quiet_NaN();
}

}  // namespace

TEST(CascadesTest, PkFkJoinCountsFactRowsInsideTheFilteredKeyRange) {
  // 1999 non-NULL rows per 365 days of the fact domain [4000, 5825).
  const double per_year = 18248.0 * 365.0 / 1825.0;

  const double year = CalendarFactJoinRows(EqExp("cal.yr", Value(int64_t{13})));
  const double residue =
      CalendarFactJoinRows(EqExp("cal.dom", Value(int64_t{7})));
  const double disjoint =
      CalendarFactJoinRows(EqExp("cal.yr", Value(int64_t{150})));

  // Year 13 is sk [4745, 5110), inside the fact domain: ~1/5 of the fact
  // table, not the 365/73000 share the whole calendar would give it.
  EXPECT_GT(year, 0.75 * per_year);
  EXPECT_LT(year, 1.3 * per_year);
  // An independent filter keeps the uniform 1/D estimate (~608 rows).
  EXPECT_GT(residue, 0.75 * 18248.0 / 30.0);
  EXPECT_LT(residue, 1.3 * 18248.0 / 30.0);
  // Year 150 never meets a fact row; the estimate stays finite and tiny.
  EXPECT_TRUE(std::isfinite(disjoint));
  EXPECT_LE(disjoint, 5.0);
}

TEST(CascadesTest, JoinCeCompositeUniqueUsesUnfilteredBaseStatsAndCapsRows) {
  const std::string prefix = "cascades_comp_base_" + RandomString();
  auto db = Database::Create(prefix).MoveValue();
  const Schema sa(
      "a", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  const Schema sb(
      "b", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("f", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->CreateTable(tx, sb));
    for (int i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(tb.Insert(tx.txn_, Row({Value(int64_t{i % 20}),
                                             Value(int64_t{i / 20}),
                                             Value(int64_t{i < 10 ? 1 : 0})}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "b", IndexSchema("ub_k1k2", {0, 1}, {})));
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "b"));
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, tx.GetTable("b"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stb,
                          tx.GetStats("b"));
    auto ta = std::make_shared<Table>(sa, 99);
    auto sta = std::make_shared<TableStatistics>(sa);
    sta->Assign(200,
                {ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 20, {},
                                           {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 20, {},
                                           {}, {}, {}, 0.0)},
                0, true);
    Memo memo;
    (void)memo.Build({"a", "b"});
    memo.SetTableSchemas({{"a", sa}, {"b", sb}});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId sb_g = memo.EnsureDerivedGroup({"b"}, "filt_b");
    memo.AddExpression(
        sb_g, LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {gb},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("b", "f")),
                                    BinaryOperation::kEquals,
                                    ConstantValueExp(Value(int64_t{1})))});
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("a", "k1")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("b", "k1"))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("a", "k2")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("b", "k2"))));
    const GroupId j_filt = memo.EnsureDerivedGroup({"a", "b"}, "jf");
    memo.AddExpression(j_filt,
                       LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {ga, sb_g},
                                         .predicate = pred});
    const GroupId j_full = memo.EnsureDerivedGroup({"a", "b"}, "ju");
    memo.AddExpression(j_full,
                       LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {ga, gb},
                                         .predicate = pred});
    RuleContext ctx;
    ctx.tables = {{"a", ta}, {"b", tb}};
    ctx.statistics = {{"a", sta}, {"b", stb}};
    const RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);

    const auto filt_best = search.Optimize(j_filt, PhysicalProperties{},
                                           DefaultImplementationRules(), ctx);
    const auto full_best = search.Optimize(j_full, PhysicalProperties{},
                                           DefaultImplementationRules(), ctx);

    ASSERT_TRUE(filt_best.has_value());
    ASSERT_TRUE(full_best.has_value());
    // Filtered b has ~10 rows; base b has 400 rows (1/400, NOT 1/10 = 0.1).
    EXPECT_LT(filt_best->estimated_rows, 100.0);
    // Unfiltered join is capped by |a| = 200 because b(k1, k2) is UNIQUE.
    EXPECT_LE(full_best->estimated_rows, 200.0);
    ASSERT_SUCCESS(tx.Abort());
  }
  db->DeleteAll();
}

TEST(CascadesTest, JoinCeDeduplicatesTransitiveEquivalenceClassKeys) {
  const Schema sa("a", {Column("x", ValueType::kInt64)});
  const Schema sb("b", {Column("x", ValueType::kInt64)});
  const Schema sc("c", {Column("x", ValueType::kInt64)});
  auto ta = std::make_shared<Table>(sa, 1);
  auto tb = std::make_shared<Table>(sb, 2);
  auto tc = std::make_shared<Table>(sc, 3);
  const auto mk_st = [](const Schema& s) {
    auto st = std::make_shared<TableStatistics>(s);
    st->Assign(1000,
               {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 100, {},
                                          {}, {}, {}, 0.0)},
               0, true);
    return st;
  };
  const auto run = [&](bool add_redundant_eq) {
    Memo memo;
    (void)memo.Build({"a", "b", "c"});
    memo.SetTableSchemas({{"a", sa}, {"b", sb}, {"c", sc}});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId gc = memo.EnsureGroup({"c"});
    const GroupId gab = memo.EnsureDerivedGroup({"a", "b"}, "ab");
    memo.AddExpression(
        gab, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {ga, gb},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("a", "x")),
                                   BinaryOperation::kEquals,
                                   ColumnValueExp(ColumnName("b", "x")))});
    Expression pred = BinaryExpressionExp(ColumnValueExp(ColumnName("a", "x")),
                                          BinaryOperation::kEquals,
                                          ColumnValueExp(ColumnName("c", "x")));
    if (add_redundant_eq) {
      pred = BinaryExpressionExp(
          pred, BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp(ColumnName("b", "x")),
                              BinaryOperation::kEquals,
                              ColumnValueExp(ColumnName("c", "x"))));
    }
    const GroupId gabc = memo.EnsureDerivedGroup({"a", "b", "c"}, "abc");
    memo.AddExpression(gabc,
                       LogicalExpression{.operation = LogicalOperator::kJoin,
                                         .children = {gab, gc},
                                         .predicate = pred});
    RuleContext ctx;
    ctx.tables = {{"a", ta}, {"b", tb}, {"c", tc}};
    ctx.statistics = {{"a", mk_st(sa)}, {"b", mk_st(sb)}, {"c", mk_st(sc)}};
    const RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);
    return search.Optimize(gabc, PhysicalProperties{},
                           DefaultImplementationRules(), ctx);
  };

  const auto single = run(false);
  const auto cyclic = run(true);

  ASSERT_TRUE(single.has_value());
  ASSERT_TRUE(cyclic.has_value());
  EXPECT_DOUBLE_EQ(cyclic->estimated_rows, single->estimated_rows);
}

TEST(CascadesTest, JoinCeDomainSemiAntiOuterMarkSingleAndResiduals) {
  const Schema sa(
      "a", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema sb(
      "b", {Column("k", ValueType::kInt64), Column("lo", ValueType::kInt64),
            Column("hi", ValueType::kInt64)});
  auto ta = std::make_shared<Table>(sa, 1);
  auto tb = std::make_shared<Table>(sb, 2);
  auto sta = std::make_shared<TableStatistics>(sa);
  sta->Assign(100,
              {ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                         {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 100, 0, 100, {}, {},
                                         {}, {}, 0.0)},
              0, true);
  // 1000 right rows concentrated on only 5 distinct keys (200 dupes each).
  auto stb = std::make_shared<TableStatistics>(sb);
  stb->Assign(1000,
              {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 5, {}, {},
                                         {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 100, {},
                                         {}, {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 100, {},
                                         {}, {}, {}, 0.0)},
              0, true);
  const auto run_op = [&](LogicalOperator op, uint8_t jt,
                          const Expression& pred,
                          const std::shared_ptr<TableStatistics>& ls,
                          const std::shared_ptr<TableStatistics>& rs) {
    Memo memo;
    (void)memo.Build({"a", "b"});
    memo.SetTableSchemas({{"a", sa}, {"b", sb}});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId jg = memo.EnsureDerivedGroup({"a", "b"}, "op");
    memo.AddExpression(jg, LogicalExpression{.operation = op,
                                             .children = {ga, gb},
                                             .predicate = pred,
                                             .join_type = jt});
    RuleContext ctx;
    ctx.tables = {{"a", ta}, {"b", tb}};
    ctx.statistics = {{"a", ls}, {"b", rs}};
    const RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);
    return search.Optimize(jg, PhysicalProperties{},
                           DefaultImplementationRules(), ctx);
  };
  const Expression eq = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "k")));
  const Expression lt = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "x")), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("b", "lo")));
  const Expression ne = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "x")), BinaryOperation::kNotEquals,
      ColumnValueExp(ColumnName("b", "lo")));
  const Expression between = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("a", "x")),
                          BinaryOperation::kGreaterThanEquals,
                          ColumnValueExp(ColumnName("b", "lo"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("a", "x")),
                          BinaryOperation::kLessThanEquals,
                          ColumnValueExp(ColumnName("b", "hi"))));

  // Skewed MCV semi-join: 900 rows of key 1 (absent in b), 100 rows of key 999
  // (1000 copies in b).
  auto skew_a = std::make_shared<TableStatistics>(sa);
  skew_a->Assign(
      1000,
      {ColumnStats::FromRawParts(
           ValueType::kInt64, 1000, 0, 2, {}, {}, {},
           {ValueFrequency{.value = Value(int64_t{1}), .count = 900},
            ValueFrequency{.value = Value(int64_t{999}), .count = 100}},
           0.0),
       ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 10, {}, {}, {}, {},
                                 0.0)},
      0, true);
  auto skew_b = std::make_shared<TableStatistics>(sb);
  skew_b->Assign(
      1000,
      {ColumnStats::FromRawParts(
           ValueType::kInt64, 1000, 0, 1, {}, {}, {},
           {ValueFrequency{.value = Value(int64_t{999}), .count = 1000}}, 0.0),
       ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 10, {}, {}, {}, {},
                                 0.0),
       ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 10, {}, {}, {}, {},
                                 0.0)},
      0, true);

  const auto semi = run_op(LogicalOperator::kSemiJoin, 0, eq, sta, stb);
  const auto anti = run_op(LogicalOperator::kAntiJoin, 0, eq, sta, stb);
  const auto left_j = run_op(LogicalOperator::kOuterJoin, 0, eq, sta, stb);
  const auto right_j = run_op(LogicalOperator::kOuterJoin, 1, eq, sta, stb);
  const auto full_j = run_op(LogicalOperator::kOuterJoin, 2, eq, sta, stb);
  const auto mark_j =
      run_op(LogicalOperator::kJoin, static_cast<uint8_t>(JoinKind::kMark), eq,
             sta, stb);
  const auto single_j =
      run_op(LogicalOperator::kJoin, static_cast<uint8_t>(JoinKind::kSingle),
             eq, sta, stb);
  const auto skew_semi =
      run_op(LogicalOperator::kSemiJoin, 0, eq, skew_a, skew_b);
  const auto res_lt = run_op(LogicalOperator::kJoin, 0, lt, sta, stb);
  const auto res_ne = run_op(LogicalOperator::kJoin, 0, ne, sta, stb);
  const auto res_bw = run_op(LogicalOperator::kJoin, 0, between, sta, stb);

  ASSERT_TRUE(semi && anti && left_j && right_j && full_j && mark_j &&
              single_j && skew_semi && res_lt && res_ne && res_bw);
  EXPECT_DOUBLE_EQ(semi->estimated_rows, 5.0);
  EXPECT_DOUBLE_EQ(anti->estimated_rows, 95.0);
  EXPECT_DOUBLE_EQ(left_j->estimated_rows, 1095.0);
  EXPECT_DOUBLE_EQ(right_j->estimated_rows, 1000.0);
  EXPECT_DOUBLE_EQ(full_j->estimated_rows, 1095.0);
  EXPECT_DOUBLE_EQ(mark_j->estimated_rows, 100.0);
  EXPECT_DOUBLE_EQ(single_j->estimated_rows, 100.0);
  EXPECT_DOUBLE_EQ(skew_semi->estimated_rows, 100.0);
  EXPECT_DOUBLE_EQ(res_lt->estimated_rows, 33334.0);
  // Measured `a.b != b.b` uses 1 - EstimateJoinMatches / (|A|*|B|) = 0.99.
  EXPECT_DOUBLE_EQ(res_ne->estimated_rows, 99000.0);
  EXPECT_DOUBLE_EQ(res_bw->estimated_rows, 10000.0);

  auto stb_null = std::make_shared<TableStatistics>(sb);
  stb_null->Assign(
      10,
      {ColumnStats::FromRawParts(ValueType::kInt64, 9, 1, 5, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {}, {}, {}, {},
                                 0.0),
       ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {}, {}, {}, {},
                                 0.0)},
      0, true);
  auto stb_unmeas_null = std::make_shared<TableStatistics>(sb);
  stb_unmeas_null->Assign(
      10,
      {ColumnStats::FromRawParts(ValueType::kInt64, 9, 1, 5, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, false),
       ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {}, {}, {}, {},
                                 0.0),
       ColumnStats::FromRawParts(ValueType::kInt64, 10, 0, 10, {}, {}, {}, {},
                                 0.0)},
      0, false);
  auto stb_empty_null = std::make_shared<TableStatistics>(sb);
  stb_empty_null->Assign(
      0,
      {ColumnStats::FromRawParts(ValueType::kInt64, 0, 1, 0, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats(ValueType::kInt64), ColumnStats(ValueType::kInt64)},
      0, true);
  const auto naa_jt = static_cast<uint8_t>(JoinKind::kNullAwareAnti);
  const Expression eq_and_lt =
      BinaryExpressionExp(eq, BinaryOperation::kAnd, lt);
  const Expression ns_eq = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kIsNotDistinctFrom,
      ColumnValueExp(ColumnName("b", "k")));
  const auto naa_plain =
      run_op(LogicalOperator::kAntiJoin, naa_jt, eq, sta, stb_null);
  const auto naa_res =
      run_op(LogicalOperator::kAntiJoin, naa_jt, eq_and_lt, sta, stb_null);
  const auto naa_ns =
      run_op(LogicalOperator::kAntiJoin, naa_jt, ns_eq, sta, stb_null);
  const auto naa_unmeas =
      run_op(LogicalOperator::kAntiJoin, naa_jt, eq, sta, stb_unmeas_null);
  const auto naa_empty =
      run_op(LogicalOperator::kAntiJoin, naa_jt, eq, sta, stb_empty_null);
  ASSERT_TRUE(naa_plain && naa_res && naa_ns && naa_unmeas && naa_empty);
  EXPECT_DOUBLE_EQ(naa_plain->estimated_rows, 0.0);
  EXPECT_GT(naa_res->estimated_rows, 0.0);
  EXPECT_GT(naa_res->plan->EmitRowCount(), 0U);
  EXPECT_GT(naa_ns->estimated_rows, 0.0);
  EXPECT_GT(naa_unmeas->estimated_rows, 0.0);
  EXPECT_DOUBLE_EQ(naa_empty->estimated_rows, 100.0);
  EXPECT_EQ(naa_empty->plan->EmitRowCount(), 100U);
}

TEST(CascadesTest, LpBoundRequiresFreshLayoutAndExactUpperNorms) {
  const std::string prefix = "cascades_lp_fresh_" + RandomString();
  auto db = Database::Create(prefix).MoveValue();
  const Schema sa(
      "a", {Column("k", ValueType::kInt64), Column("f", ValueType::kInt64)});
  const Schema sb(
      "b", {Column("k", ValueType::kInt64), Column("f", ValueType::kInt64)});
  RowPosition a_pos;
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->CreateTable(tx, sa));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->CreateTable(tx, sb));
    ASSIGN_OR_ASSERT_FAIL(
        RowPosition, pos,
        ta.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})})));
    a_pos = pos;
    ASSERT_SUCCESS(
        tb.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  const auto make_stats = [](const Schema& sc, uint64_t gen, bool exact_upper,
                             size_t ndv, double l2, double linf,
                             std::vector<ValueFrequency> mcvs = {}) {
    auto st = std::make_shared<TableStatistics>(sc);
    st->Assign(100,
               {ColumnStats::FromRawParts(
                    ValueType::kInt64, 100, 0, ndv, {}, {}, {}, std::move(mcvs),
                    0.0, l2, linf, 8.0, 0, exact_upper, /*is_measured=*/true),
                ColumnStats::FromRawParts(
                    ValueType::kInt64, 100, 0, 2, {}, {}, {},
                    {ValueFrequency{.value = Value(int64_t{1}), .count = 10},
                     ValueFrequency{.value = Value(int64_t{0}), .count = 90}},
                    0.0, 0.0, 0.0, 8.0, 0, false, true)},
               gen, true);
    return st;
  };
  const auto run_join =
      [&](const std::shared_ptr<Table>& ta, const std::shared_ptr<Table>& tb,
          const std::shared_ptr<TableStatistics>& sta,
          const std::shared_ptr<TableStatistics>& stb, bool filter_a = false) {
        Memo memo;
        (void)memo.Build({"a", "b"});
        memo.SetTableSchemas({{"a", sa}, {"b", sb}});
        GroupId ga = memo.EnsureGroup({"a"});
        const GroupId gb = memo.EnsureGroup({"b"});
        if (filter_a) {
          const GroupId fa = memo.EnsureDerivedGroup({"a"}, "fa");
          memo.AddExpression(
              fa, LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {ga},
                                    .predicate = BinaryExpressionExp(
                                        ColumnValueExp(ColumnName("a", "f")),
                                        BinaryOperation::kEquals,
                                        ConstantValueExp(Value(int64_t{1})))});
          ga = fa;
        }
        const GroupId jg = memo.EnsureDerivedGroup({"a", "b"}, "j");
        memo.AddExpression(
            jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                                  .children = {ga, gb},
                                  .predicate = BinaryExpressionExp(
                                      ColumnValueExp(ColumnName("a", "k")),
                                      BinaryOperation::kEquals,
                                      ColumnValueExp(ColumnName("b", "k")))});
        RuleContext ctx;
        ctx.tables = {{"a", ta}, {"b", tb}};
        ctx.statistics = {{"a", sta}, {"b", stb}};
        const RuleSet empty_rules;
        SearchEngine search(std::move(memo), empty_rules);
        return search.Optimize(jg, PhysicalProperties{},
                               DefaultImplementationRules(), ctx);
      };

  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, tx.GetTable("a"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, tx.GetTable("b"));
    const uint64_t ga_gen = ta->LayoutGeneration();
    const uint64_t gb_gen = tb->LayoutGeneration();
    ASSERT_NE(ga_gen, 0U);
    ASSERT_NE(gb_gen, 0U);

    // Raw estimate is 100 * 100 / 10 = 1000; exact LpBound L1 * Linf = 100 * 2
    // = 200 (and L2 * L2 = 15 * 15 = 225).
    const auto fresh_exact =
        run_join(ta, tb, make_stats(sa, ga_gen, true, 10, 15.0, 2.0),
                 make_stats(sb, gb_gen, true, 10, 15.0, 2.0));
    const auto not_exact =
        run_join(ta, tb, make_stats(sa, ga_gen, false, 10, 15.0, 2.0),
                 make_stats(sb, gb_gen, false, 10, 15.0, 2.0));
    const auto stale_gen =
        run_join(ta, tb, make_stats(sa, ga_gen + 1, true, 10, 15.0, 2.0),
                 make_stats(sb, gb_gen, true, 10, 15.0, 2.0));
    const auto zero_gen =
        run_join(ta, tb, make_stats(sa, 0, true, 10, 15.0, 2.0),
                 make_stats(sb, gb_gen, true, 10, 15.0, 2.0));
    // Distinct() == NonNullCount() with skewed MCVs and !NormsExactUpper()
    // must NOT trigger the deleted linf = 1.0 shortcut.
    const std::vector<ValueFrequency> hot_mcv{
        ValueFrequency{.value = Value(int64_t{1}), .count = 50}};
    const auto fake_uniq =
        run_join(ta, tb, make_stats(sa, ga_gen, false, 100, 0.0, 0.0, hot_mcv),
                 make_stats(sb, gb_gen, false, 100, 0.0, 0.0, hot_mcv));
    // Filtered subtree (a: 100 -> 10) must use unfiltered base_nn = 100 as l1,
    // not scaled 10 (so L1*Linf = 100 * 5 = 500, NOT 10 * 5 = 50).
    const auto filt_exact =
        run_join(ta, tb, make_stats(sa, ga_gen, true, 10, 30.0, 5.0),
                 make_stats(sb, gb_gen, true, 10, 30.0, 5.0), true);

    ASSERT_TRUE(fresh_exact && not_exact && stale_gen && zero_gen &&
                fake_uniq && filt_exact);
    EXPECT_DOUBLE_EQ(fresh_exact->estimated_rows, 200.0);
    EXPECT_DOUBLE_EQ(not_exact->estimated_rows, 1000.0);
    EXPECT_DOUBLE_EQ(stale_gen->estimated_rows, 1000.0);
    EXPECT_DOUBLE_EQ(zero_gen->estimated_rows, 1000.0);
    EXPECT_GT(fake_uniq->estimated_rows, 100.0);
    EXPECT_DOUBLE_EQ(filt_exact->estimated_rows, 100.0);
    ASSERT_SUCCESS(tx.Abort());
  }
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, tx.GetTable("a"));
    ASSERT_SUCCESS(
        ta->Update(tx.txn_, a_pos, Row({Value(int64_t{2}), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, tx.GetTable("a"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, tx.GetTable("b"));
    ASSERT_TRUE(ta->RowsRewrittenInPlace());
    const auto after_update = run_join(
        ta, tb, make_stats(sa, ta->LayoutGeneration(), true, 10, 15.0, 2.0),
        make_stats(sb, tb->LayoutGeneration(), true, 10, 15.0, 2.0));
    ASSERT_TRUE(after_update.has_value());
    EXPECT_DOUBLE_EQ(after_update->estimated_rows, 1000.0);
    ASSERT_SUCCESS(tx.Abort());
  }
  db->DeleteAll();
}

TEST(CascadesTest, LpBoundAndUniquenessCapGuardCollationCoarsening) {
  const std::string prefix = "cascades_lp_coll_" + RandomString();
  auto db = Database::Create(prefix).MoveValue();
  const Schema sa(
      "a", {Column("k", ValueType::kVarChar, Constraint(Constraint::kUnique))});
  Column b_ci_col("k", ValueType::kVarChar);
  b_ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema sb_ci("b_ci", {b_ci_col});
  const Schema sb_bin("b_bin", {Column("k", ValueType::kVarChar)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->CreateTable(tx, sa));
    ASSIGN_OR_ASSERT_FAIL(Table, tb_ci, db->CreateTable(tx, sb_ci));
    ASSIGN_OR_ASSERT_FAIL(Table, tb_bin, db->CreateTable(tx, sb_bin));
    ASSERT_SUCCESS(ta.Insert(tx.txn_, Row({Value("a")})).GetStatus());
    ASSERT_SUCCESS(ta.Insert(tx.txn_, Row({Value("A")})).GetStatus());
    ASSERT_SUCCESS(tb_ci.Insert(tx.txn_, Row({Value("a")})).GetStatus());
    ASSERT_SUCCESS(tb_bin.Insert(tx.txn_, Row({Value("a")})).GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  const auto run_join = [&](const std::shared_ptr<Table>& ta,
                            const std::shared_ptr<TableStatistics>& sta,
                            const std::string& rname, const Schema& rsc,
                            const std::shared_ptr<Table>& tb,
                            const std::shared_ptr<TableStatistics>& stb) {
    Memo memo;
    (void)memo.Build({"a", rname});
    memo.SetTableSchemas({{"a", sa}, {rname, rsc}});
    const GroupId jg = memo.EnsureDerivedGroup({"a", rname}, "j");
    memo.AddExpression(
        jg,
        LogicalExpression{
            .operation = LogicalOperator::kJoin,
            .children = {memo.EnsureGroup({"a"}), memo.EnsureGroup({rname})},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName(rname, "k")))});
    RuleContext ctx;
    ctx.tables = {{"a", ta}, {rname, tb}};
    ctx.statistics = {{"a", sta}, {rname, stb}};
    const RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);
    return search.Optimize(jg, PhysicalProperties{},
                           DefaultImplementationRules(), ctx);
  };

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ta, tx.GetTable("a"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb_ci, tx.GetTable("b_ci"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb_bin, tx.GetTable("b_bin"));
  auto sta = std::make_shared<TableStatistics>(sa);
  sta->Assign(
      100,
      {ColumnStats::FromRawParts(ValueType::kVarChar, 100, 0, 10, {}, {}, {},
                                 {}, 0.0, 10.0, 1.0, 4.0, 0, true, true)},
      ta->LayoutGeneration(), true);
  auto sta_all_null = std::make_shared<TableStatistics>(sa);
  sta_all_null->Assign(
      5,
      {ColumnStats::FromRawParts(ValueType::kVarChar, 0, 5, 0, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 0.0, 0, true, true)},
      ta->LayoutGeneration(), true);
  auto stb_ci = std::make_shared<TableStatistics>(sb_ci);
  stb_ci->Assign(
      10,
      {ColumnStats::FromRawParts(
          ValueType::kVarChar, 10, 0, 1, {}, {}, {}, {}, 0.0, 10.0, 10.0, 4.0,
          static_cast<uint8_t>(Collation::kCaseInsensitive), true, true)},
      tb_ci->LayoutGeneration(), true);
  auto stb_bin = std::make_shared<TableStatistics>(sb_bin);
  stb_bin->Assign(
      10,
      {ColumnStats::FromRawParts(ValueType::kVarChar, 10, 0, 1, {}, {}, {}, {},
                                 0.0, 10.0, 10.0, 4.0, 0, true, true)},
      tb_bin->LayoutGeneration(), true);

  const auto ci_join = run_join(ta, sta, "b_ci", sb_ci, tb_ci, stb_ci);
  const auto bin_join = run_join(ta, sta, "b_bin", sb_bin, tb_bin, stb_bin);
  const auto empty_ci =
      run_join(ta, sta_all_null, "b_ci", sb_ci, tb_ci, stb_ci);

  ASSERT_TRUE(ci_join && bin_join && empty_ci);
  EXPECT_DOUBLE_EQ(ci_join->estimated_rows, 100.0);
  EXPECT_FALSE(ci_join->plan->GetStats().Column(1).NormsExactUpper());
  EXPECT_DOUBLE_EQ(bin_join->estimated_rows, 10.0);
  EXPECT_TRUE(bin_join->plan->GetStats().Column(1).NormsExactUpper());
  EXPECT_DOUBLE_EQ(empty_ci->estimated_rows, 0.0);
  ASSERT_SUCCESS(tx.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, Stage1bRboSoundnessAndNewContracts) {
  // (a) Relaxed push_limit_through_left_join without 1:1 proof, refusing
  //     a potentially-throwing ON predicate.
  for (const bool throwing : {false, true}) {
    Memo m;
    (void)m.Build({"l", "r"});
    m.SetTableSchemas({{"l", Schema("l", {Column("k", ValueType::kInt64)})},
                       {"r", Schema("r", {Column("k", ValueType::kInt64)})}});
    const GroupId gl = m.EnsureGroup({"l"});
    const GroupId gr = m.EnsureGroup({"r"});
    const Expression lhs =
        throwing ? BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                       BinaryOperation::kDivide,
                                       ColumnValueExp(ColumnName("l", "k")))
                 : ColumnValueExp(ColumnName("l", "k"));
    const GroupId oj = m.EnsureDerivedGroup({"l", "r"}, "oj");
    ASSERT_TRUE(m.AddExpression(
        oj, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                              .children = {gl, gr},
                              .predicate = BinaryExpressionExp(
                                  lhs, BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("r", "k"))),
                              .join_type = 0}));
    const GroupId lim = m.EnsureDerivedGroup({"l", "r"}, "lim");
    ASSERT_TRUE(m.AddExpression(
        lim, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {oj},
                               .limit_count = 4,
                               .limit_offset = 1}));

    const auto norm = RunRbo(m, lim);

    EXPECT_EQ(RboPassFired(norm, "push_limit_topn_through_join"), !throwing);
    ASSERT_FALSE(m.Get(norm.root).expressions.empty());
    const LogicalExpression& outer = m.Get(norm.root).expressions.front();
    ASSERT_EQ(outer.operation, LogicalOperator::kLimit);
    ASSERT_EQ(outer.children.size(), 1U);
    ASSERT_FALSE(m.Get(outer.children[0]).expressions.empty());
    const LogicalExpression& oj_out =
        m.Get(outer.children[0]).expressions.front();
    ASSERT_EQ(oj_out.operation, LogicalOperator::kOuterJoin);
    ASSERT_EQ(oj_out.children.size(), 2U);
    if (throwing) {
      EXPECT_EQ(oj_out.children[0], gl);
    } else {
      ASSERT_FALSE(m.Get(oj_out.children[0]).expressions.empty());
      const LogicalExpression& cap =
          m.Get(oj_out.children[0]).expressions.front();
      EXPECT_EQ(cap.operation, LogicalOperator::kLimit);
      EXPECT_EQ(cap.limit_count, 5U);
      EXPECT_EQ(cap.limit_offset, 0U);
      EXPECT_EQ(cap.children, std::vector<GroupId>{gl});
    }
  }

  // (b) FULL -> LEFT and FULL -> RIGHT reduction in outer_join_reduce_tree.
  for (const bool reject_left : {true, false}) {
    Memo m;
    (void)m.Build({"l", "r"});
    const GroupId oj = m.EnsureDerivedGroup({"l", "r"}, "foj");
    ASSERT_TRUE(m.AddExpression(
        oj,
        LogicalExpression{
            .operation = LogicalOperator::kOuterJoin,
            .children = {m.EnsureGroup({"l"}), m.EnsureGroup({"r"})},
            .predicate = BinaryExpressionExp(
                ColumnValueExp(ColumnName("l", "id")), BinaryOperation::kEquals,
                ColumnValueExp(ColumnName("r", "id"))),
            .join_type = 2}));
    const GroupId sel = m.EnsureDerivedGroup({"l", "r"}, "sel_foj");
    ASSERT_TRUE(m.AddExpression(
        sel, LogicalExpression{
                 .operation = LogicalOperator::kSelection,
                 .children = {oj},
                 .predicate = reject_left ? EqExp("l.x", Value(int64_t{1}))
                                          : EqExp("r.y", Value(int64_t{2}))}));
    normalize::RboOptions opts;
    opts.disabled_passes = {"push_filter_through_ops", "push_filter_to_scan"};

    const auto norm = RunRbo(m, sel, opts);

    EXPECT_TRUE(RboPassFired(norm, "outer_join_reduce_tree"));
    ASSERT_FALSE(m.Get(norm.root).expressions.empty());
    const LogicalExpression& root_e = m.Get(norm.root).expressions.front();
    ASSERT_EQ(root_e.operation, LogicalOperator::kSelection);
    ASSERT_EQ(root_e.children.size(), 1U);
    ASSERT_FALSE(m.Get(root_e.children[0]).expressions.empty());
    const LogicalExpression& reduced =
        m.Get(root_e.children[0]).expressions.front();
    EXPECT_EQ(reduced.operation, LogicalOperator::kOuterJoin);
    EXPECT_EQ(reduced.join_type, 0U);
    EXPECT_EQ(RboPassFired(norm, "normalize_right_outer_join"), !reject_left);
    ASSERT_EQ(reduced.children.size(), 2U);
    EXPECT_EQ(reduced.children[0], m.EnsureGroup({reject_left ? "l" : "r"}));
    EXPECT_EQ(reduced.children[1], m.EnsureGroup({reject_left ? "r" : "l"}));
  }

  // (c) split_window + merge_adjacent_windows reaches a fixed point without
  //     oscillation (both on split-then-stay and stacked same-partition merges,
  //     plus stacked nodes with mismatched call-level PARTITION BY).
  {
    const auto win_iters = [](const normalize::NormalizedMemoRoot& res) {
      const auto it =
          std::ranges::find_if(res.stats, [](const normalize::PassStats& ps) {
            return ps.name == "simplify_and_schedule_windows";
          });
      return it == res.stats.end() ? size_t{0} : it->iterations;
    };
    const Expression w_p0 =
        PrefixWindowCall("SUM", {ColumnValueExp(ColumnName("t", "x"))},
                         {ColumnValueExp(ColumnName("t", "p"))});
    const Expression w_p1 =
        PrefixWindowCall("COUNT", {ColumnValueExp(ColumnName("t", "x"))},
                         {ColumnValueExp(ColumnName("t", "p"))});
    const Expression w_q =
        PrefixWindowCall("SUM", {ColumnValueExp(ColumnName("t", "y"))},
                         {ColumnValueExp(ColumnName("t", "q"))});
    normalize::RboOptions opts;
    opts.max_rounds = 6;

    Memo m_split;
    const GroupId s1 = m_split.Build({"t"});
    const GroupId w1 = m_split.EnsureDerivedGroup({"t"}, "w_split");
    ASSERT_TRUE(m_split.AddExpression(
        w1, LogicalExpression{
                .operation = LogicalOperator::kWindow,
                .children = {s1},
                .target_list = {NamedExpression("w0", w_p0),
                                NamedExpression("w1", w_p1),
                                NamedExpression("w2", w_q)},
                .partition_by = {ColumnValueExp(ColumnName("t", "p"))}}));
    const auto n_split = RunRbo(m_split, w1, opts);
    EXPECT_TRUE(RboPassFired(n_split, "simplify_and_schedule_windows"));
    EXPECT_LT(win_iters(n_split), opts.max_rounds);

    Memo m_mismatch;
    const GroupId s2 = m_mismatch.Build({"t"});
    const GroupId wi = m_mismatch.EnsureDerivedGroup({"t"}, "wi");
    ASSERT_TRUE(m_mismatch.AddExpression(
        wi, LogicalExpression{
                .operation = LogicalOperator::kWindow,
                .children = {s2},
                .target_list = {NamedExpression("w0", w_p0)},
                .partition_by = {ColumnValueExp(ColumnName("t", "p"))}}));
    const GroupId wo = m_mismatch.EnsureDerivedGroup({"t"}, "wo");
    ASSERT_TRUE(m_mismatch.AddExpression(
        wo, LogicalExpression{
                .operation = LogicalOperator::kWindow,
                .children = {wi},
                .target_list = {NamedExpression("w2", w_q)},
                .partition_by = {ColumnValueExp(ColumnName("t", "p"))}}));
    const auto n_mismatch = RunRbo(m_mismatch, wo, opts);
    EXPECT_FALSE(RboPassFired(n_mismatch, "simplify_and_schedule_windows"));
    EXPECT_LT(win_iters(n_mismatch), opts.max_rounds);

    Memo m_merge;
    const GroupId s3 = m_merge.Build({"t"});
    const GroupId wmi = m_merge.EnsureDerivedGroup({"t"}, "wmi");
    ASSERT_TRUE(m_merge.AddExpression(
        wmi, LogicalExpression{
                 .operation = LogicalOperator::kWindow,
                 .children = {s3},
                 .target_list = {NamedExpression("w0", w_p0)},
                 .partition_by = {ColumnValueExp(ColumnName("t", "p"))}}));
    const GroupId wmo = m_merge.EnsureDerivedGroup({"t"}, "wmo");
    ASSERT_TRUE(m_merge.AddExpression(
        wmo, LogicalExpression{
                 .operation = LogicalOperator::kWindow,
                 .children = {wmi},
                 .target_list = {NamedExpression("w1", w_p1)},
                 .partition_by = {ColumnValueExp(ColumnName("t", "p"))}}));
    const auto n_merge = RunRbo(m_merge, wmo, opts);
    EXPECT_TRUE(RboPassFired(n_merge, "simplify_and_schedule_windows"));
    EXPECT_LT(win_iters(n_merge), opts.max_rounds);
    ASSERT_FALSE(m_merge.Get(n_merge.root).expressions.empty());
    EXPECT_EQ(m_merge.Get(n_merge.root).expressions.front().target_list.size(),
              2U);
    EXPECT_EQ(m_merge.Get(n_merge.root).expressions.front().children,
              std::vector<GroupId>{s3});
  }

  // (c2) R17 prefix-reusable PARTITION BY subset chains stay in one kWindow
  //      node and merge across adjacent nodes without oscillating, while
  //      ordered subset groups still split.
  {
    const auto win_iters = [](const normalize::NormalizedMemoRoot& res) {
      const auto it =
          std::ranges::find_if(res.stats, [](const normalize::PassStats& ps) {
            return ps.name == "simplify_and_schedule_windows";
          });
      return it == res.stats.end() ? size_t{0} : it->iterations;
    };
    const Expression a = ColumnValueExp(ColumnName("t", "a"));
    const Expression b = ColumnValueExp(ColumnName("t", "b"));
    const Expression c = ColumnValueExp(ColumnName("t", "c"));
    const Expression x = ColumnValueExp(ColumnName("t", "x"));
    const Expression w_abc = WindowFunctionCallExp(
        "ROW_NUMBER", {}, {a, b, c}, {WindowOrderTerm{x, true, std::nullopt}});
    const Expression w_ab = PrefixWindowCall("SUM", {x}, {a, b});
    const Expression w_a = PrefixWindowCall("COUNT", {x}, {a});
    const Expression w_a_ord = WindowFunctionCallExp(
        "ROW_NUMBER", {}, {a}, {WindowOrderTerm{x, true, std::nullopt}});
    normalize::RboOptions opts;
    opts.max_rounds = 6;

    Memo m_keep;
    const GroupId sk = m_keep.Build({"t"});
    const GroupId wk = m_keep.EnsureDerivedGroup({"t"}, "w_pref_keep");
    ASSERT_TRUE(m_keep.AddExpression(
        wk, LogicalExpression{.operation = LogicalOperator::kWindow,
                              .children = {sk},
                              .target_list = {NamedExpression("w0", w_a),
                                              NamedExpression("w1", w_abc),
                                              NamedExpression("w2", w_ab)},
                              .partition_by = {a}}));
    const auto n_keep = RunRbo(m_keep, wk, opts);
    EXPECT_LT(win_iters(n_keep), opts.max_rounds);
    ASSERT_FALSE(m_keep.Get(n_keep.root).expressions.empty());
    const auto& keep_e = m_keep.Get(n_keep.root).expressions.front();
    EXPECT_EQ(keep_e.operation, LogicalOperator::kWindow);
    EXPECT_EQ(keep_e.children, std::vector<GroupId>{sk});
    ASSERT_EQ(keep_e.target_list.size(), 3U);
    EXPECT_EQ(keep_e.target_list[0].name, "w0");
    EXPECT_EQ(keep_e.target_list[1].name, "w1");
    EXPECT_EQ(keep_e.target_list[2].name, "w2");
    EXPECT_TRUE(keep_e.partition_by.empty());

    Memo m_mrg;
    const GroupId sm = m_mrg.Build({"t"});
    const GroupId wi = m_mrg.EnsureDerivedGroup({"t"}, "w_pref_in");
    ASSERT_TRUE(m_mrg.AddExpression(
        wi, LogicalExpression{.operation = LogicalOperator::kWindow,
                              .children = {sm},
                              .target_list = {NamedExpression("w0", w_ab)},
                              .partition_by = {a, b}}));
    const GroupId wo = m_mrg.EnsureDerivedGroup({"t"}, "w_pref_out");
    ASSERT_TRUE(m_mrg.AddExpression(
        wo, LogicalExpression{.operation = LogicalOperator::kWindow,
                              .children = {wi},
                              .target_list = {NamedExpression("w1", w_a)},
                              .partition_by = {a}}));
    const auto n_mrg = RunRbo(m_mrg, wo, opts);
    EXPECT_TRUE(RboPassFired(n_mrg, "simplify_and_schedule_windows"));
    EXPECT_LT(win_iters(n_mrg), opts.max_rounds);
    const auto& mrg_e = m_mrg.Get(n_mrg.root).expressions.front();
    EXPECT_EQ(mrg_e.operation, LogicalOperator::kWindow);
    EXPECT_EQ(mrg_e.children, std::vector<GroupId>{sm});
    EXPECT_EQ(mrg_e.target_list.size(), 2U);
    EXPECT_TRUE(mrg_e.partition_by.empty());

    Memo m_ord;
    const GroupId so = m_ord.Build({"t"});
    const GroupId word = m_ord.EnsureDerivedGroup({"t"}, "w_pref_ord");
    ASSERT_TRUE(m_ord.AddExpression(
        word, LogicalExpression{.operation = LogicalOperator::kWindow,
                                .children = {so},
                                .target_list = {NamedExpression("w0", w_ab),
                                                NamedExpression("w1", w_a_ord)},
                                .partition_by = {a, b}}));
    const auto n_ord = RunRbo(m_ord, word, opts);
    EXPECT_TRUE(RboPassFired(n_ord, "simplify_and_schedule_windows"));
    const auto& ord_e = m_ord.Get(n_ord.root).expressions.front();
    EXPECT_EQ(ord_e.operation, LogicalOperator::kWindow);
    EXPECT_EQ(ord_e.target_list.size(), 1U);
    EXPECT_EQ(ord_e.target_list[0].name, "w1");

    // Trailing OVER () merges into an already-merged node (partition_by={}).
    Memo m_over;
    const GroupId sv = m_over.Build({"t"});
    const Expression w_empty = PrefixWindowCall("SUM", {x}, {});
    const GroupId w_in = m_over.EnsureDerivedGroup({"t"}, "w_pref_inner_empty");
    ASSERT_TRUE(m_over.AddExpression(
        w_in, LogicalExpression{.operation = LogicalOperator::kWindow,
                                .children = {sv},
                                .target_list = {NamedExpression("w0", w_ab),
                                                NamedExpression("w1", w_a)}}));
    const GroupId w_out = m_over.EnsureDerivedGroup({"t"}, "w_pref_outer_over");
    ASSERT_TRUE(m_over.AddExpression(
        w_out,
        LogicalExpression{.operation = LogicalOperator::kWindow,
                          .children = {w_in},
                          .target_list = {NamedExpression("w2", w_empty)}}));
    const auto n_over = RunRbo(m_over, w_out, opts);
    EXPECT_TRUE(RboPassFired(n_over, "simplify_and_schedule_windows"));
    EXPECT_LT(win_iters(n_over), opts.max_rounds);
    const auto& over_e = m_over.Get(n_over.root).expressions.front();
    EXPECT_EQ(over_e.operation, LogicalOperator::kWindow);
    EXPECT_EQ(over_e.children, std::vector<GroupId>{sv});
    EXPECT_EQ(over_e.target_list.size(), 3U);

    // push_selection_through_window seeds per-call partition_by when
    // node.partition_by is cleared on a merged prefix-reusable kWindow.
    Memo m_push;
    m_push.SetTableSchemas(
        {{"t", Schema("t", {Column("a", ValueType::kInt64),
                            Column("b", ValueType::kInt64),
                            Column("x", ValueType::kInt64)})}});
    const GroupId sp = m_push.Build({"t"});
    const GroupId wp = m_push.EnsureDerivedGroup({"t"}, "w_push_pref");
    ASSERT_TRUE(m_push.AddExpression(
        wp, LogicalExpression{.operation = LogicalOperator::kWindow,
                              .children = {sp},
                              .target_list = {NamedExpression("w0", w_ab),
                                              NamedExpression("w1", w_a)}}));
    const Expression sel_a = BinaryExpressionExp(
        a, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    const Expression sel_b = BinaryExpressionExp(
        b, BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{2})));
    const GroupId sel_g = m_push.EnsureDerivedGroup({"t"}, "sel_over_pref_win");
    ASSERT_TRUE(m_push.AddExpression(
        sel_g, LogicalExpression{.operation = LogicalOperator::kSelection,
                                 .children = {wp},
                                 .predicate = BinaryExpressionExp(
                                     sel_a, BinaryOperation::kAnd, sel_b)}));
    const auto n_push = RunRbo(m_push, sel_g, opts);
    const auto& root_e = m_push.Get(n_push.root).expressions.front();
    ASSERT_EQ(root_e.operation, LogicalOperator::kSelection);
    ASSERT_TRUE(root_e.predicate.has_value());
    EXPECT_EQ((*root_e.predicate)->ToString(), sel_b->ToString());
    ASSERT_EQ(root_e.children.size(), 1U);
    const auto& child_w = m_push.Get(root_e.children[0]).expressions.front();
    ASSERT_EQ(child_w.operation, LogicalOperator::kWindow);
    ASSERT_EQ(child_w.children.size(), 1U);
    const Group& pushed_g = m_push.Get(child_w.children[0]);
    ASSERT_FALSE(pushed_g.expressions.empty());
    EXPECT_EQ(pushed_g.expressions.front().operation, LogicalOperator::kScan);
    ASSERT_NE(pushed_g.filter, nullptr);
    EXPECT_EQ(pushed_g.filter->ToString(), sel_a->ToString());
  }

  // (d) count_star_rewrite_on_not_null skips nullable columns and the
  //     null-supplying side of a LEFT JOIN, while firing on a NOT NULL base
  //     column.
  {
    const Schema lsc("l", {Column("id", ValueType::kInt64,
                                  Constraint(Constraint::kPrimaryKey)),
                           Column("opt", ValueType::kInt64)});
    const Schema rsc("r", {Column("id", ValueType::kInt64,
                                  Constraint(Constraint::kPrimaryKey))});
    const auto rewrites_to_star = [&](bool over_left_join,
                                      const ColumnName& col) {
      Memo m;
      (void)m.Build(over_left_join ? std::vector<std::string>{"l", "r"}
                                   : std::vector<std::string>{"l"});
      m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
      GroupId in = m.EnsureGroup({"l"});
      if (over_left_join) {
        in = m.EnsureDerivedGroup({"l", "r"}, "loj");
        m.AddExpression(
            in, LogicalExpression{
                    .operation = LogicalOperator::kOuterJoin,
                    .children = {m.EnsureGroup({"l"}), m.EnsureGroup({"r"})},
                    .predicate = BinaryExpressionExp(
                        ColumnValueExp(ColumnName("l", "id")),
                        BinaryOperation::kEquals,
                        ColumnValueExp(ColumnName("r", "id"))),
                    .join_type = 0});
      }
      const std::vector<std::string> in_rels = m.Get(in).relations;
      const GroupId agg = m.EnsureDerivedGroup(in_rels, "agg_count");
      m.AddExpression(
          agg,
          LogicalExpression{
              .operation = LogicalOperator::kAggregation,
              .children = {in},
              .target_list = {NamedExpression(
                  "c", AggregateExpressionExp(AggregationType::kCount,
                                              ColumnValueExp(col), false))}});
      const auto norm = RunRbo(m, agg);
      if (m.Get(norm.root).expressions.empty()) {
        return false;
      }
      const LogicalExpression& out = m.Get(norm.root).expressions.front();
      if (out.operation != LogicalOperator::kAggregation ||
          out.target_list.empty() || !out.target_list[0].expression) {
        return false;
      }
      return out.target_list[0].expression->AsAggregateExpression().Child() ==
             nullptr;
    };

    EXPECT_TRUE(rewrites_to_star(false, ColumnName("l", "id")));
    EXPECT_FALSE(rewrites_to_star(false, ColumnName("l", "opt")));
    EXPECT_FALSE(rewrites_to_star(true, ColumnName("r", "id")));
  }

  // (e) tree_equivalence_propagate fails closed when table schemas are absent
  //     and fires once matching schemas are registered.
  {
    Memo m;
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "x")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "x")));
    const GroupId root = m.Build(
        {"a", "b"}, {ConjunctInfo{.conjunct = eq, .relations = {"a", "b"}},
                     ConjunctInfo{.conjunct = EqExp("a.x", Value(int64_t{42})),
                                  .relations = {"a"}}});
    const GroupId gb = m.EnsureGroup({"b"});

    const auto without_schema =
        RunRbo(m, root, {}, /*allow_strengthen_base_scans=*/true);
    EXPECT_FALSE(RboPassFired(without_schema, "tree_equivalence_propagate"));
    EXPECT_FALSE(m.Get(gb).filter);

    m.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64)})},
                       {"b", Schema("b", {Column("x", ValueType::kInt64)})}});
    const auto with_schema = RunRbo(m, without_schema.root, {},
                                    /*allow_strengthen_base_scans=*/true);
    EXPECT_TRUE(RboPassFired(with_schema, "tree_equivalence_propagate"));
    EXPECT_TRUE(m.Get(gb).filter != nullptr);
  }
}

TEST(CascadesTest, GroupCardinalityUnifiesSemiBandJoinOrderAndScan) {
  const Schema sa(
      "a", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema sb(
      "b", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema sc(
      "c", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  auto ta = std::make_shared<Table>(sa, 1);
  auto tb = std::make_shared<Table>(sb, 2);
  auto tc = std::make_shared<Table>(sc, 3);
  auto sta = std::make_shared<TableStatistics>(sa);
  sta->Assign(200,
              {ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 100, {}, {},
                                         {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 200, 0, 50, {}, {},
                                         {}, {}, 0.0)},
              0, true);
  auto stb = std::make_shared<TableStatistics>(sb);
  stb->Assign(1000,
              {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 7, {}, {},
                                         {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 200, {},
                                         {}, {}, {}, 0.0)},
              0, true);
  auto stc = std::make_shared<TableStatistics>(sc);
  stc->Assign(500,
              {ColumnStats::FromRawParts(ValueType::kInt64, 500, 0, 30, {}, {},
                                         {}, {}, 0.0),
               ColumnStats::FromRawParts(ValueType::kInt64, 500, 0, 100, {}, {},
                                         {}, {}, 0.0)},
              0, true);
  const RuleSet empty_rules;

  // 1. HashSemi vs MergeSemi.
  const auto run_semi = [&](std::string_view drop_rule) {
    Memo memo;
    (void)memo.Build({"a", "b"});
    memo.SetTableSchemas({{"a", sa}, {"b", sb}});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId sg = memo.EnsureDerivedGroup({"a", "b"}, "semi");
    memo.AddExpression(
        sg, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                              .children = {ga, gb},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("a", "k")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("b", "k")))});
    ImplementationRuleSet ir = DefaultImplementationRules();
    EXPECT_TRUE(ir.Remove(drop_rule));
    (void)ir.Remove("nested_loop_join");
    RuleContext ctx;
    ctx.tables = {{"a", ta}, {"b", tb}};
    ctx.statistics = {{"a", sta}, {"b", stb}};
    SearchEngine search(std::move(memo), empty_rules);
    return search.Optimize(sg, PhysicalProperties{}, ir, ctx);
  };
  const auto hash_semi = run_semi("merge_join");
  const auto merge_semi = run_semi("hash_join");

  // 2. BandJoin vs CrossJoin+Sel (nested_loop_join) vs batch_nested_loop.
  const auto run_band = [&](std::initializer_list<std::string_view> drops) {
    Memo memo;
    (void)memo.Build({"a", "b"});
    memo.SetTableSchemas({{"a", sa}, {"b", sb}});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId bg = memo.EnsureDerivedGroup({"a", "b"}, "band");
    memo.AddExpression(
        bg, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {ga, gb},
                              .predicate = BinaryExpressionExp(
                                  ColumnValueExp(ColumnName("a", "x")),
                                  BinaryOperation::kLessThan,
                                  ColumnValueExp(ColumnName("b", "x")))});
    ImplementationRuleSet ir = DefaultImplementationRules();
    for (const std::string_view d : drops) {
      EXPECT_TRUE(ir.Remove(d));
    }
    RuleContext ctx;
    ctx.tables = {{"a", ta}, {"b", tb}};
    ctx.statistics = {{"a", sta}, {"b", stb}};
    SearchEngine search(std::move(memo), empty_rules);
    return search.Optimize(bg, PhysicalProperties{}, ir, ctx);
  };
  const auto band_only = run_band({"nested_loop_join"});
  const auto nl_only = run_band({"band_join"});

  // 3. (A ⋈ B) ⋈ C vs A ⋈ (B ⋈ C) in opposite insertion orders and with
  //    every alternative in the same group forced to observe one group_rows.
  const auto run_assoc = [&](bool left_deep_first,
                             std::vector<double>* seen_group_rows) {
    Memo memo;
    (void)memo.Build({"a", "b", "c"});
    memo.SetTableSchemas({{"a", sa}, {"b", sb}, {"c", sc}});
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId gc = memo.EnsureGroup({"c"});
    const GroupId gab = memo.EnsureDerivedGroup({"a", "b"}, "ab");
    const GroupId gbc = memo.EnsureDerivedGroup({"b", "c"}, "bc");
    const Expression eq_ab = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "k")));
    const Expression eq_bc = BinaryExpressionExp(
        ColumnValueExp(ColumnName("b", "x")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("c", "x")));
    memo.AddExpression(gab, {.operation = LogicalOperator::kJoin,
                             .children = {ga, gb},
                             .predicate = eq_ab});
    memo.AddExpression(gbc, {.operation = LogicalOperator::kJoin,
                             .children = {gb, gc},
                             .predicate = eq_bc});
    const GroupId root = memo.EnsureDerivedGroup({"a", "b", "c"}, "abc");
    const LogicalExpression left_deep{.operation = LogicalOperator::kJoin,
                                      .children = {gab, gc},
                                      .predicate = eq_bc};
    const LogicalExpression right_deep{.operation = LogicalOperator::kJoin,
                                       .children = {ga, gbc},
                                       .predicate = eq_ab};
    if (left_deep_first) {
      memo.AddExpression(root, left_deep);
      memo.AddExpression(root, right_deep);
    } else {
      memo.AddExpression(root, right_deep);
      memo.AddExpression(root, left_deep);
    }
    const ImplementationRuleSet& ir = DefaultImplementationRules();
    RuleContext ctx;
    ctx.tables = {{"a", ta}, {"b", tb}, {"c", tc}};
    ctx.statistics = {{"a", sta}, {"b", stb}, {"c", stc}};
    ctx.implementation_rules = &ir;
    SearchEngine search(std::move(memo), empty_rules);
    return search.Optimize(
        root, PhysicalProperties{},
        [&](GroupId g, const Memo& m, const LogicalExpression& e,
            const std::vector<BestPlan>& kids, const PhysicalProperties& req,
            const RuleContext& rctx) {
          if (g == root && rctx.group_rows.has_value()) {
            seen_group_rows->push_back(*rctx.group_rows);
          }
          std::vector<PlanAlternative> alts;
          for (const size_t ridx : ir.IndicesFor(e.operation)) {
            auto gen = ir.Rules()[ridx].Apply(m, g, e, kids, req, rctx);
            for (auto& a : gen) {
              // Force the two runs to pick opposite associativity winners.
              if (g == root && left_deep_first && e.children[0] == gab) {
                a.local_cost = 0.0;
              } else if (g == root && !left_deep_first && e.children[0] == ga) {
                a.local_cost = 0.0;
              }
              alts.push_back(std::move(a));
            }
          }
          return alts;
        },
        ctx);
  };
  std::vector<double> seen_ld, seen_rd;
  const auto assoc_ld = run_assoc(true, &seen_ld);
  const auto assoc_rd = run_assoc(false, &seen_rd);

  // 4. filter_version invalidation & oracle precedence.
  Memo fm;
  const GroupId fg = fm.Build({"a"});
  RuleContext fctx;
  fctx.tables = {{"a", ta}};
  fctx.statistics = {{"a", sta}};
  SearchEngine fsearch(std::move(fm), empty_rules);
  const auto before_filt = fsearch.Optimize(fg, PhysicalProperties{},
                                            DefaultImplementationRules(), fctx);
  const auto cached_before = fsearch.CachedGroupCardinalityForTest(fg);
  ASSERT_TRUE(fsearch.GetMemo().MergeScanFilter(
      fg, BinaryExpressionExp(ColumnValueExp(ColumnName("a", "k")),
                              BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{1})))));
  const auto cached_stale = fsearch.CachedGroupCardinalityForTest(fg);
  const auto after_filt = fsearch.Optimize(fg, PhysicalProperties{},
                                           DefaultImplementationRules(), fctx);
  fctx.cardinality_oracle = [](const std::vector<std::string>&) {
    return std::optional<double>(77.0);
  };
  const auto with_oracle = fsearch.Optimize(fg, PhysicalProperties{},
                                            DefaultImplementationRules(), fctx);
  const auto cached_oracle = fsearch.CachedGroupCardinalityForTest(fg);

  ASSERT_TRUE(hash_semi && merge_semi);
  EXPECT_DOUBLE_EQ(hash_semi->estimated_rows, merge_semi->estimated_rows);
  ASSERT_TRUE(band_only && nl_only);
  EXPECT_DOUBLE_EQ(band_only->estimated_rows, nl_only->estimated_rows);
  ASSERT_TRUE(assoc_ld && assoc_rd);
  EXPECT_DOUBLE_EQ(assoc_ld->estimated_rows, assoc_rd->estimated_rows);
  ASSERT_GE(seen_ld.size(), 2U);
  for (const double r : seen_ld) {
    EXPECT_DOUBLE_EQ(r, assoc_ld->estimated_rows);
  }
  for (const double r : seen_rd) {
    EXPECT_DOUBLE_EQ(r, assoc_rd->estimated_rows);
  }
  ASSERT_TRUE(before_filt && cached_before && after_filt && with_oracle &&
              cached_oracle);
  EXPECT_DOUBLE_EQ(before_filt->estimated_rows, 200.0);
  EXPECT_EQ(cached_before->filter_version, 0U);
  EXPECT_FALSE(cached_stale.has_value());
  EXPECT_LT(after_filt->estimated_rows, 200.0);
  EXPECT_DOUBLE_EQ(with_oracle->estimated_rows, 77.0);
  EXPECT_TRUE(cached_oracle->overridden);
}

TEST(CascadesTest, NativeTemporalFingerprintsRulesAndProperties) {
  const Value ts_a = Value::Timestamp(
      TimestampValue{.seconds = -5, .nanos = 10, .reserved = 0});
  const Value ts_b = Value::Timestamp(
      TimestampValue{.seconds = -5, .nanos = 11, .reserved = 0});
  const Value ts_c = Value::Timestamp(
      TimestampValue{.seconds = -4, .nanos = 10, .reserved = 0});
  const Value dt_a = Value::Datetime(
      TimestampValue{.seconds = -5, .nanos = 10, .reserved = 0});
  const Value dt_b =
      Value::Datetime(TimestampValue{.seconds = 10, .nanos = 0, .reserved = 0});
  const Value tm_a = Value::TimeFromNanos(42);
  const Value tm_b = Value::TimeFromNanos(43);
  const Value iv_a =
      Value::Interval(IntervalValue{.months = 1, .days = 2, .nanos = 3});
  const Value iv_b =
      Value::Interval(IntervalValue{.months = 1, .days = 2, .nanos = 4});
  const Value iv_c =
      Value::Interval(IntervalValue{.months = 1, .days = 3, .nanos = 3});
  const Value iv_d =
      Value::Interval(IntervalValue{.months = 2, .days = 2, .nanos = 3});

  const std::vector<Value> distinct_vals{ts_a,
                                         ts_b,
                                         ts_c,
                                         dt_a,
                                         tm_a,
                                         tm_b,
                                         Value(int64_t{42}),
                                         Value::DateFromDays(42),
                                         iv_a,
                                         iv_b,
                                         iv_c,
                                         iv_d};
  std::unordered_set<std::string> ids;
  std::unordered_set<std::string> val_fps;
  for (const Value& v : distinct_vals) {
    ids.insert(rule_detail::ExpressionIdentity(ConstantValueExp(v)));
    LogicalExpression le{.operation = LogicalOperator::kValues,
                         .values = {Row({v})},
                         .output_schema = Schema("v", {Column("x", v.type)})};
    val_fps.insert(le.Fingerprint());
  }
  EXPECT_EQ(ids.size(), distinct_vals.size());
  EXPECT_EQ(val_fps.size(), distinct_vals.size());

  EXPECT_EQ(
      EstimateSchemaRowBytes(Schema("s", {Column("x", ValueType::kTime)}), 0),
      24U);
  EXPECT_EQ(EstimateSchemaRowBytes(
                Schema("s", {Column("x", ValueType::kTimestamp)}), 0),
            32U);
  EXPECT_EQ(EstimateSchemaRowBytes(
                Schema("s", {Column("x", ValueType::kDatetime)}), 0),
            32U);
  EXPECT_EQ(EstimateSchemaRowBytes(
                Schema("s", {Column("x", ValueType::kInterval)}), 0),
            40U);

  const Schema sc(
      "t",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("s", ValueType::kVarChar)});
  Memo sm;
  (void)sm.Build({"t"});
  sm.SetTableSchemas({{"t", sc}});
  EXPECT_TRUE(rule_detail::SafePlannerExpression(
      sm,
      BinaryExpressionExp(ColumnValueExp(ColumnName("t", "ts")),
                          BinaryOperation::kEquals, ConstantValueExp(ts_a))));
  EXPECT_TRUE(rule_detail::SafePlannerExpression(
      sm,
      BinaryExpressionExp(ColumnValueExp(ColumnName("t", "dt")),
                          BinaryOperation::kLessThan, ConstantValueExp(dt_a))));
  EXPECT_TRUE(rule_detail::SafePlannerExpression(
      sm, BinaryExpressionExp(ColumnValueExp(ColumnName("t", "tm")),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(tm_a))));
  EXPECT_TRUE(rule_detail::SafePlannerExpression(
      sm,
      BinaryExpressionExp(ColumnValueExp(ColumnName("t", "iv")),
                          BinaryOperation::kEquals, ConstantValueExp(iv_a))));
  EXPECT_FALSE(rule_detail::SafePlannerExpression(
      sm, BinaryExpressionExp(ColumnValueExp(ColumnName("t", "iv")),
                              BinaryOperation::kEquals,
                              ConstantValueExp(Value("0-0 1 0:0:0")))));
  EXPECT_FALSE(rule_detail::SafePlannerExpression(
      sm, BinaryExpressionExp(
              ColumnValueExp(ColumnName("t", "s")), BinaryOperation::kEquals,
              ConstantValueExp(
                  Value::Interval(IntervalValue::Parse("0-0 1 0:0:0"))))));
  EXPECT_TRUE(rule_detail::SafePlannerExpression(
      sm,
      BinaryExpressionExp(
          FunctionCallExp("coalesce", {ColumnValueExp(ColumnName("t", "iv")),
                                       ConstantValueExp(iv_a)}),
          BinaryOperation::kEquals, ConstantValueExp(iv_b))));

  const RuleSet defaults = RuleSet::Default();
  struct Case {
    const char* col;
    Value lo;
    Value hi;
  };
  const std::vector<Case> cases{{"ts", ts_a, ts_b},
                                {"dt", dt_a, dt_b},
                                {"tm", tm_a, tm_b},
                                {"iv", iv_a, iv_b}};
  for (const Case& tc : cases) {
    const Expression col = ColumnValueExp(ColumnName("t", tc.col));
    // Note: CanonicalizeConjuncts contradiction folding also waits on
    // expression/rewrite.cpp IsSBBaseType (B.2b-2a) to mark native temporal
    // comparisons NoThrow under ScopedActiveRewriteSchema; verify non-empty
    // range and Optimizer-level contradiction folding in OptimizerTest.
    const Expression ok = BinaryExpressionExp(
        BinaryExpressionExp(col, BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(tc.lo)),
        BinaryOperation::kAnd,
        BinaryExpressionExp(col, BinaryOperation::kLessThanEquals,
                            ConstantValueExp(tc.hi)));
    EXPECT_NE(rule_detail::CanonicalizeConjuncts(ok)->Type(),
              TypeTag::kConstantValue)
        << tc.col;
  }

  const Schema vsc(
      "v",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval)});
  Memo um;
  const GroupId v1 = um.EnsureDerivedGroup({}, "v1");
  const GroupId v2 = um.EnsureDerivedGroup({}, "v2");
  um.AddExpression(v1,
                   LogicalExpression{.operation = LogicalOperator::kValues,
                                     .values = {Row({ts_a, dt_a, tm_a, iv_a})},
                                     .output_schema = vsc});
  um.AddExpression(v2,
                   LogicalExpression{.operation = LogicalOperator::kValues,
                                     .values = {Row({ts_b, dt_b, tm_b, iv_b})},
                                     .output_schema = vsc});
  const GroupId ug = um.EnsureDerivedGroup({}, "u");
  um.AddExpression(ug,
                   LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                     .children = {v1, v2},
                                     .output_schema = vsc});
  const auto unorm = RunRbo(um, ug);
  EXPECT_TRUE(RboPassFired(unorm, "simplify_setops_unnest_cte"));
  EXPECT_TRUE(std::ranges::any_of(
      um.Get(unorm.root).expressions, [](const LogicalExpression& e) {
        return e.operation == LogicalOperator::kValues &&
               e.ValuesRows().size() == 2U;
      }));

  Memo im;
  (void)im.Build({"t"});
  im.SetTableSchemas({{"t", sc}});
  const GroupId igt = im.EnsureGroup({"t"});
  const GroupId ig = im.EnsureDerivedGroup({"t"}, "in_iv");
  const Expression iv_col = ColumnValueExp(ColumnName("t", "iv"));
  const Expression or3 = BinaryExpressionExp(
      BinaryExpressionExp(BinaryExpressionExp(iv_col, BinaryOperation::kEquals,
                                              ConstantValueExp(iv_a)),
                          BinaryOperation::kOr,
                          BinaryExpressionExp(iv_col, BinaryOperation::kEquals,
                                              ConstantValueExp(iv_b))),
      BinaryOperation::kOr,
      BinaryExpressionExp(iv_col, BinaryOperation::kEquals,
                          ConstantValueExp(iv_c)));
  im.AddExpression(ig,
                   LogicalExpression{.operation = LogicalOperator::kSelection,
                                     .children = {igt},
                                     .predicate = or3});
  SearchEngine ise(std::move(im), defaults);
  ise.ExploreForTest(ig);
  bool saw_iv_semi = false;
  for (const LogicalExpression& e : ise.GetMemo().Get(ig).expressions) {
    if (e.operation == LogicalOperator::kSemiJoin && e.children.size() == 2) {
      for (const LogicalExpression& re :
           ise.GetMemo().Get(e.children[1]).expressions) {
        if (re.operation == LogicalOperator::kValues &&
            re.output_schema.ColumnCount() == 1 &&
            re.output_schema.GetColumn(0).Type() == ValueType::kInterval) {
          saw_iv_semi = true;
        }
      }
    }
  }
  EXPECT_TRUE(saw_iv_semi);

  const Schema lsc("l", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey))});
  const Schema rsc("r", {Column("iv", ValueType::kInterval,
                                Constraint(Constraint::kPrimaryKey))});
  Memo lm;
  (void)lm.Build({"l", "r"});
  lm.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  const GroupId lg = lm.EnsureGroup({"l"});
  const GroupId rg = lm.EnsureGroup({"r"});
  const GroupId lj = lm.EnsureDerivedGroup({"l", "r"}, "lj");
  lm.AddExpression(
      lj,
      LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                        .children = {lg, rg},
                        .predicate = BinaryExpressionExp(
                            ColumnValueExp(ColumnName("r", "iv")),
                            BinaryOperation::kEquals, ConstantValueExp(iv_a)),
                        .join_type = 0});
  lm.DeriveLogicalProperties(lg);
  lm.DeriveLogicalProperties(rg);
  lm.DeriveLogicalProperties(lj);
  EXPECT_TRUE(lm.Get(lj).logical_properties.IsUniqueOn({"l.id"}));
}

TEST(CascadesTest, OuterJoinAgainstUniqueSideDoesNotExceedPreservedRows) {
  const Schema fact_sc(
      "f", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema pk_sc(
      "d", {Column("k", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
            Column("v", ValueType::kInt64)});
  const Schema uq_sc(
      "u", {Column("k", ValueType::kInt64, Constraint(Constraint::kUnique)),
            Column("v", ValueType::kInt64)});
  auto tf = std::make_shared<Table>(fact_sc, 1);
  auto td = std::make_shared<Table>(pk_sc, 2);
  auto tu = std::make_shared<Table>(uq_sc, 3);
  auto st_f = std::make_shared<TableStatistics>(fact_sc);
  st_f->Assign(4000,
               {ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 30, {},
                                          {}, {}, {}, 0.0, 0.0, 0.0, 8.0, 0,
                                          false, true, false, 100),
                ColumnStats::FromRawParts(ValueType::kInt64, 4000, 0, 100, {},
                                          {}, {}, {}, 0.0, 0.0, 0.0, 8.0)},
               0, true);
  auto st_d = std::make_shared<TableStatistics>(pk_sc);
  st_d->Assign(
      40,
      {ColumnStats::FromRawParts(ValueType::kInt64, 40, 0, 40, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true, false, 40),
       ColumnStats::FromRawParts(ValueType::kInt64, 40, 0, 40, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0)},
      0, true);
  auto st_u = std::make_shared<TableStatistics>(uq_sc);
  st_u->Assign(
      40,
      {ColumnStats::FromRawParts(ValueType::kInt64, 30, 10, 30, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true, false, 40),
       ColumnStats::FromRawParts(ValueType::kInt64, 40, 0, 40, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0)},
      0, true);
  const auto run_outer = [&](const std::string& ln, const Schema& lsc,
                             const std::shared_ptr<Table>& lt,
                             const std::shared_ptr<TableStatistics>& lst,
                             const std::string& rn, const Schema& rsc,
                             const std::shared_ptr<Table>& rt,
                             const std::shared_ptr<TableStatistics>& rst,
                             uint8_t join_type, Expression pred) {
    Memo memo;
    (void)memo.Build({ln, rn});
    memo.SetTableSchemas({{ln, lsc}, {rn, rsc}});
    const GroupId jg = memo.EnsureDerivedGroup({ln, rn}, "oj");
    memo.AddExpression(
        jg, LogicalExpression{
                .operation = LogicalOperator::kOuterJoin,
                .children = {memo.EnsureGroup({ln}), memo.EnsureGroup({rn})},
                .predicate = std::move(pred),
                .join_type = join_type});
    RuleContext ctx;
    ctx.tables = {{ln, lt}, {rn, rt}};
    ctx.statistics = {{ln, lst}, {rn, rst}};
    const RuleSet empty_rules;
    SearchEngine search(std::move(memo), empty_rules);
    return search.Optimize(jg, PhysicalProperties{},
                           DefaultImplementationRules(), ctx);
  };
  const Expression eq_fd = BinaryExpressionExp(
      ColumnValueExp(ColumnName("f", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("d", "k")));
  const Expression eq_fd_res = BinaryExpressionExp(
      eq_fd, BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("f", "v")),
                          BinaryOperation::kLessThan,
                          ColumnValueExp(ColumnName("d", "v"))));
  const Expression eq_df = BinaryExpressionExp(
      ColumnValueExp(ColumnName("d", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("f", "k")));
  const Expression ns_fu = BinaryExpressionExp(
      ColumnValueExp(ColumnName("f", "k")), BinaryOperation::kIsNotDistinctFrom,
      ColumnValueExp(ColumnName("u", "k")));

  const auto left_pk =
      run_outer("f", fact_sc, tf, st_f, "d", pk_sc, td, st_d, 0, eq_fd);
  const auto left_pk_res =
      run_outer("f", fact_sc, tf, st_f, "d", pk_sc, td, st_d, 0, eq_fd_res);
  const auto right_pk =
      run_outer("d", pk_sc, td, st_d, "f", fact_sc, tf, st_f, 1, eq_df);
  const auto full_pk =
      run_outer("f", fact_sc, tf, st_f, "d", pk_sc, td, st_d, 2, eq_fd);
  const auto left_ns_uq =
      run_outer("f", fact_sc, tf, st_f, "u", uq_sc, tu, st_u, 0, ns_fu);

  ASSERT_TRUE(left_pk && left_pk_res && right_pk && full_pk && left_ns_uq);
  EXPECT_DOUBLE_EQ(left_pk->estimated_rows, 4000.0);
  EXPECT_DOUBLE_EQ(left_pk_res->estimated_rows, 4000.0);
  EXPECT_DOUBLE_EQ(right_pk->estimated_rows, 4000.0);
  EXPECT_GE(full_pk->estimated_rows, 4000.0);
  EXPECT_LE(full_pk->estimated_rows, 4040.0);
  EXPECT_GT(left_ns_uq->estimated_rows, 4000.0);
}

TEST(CascadesTest, Stage1bRboApplyAndCompositeFkRegressions) {
  const auto col_eq = [](const char* a, const char* b) {
    return BinaryExpressionExp(ColumnValueExp(a), BinaryOperation::kEquals,
                               ColumnValueExp(b));
  };
  const auto has_op = [](const Memo& m, GroupId root, LogicalOperator op) {
    std::vector<GroupId> stack{root};
    std::unordered_set<GroupId> seen;
    while (!stack.empty()) {
      const GroupId g = stack.back();
      stack.pop_back();
      if (!seen.insert(g).second) {
        continue;
      }
      for (const LogicalExpression& e : m.Get(g).expressions) {
        if (e.operation == op) {
          return true;
        }
        for (GroupId ch : e.children) {
          stack.push_back(ch);
        }
      }
    }
    return false;
  };

  // Item 4: outer_to_anti must not fire beneath kApply when correlated_columns
  // or the inner subtree references the right-side relation (or is an opaque
  // kDerivedPlan).
  for (int mode = 0; mode < 3; ++mode) {
    Memo m;
    (void)m.Build({"l", "r", "s"});
    m.SetTableSchemas({
        {"l", Schema("l", {Column("id", ValueType::kInt64),
                           Column("a", ValueType::kInt64)})},
        {"r", Schema("r", {Column("id", ValueType::kInt64),
                           Column("x", ValueType::kInt64)})},
        {"s", Schema("s", {Column("x", ValueType::kInt64)})},
    });
    const GroupId gl = m.EnsureGroup({"l"});
    const GroupId gr = m.EnsureGroup({"r"});
    const GroupId gs = m.EnsureGroup({"s"});
    const GroupId oj = m.EnsureDerivedGroup({"l", "r"}, "oj");
    m.AddExpression(oj, {.operation = LogicalOperator::kOuterJoin,
                         .children = {gl, gr},
                         .predicate = col_eq("l.id", "r.id"),
                         .join_type = 0});
    const GroupId outer = m.EnsureDerivedGroup({"l", "r"}, "outer_sel");
    m.AddExpression(outer,
                    {.operation = LogicalOperator::kSelection,
                     .children = {oj},
                     .predicate = UnaryExpressionExp(ColumnValueExp("r.id"),
                                                     UnaryOperation::kIsNull)});
    GroupId inner = gs;
    std::vector<ColumnName> corr;
    normalize::RboOptions opts;
    if (mode == 0) {
      // Correlated-columns list names r.x even when inner is plain Scan(s).
      corr.emplace_back("r", "x");
      opts.disabled_passes.insert("apply_decorrelate");
    } else if (mode == 1) {
      // Inner subtree references r.x directly with empty correlated_columns.
      inner = m.EnsureDerivedGroup({"s"}, "inner_sel_nocorr");
      m.AddExpression(inner, {.operation = LogicalOperator::kSelection,
                              .children = {gs},
                              .predicate = col_eq("s.x", "r.x")});
    } else {
      // Inner subtree is an opaque kDerivedPlan (correlated on l.a).
      corr.emplace_back("l", "a");
      opts.disabled_passes.insert("apply_decorrelate");
      inner = m.EnsureDerivedGroup({"s"}, "inner_opaque");
      m.AddExpression(inner, {.operation = LogicalOperator::kDerivedPlan,
                              .derived_plan = std::make_shared<ValuesPlan>(
                                  Schema("s", {Column("x", ValueType::kInt64)}),
                                  std::vector<Row>{})});
    }
    const GroupId ap = m.EnsureDerivedGroup({"l", "r", "s"}, "apply");
    m.AddExpression(ap, {.operation = LogicalOperator::kApply,
                         .children = {outer, inner},
                         .correlated_columns = std::move(corr)});
    const GroupId proj = m.EnsureDerivedGroup({"l", "r", "s"}, "proj");
    m.AddExpression(
        proj, {.operation = LogicalOperator::kProjection,
               .children = {ap},
               .target_list = {NamedExpression("a", ColumnValueExp("l.a"))}});

    const auto norm = normalize::NormalizeMemoRoot(m, proj, opts);
    ASSERT_EQ(norm.GetStatus(), Status::kSuccess) << "mode=" << mode;
    EXPECT_FALSE(RboPassFired(norm.Value(), "outer_to_anti"))
        << "mode=" << mode;
    EXPECT_FALSE(has_op(m, norm.Value().root, LogicalOperator::kAntiJoin))
        << "mode=" << mode;
  }

  // Item 5: composite FK with nullable second column (or swapped columns) must
  // not allow TopN pushdown through the inner join.
  {
    Memo m;
    (void)m.Build({"p", "o"});
    m.SetTableSchemas({
        {"p", Schema("p", {Column("a", ValueType::kInt64),
                           Column("b", ValueType::kInt64)})},
        {"o", Schema("o", {Column("x", ValueType::kInt64,
                                  Constraint(Constraint::kPrimaryKey)),
                           Column("y", ValueType::kInt64,
                                  Constraint(Constraint::kNotNull))})},
    });
    m.SetTableForeignKeys({{"p",
                            {TableForeignKey{.name = "",
                                             .child_columns = {"a", "b"},
                                             .parent_table = "o",
                                             .parent_columns = {"x", "y"},
                                             .enforced = true}}}});
    const GroupId gp = m.EnsureGroup({"p"});
    m.MergeScanFilter(gp, UnaryExpressionExp(ColumnValueExp("p.a"),
                                             UnaryOperation::kIsNotNull));
    const GroupId go = m.EnsureGroup({"o"});
    const Expression jpred = BinaryExpressionExp(
        col_eq("p.a", "o.x"), BinaryOperation::kAnd, col_eq("p.b", "o.y"));
    const GroupId jg = m.EnsureDerivedGroup({"p", "o"}, "fk_join");
    m.AddExpression(jg, {.operation = LogicalOperator::kJoin,
                         .children = {gp, go},
                         .predicate = jpred});
    const GroupId topn = m.EnsureDerivedGroup({"p", "o"}, "topn");
    m.AddExpression(
        topn, {.operation = LogicalOperator::kTopN,
               .children = {jg},
               .target_list = {NamedExpression("", ColumnValueExp("p.a"))},
               .sort_ascending = {true},
               .limit_count = 1});

    const auto norm = normalize::NormalizeMemoRoot(m, topn);
    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(RboPassFired(norm.Value(), "push_limit_topn_through_join"));
  }

  // Item 6: NOT ENFORCED FK and computed kProjection (even under kSelection)
  // must not inherit base-table FK proof for TopN pushdown through inner join.
  for (const int mode : {0, 1, 2, 3}) {
    Memo m;
    (void)m.Build({"p", "o"});
    const Schema p_sc("p", {Column("a", ValueType::kInt64,
                                   Constraint(Constraint::kNotNull))});
    const Schema o_sc("o", {Column("x", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))});
    m.SetTableSchemas({{"p", p_sc}, {"o", o_sc}});
    m.SetTableForeignKeys({{"p",
                            {TableForeignKey{.name = "",
                                             .child_columns = {"a"},
                                             .parent_table = "o",
                                             .parent_columns = {"x"},
                                             .enforced = (mode != 1)}}}});
    GroupId left = m.EnsureGroup({"p"});
    if (mode == 2 || mode == 3) {
      const GroupId pg = m.EnsureDerivedGroup({"p"}, "redef_proj");
      const Expression shifted =
          BinaryExpressionExp(ColumnValueExp("p.a"), BinaryOperation::kAdd,
                              ConstantValueExp(Value(int64_t{1})));
      m.AddExpression(pg, {.operation = LogicalOperator::kProjection,
                           .children = {left},
                           .target_list = {NamedExpression("a", shifted)},
                           .output_schema = p_sc});
      left = pg;
    }
    if (mode == 0 || mode == 3) {
      const GroupId sg = m.EnsureDerivedGroup({"p"}, "sel_p");
      m.AddExpression(sg,
                      {.operation = LogicalOperator::kSelection,
                       .children = {left},
                       .predicate = BinaryExpressionExp(
                           ColumnValueExp("p.a"), BinaryOperation::kGreaterThan,
                           ConstantValueExp(Value(int64_t{0})))});
      left = sg;
    }
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId jg = m.EnsureDerivedGroup({"p", "o"}, "fk_join");
    m.AddExpression(jg, {.operation = LogicalOperator::kJoin,
                         .children = {left, go},
                         .predicate = col_eq("p.a", "o.x")});
    const GroupId topn = m.EnsureDerivedGroup({"p", "o"}, "topn");
    m.AddExpression(
        topn, {.operation = LogicalOperator::kTopN,
               .children = {jg},
               .target_list = {NamedExpression("", ColumnValueExp("p.a"))},
               .sort_ascending = {true},
               .limit_count = 1});
    normalize::RboOptions opts;
    opts.disabled_passes = {"push_filter_to_scan", "push_filter_through_ops"};

    const auto norm = normalize::NormalizeMemoRoot(m, topn, opts);

    ASSERT_EQ(norm.GetStatus(), Status::kSuccess) << "mode=" << mode;
    EXPECT_EQ(RboPassFired(norm.Value(), "push_limit_topn_through_join"),
              mode == 0)
        << "mode=" << mode;
  }

  // NB1: limit_push_through_sort must keep prior_limit_offset != 0 intact.
  {
    Memo m;
    (void)m.Build({"t"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId sg = m.EnsureDerivedGroup({"t"}, "srt");
    m.AddExpression(
        sg, {.operation = LogicalOperator::kSort,
             .children = {gt},
             .target_list = {NamedExpression("", ColumnValueExp("t.a"))},
             .sort_ascending = {true}});
    const GroupId lg = m.EnsureDerivedGroup({"t"}, "lim");
    m.AddExpression(lg, {.operation = LogicalOperator::kLimit,
                         .children = {sg},
                         .limit_count = 5,
                         .limit_offset = 0,
                         .prior_limit_offset = 3});

    const auto norm = normalize::NormalizeMemoRoot(m, lg);
    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(RboPassFired(norm.Value(), "simplify_sorts_and_limits"));
    EXPECT_FALSE(has_op(m, norm.Value().root, LogicalOperator::kTopN));
  }
}

TEST(CascadesTest, Stage1bOrderDemandDropAggAndWindowRules) {
  const auto has_op = [](const Memo& m, GroupId root, LogicalOperator target) {
    std::vector<GroupId> stack{root};
    std::unordered_set<GroupId> seen;
    while (!stack.empty()) {
      const GroupId g = stack.back();
      stack.pop_back();
      if (!seen.insert(g).second) {
        continue;
      }
      for (const LogicalExpression& e : m.Get(g).expressions) {
        if (e.operation == target) {
          return true;
        }
        for (GroupId c : e.children) {
          stack.push_back(c);
        }
      }
    }
    return false;
  };
  const auto make_win_call = [](std::string fn, std::vector<Expression> args,
                                std::vector<Expression> part_by,
                                std::vector<WindowOrderTerm> order_by = {}) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = std::move(fn);
    w->args = std::move(args);
    w->partition_by = std::move(part_by);
    w->order_by = std::move(order_by);
    return Expression(std::move(w));
  };

  // 1. OrderDemandDrop: drops safe kSort beneath kJoin, standard kDistinct,
  //    order-insensitive agg, and mismatched kWindow; preserves throwing kSort,
  //    DISTINCT ON, order-sensitive agg (ARRAY_AGG), and matching kWindow.
  {
    Memo m;
    (void)m.Build({"a", "b"});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId sa = m.EnsureDerivedGroup({"a"}, "srt_a");
    m.AddExpression(
        sa, {.operation = LogicalOperator::kSort,
             .children = {ga},
             .target_list = {NamedExpression("", ColumnValueExp("a.x"))},
             .sort_ascending = {true}});
    const GroupId jg = m.EnsureDerivedGroup({"a", "b"}, "join_srt");
    m.AddExpression(jg, {.operation = LogicalOperator::kJoin,
                         .children = {sa, gb},
                         .predicate = BinaryExpressionExp(
                             ColumnValueExp("a.x"), BinaryOperation::kEquals,
                             ColumnValueExp("b.x"))});

    const auto norm = normalize::NormalizeMemoRoot(m, jg);

    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(RboPassFired(norm.Value(), "simplify_sorts_and_limits"));
    EXPECT_FALSE(has_op(m, norm.Value().root, LogicalOperator::kSort));
  }
  {
    Memo m;
    (void)m.Build({"a"});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId sa = m.EnsureDerivedGroup({"a"}, "srt_throw");
    m.AddExpression(
        sa, {.operation = LogicalOperator::kSort,
             .children = {ga},
             .target_list = {NamedExpression(
                 "", BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                         BinaryOperation::kDivide,
                                         ColumnValueExp("a.x")))},
             .sort_ascending = {true}});
    const GroupId dg = m.EnsureDerivedGroup({"a"}, "dist_std");
    m.AddExpression(
        dg, {.operation = LogicalOperator::kDistinct, .children = {sa}});

    const auto norm = normalize::NormalizeMemoRoot(m, dg);

    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m, norm.Value().root, LogicalOperator::kSort));
  }
  {
    Memo m;
    (void)m.Build({"a"});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId sa = m.EnsureDerivedGroup({"a"}, "srt_a");
    m.AddExpression(
        sa, {.operation = LogicalOperator::kSort,
             .children = {ga},
             .target_list = {NamedExpression("", ColumnValueExp("a.x"))},
             .sort_ascending = {true}});
    const GroupId ag = m.EnsureDerivedGroup({"a"}, "arr_agg");
    m.AddExpression(
        ag, {.operation = LogicalOperator::kAggregation,
             .children = {sa},
             .target_list = {NamedExpression(
                 "xs", AggregateExpressionExp(AggregationType::kArrayAgg,
                                              ColumnValueExp("a.y")))},
             .grouping_sets = {ColumnValueExp("a.g")}});

    const auto norm = normalize::NormalizeMemoRoot(m, ag);

    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m, norm.Value().root, LogicalOperator::kSort));
  }

  // 2. UniqueAggElim: GROUP BY PK folds COUNT(*)/COUNT(nn)/COUNT(nullable)/
  //    SUM(nn)/MIN/MAX/ANY_VALUE into kProjection; refuses nullable/kDouble/
  //    und:ci/INT32 SUM keys.
  {
    Memo m;
    (void)m.Build({"t"});
    Column c_pk("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    Column c_nn("nn", ValueType::kInt64, Constraint(Constraint::kNotNull));
    Column c_v("v", ValueType::kInt64);
    Column c_dbl("d", ValueType::kDouble, Constraint(Constraint::kUnique));
    c_dbl.SetNotNull(true);
    Column c_ci("s", ValueType::kVarChar, Constraint(Constraint::kUnique));
    c_ci.SetNotNull(true);
    c_ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    Column c_i32("i32", ValueType::kInt64, Constraint(Constraint::kNotNull));
    c_i32.SetIntegerBits(32);
    const Schema sc("t", {c_pk, c_nn, c_v, c_dbl, c_ci, c_i32});
    m.SetTableSchemas({{"t", sc}});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId agg = m.EnsureDerivedGroup({"t"}, "uniq_agg");
    m.AddExpression(
        agg,
        {.operation = LogicalOperator::kAggregation,
         .children = {gt},
         .target_list = {
             NamedExpression("cstar", AggregateExpressionExp(
                                          AggregationType::kCount, nullptr)),
             NamedExpression("cnn",
                             AggregateExpressionExp(AggregationType::kCount,
                                                    ColumnValueExp("t.nn"))),
             NamedExpression("cv",
                             AggregateExpressionExp(AggregationType::kCount,
                                                    ColumnValueExp("t.v"))),
             NamedExpression("snn",
                             AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("t.nn"))),
             NamedExpression("mv",
                             AggregateExpressionExp(AggregationType::kMin,
                                                    ColumnValueExp("t.v")))},
         .grouping_sets = {ColumnValueExp("t.id")}});

    const auto norm = normalize::NormalizeMemoRoot(m, agg);

    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(RboPassFired(norm.Value(), "simplify_aggregates"));
    EXPECT_FALSE(has_op(m, norm.Value().root, LogicalOperator::kAggregation));
    ASSERT_TRUE(has_op(m, norm.Value().root, LogicalOperator::kProjection));
    const auto& exprs = m.Get(norm.Value().root).expressions;
    const auto it = std::ranges::find_if(exprs, [](const LogicalExpression& e) {
      return e.operation == LogicalOperator::kProjection;
    });
    ASSERT_NE(it, exprs.end());
    ASSERT_EQ(it->target_list.size(), 6U);
    EXPECT_EQ(it->target_list[0].expression->ToString(), "t.id");
    EXPECT_EQ(it->target_list[1].expression->ToString(), "1");
    EXPECT_EQ(it->target_list[2].expression->ToString(), "1");
    EXPECT_NE(it->target_list[3].expression->ToString().find("CASE"),
              std::string::npos);
    EXPECT_EQ(it->target_list[4].expression->ToString(), "t.nn");
    EXPECT_EQ(it->target_list[5].expression->ToString(), "t.v");

    for (const char* bad_key : {"t.d", "t.s"}) {
      const GroupId bagg =
          m.EnsureDerivedGroup({"t"}, std::string("bad_key_") + bad_key);
      m.AddExpression(
          bagg,
          {.operation = LogicalOperator::kAggregation,
           .children = {gt},
           .target_list = {NamedExpression(
               "c", AggregateExpressionExp(AggregationType::kCount, nullptr))},
           .grouping_sets = {ColumnValueExp(bad_key)}});
      const auto bn = normalize::NormalizeMemoRoot(m, bagg);
      ASSERT_EQ(bn.GetStatus(), Status::kSuccess);
      EXPECT_TRUE(has_op(m, bn.Value().root, LogicalOperator::kAggregation))
          << bad_key;
    }
    const GroupId i32_agg = m.EnsureDerivedGroup({"t"}, "i32_sum");
    m.AddExpression(
        i32_agg, {.operation = LogicalOperator::kAggregation,
                  .children = {gt},
                  .target_list = {NamedExpression(
                      "s32", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("t.i32")))},
                  .grouping_sets = {ColumnValueExp("t.id")}});
    const auto i32_n = normalize::NormalizeMemoRoot(m, i32_agg);
    ASSERT_EQ(i32_n.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m, i32_n.Value().root, LogicalOperator::kAggregation));
  }

  // 3. FD GROUP BY key pruning + unique-key DISTINCT agg stripping.
  {
    Memo m;
    (void)m.Build({"t"});
    Column c_pk("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    Column c_v("v", ValueType::kInt64);
    Column c_g("g", ValueType::kInt64);
    m.SetTableSchemas({{"t", Schema("t", {c_pk, c_v, c_g})}});
    m.SetTableUniqueKeys({{"t", {{"g", "v"}}}});
    const GroupId gt = m.EnsureGroup({"t"});
    normalize::RboOptions opts;
    // Test FD GROUP BY pruning directly on non-unique-folded shape using
    // ARRAY_AGG (not single-row foldable) so kAggregation stays and drops t.v.
    const GroupId agg2 = m.EnsureDerivedGroup({"t"}, "fd_agg_keep");
    m.AddExpression(
        agg2,
        {.operation = LogicalOperator::kAggregation,
         .children = {gt},
         .target_list = {NamedExpression(
             "xs", AggregateExpressionExp(AggregationType::kArrayAgg,
                                          ColumnValueExp("t.g")))},
         .grouping_sets = {ColumnValueExp("t.id"), ColumnValueExp("t.v")}});
    const GroupId proj2 = m.EnsureDerivedGroup({"t"}, "fd_proj_keep");
    m.AddExpression(
        proj2, {.operation = LogicalOperator::kProjection,
                .children = {agg2},
                .target_list = {NamedExpression("", ColumnValueExp("t.id")),
                                NamedExpression("", ColumnValueExp("t.v")),
                                NamedExpression("xs", ColumnValueExp("xs"))}});

    const auto n2 = normalize::NormalizeMemoRoot(m, proj2, opts);

    ASSERT_EQ(n2.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(RboPassFired(n2.Value(), "simplify_aggregates"));
    const auto& pexpr = m.Get(n2.Value().root).expressions.front();
    ASSERT_EQ(pexpr.operation, LogicalOperator::kProjection);
    EXPECT_EQ(pexpr.target_list[1].name, "v");
    const auto& aexpr = m.Get(pexpr.children[0]).expressions.front();
    ASSERT_EQ(aexpr.operation, LogicalOperator::kAggregation);
    EXPECT_EQ(aexpr.grouping_sets.size(), 1U);
    EXPECT_EQ(aexpr.target_list.size(), 2U);

    // Unique-key DISTINCT strip:
    // (a) With nullable group key `g` under UNIQUE(g, v), rows (NULL, 10) and
    //     (NULL, 10) land in the same group, so BOTH COUNT(DISTINCT v) and
    //     ARRAY_AGG(DISTINCT v) must KEEP DISTINCT.
    const GroupId dagg = m.EnsureDerivedGroup({"t"}, "dist_strip_agg");
    m.AddExpression(
        dagg,
        {.operation = LogicalOperator::kAggregation,
         .children = {gt},
         .target_list = {NamedExpression("cd", AggregateExpressionExp(
                                                   AggregationType::kCount,
                                                   ColumnValueExp("t.v"),
                                                   /*distinct=*/true)),
                         NamedExpression("ad", AggregateExpressionExp(
                                                   AggregationType::kArrayAgg,
                                                   ColumnValueExp("t.v"),
                                                   /*distinct=*/true))},
         .grouping_sets = {ColumnValueExp("t.g")}});
    const auto dn = normalize::NormalizeMemoRoot(m, dagg);

    ASSERT_EQ(dn.GetStatus(), Status::kSuccess);
    const auto& da = m.Get(dn.Value().root).expressions.front();
    ASSERT_EQ(da.operation, LogicalOperator::kAggregation);
    EXPECT_TRUE(
        da.target_list[0].expression->AsAggregateExpression().Distinct());
    EXPECT_TRUE(
        da.target_list[1].expression->AsAggregateExpression().Distinct());

    // (b) With NOT NULL group key `g` and nullable `v` under UNIQUE(g, v),
    //     COUNT(DISTINCT v) strips DISTINCT (null-rejected arg only), while
    //     ARRAY_AGG(DISTINCT v) keeps DISTINCT because `v` is nullable.
    Memo m_nn;
    (void)m_nn.Build({"tnn"});
    Column c_gnn("g", ValueType::kInt64, Constraint(Constraint::kNotNull));
    Column c_vnull("v", ValueType::kInt64);
    m_nn.SetTableSchemas({{"tnn", Schema("tnn", {c_gnn, c_vnull})}});
    m_nn.SetTableUniqueKeys({{"tnn", {{"g", "v"}}}});
    const GroupId gtnn = m_nn.EnsureGroup({"tnn"});
    const GroupId dagg_nn = m_nn.EnsureDerivedGroup({"tnn"}, "dist_strip_nn");
    m_nn.AddExpression(
        dagg_nn,
        {.operation = LogicalOperator::kAggregation,
         .children = {gtnn},
         .target_list = {NamedExpression("cd", AggregateExpressionExp(
                                                   AggregationType::kCount,
                                                   ColumnValueExp("tnn.v"),
                                                   /*distinct=*/true)),
                         NamedExpression("ad", AggregateExpressionExp(
                                                   AggregationType::kArrayAgg,
                                                   ColumnValueExp("tnn.v"),
                                                   /*distinct=*/true))},
         .grouping_sets = {ColumnValueExp("tnn.g")}});
    const auto dn_nn = normalize::NormalizeMemoRoot(m_nn, dagg_nn);

    ASSERT_EQ(dn_nn.GetStatus(), Status::kSuccess);
    const auto& da_nn = m_nn.Get(dn_nn.Value().root).expressions.front();
    ASSERT_EQ(da_nn.operation, LogicalOperator::kAggregation);
    EXPECT_FALSE(
        da_nn.target_list[0].expression->AsAggregateExpression().Distinct());
    EXPECT_TRUE(
        da_nn.target_list[1].expression->AsAggregateExpression().Distinct());
  }

  // 4. Window Top-K, 1-row partition fold, PARTITION BY FD normalization, and
  //    min-sort scheduling.
  {
    Memo m;
    (void)m.Build({"t"});
    Column c_pk("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    Column c_a("a", ValueType::kInt64, Constraint(Constraint::kNotNull));
    Column c_b("b", ValueType::kInt64);
    m.SetTableSchemas({{"t", Schema("t", {c_pk, c_a, c_b})}});
    const GroupId gt = m.EnsureGroup({"t"});

    // 4a. Unpartitioned ROW_NUMBER() <= 5 -> ranking_limit=5 + pushed kTopN.
    const GroupId w1 = m.EnsureDerivedGroup({"t"}, "w_topk");
    m.AddExpression(
        w1, {.operation = LogicalOperator::kWindow,
             .children = {gt},
             .target_list = {NamedExpression(
                 "rn", make_win_call("ROW_NUMBER", {}, {},
                                     {{.expression = ColumnValueExp("t.a"),
                                       .ascending = true}}))}});
    const GroupId s1 = m.EnsureDerivedGroup({"t"}, "sel_topk");
    m.AddExpression(s1,
                    {.operation = LogicalOperator::kSelection,
                     .children = {w1},
                     .predicate = BinaryExpressionExp(
                         ColumnValueExp("rn"), BinaryOperation::kLessThanEquals,
                         ConstantValueExp(Value(int64_t{5})))});

    const auto n_topk = normalize::NormalizeMemoRoot(m, s1);

    ASSERT_EQ(n_topk.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m, n_topk.Value().root, LogicalOperator::kTopN));
    const auto& sel_e = m.Get(n_topk.Value().root).expressions.front();
    const auto& win_e = m.Get(sel_e.children[0]).expressions.front();
    EXPECT_EQ(win_e.ranking_limit, std::optional<size_t>{5});

    // 4b. Singleton partition fold: PARTITION BY PK folds ROW_NUMBER & SUM(a)
    //     and eliminates kWindow -> kProjection; mixed unfoldable NTILE stays.
    const GroupId w_fold = m.EnsureDerivedGroup({"t"}, "w_fold");
    m.AddExpression(
        w_fold,
        {.operation = LogicalOperator::kWindow,
         .children = {gt},
         .target_list = {
             NamedExpression("rn", make_win_call("ROW_NUMBER", {},
                                                 {ColumnValueExp("t.id")})),
             NamedExpression("sa", make_win_call("SUM", {ColumnValueExp("t.a")},
                                                 {ColumnValueExp("t.id")}))},
         .partition_by = {ColumnValueExp("t.id")}});
    const auto n_fold = normalize::NormalizeMemoRoot(m, w_fold);

    ASSERT_EQ(n_fold.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(has_op(m, n_fold.Value().root, LogicalOperator::kWindow));
    EXPECT_TRUE(has_op(m, n_fold.Value().root, LogicalOperator::kProjection));

    // 4c. PARTITION BY FD + constant + duplicate normalization on non-foldable
    //     window (NTILE(4) OVER (PARTITION BY t.id, t.b, 42, t.id)).
    const GroupId w_pb = m.EnsureDerivedGroup({"t"}, "w_pb");
    m.AddExpression(
        w_pb,
        {.operation = LogicalOperator::kWindow,
         .children = {gt},
         .target_list = {NamedExpression(
             "nt", make_win_call("NTILE", {ConstantValueExp(Value(int64_t{4}))},
                                 {ColumnValueExp("t.id"), ColumnValueExp("t.b"),
                                  ConstantValueExp(Value(int64_t{42})),
                                  ColumnValueExp("t.id")}))},
         .partition_by = {ColumnValueExp("t.id"), ColumnValueExp("t.b"),
                          ConstantValueExp(Value(int64_t{42})),
                          ColumnValueExp("t.id")}});
    const auto n_pb = normalize::NormalizeMemoRoot(m, w_pb);

    ASSERT_EQ(n_pb.GetStatus(), Status::kSuccess);
    const auto& pb_e = m.Get(n_pb.Value().root).expressions.front();
    ASSERT_EQ(pb_e.operation, LogicalOperator::kWindow);
    EXPECT_EQ(pb_e.partition_by.size(), 1U);
    EXPECT_EQ(pb_e.partition_by[0]->ToString(), "t.id");

    // 4d. Window min-sort scheduling: Projection -> Sort(t.a) -> W2(PB t.b) ->
    //     W1(PB t.a) swaps W1 above W2 so W1 delivers Sort(t.a).
    const GroupId wa = m.EnsureDerivedGroup({"t"}, "wa");
    m.AddExpression(
        wa, {.operation = LogicalOperator::kWindow,
             .children = {gt},
             .target_list = {NamedExpression(
                 "ra", make_win_call("ROW_NUMBER", {}, {ColumnValueExp("t.a")},
                                     {{.expression = ColumnValueExp("t.a"),
                                       .ascending = true}}))},
             .partition_by = {ColumnValueExp("t.a")}});
    const GroupId wb = m.EnsureDerivedGroup({"t"}, "wb");
    m.AddExpression(
        wb, {.operation = LogicalOperator::kWindow,
             .children = {wa},
             .target_list = {NamedExpression(
                 "rb", make_win_call("ROW_NUMBER", {}, {ColumnValueExp("t.b")},
                                     {{.expression = ColumnValueExp("t.b"),
                                       .ascending = true}}))},
             .partition_by = {ColumnValueExp("t.b")}});
    const GroupId srt = m.EnsureDerivedGroup({"t"}, "srt_a");
    m.AddExpression(
        srt, {.operation = LogicalOperator::kSort,
              .children = {wb},
              .target_list = {NamedExpression("", ColumnValueExp("t.a"))},
              .sort_ascending = {true}});
    const GroupId pr = m.EnsureDerivedGroup({"t"}, "pr_win");
    m.AddExpression(
        pr, {.operation = LogicalOperator::kProjection,
             .children = {srt},
             .target_list = {NamedExpression("a", ColumnValueExp("t.a")),
                             NamedExpression("ra", ColumnValueExp("ra")),
                             NamedExpression("rb", ColumnValueExp("rb"))}});

    const auto n_sched = normalize::NormalizeMemoRoot(m, pr);

    ASSERT_EQ(n_sched.GetStatus(), Status::kSuccess);
    const auto& pr_e = m.Get(n_sched.Value().root).expressions.front();
    const auto& srt_e = m.Get(pr_e.children[0]).expressions.front();
    const auto& top_w = m.Get(srt_e.children[0]).expressions.front();
    ASSERT_EQ(top_w.operation, LogicalOperator::kWindow);
    EXPECT_EQ(top_w.target_list[0].name, "ra");
    const auto& bot_w = m.Get(top_w.children[0]).expressions.front();
    ASSERT_EQ(bot_w.operation, LogicalOperator::kWindow);
    EXPECT_EQ(bot_w.target_list[0].name, "rb");
  }
}

TEST(CascadesTest, Stage1bGeneralizedJoinElimAndRecursiveDepthRules) {
  const auto has_op = [](const Memo& m, GroupId root, LogicalOperator target) {
    std::vector<GroupId> stack{root};
    std::unordered_set<GroupId> seen;
    while (!stack.empty()) {
      const GroupId g = stack.back();
      stack.pop_back();
      if (!seen.insert(g).second) {
        continue;
      }
      for (const LogicalExpression& e : m.Get(g).expressions) {
        if (e.operation == target) {
          return true;
        }
        for (GroupId c : e.children) {
          stack.push_back(c);
        }
      }
    }
    return false;
  };
  const auto col_eq = [](const char* l, const char* r) {
    return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                               ColumnValueExp(r));
  };

  // 1. 3-table LEFT JOIN elimination (composite PK) + RIGHT JOIN elimination +
  //    refusal on throwing RHS filter.
  {
    Memo m;
    (void)m.Build({"a", "b", "c"});
    const Schema sc_a("a", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))});
    const Schema sc_b(
        "b", {Column("id", ValueType::kInt64), Column("k1", ValueType::kInt64),
              Column("k2", ValueType::kInt64)});
    const Schema sc_c(
        "c", {Column("k1", ValueType::kInt64, Constraint(Constraint::kNotNull)),
              Column("k2", ValueType::kInt64, Constraint(Constraint::kNotNull)),
              Column("v", ValueType::kInt64)});
    m.SetTableSchemas({{"a", sc_a}, {"b", sc_b}, {"c", sc_c}});
    m.SetTableUniqueKeys({{"c", {{"k1", "k2"}}}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId jab = m.EnsureDerivedGroup({"a", "b"}, "jab");
    m.AddExpression(jab, {.operation = LogicalOperator::kJoin,
                          .children = {ga, gb},
                          .predicate = col_eq("a.id", "b.id")});
    const GroupId lj = m.EnsureDerivedGroup({"a", "b", "c"}, "lj_c");
    m.AddExpression(lj, {.operation = LogicalOperator::kOuterJoin,
                         .children = {jab, gc},
                         .predicate = BinaryExpressionExp(
                             col_eq("b.k1", "c.k1"), BinaryOperation::kAnd,
                             col_eq("b.k2", "c.k2")),
                         .join_type = 0});
    const GroupId proj = m.EnsureDerivedGroup({"a", "b", "c"}, "proj_ab");
    m.AddExpression(
        proj, {.operation = LogicalOperator::kProjection,
               .children = {lj},
               .target_list = {NamedExpression("id", ColumnValueExp("a.id"))}});

    const auto norm = normalize::NormalizeMemoRoot(m, proj);

    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(has_op(m, norm.Value().root, LogicalOperator::kOuterJoin));
    EXPECT_EQ(m.Get(norm.Value().root).relations,
              (std::vector<std::string>{"a", "b"}));

    // RIGHT JOIN dropping unused unique LHS (`a` PK) when only `b` is
    // projected.
    const GroupId rj = m.EnsureDerivedGroup({"a", "b"}, "rj_ab");
    m.AddExpression(rj, {.operation = LogicalOperator::kOuterJoin,
                         .children = {ga, gb},
                         .predicate = col_eq("a.id", "b.id"),
                         .join_type = 1});
    const GroupId proj_b = m.EnsureDerivedGroup({"a", "b"}, "proj_b");
    m.AddExpression(
        proj_b,
        {.operation = LogicalOperator::kProjection,
         .children = {rj},
         .target_list = {NamedExpression("id", ColumnValueExp("b.id"))}});

    const auto rn = normalize::NormalizeMemoRoot(m, proj_b);

    ASSERT_EQ(rn.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(has_op(m, rn.Value().root, LogicalOperator::kOuterJoin));
    EXPECT_EQ(m.Get(rn.Value().root).relations,
              (std::vector<std::string>{"b"}));
  }

  // 2. Generalized INNER JOIN FK elimination (composite enforced FK), plus
  //    refusals on NOT ENFORCED, nullable child FK, and filtered parent scan.
  for (const int mode : {0, 1, 2, 3}) {
    // mode 0: enforced composite NOT NULL FK -> eliminates parent `p`.
    // mode 1: NOT ENFORCED FK -> must NOT eliminate.
    // mode 2: nullable second child FK column -> must NOT eliminate.
    // mode 3: parent scan has filter -> must NOT eliminate.
    Memo m;
    (void)m.Build({"c", "p"});
    const Schema sc_c(
        "c",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("fk1", ValueType::kInt64, Constraint(Constraint::kNotNull)),
         mode == 2 ? Column("fk2", ValueType::kInt64)
                   : Column("fk2", ValueType::kInt64,
                            Constraint(Constraint::kNotNull))});
    const Schema sc_p(
        "p", {Column("k1", ValueType::kInt64, Constraint(Constraint::kNotNull)),
              Column("k2", ValueType::kInt64, Constraint(Constraint::kNotNull)),
              Column("active", ValueType::kInt64)});
    m.SetTableSchemas({{"c", sc_c}, {"p", sc_p}});
    m.SetTableUniqueKeys({{"p", {{"k1", "k2"}}}});
    m.SetTableForeignKeys({{"c",
                            {TableForeignKey{.name = "fk_cp",
                                             .child_columns = {"fk1", "fk2"},
                                             .parent_table = "p",
                                             .parent_columns = {"k1", "k2"},
                                             .enforced = (mode != 1)}}}});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gp = m.EnsureGroup({"p"});
    if (mode == 3) {
      m.MergeScanFilter(
          gp, BinaryExpressionExp(ColumnValueExp("p.active"),
                                  BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{1}))));
    }
    const GroupId jg = m.EnsureDerivedGroup({"c", "p"}, "fk_inner");
    m.AddExpression(jg, {.operation = LogicalOperator::kJoin,
                         .children = {gc, gp},
                         .predicate = BinaryExpressionExp(
                             col_eq("c.fk1", "p.k1"), BinaryOperation::kAnd,
                             col_eq("c.fk2", "p.k2"))});
    const GroupId proj = m.EnsureDerivedGroup({"c", "p"}, "proj_c");
    m.AddExpression(
        proj, {.operation = LogicalOperator::kProjection,
               .children = {jg},
               .target_list = {NamedExpression("id", ColumnValueExp("c.id"))}});

    const auto norm = normalize::NormalizeMemoRoot(m, proj);

    ASSERT_EQ(norm.GetStatus(), Status::kSuccess) << "mode=" << mode;
    EXPECT_EQ(has_op(m, norm.Value().root, LogicalOperator::kJoin), mode != 0)
        << "mode=" << mode;
    if (mode == 0) {
      EXPECT_EQ(m.Get(norm.Value().root).relations,
                (std::vector<std::string>{"c"}));
    }
  }

  // 3. Empty-RHS AntiJoin fold + RIGHT JOIN -> AntiJoin.
  {
    Memo m;
    (void)m.Build({"a", "b"});
    m.SetTableSchemas(
        {{"a", Schema("a", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})},
         {"b", Schema("b", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kNotNull))})}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId eb = m.EnsureDerivedGroup({"b"}, "empty_b");
    m.AddExpression(eb,
                    {.operation = LogicalOperator::kEmpty, .children = {gb}});
    const GroupId aj = m.EnsureDerivedGroup({"a", "b"}, "anti_emp");
    m.AddExpression(
        aj, {.operation = LogicalOperator::kAntiJoin,
             .children = {ga, eb},
             .predicate = col_eq("a.id", "b.id"),
             .join_type = static_cast<uint8_t>(JoinKind::kNullAwareAnti)});
    const GroupId pa = m.EnsureDerivedGroup({"a", "b"}, "proj_a");
    m.AddExpression(
        pa, {.operation = LogicalOperator::kProjection,
             .children = {aj},
             .target_list = {NamedExpression("id", ColumnValueExp("a.id"))}});

    const auto na = normalize::NormalizeMemoRoot(m, pa);

    ASSERT_EQ(na.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(has_op(m, na.Value().root, LogicalOperator::kAntiJoin));
    EXPECT_EQ(m.Get(na.Value().root).relations,
              (std::vector<std::string>{"a"}));

    // RIGHT JOIN ... WHERE a.id IS NULL -> kAntiJoin(b, a).
    const GroupId rj = m.EnsureDerivedGroup({"a", "b"}, "rj_anti");
    m.AddExpression(rj, {.operation = LogicalOperator::kOuterJoin,
                         .children = {ga, gb},
                         .predicate = col_eq("a.id", "b.id"),
                         .join_type = 1});
    const GroupId sel = m.EnsureDerivedGroup({"a", "b"}, "sel_null_a");
    m.AddExpression(sel,
                    {.operation = LogicalOperator::kSelection,
                     .children = {rj},
                     .predicate = UnaryExpressionExp(ColumnValueExp("a.id"),
                                                     UnaryOperation::kIsNull)});
    const GroupId pb = m.EnsureDerivedGroup({"a", "b"}, "proj_b_anti");
    m.AddExpression(
        pb, {.operation = LogicalOperator::kProjection,
             .children = {sel},
             .target_list = {NamedExpression("id", ColumnValueExp("b.id"))}});

    const auto nr = normalize::NormalizeMemoRoot(m, pb);

    ASSERT_EQ(nr.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m, nr.Value().root, LogicalOperator::kAntiJoin));
    EXPECT_FALSE(has_op(m, nr.Value().root, LogicalOperator::kOuterJoin));
  }

  // 4. Recursive CTE depth = K, partial pushdown with safe sibling, and
  //    contradictory/negative range -> kEmpty (refuses ParameterSlot & throw).
  {
    Memo m;
    (void)m.Build({"r"});
    m.SetTableSchemas({{"r", Schema("r", {Column("d", ValueType::kInt64),
                                          Column("v", ValueType::kInt64)})}});
    const GroupId cte_g = m.EnsureDerivedGroup({"r"}, "rcte_eq");
    LogicalExpression cte{.operation = LogicalOperator::kRecursiveCte,
                          .cte_name = "r"};
    cte.depth_spec =
        RecursiveDepthSpec{.column = "d", .lower = 0, .upper = 100};
    m.AddExpression(cte_g, cte);

    // 4a. depth = 3 AND r.v > 10 -> depth_spec [3, 3] + residual r.v > 10.
    const GroupId sel_eq = m.EnsureDerivedGroup({"r"}, "sel_eq_mix");
    m.AddExpression(
        sel_eq, {.operation = LogicalOperator::kSelection,
                 .children = {cte_g},
                 .predicate = BinaryExpressionExp(
                     BinaryExpressionExp(ColumnValueExp("r.d"),
                                         BinaryOperation::kEquals,
                                         ConstantValueExp(Value(int64_t{3}))),
                     BinaryOperation::kAnd,
                     BinaryExpressionExp(
                         ColumnValueExp("r.v"), BinaryOperation::kGreaterThan,
                         ConstantValueExp(Value(int64_t{10}))))});
    const auto n_eq = normalize::NormalizeMemoRoot(m, sel_eq);

    ASSERT_EQ(n_eq.GetStatus(), Status::kSuccess);
    const auto& se = m.Get(n_eq.Value().root).expressions.front();
    ASSERT_EQ(se.operation, LogicalOperator::kSelection);
    ASSERT_EQ(se.children.size(), 1U);
    const auto& ce = m.Get(se.children[0]).expressions.front();
    ASSERT_TRUE(ce.depth_spec.has_value());
    EXPECT_EQ(ce.depth_spec->lower, 3);
    EXPECT_EQ(ce.depth_spec->upper, 3);

    // 4b. depth = 3 AND depth = 5 -> empty depth_spec [1, 0] (zero recursive
    //     steps while keeping depth-0 anchor error semantics).
    const GroupId sel_contra = m.EnsureDerivedGroup({"r"}, "sel_contra");
    m.AddExpression(sel_contra,
                    {.operation = LogicalOperator::kSelection,
                     .children = {cte_g},
                     .predicate = BinaryExpressionExp(
                         BinaryExpressionExp(
                             ColumnValueExp("r.d"), BinaryOperation::kEquals,
                             ConstantValueExp(Value(int64_t{3}))),
                         BinaryOperation::kAnd,
                         BinaryExpressionExp(
                             ColumnValueExp("r.d"), BinaryOperation::kEquals,
                             ConstantValueExp(Value(int64_t{5}))))});
    const auto n_contra = normalize::NormalizeMemoRoot(m, sel_contra);

    ASSERT_EQ(n_contra.GetStatus(), Status::kSuccess);
    const auto& contra_e = m.Get(n_contra.Value().root).expressions.front();
    ASSERT_EQ(contra_e.operation, LogicalOperator::kRecursiveCte);
    ASSERT_TRUE(contra_e.depth_spec.has_value());
    EXPECT_GT(contra_e.depth_spec->lower, contra_e.depth_spec->upper);

    // 4c. depth = @param must NOT bake parameter literal into depth_spec.
    const GroupId sel_param = m.EnsureDerivedGroup({"r"}, "sel_param");
    m.AddExpression(
        sel_param,
        {.operation = LogicalOperator::kSelection,
         .children = {cte_g},
         .predicate = BinaryExpressionExp(
             ColumnValueExp("r.d"), BinaryOperation::kEquals,
             std::make_shared<ParameterSlot>(0, Value(int64_t{3})))});
    const auto n_param = normalize::NormalizeMemoRoot(m, sel_param);

    ASSERT_EQ(n_param.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(RboPassFired(n_param.Value(), "simplify_setops_unnest_cte"));

    // 4d. depth = 3 AND 1 / r.v > 0 must NOT reorder past throwing sibling.
    const GroupId sel_throw = m.EnsureDerivedGroup({"r"}, "sel_throw");
    m.AddExpression(
        sel_throw,
        {.operation = LogicalOperator::kSelection,
         .children = {cte_g},
         .predicate = BinaryExpressionExp(
             BinaryExpressionExp(ColumnValueExp("r.d"),
                                 BinaryOperation::kEquals,
                                 ConstantValueExp(Value(int64_t{3}))),
             BinaryOperation::kAnd,
             BinaryExpressionExp(
                 BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                     BinaryOperation::kDivide,
                                     ColumnValueExp("r.v")),
                 BinaryOperation::kGreaterThan,
                 ConstantValueExp(Value(int64_t{0}))))});
    const auto n_throw = normalize::NormalizeMemoRoot(m, sel_throw);

    ASSERT_EQ(n_throw.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(RboPassFired(n_throw.Value(), "simplify_setops_unnest_cte"));
  }
}

TEST(CascadesTest, Stage1bRboSoundnessRegressions) {
  const auto has_op = [](const Memo& m, GroupId root, LogicalOperator target) {
    std::vector<GroupId> stack{root};
    std::unordered_set<GroupId> seen;
    while (!stack.empty()) {
      const GroupId g = stack.back();
      stack.pop_back();
      if (!seen.insert(g).second) {
        continue;
      }
      for (const LogicalExpression& e : m.Get(g).expressions) {
        if (e.operation == target) {
          return true;
        }
        for (GroupId c : e.children) {
          stack.push_back(c);
        }
      }
    }
    return false;
  };
  const auto make_win = [](std::string fn, std::vector<Expression> args,
                           std::vector<Expression> pb = {},
                           std::vector<WindowOrderTerm> ob = {}) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = std::move(fn);
    w->args = std::move(args);
    w->partition_by = std::move(pb);
    w->order_by = std::move(ob);
    return w;
  };

  // B1: PipelineLowering execution parity for UNIQUE(g, v) with nullable `g`
  // vs NOT NULL `g`, plus NullHandling/ArrayElementSqlType preservation.
  {
    const std::string db_name = "stage1b_b1_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    TransactionContext setup = db->BeginContext();
    const Schema sc_null("u_null", {Column("g", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)});
    ASSERT_SUCCESS(db->CreateTable(setup, sc_null).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_null,
                          setup.GetTable("u_null"));
    ASSERT_SUCCESS(
        tbl_null->Insert(setup.txn_, Row({Value(), Value(int64_t{10})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl_null->Insert(setup.txn_, Row({Value(), Value(int64_t{10})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl_null->Insert(setup.txn_, Row({Value(), Value()})).GetStatus());
    ASSERT_SUCCESS(
        tbl_null
            ->Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{10})}))
            .GetStatus());
    ASSERT_SUCCESS(
        tbl_null
            ->Insert(setup.txn_, Row({Value(int64_t{1}), Value(int64_t{20})}))
            .GetStatus());
    ASSERT_SUCCESS(db->RefreshStatistics(setup, "u_null"));
    ASSERT_SUCCESS(setup.PreCommit());

    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_null,
                          tx.GetStats("u_null"));

    Memo m;
    (void)m.Build({"u_null"});
    m.SetTableSchemas({{"u_null", sc_null}});
    m.SetTableUniqueKeys({{"u_null", {{"g", "v"}}}});
    const GroupId g0 = m.EnsureGroup({"u_null"});
    const GroupId agg_g = m.EnsureDerivedGroup({"u_null"}, "b1_null_g");
    m.AddExpression(
        agg_g,
        {.operation = LogicalOperator::kAggregation,
         .children = {g0},
         .target_list = {NamedExpression("cd", AggregateExpressionExp(
                                                   AggregationType::kCount,
                                                   ColumnValueExp("u_null.v"),
                                                   /*distinct=*/true)),
                         NamedExpression("sd", AggregateExpressionExp(
                                                   AggregationType::kSum,
                                                   ColumnValueExp("u_null.v"),
                                                   /*distinct=*/true))},
         .grouping_sets = {ColumnValueExp("u_null.g")}});

    const auto norm = normalize::NormalizeMemoRoot(m, agg_g);

    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    const auto& ae = m.Get(norm.Value().root).expressions.front();
    ASSERT_EQ(ae.operation, LogicalOperator::kAggregation);
    EXPECT_TRUE(
        ae.target_list[0].expression->AsAggregateExpression().Distinct());
    EXPECT_TRUE(
        ae.target_list[1].expression->AsAggregateExpression().Distinct());

    const Plan scan = std::make_shared<FullScanPlan>(*tbl_null, *st_null);
    const Plan plan = std::make_shared<HashAggregatePlan>(
        scan, AggregatePayload{.group_keys = {NamedExpression(
                                   "g", ColumnValueExp("u_null.g"))},
                               .aggregates = ae.target_list});
    auto drain = [](const Plan& p, TransactionContext& ctx) {
      auto exec_or = PipelineLowering::LowerToExecutor(p, ctx);
      EXPECT_TRUE(exec_or.HasValue()) << ToString(exec_or.GetStatus());
      std::vector<Row> rows;
      if (!exec_or.HasValue()) {
        return rows;
      }
      Executor exec = exec_or.MoveValue();
      DataChunk chunk;
      while (exec->NextBatch(&chunk, 128)) {
        for (size_t i = 0; i < chunk.Size(); ++i) {
          rows.push_back(chunk.RowAt(i));
        }
      }
      std::ranges::sort(rows, [](const Row& a, const Row& b) {
        return a.ToString() < b.ToString();
      });
      return rows;
    };
    const auto rows = drain(plan, tx);
    ASSERT_EQ(rows.size(), 2U);
    bool saw_null_group = false;
    bool saw_one_group = false;
    for (const Row& r : rows) {
      if (r[0].IsNull()) {
        saw_null_group = true;
        EXPECT_EQ(r[1], Value(int64_t{1}));
        EXPECT_EQ(r[2], Value(int64_t{10}));
      } else if (r[0] == Value(int64_t{1})) {
        saw_one_group = true;
        EXPECT_EQ(r[1], Value(int64_t{2}));
        EXPECT_EQ(r[2], Value(int64_t{30}));
      }
    }
    EXPECT_TRUE(saw_null_group);
    EXPECT_TRUE(saw_one_group);
    ASSERT_SUCCESS(tx.Abort());

    // Guard NullHandling::kIgnoreNulls & non-empty ArrayElementSqlType on
    // NOT NULL UNIQUE(g, v) + UniqueAggElim empty target name / IGNORE NULLS.
    Memo m_meta;
    (void)m_meta.Build({"t"});
    m_meta.SetTableSchemas(
        {{"t", Schema("t", {Column("g", ValueType::kInt64,
                                   Constraint(Constraint::kNotNull)),
                            Column("v", ValueType::kInt64,
                                   Constraint(Constraint::kNotNull))})}});
    m_meta.SetTableUniqueKeys({{"t", {{"g", "v"}}}});
    const GroupId gt = m_meta.EnsureGroup({"t"});
    auto agg_ign = std::make_shared<AggregateExpression>(
        AggregationType::kArrayAgg, ColumnValueExp("t.v"), /*distinct=*/true);
    agg_ign->SetNullHandling(NullHandling::kIgnore);
    auto agg_elem = std::make_shared<AggregateExpression>(
        AggregationType::kArrayAgg, ColumnValueExp("t.v"), /*distinct=*/true);
    agg_elem->SetArrayElementSqlType("INT64");
    const GroupId am = m_meta.EnsureDerivedGroup({"t"}, "b1_meta_keep");
    m_meta.AddExpression(am, {.operation = LogicalOperator::kAggregation,
                              .children = {gt},
                              .target_list = {NamedExpression("a1", agg_ign),
                                              NamedExpression("a2", agg_elem)},
                              .grouping_sets = {ColumnValueExp("t.g")}});

    const auto nm = normalize::NormalizeMemoRoot(m_meta, am);

    ASSERT_EQ(nm.GetStatus(), Status::kSuccess);
    const auto& ame = m_meta.Get(nm.Value().root).expressions.front();
    EXPECT_TRUE(
        ame.target_list[0].expression->AsAggregateExpression().Distinct());
    EXPECT_EQ(ame.target_list[0]
                  .expression->AsAggregateExpression()
                  .GetNullHandling(),
              NullHandling::kIgnore);
    EXPECT_TRUE(
        ame.target_list[1].expression->AsAggregateExpression().Distinct());
    EXPECT_EQ(ame.target_list[1]
                  .expression->AsAggregateExpression()
                  .ArrayElementSqlType(),
              "INT64");

    // Nit (a): UniqueAggElim refuses unnamed target.
    Memo m_ua;
    (void)m_ua.Build({"t"});
    m_ua.SetTableSchemas(
        {{"t", Schema("t", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("v", ValueType::kInt64)})}});
    const GroupId gua = m_ua.EnsureGroup({"t"});
    const GroupId ua_g = m_ua.EnsureDerivedGroup({"t"}, "ua_unnamed");
    m_ua.AddExpression(
        ua_g,
        {.operation = LogicalOperator::kAggregation,
         .children = {gua},
         .target_list = {NamedExpression(
             "", AggregateExpressionExp(AggregationType::kCount, nullptr))},
         .grouping_sets = {ColumnValueExp("t.id")}});
    const auto n_ua = normalize::NormalizeMemoRoot(m_ua, ua_g);
    ASSERT_EQ(n_ua.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m_ua, n_ua.Value().root, LogicalOperator::kAggregation));
  }

  // B2: fd_group_by_key_pruning guards for multi-table bare cols, mixed
  // agg+col targets, alias shadowing, and non-root qualifier preservation.
  {
    // B2(a): Multi-table bare column `v` above must NOT drop `t1.v`.
    Memo m;
    (void)m.Build({"t1", "t2"});
    m.SetTableSchemas(
        {{"t1", Schema("t1", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey)),
                              Column("v", ValueType::kInt64)})},
         {"t2", Schema("t2", {Column("id", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey)),
                              Column("w", ValueType::kInt64)})}});
    const GroupId g1 = m.EnsureGroup({"t1"});
    const GroupId g2 = m.EnsureGroup({"t2"});
    const GroupId jg = m.EnsureDerivedGroup({"t1", "t2"}, "b2_j");
    m.AddExpression(jg, {.operation = LogicalOperator::kJoin,
                         .children = {g1, g2},
                         .predicate = BinaryExpressionExp(
                             ColumnValueExp("t1.id"), BinaryOperation::kEquals,
                             ColumnValueExp("t2.id"))});
    const GroupId ag = m.EnsureDerivedGroup({"t1", "t2"}, "b2_agg_bare");
    m.AddExpression(
        ag,
        {.operation = LogicalOperator::kAggregation,
         .children = {jg},
         .target_list = {NamedExpression(
             "xs", AggregateExpressionExp(AggregationType::kArrayAgg,
                                          ColumnValueExp("t2.w")))},
         .grouping_sets = {ColumnValueExp("t1.id"), ColumnValueExp("t1.v")}});
    const GroupId pr = m.EnsureDerivedGroup({"t1", "t2"}, "b2_pr_bare");
    m.AddExpression(
        pr, {.operation = LogicalOperator::kProjection,
             .children = {ag},
             .target_list = {NamedExpression("", ColumnValueExp("t1.id")),
                             NamedExpression("", ColumnValueExp("v")),
                             NamedExpression("xs", ColumnValueExp("xs"))}});

    const auto nb = normalize::NormalizeMemoRoot(m, pr);

    ASSERT_EQ(nb.GetStatus(), Status::kSuccess);
    const auto& pe = m.Get(nb.Value().root).expressions.front();
    const auto& ae = m.Get(pe.children[0]).expressions.front();
    EXPECT_EQ(ae.grouping_sets.size(), 2U);

    // B2(b) mixed COUNT(*) + t.v, B2(c) alias shadowing SUM(t.g) AS v, and
    // B2(c) non-root qualified column preservation.
    Memo m1;
    (void)m1.Build({"t"});
    m1.SetTableSchemas(
        {{"t", Schema("t", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("v", ValueType::kInt64),
                            Column("g", ValueType::kInt64)})}});
    const GroupId gt = m1.EnsureGroup({"t"});

    // Mixed agg + bare key inside target_list.
    const GroupId ag_mix = m1.EnsureDerivedGroup({"t"}, "b2_mix");
    m1.AddExpression(
        ag_mix,
        {.operation = LogicalOperator::kAggregation,
         .children = {gt},
         .target_list = {NamedExpression(
             "mix",
             BinaryExpressionExp(
                 AggregateExpressionExp(AggregationType::kCount, nullptr),
                 BinaryOperation::kAdd, ColumnValueExp("t.v")))},
         .grouping_sets = {ColumnValueExp("t.id"), ColumnValueExp("t.v")}});
    const GroupId pr_mix = m1.EnsureDerivedGroup({"t"}, "b2_pr_mix");
    m1.AddExpression(
        pr_mix,
        {.operation = LogicalOperator::kProjection,
         .children = {ag_mix},
         .target_list = {NamedExpression("id", ColumnValueExp("t.id")),
                         NamedExpression("mix", ColumnValueExp("mix"))}});
    const auto nmix = normalize::NormalizeMemoRoot(m1, pr_mix);
    ASSERT_EQ(nmix.GetStatus(), Status::kSuccess);
    const auto& pm = m1.Get(nmix.Value().root).expressions.front();
    EXPECT_EQ(m1.Get(pm.children[0]).expressions.front().grouping_sets.size(),
              2U);

    // Alias shadowing: SUM(t.g) AS v must NOT rewrite bare `v` above.
    const GroupId ag_sh = m1.EnsureDerivedGroup({"t"}, "b2_shadow");
    m1.AddExpression(
        ag_sh,
        {.operation = LogicalOperator::kAggregation,
         .children = {gt},
         .target_list = {NamedExpression(
             "v", AggregateExpressionExp(AggregationType::kArrayAgg,
                                         ColumnValueExp("t.g")))},
         .grouping_sets = {ColumnValueExp("t.id"), ColumnValueExp("t.v")}});
    const GroupId pr_sh = m1.EnsureDerivedGroup({"t"}, "b2_pr_shadow");
    m1.AddExpression(
        pr_sh,
        {.operation = LogicalOperator::kProjection,
         .children = {ag_sh},
         .target_list = {NamedExpression("id", ColumnValueExp("t.id")),
                         NamedExpression("out_v", ColumnValueExp("v"))}});
    const auto nsh = normalize::NormalizeMemoRoot(m1, pr_sh);
    ASSERT_EQ(nsh.GetStatus(), Status::kSuccess);
    const auto& ps = m1.Get(nsh.Value().root).expressions.front();
    EXPECT_EQ(m1.Get(ps.children[0]).expressions.front().grouping_sets.size(),
              2U);

    // Non-root Projection with unnamed qualified `t.v` must NOT strip `t.`.
    // Use an OR predicate referencing both aggregate output `xs` and `t.v` so
    // push_filter_through_ops cannot push the Selection below Projection.
    const GroupId ag_nr = m1.EnsureDerivedGroup({"t"}, "b2_nr_agg");
    m1.AddExpression(
        ag_nr,
        {.operation = LogicalOperator::kAggregation,
         .children = {gt},
         .target_list = {NamedExpression(
             "xs", AggregateExpressionExp(AggregationType::kArrayAgg,
                                          ColumnValueExp("t.g")))},
         .grouping_sets = {ColumnValueExp("t.id"), ColumnValueExp("t.v")}});
    const GroupId pr_nr = m1.EnsureDerivedGroup({"t"}, "b2_nr_pr");
    m1.AddExpression(
        pr_nr, {.operation = LogicalOperator::kProjection,
                .children = {ag_nr},
                .target_list = {NamedExpression("", ColumnValueExp("t.id")),
                                NamedExpression("", ColumnValueExp("t.v")),
                                NamedExpression("xs", ColumnValueExp("xs"))}});
    const GroupId top_nr = m1.EnsureDerivedGroup({"t"}, "b2_nr_top");
    m1.AddExpression(
        top_nr, {.operation = LogicalOperator::kSelection,
                 .children = {pr_nr},
                 .predicate = BinaryExpressionExp(
                     UnaryExpressionExp(ColumnValueExp("xs"),
                                        UnaryOperation::kIsNotNull),
                     BinaryOperation::kOr,
                     BinaryExpressionExp(
                         ColumnValueExp("t.v"), BinaryOperation::kGreaterThan,
                         ConstantValueExp(Value(int64_t{0}))))});
    const auto nnr = normalize::NormalizeMemoRoot(m1, top_nr);
    ASSERT_EQ(nnr.GetStatus(), Status::kSuccess);
    const auto& top_e = m1.Get(nnr.Value().root).expressions.front();
    ASSERT_EQ(top_e.operation, LogicalOperator::kSelection);
    const auto& mid_p = m1.Get(top_e.children[0]).expressions.front();
    ASSERT_EQ(mid_p.operation, LogicalOperator::kProjection);
    const auto& bot_a = m1.Get(mid_p.children[0]).expressions.front();
    ASSERT_EQ(bot_a.operation, LogicalOperator::kAggregation);
    EXPECT_EQ(bot_a.grouping_sets.size(), 2U);
  }

  // B3: OrderDemandDrop must keep kSort under all 5 omitted sketch aggregates
  // and under aggregates with InnerLimit.
  for (const AggregationType at :
       {AggregationType::kHllMergePartial, AggregationType::kKllInitInt64,
        AggregationType::kKllInitUint64, AggregationType::kKllInitDouble,
        AggregationType::kKllMergePartial}) {
    Memo m;
    (void)m.Build({"a"});
    m.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64),
                                          Column("y", ValueType::kInt64)})}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId sa = m.EnsureDerivedGroup({"a"}, "b3_srt");
    m.AddExpression(
        sa, {.operation = LogicalOperator::kSort,
             .children = {ga},
             .target_list = {NamedExpression("", ColumnValueExp("a.x"))},
             .sort_ascending = {true}});
    const GroupId ag = m.EnsureDerivedGroup({"a"}, "b3_agg");
    m.AddExpression(
        ag, {.operation = LogicalOperator::kAggregation,
             .children = {sa},
             .target_list = {NamedExpression(
                 "sk", AggregateExpressionExp(at, ColumnValueExp("a.y")))}});
    const auto norm = normalize::NormalizeMemoRoot(m, ag);
    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m, norm.Value().root, LogicalOperator::kSort));
  }
  {
    Memo m;
    (void)m.Build({"a"});
    m.SetTableSchemas({{"a", Schema("a", {Column("x", ValueType::kInt64),
                                          Column("y", ValueType::kInt64)})}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId sa = m.EnsureDerivedGroup({"a"}, "b3_lim_srt");
    m.AddExpression(
        sa, {.operation = LogicalOperator::kSort,
             .children = {ga},
             .target_list = {NamedExpression("", ColumnValueExp("a.x"))},
             .sort_ascending = {true}});
    auto lim_agg = std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                         ColumnValueExp("a.y"));
    lim_agg->SetInnerLimit(5);
    const GroupId ag = m.EnsureDerivedGroup({"a"}, "b3_lim_agg");
    m.AddExpression(ag, {.operation = LogicalOperator::kAggregation,
                         .children = {sa},
                         .target_list = {NamedExpression("s", lim_agg)}});
    const auto norm = normalize::NormalizeMemoRoot(m, ag);
    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m, norm.Value().root, LogicalOperator::kSort));
  }

  // B4: TryFoldSingletonPartitionWindow (throwing PARTITION BY, framed ranking,
  // LAG typed NULL & 3-arg type/signedness match) + volatile PARTITION BY
  // dedup.
  {
    Memo m;
    (void)m.Build({"t"});
    Column c_u("u", ValueType::kInt64);
    c_u.SetUnsigned(true);
    m.SetTableSchemas(
        {{"t", Schema("t", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("a", ValueType::kInt64),
                            Column("b", ValueType::kInt64),
                            Column("d", ValueType::kDouble), c_u})}});
    const GroupId gt = m.EnsureGroup({"t"});

    // B4(a): throwing PARTITION BY expression keeps kWindow.
    const Expression div_pb =
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                            BinaryOperation::kDivide, ColumnValueExp("t.b"));
    const GroupId w_throw_pb = m.EnsureDerivedGroup({"t"}, "b4_throw_pb");
    m.AddExpression(w_throw_pb,
                    {.operation = LogicalOperator::kWindow,
                     .children = {gt},
                     .target_list = {NamedExpression(
                         "rn", make_win("ROW_NUMBER", {},
                                        {ColumnValueExp("t.id"), div_pb}))},
                     .partition_by = {ColumnValueExp("t.id"), div_pb}});
    const auto n_tpb = normalize::NormalizeMemoRoot(m, w_throw_pb);
    ASSERT_EQ(n_tpb.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m, n_tpb.Value().root, LogicalOperator::kWindow));

    // B4(a): framed ROW_NUMBER() keeps kWindow.
    auto framed_rn = make_win("ROW_NUMBER", {}, {ColumnValueExp("t.id")});
    framed_rn->has_frame = true;
    const GroupId w_frn = m.EnsureDerivedGroup({"t"}, "b4_framed_rn");
    m.AddExpression(w_frn, {.operation = LogicalOperator::kWindow,
                            .children = {gt},
                            .target_list = {NamedExpression("rn", framed_rn)},
                            .partition_by = {ColumnValueExp("t.id")}});
    const auto n_frn = normalize::NormalizeMemoRoot(m, w_frn);
    ASSERT_EQ(n_frn.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m, n_frn.Value().root, LogicalOperator::kWindow));

    // B4(b): 2-arg LAG(t.a, 1) emits typed CAST(NULL AS INT64); 3-arg mismatch
    // LAG(t.d, 1, 0) and LAG(t.u, 1, 0) stay kWindow; matching LAG(t.a, 1, 0)
    // folds.
    const GroupId w_lag2 = m.EnsureDerivedGroup({"t"}, "b4_lag2");
    m.AddExpression(
        w_lag2,
        {.operation = LogicalOperator::kWindow,
         .children = {gt},
         .target_list = {NamedExpression(
             "la",
             make_win(
                 "LAG",
                 {ColumnValueExp("t.a"), ConstantValueExp(Value(int64_t{1}))},
                 {ColumnValueExp("t.id")},
                 {{.expression = ColumnValueExp("t.a"), .ascending = true}}))},
         .partition_by = {ColumnValueExp("t.id")}});
    const auto n_lag2 = normalize::NormalizeMemoRoot(m, w_lag2);
    ASSERT_EQ(n_lag2.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(has_op(m, n_lag2.Value().root, LogicalOperator::kWindow));
    const auto& l2_proj = m.Get(n_lag2.Value().root).expressions.front();
    ASSERT_EQ(l2_proj.operation, LogicalOperator::kProjection);
    const Expression& l2_expr = l2_proj.target_list.back().expression;
    ASSERT_EQ(l2_expr->Type(), TypeTag::kCastExp);
    EXPECT_EQ(l2_expr->AsCastExpression().TargetValueType(), ValueType::kInt64);

    // Matching 3-arg LAG(t.a, 1, 0) folds cleanly to 0.
    const GroupId w_lag3 = m.EnsureDerivedGroup({"t"}, "b4_lag3_ok");
    m.AddExpression(
        w_lag3,
        {.operation = LogicalOperator::kWindow,
         .children = {gt},
         .target_list = {NamedExpression(
             "la3",
             make_win(
                 "LAG",
                 {ColumnValueExp("t.a"), ConstantValueExp(Value(int64_t{1})),
                  ConstantValueExp(Value(int64_t{0}))},
                 {ColumnValueExp("t.id")},
                 {{.expression = ColumnValueExp("t.a"), .ascending = true}}))},
         .partition_by = {ColumnValueExp("t.id")}});
    const auto n_lag3 = normalize::NormalizeMemoRoot(m, w_lag3);
    ASSERT_EQ(n_lag3.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(has_op(m, n_lag3.Value().root, LogicalOperator::kWindow));
    const auto& l3_proj = m.Get(n_lag3.Value().root).expressions.front();
    ASSERT_EQ(l3_proj.operation, LogicalOperator::kProjection);
    EXPECT_EQ(l3_proj.target_list.back().expression->ToString(), "0");

    for (const char* col : {"t.d", "t.u"}) {
      const GroupId w_mis =
          m.EnsureDerivedGroup({"t"}, std::string("b4_lag_mis_") + col);
      m.AddExpression(w_mis,
                      {.operation = LogicalOperator::kWindow,
                       .children = {gt},
                       .target_list = {NamedExpression(
                           "lm", make_win("LAG",
                                          {ColumnValueExp(col),
                                           ConstantValueExp(Value(int64_t{1})),
                                           ConstantValueExp(Value(int64_t{0}))},
                                          {ColumnValueExp("t.id")},
                                          {{.expression = ColumnValueExp("t.a"),
                                            .ascending = true}}))},
                       .partition_by = {ColumnValueExp("t.id")}});
      const auto n_mis = normalize::NormalizeMemoRoot(m, w_mis);
      ASSERT_EQ(n_mis.GetStatus(), Status::kSuccess);
      EXPECT_TRUE(has_op(m, n_mis.Value().root, LogicalOperator::kWindow))
          << col;
    }

    // B4(c): volatile PARTITION BY RAND(), RAND() must NOT deduplicate.
    const Expression rnd = FunctionCallExp("RAND", {});
    const GroupId w_vol = m.EnsureDerivedGroup({"t"}, "b4_vol_pb");
    m.AddExpression(
        w_vol,
        {.operation = LogicalOperator::kWindow,
         .children = {gt},
         .target_list = {NamedExpression(
             "nt", make_win("NTILE", {ConstantValueExp(Value(int64_t{4}))},
                            {rnd, rnd}))},
         .partition_by = {rnd, rnd}});
    const auto n_vol = normalize::NormalizeMemoRoot(m, w_vol);
    ASSERT_EQ(n_vol.GetStatus(), Status::kSuccess);
    const auto& vol_e = m.Get(n_vol.Value().root).expressions.front();
    ASSERT_EQ(vol_e.operation, LogicalOperator::kWindow);
    EXPECT_EQ(vol_e.partition_by.size(), 2U);
  }

  // B5: logical_window_topk must NOT push TopN past throwing sibling, EXCLUDE
  // TIES, or FILTER (WHERE ...).
  for (const int kind : {0, 1, 2, 3}) {
    Memo m;
    (void)m.Build({"t"});
    m.SetTableSchemas({{"t", Schema("t", {Column("a", ValueType::kInt64),
                                          Column("b", ValueType::kInt64)})}});
    const GroupId gt = m.EnsureGroup({"t"});
    const std::vector<WindowOrderTerm> ob = {
        {.expression = ColumnValueExp("t.a"), .ascending = true}};
    auto rn = make_win("ROW_NUMBER", {}, {}, ob);
    std::shared_ptr<WindowFunctionCallExpression> sib;
    if (kind == 0) {
      sib = make_win("SUM",
                     {BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                          BinaryOperation::kDivide,
                                          ColumnValueExp("t.b"))},
                     {}, ob);
      sib->has_frame = true;
      sib->frame_unit = WindowFrameUnit::kRows;
      sib->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
      sib->frame_end.type = WindowFrameBoundType::kCurrentRow;
    } else if (kind == 1) {
      sib = make_win(
          "LAG", {ColumnValueExp("t.a"), ConstantValueExp(Value(int64_t{-1}))},
          {}, ob);
    } else if (kind == 2) {
      sib = make_win("COUNT", {ColumnValueExp("t.a")}, {}, ob);
      sib->has_frame = true;
      sib->frame_unit = WindowFrameUnit::kRows;
      sib->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
      sib->frame_end.type = WindowFrameBoundType::kCurrentRow;
      sib->exclusion = WindowFrameExclusion::kTies;
    } else {
      sib = make_win("COUNT", {ColumnValueExp("t.a")}, {}, ob);
      sib->has_frame = true;
      sib->frame_unit = WindowFrameUnit::kRows;
      sib->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
      sib->frame_end.type = WindowFrameBoundType::kCurrentRow;
      sib->where_filter = BinaryExpressionExp(
          ColumnValueExp("t.b"), BinaryOperation::kGreaterThan,
          ConstantValueExp(Value(int64_t{0})));
    }
    const GroupId wg = m.EnsureDerivedGroup({"t"}, "b5_w");
    m.AddExpression(wg, {.operation = LogicalOperator::kWindow,
                         .children = {gt},
                         .target_list = {NamedExpression("rn", rn),
                                         NamedExpression("sib", sib)}});
    const GroupId sg = m.EnsureDerivedGroup({"t"}, "b5_s");
    m.AddExpression(sg,
                    {.operation = LogicalOperator::kSelection,
                     .children = {wg},
                     .predicate = BinaryExpressionExp(
                         ColumnValueExp("rn"), BinaryOperation::kLessThanEquals,
                         ConstantValueExp(Value(int64_t{5})))});
    const auto norm = normalize::NormalizeMemoRoot(m, sg);
    ASSERT_EQ(norm.GetStatus(), Status::kSuccess) << "kind=" << kind;
    EXPECT_FALSE(has_op(m, norm.Value().root, LogicalOperator::kTopN))
        << "kind=" << kind;
  }

  // B6: window_min_sort_schedule refuses alias collision, empty target name,
  // w_inner touching w_outer's alias, non-empty srt.output_schema, and unsafe
  // window targets.
  for (const int kind : {0, 1, 2, 3, 4}) {
    Memo m;
    (void)m.Build({"t"});
    m.SetTableSchemas({{"t", Schema("t", {Column("a", ValueType::kInt64),
                                          Column("b", ValueType::kInt64)})}});
    const GroupId gt = m.EnsureGroup({"t"});
    auto w1_call =
        kind == 4
            ? make_win(
                  "LAG",
                  {ColumnValueExp("t.a"), ConstantValueExp(Value(int64_t{-1}))},
                  {ColumnValueExp("t.a")},
                  {{.expression = ColumnValueExp("t.a"), .ascending = true}})
            : make_win(
                  "ROW_NUMBER", {}, {ColumnValueExp("t.a")},
                  {{.expression = ColumnValueExp("t.a"), .ascending = true}});
    auto w2_call =
        make_win("ROW_NUMBER", {}, {ColumnValueExp("t.b")},
                 {{.expression = ColumnValueExp("t.b"), .ascending = true}});
    const std::string inner_name = kind == 1 ? "" : "ra";
    const std::string outer_name = kind == 0 ? "ra" : (kind == 2 ? "a" : "rb");
    const GroupId wa = m.EnsureDerivedGroup({"t"}, "b6_wa");
    m.AddExpression(wa, {.operation = LogicalOperator::kWindow,
                         .children = {gt},
                         .target_list = {NamedExpression(inner_name, w1_call)},
                         .partition_by = {ColumnValueExp("t.a")}});
    const GroupId wb = m.EnsureDerivedGroup({"t"}, "b6_wb");
    m.AddExpression(wb, {.operation = LogicalOperator::kWindow,
                         .children = {wa},
                         .target_list = {NamedExpression(outer_name, w2_call)},
                         .partition_by = {ColumnValueExp("t.b")}});
    const GroupId srt = m.EnsureDerivedGroup({"t"}, "b6_srt");
    LogicalExpression srt_le{
        .operation = LogicalOperator::kSort,
        .children = {wb},
        .target_list = {NamedExpression("", ColumnValueExp("t.a"))},
        .sort_ascending = {true}};
    if (kind == 3) {
      srt_le.output_schema = Schema("", {Column("a", ValueType::kInt64)});
    }
    m.AddExpression(srt, std::move(srt_le));
    const GroupId pr = m.EnsureDerivedGroup({"t"}, "b6_pr");
    m.AddExpression(
        pr, {.operation = LogicalOperator::kProjection,
             .children = {srt},
             .target_list = {NamedExpression("a", ColumnValueExp("t.a")),
                             NamedExpression("r1", ColumnValueExp("ra")),
                             NamedExpression("r2", ColumnValueExp("rb"))}});
    const auto norm = normalize::NormalizeMemoRoot(m, pr);
    ASSERT_EQ(norm.GetStatus(), Status::kSuccess) << "kind=" << kind;
    const auto& pr_e = m.Get(norm.Value().root).expressions.front();
    const auto& srt_e = m.Get(pr_e.children[0]).expressions.front();
    const auto& top_w = m.Get(srt_e.children[0]).expressions.front();
    ASSERT_EQ(top_w.operation, LogicalOperator::kWindow) << "kind=" << kind;
    EXPECT_EQ(top_w.target_list[0].name, outer_name) << "kind=" << kind;
    const auto& bot_w = m.Get(top_w.children[0]).expressions.front();
    ASSERT_EQ(bot_w.operation, LogicalOperator::kWindow) << "kind=" << kind;
    EXPECT_EQ(bot_w.target_list[0].name, inner_name) << "kind=" << kind;
  }

  // B7: Generalized INNER JOIN FK elim must NOT treat a sibling's bare
  // NOT NULL projection as child's FK column NOT NULL, and must refuse parent
  // demand_guard.
  {
    Memo m;
    (void)m.Build({"c", "x", "p"});
    m.SetTableSchemas(
        {{"c", Schema("c", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("fk1", ValueType::kInt64)})},
         {"x", Schema("x", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("fk1", ValueType::kInt64,
                                   Constraint(Constraint::kNotNull))})},
         {"p", Schema("p", {Column("k1", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    m.SetTableForeignKeys({{"c",
                            {TableForeignKey{.name = "fk_cp",
                                             .child_columns = {"fk1"},
                                             .parent_table = "p",
                                             .parent_columns = {"k1"},
                                             .enforced = true}}}});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gx = m.EnsureGroup({"x"});
    const GroupId gp = m.EnsureGroup({"p"});
    const GroupId px = m.EnsureDerivedGroup({"x"}, "b7_px");
    m.AddExpression(
        px, {.operation = LogicalOperator::kProjection,
             .children = {gx},
             .target_list = {NamedExpression("id", ColumnValueExp("x.id")),
                             NamedExpression("fk1", ColumnValueExp("x.fk1"))}});
    const GroupId jcx = m.EnsureDerivedGroup({"c", "x"}, "b7_jcx");
    m.AddExpression(jcx, {.operation = LogicalOperator::kJoin,
                          .children = {gc, px},
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("c.id"), BinaryOperation::kEquals,
                              ColumnValueExp("x.id"))});
    const GroupId jall = m.EnsureDerivedGroup({"c", "x", "p"}, "b7_jall");
    m.AddExpression(jall,
                    {.operation = LogicalOperator::kJoin,
                     .children = {jcx, gp},
                     .predicate = BinaryExpressionExp(ColumnValueExp("c.fk1"),
                                                      BinaryOperation::kEquals,
                                                      ColumnValueExp("p.k1"))});
    const GroupId proj = m.EnsureDerivedGroup({"c", "x", "p"}, "b7_proj");
    m.AddExpression(
        proj, {.operation = LogicalOperator::kProjection,
               .children = {jall},
               .target_list = {NamedExpression("id", ColumnValueExp("c.id"))}});

    const auto norm = normalize::NormalizeMemoRoot(m, proj);

    ASSERT_EQ(norm.GetStatus(), Status::kSuccess);
    EXPECT_EQ(m.Get(norm.Value().root).relations.size(), 3U);

    // Parent scan with demand_guard must NOT be eliminated.
    Memo m_dg;
    (void)m_dg.Build({"c", "p"});
    m_dg.SetTableSchemas(
        {{"c", Schema("c", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("fk1", ValueType::kInt64,
                                   Constraint(Constraint::kNotNull))})},
         {"p", Schema("p", {Column("k1", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    m_dg.SetTableForeignKeys({{"c",
                               {TableForeignKey{.name = "fk_cp",
                                                .child_columns = {"fk1"},
                                                .parent_table = "p",
                                                .parent_columns = {"k1"},
                                                .enforced = true}}}});
    const GroupId gdc = m_dg.EnsureGroup({"c"});
    const GroupId gdp = m_dg.EnsureDerivedGroup({"p"}, "b7_p_dg");
    m_dg.AddExpression(gdp,
                       {.operation = LogicalOperator::kScan,
                        .table = "p",
                        .demand_guard = ConstantValueExp(Value(int64_t{1}))});
    const GroupId jdg = m_dg.EnsureDerivedGroup({"c", "p"}, "b7_jdg");
    m_dg.AddExpression(
        jdg, {.operation = LogicalOperator::kJoin,
              .children = {gdc, gdp},
              .predicate = BinaryExpressionExp(ColumnValueExp("c.fk1"),
                                               BinaryOperation::kEquals,
                                               ColumnValueExp("p.k1"))});
    const GroupId pdg = m_dg.EnsureDerivedGroup({"c", "p"}, "b7_pdg");
    m_dg.AddExpression(
        pdg, {.operation = LogicalOperator::kProjection,
              .children = {jdg},
              .target_list = {NamedExpression("id", ColumnValueExp("c.id"))}});

    const auto ndg = normalize::NormalizeMemoRoot(m_dg, pdg);

    ASSERT_EQ(ndg.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_op(m_dg, ndg.Value().root, LogicalOperator::kJoin));

    // Generalized OUTER JOIN elim must refuse when kept & drop share a rel.
    Memo m_ov;
    (void)m_ov.Build({"a"});
    m_ov.SetTableSchemas(
        {{"a", Schema("a", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    normalize::LogicalTree ov_tree;
    ov_tree.context_memo = &m_ov;
    auto make_scan_a = []() {
      auto n = std::make_unique<normalize::LogicalNode>();
      n->expr = {.operation = LogicalOperator::kScan, .table = "a"};
      n->relations = {"a"};
      return n;
    };
    auto lj_node = std::make_unique<normalize::LogicalNode>();
    lj_node->expr = {.operation = LogicalOperator::kOuterJoin,
                     .predicate = BinaryExpressionExp(ColumnValueExp("a.id"),
                                                      BinaryOperation::kEquals,
                                                      ColumnValueExp("a.id")),
                     .join_type = 0};
    lj_node->relations = {"a"};
    lj_node->kids.push_back(make_scan_a());
    lj_node->kids.push_back(make_scan_a());
    auto pr_node = std::make_unique<normalize::LogicalNode>();
    pr_node->expr = {.operation = LogicalOperator::kProjection,
                     .target_list = {NamedExpression(
                         "c", ConstantValueExp(Value(int64_t{1})))}};
    pr_node->relations = {"a"};
    pr_node->kids.push_back(std::move(lj_node));
    ov_tree.root = std::move(pr_node);
    const auto nov = normalize::NormalizeLogicalTree(ov_tree);
    EXPECT_NE(nov.GetStatus(), Status::kSuccess);
    ASSERT_NE(ov_tree.root, nullptr);
    ASSERT_EQ(ov_tree.root->kids.size(), 1U);
    EXPECT_EQ(ov_tree.root->kids[0]->expr.operation,
              LogicalOperator::kOuterJoin);
  }
}

TEST(CascadesTest, SingletonWindowFoldAndCountStarUniqueAggElimRegressions) {
  auto make_win = [](const std::string& fn, std::vector<Expression> args,
                     std::vector<Expression> pb,
                     std::vector<WindowOrderTerm> ob = {}) {
    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = fn;
    call->args = std::move(args);
    call->partition_by = std::move(pb);
    call->order_by = std::move(ob);
    return Expression(std::move(call));
  };

  Memo mw;
  (void)mw.Build({"ev"});
  mw.SetTableSchemas(
      {{"ev", Schema("ev", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("dept", ValueType::kInt64),
                            Column("amt", ValueType::kInt64)})}});
  mw.SetTableUniqueKeys({{"ev", {{"id"}}}});
  const GroupId gev = mw.EnsureGroup({"ev"});
  const GroupId gwin = mw.EnsureDerivedGroup({"ev"}, "win_fold");
  mw.AddExpression(
      gwin, {.operation = LogicalOperator::kWindow,
             .children = {gev},
             .target_list = {NamedExpression(
                 "$win0", make_win("ROW_NUMBER", {}, {ColumnValueExp("ev.id")},
                                   {{.expression = ColumnValueExp("ev.amt"),
                                     .ascending = true}}))},
             .partition_by = {ColumnValueExp("ev.id")}});
  const GroupId gproj = mw.EnsureDerivedGroup({"ev"}, "win_proj");
  mw.AddExpression(
      gproj, {.operation = LogicalOperator::kProjection,
              .children = {gwin},
              .target_list = {NamedExpression("", ColumnValueExp("ev.id")),
                              NamedExpression("rn", ColumnValueExp("$win0"))}});

  const auto nw = normalize::NormalizeMemoRoot(mw, gproj);

  ASSERT_EQ(nw.GetStatus(), Status::kSuccess);
  const auto& rw_e = mw.Get(nw.Value().root).expressions.front();
  ASSERT_EQ(rw_e.operation, LogicalOperator::kProjection);
  ASSERT_EQ(rw_e.children.size(), 1U);
  EXPECT_EQ(mw.Get(rw_e.children[0]).expressions.front().operation,
            LogicalOperator::kScan);
  ASSERT_EQ(rw_e.target_list.size(), 2U);
  EXPECT_EQ(rw_e.target_list[0].expression->ToString(), "ev.id");
  EXPECT_EQ(rw_e.target_list[1].name, "rn");
  EXPECT_EQ(rw_e.target_list[1].expression->ToString(), "1");

  Memo ma;
  (void)ma.Build({"pk_t"});
  ma.SetTableSchemas(
      {{"pk_t", Schema("pk_t", {Column("id", ValueType::kInt64,
                                       Constraint(Constraint::kPrimaryKey)),
                                Column("payload", ValueType::kInt64)})}});
  ma.SetTableUniqueKeys({{"pk_t", {{"id"}}}});
  const GroupId gpk = ma.EnsureGroup({"pk_t"});
  const GroupId gagg = ma.EnsureDerivedGroup({"pk_t"}, "pk_agg");
  ma.AddExpression(
      gagg,
      {.operation = LogicalOperator::kAggregation,
       .children = {gpk},
       .target_list = {
           NamedExpression("$g0", AggregateExpressionExp(
                                      AggregationType::kAnyValue,
                                      ColumnValueExp("pk_t.payload"), false)),
           NamedExpression("$g1",
                           AggregateExpressionExp(
                               AggregationType::kCount,
                               ColumnValueExp(ColumnName("", "*")), false))},
       .grouping_sets = {ColumnValueExp("pk_t.id")}});

  const auto na = normalize::NormalizeMemoRoot(ma, gagg);

  ASSERT_EQ(na.GetStatus(), Status::kSuccess);
  const auto& ra_e = ma.Get(na.Value().root).expressions.front();
  ASSERT_EQ(ra_e.operation, LogicalOperator::kProjection);
  ASSERT_EQ(ra_e.target_list.size(), 3U);
  EXPECT_EQ(ra_e.target_list[0].expression->ToString(), "pk_t.id");
  EXPECT_EQ(ra_e.target_list[1].name, "$g0");
  EXPECT_EQ(ra_e.target_list[1].expression->ToString(), "pk_t.payload");
  EXPECT_EQ(ra_e.target_list[2].name, "$g1");
  EXPECT_EQ(ra_e.target_list[2].expression->ToString(), "1");

  Memo md;
  (void)md.Build({"ev"});
  md.SetTableSchemas(
      {{"ev", Schema("ev", {Column("id", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("dept", ValueType::kInt64),
                            Column("amt", ValueType::kInt64)})}});
  md.SetTableUniqueKeys({{"ev", {{"id"}}}});
  const GroupId gde = md.EnsureGroup({"ev"});
  const GroupId gdw = md.EnsureDerivedGroup({"ev"}, "dist_win");
  md.AddExpression(
      gdw,
      {.operation = LogicalOperator::kWindow,
       .children = {gde},
       .target_list = {NamedExpression(
           "$win0", make_win("ROW_NUMBER", {}, {ColumnValueExp("ev.id")}))},
       .partition_by = {ColumnValueExp("ev.id")}});
  const GroupId gdd = md.EnsureDerivedGroup({"ev"}, "dist_node");
  md.AddExpression(
      gdd, {.operation = LogicalOperator::kDistinct,
            .children = {gdw},
            .target_list = {NamedExpression("", ColumnValueExp("ev.id"))}});
  const GroupId gdp = md.EnsureDerivedGroup({"ev"}, "dist_proj");
  md.AddExpression(
      gdp, {.operation = LogicalOperator::kProjection,
            .children = {gdd},
            .target_list = {NamedExpression("", ColumnValueExp("ev.id")),
                            NamedExpression("rn", ColumnValueExp("$win0"))}});

  normalize::RboOptions dist_opts;
  dist_opts.disabled_passes = {"eliminate_redundant_distinct"};
  const auto nd = normalize::NormalizeMemoRoot(md, gdp, dist_opts);

  ASSERT_EQ(nd.GetStatus(), Status::kSuccess);
  const auto& dp_e = md.Get(nd.Value().root).expressions.front();
  ASSERT_EQ(dp_e.operation, LogicalOperator::kProjection);
  const auto& dd_e = md.Get(dp_e.children[0]).expressions.front();
  ASSERT_EQ(dd_e.operation, LogicalOperator::kDistinct);
  const auto& dw_e = md.Get(dd_e.children[0]).expressions.front();
  ASSERT_EQ(dw_e.operation, LogicalOperator::kProjection);
  EXPECT_EQ(dw_e.target_list.size(), 4U);
}

TEST(CascadesTest,
     BranchAndBoundSoundnessForIndexJoinFreeJoinExploreBudgetAndOrderedLb) {
  auto make_stub = [](const std::string& name = "stub") -> Plan {
    return std::make_shared<ValuesPlan>(
        Schema(name, {Column("k", ValueType::kInt64)}), std::vector<Row>{});
  };
  const RuleSet empty_rules;
  const Expression eq_lr = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("r", "k")));

  // 1. B&B does NOT over-prune IndexJoin on LEFT / SEMI / ANTI joins when the
  //    right child exceeds the current upper bound, and preserves left-child
  //    cost_breakdown in combined_bd.
  for (const LogicalOperator op :
       {LogicalOperator::kOuterJoin, LogicalOperator::kSemiJoin,
        LogicalOperator::kAntiJoin}) {
    Memo memo;
    ASSERT_TRUE(memo.TryBuild({"l", "r"}).HasValue());
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    const GroupId root = memo.EnsureDerivedGroup({"l", "r"}, "ij_bnb_root");
    // Put a cheap-looking dummy alternative first (cost 100) so UB = 100
    // before evaluating the join expression whose right child costs 200.
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                .derived_plan = make_stub("baseline")}));
    ASSERT_TRUE(memo.AddExpression(root, LogicalExpression{.operation = op,
                                                           .children = {gl, gr},
                                                           .predicate = eq_lr,
                                                           .join_type = 0}));

    auto impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                    const std::vector<BestPlan>& kids,
                    const PhysicalProperties&,
                    const RuleContext&) -> std::vector<PlanAlternative> {
      if (e.operation == LogicalOperator::kDerivedPlan) {
        return {PlanAlternative{.plan = e.derived_plan,
                                .local_cost = 100.0,
                                .estimated_rows = 10.0,
                                .cost_breakdown = {.cpu = 100.0}}};
      }
      if (e.operation == LogicalOperator::kScan) {
        const double c = e.table == "l" ? 20.0 : 200.0;
        return {PlanAlternative{.plan = make_stub(e.table),
                                .local_cost = c,
                                .estimated_rows = 10.0,
                                .cost_breakdown = {.seq_io = c}}};
      }
      if (e.operation == op && kids.size() == 2) {
        // IndexJoin overrides right child cost to left.cost (20) + probe (10)
        // = 30 < 100.
        return {
            PlanAlternative{.plan = make_stub("index_join"),
                            .local_cost = 10.0,
                            .estimated_rows = 10.0,
                            .child_cost_override = kids[0].cost,
                            .cost_breakdown = {.cpu = 4.0, .rand_io = 6.0}}};
      }
      return {};
    };

    SearchEngine eng(std::move(memo), empty_rules);
    eng.SetBranchAndBoundForTest(true);
    const auto best =
        eng.Optimize(root, PhysicalProperties{}, impl, RuleContext{});

    ASSERT_TRUE(best.has_value()) << static_cast<int>(op);
    EXPECT_DOUBLE_EQ(best->cost, 30.0) << static_cast<int>(op);
    EXPECT_DOUBLE_EQ(best->cost_breakdown.seq_io, 20.0) << static_cast<int>(op);
    EXPECT_DOUBLE_EQ(best->cost_breakdown.cpu, 4.0) << static_cast<int>(op);
    EXPECT_DOUBLE_EQ(best->cost_breakdown.rand_io, 6.0) << static_cast<int>(op);
  }

  // 2. B&B does NOT over-prune FreeJoin on a 3-table join whose binary child
  //    join costs 250 > UB(100), and aggregates atom cost_breakdowns instead
  //    of the discarded binary join breakdown.
  {
    Memo memo;
    ASSERT_TRUE(memo.TryBuild({"a", "b", "c"}).HasValue());
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId gc = memo.EnsureGroup({"c"});
    const GroupId gab = memo.EnsureDerivedGroup({"a", "b"}, "fj_ab");
    ASSERT_TRUE(memo.AddExpression(
        gab, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {ga, gb}}));
    const GroupId root = memo.EnsureDerivedGroup({"a", "b", "c"}, "fj_root");
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                .derived_plan = make_stub("baseline")}));
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {gab, gc}}));

    Plan pa = make_stub("a");
    Plan pb = make_stub("b");
    Plan pc = make_stub("c");
    auto impl = [&](GroupId g, const Memo& m, const LogicalExpression& e,
                    const std::vector<BestPlan>& kids,
                    const PhysicalProperties&,
                    const RuleContext&) -> std::vector<PlanAlternative> {
      if (e.operation == LogicalOperator::kDerivedPlan) {
        return {PlanAlternative{.plan = e.derived_plan,
                                .local_cost = 100.0,
                                .estimated_rows = 10.0,
                                .cost_breakdown = {.cpu = 100.0}}};
      }
      if (e.operation == LogicalOperator::kScan) {
        Plan p = e.table == "a" ? pa : (e.table == "b" ? pb : pc);
        return {PlanAlternative{.plan = p,
                                .local_cost = 10.0,
                                .estimated_rows = 10.0,
                                .cost_breakdown = {.seq_io = 10.0}}};
      }
      if (e.operation == LogicalOperator::kJoin &&
          m.Get(g).relations.size() == 2) {
        // Expensive binary intermediate join: 20 + 230 = 250 > UB(100).
        return {PlanAlternative{.plan = make_stub("bin_ab"),
                                .local_cost = 230.0,
                                .estimated_rows = 500.0,
                                .cost_breakdown = {.cpu = 230.0}}};
      }
      if (e.operation == LogicalOperator::kJoin &&
          m.Get(g).relations.size() == 3 && kids.size() == 2) {
        std::vector<FreeJoinAtom> atoms;
        atoms.push_back(FreeJoinAtom{.input = pa});
        atoms.push_back(FreeJoinAtom{.input = pb});
        atoms.push_back(FreeJoinAtom{.input = pc});
        Schema out_sc("fj", {Column("k", ValueType::kInt64)});
        Plan fj = std::make_shared<FreeJoinPlan>(
            std::move(atoms), std::vector<FreeJoinLevel>{},
            std::vector<FreeJoinOutputRef>{}, 1, Expression{}, out_sc,
            pa->GetStats());
        // FreeJoin overrides both children with sum_atom_cost = 30 + local 15
        // = 45 < 100.
        return {PlanAlternative{.plan = std::move(fj),
                                .local_cost = 15.0,
                                .estimated_rows = 10.0,
                                .child_cost_override = 30.0,
                                .cost_breakdown = {.cpu = 15.0}}};
      }
      return {};
    };

    SearchEngine eng(std::move(memo), empty_rules);
    eng.SetBranchAndBoundForTest(true);
    const auto best =
        eng.Optimize(root, PhysicalProperties{}, impl, RuleContext{});

    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan->NodeKind(), PlanKind::kFreeJoin);
    EXPECT_DOUBLE_EQ(best->cost, 45.0);
    EXPECT_DOUBLE_EQ(best->startup_cost, 45.0);
    // Atom seq_io = 10 + 10 + 10 = 30; FreeJoin cpu = 15 (NOT binary 230!).
    EXPECT_DOUBLE_EQ(best->cost_breakdown.seq_io, 30.0);
    EXPECT_DOUBLE_EQ(best->cost_breakdown.cpu, 15.0);
  }

  // 3. Dynamic explore step budget scales monotonically without dead clamping:
  //    1 rel -> 4096, 2 rels -> 16384, 3 rels -> 32768, 5 rels -> 50000.
  {
    auto budget_for = [&](std::vector<std::string> rels) {
      Memo m;
      const GroupId root = m.Build(std::move(rels));
      SearchEngine se(std::move(m), empty_rules);
      auto stub_impl = [&](GroupId, const Memo&, const LogicalExpression& e,
                           const std::vector<BestPlan>&,
                           const PhysicalProperties&,
                           const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{.plan = make_stub(e.table),
                                .local_cost = 1.0,
                                .estimated_rows = 1.0}};
      };
      (void)se.Optimize(root, PhysicalProperties{}, stub_impl, RuleContext{});
      return se.EffectiveStepBudget();
    };
    EXPECT_EQ(budget_for({"a"}), 4096U);
    EXPECT_EQ(budget_for({"a", "b"}), 16384U);
    EXPECT_EQ(budget_for({"a", "b", "c"}), 32768U);
    EXPECT_EQ(budget_for({"a", "b", "c", "d", "e"}), 50000U);
  }

  // 4. lookup_child_lb consults cached ordered best_[ck] when ordering is
  //    non-empty, pruning Expr 2 (gb FULL OUTER JOIN ga) ordered task before
  //    optimizing gb with ordering after Expr 1 (ga FULL OUTER JOIN gb) caches
  //    exact ordered ga = 120 > baseline(100) (while unconstrained ga = 5).
  {
    const Schema sa("a", {Column("k", ValueType::kInt64)});
    const Schema sb("b", {Column("k", ValueType::kInt64)});
    Memo memo;
    memo.SetTableSchemas({{"a", sa}, {"b", sb}});
    ASSERT_TRUE(memo.TryBuild({"a", "b"}).HasValue());
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId ga_sorted = memo.EnsureDerivedGroup({"a"}, "ord_lb_a");
    ASSERT_TRUE(memo.AddExpression(
        ga_sorted,
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "a"}));
    ASSERT_TRUE(memo.AddExpression(
        ga_sorted,
        LogicalExpression{.operation = LogicalOperator::kSort,
                          .children = {ga},
                          .target_list = {NamedExpression(
                              "k", ColumnValueExp(ColumnName("a", "k")))},
                          .sort_ascending = {true}}));
    const GroupId gb_sorted = memo.EnsureDerivedGroup({"b"}, "ord_lb_b");
    ASSERT_TRUE(memo.AddExpression(
        gb_sorted,
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "b"}));
    ASSERT_TRUE(memo.AddExpression(
        gb_sorted,
        LogicalExpression{.operation = LogicalOperator::kSort,
                          .children = {gb},
                          .target_list = {NamedExpression(
                              "k", ColumnValueExp(ColumnName("b", "k")))},
                          .sort_ascending = {true}}));

    const GroupId root = memo.EnsureDerivedGroup({"a", "b"}, "ord_lb_root");
    const Expression eq_ab = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "k")));
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                .derived_plan = make_stub("base")}));
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                .children = {ga_sorted, gb_sorted},
                                .predicate = eq_ab,
                                .join_type = 2}));
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                .children = {gb_sorted, ga_sorted},
                                .predicate = eq_ab,
                                .join_type = 2}));

    Plan ordered_a = std::make_shared<SortPlan>(
        make_stub("a"), std::vector<SortKey>{SortKey{
                            .expression = ColumnValueExp(ColumnName("a", "k")),
                            .ascending = true}});
    Plan ordered_b = std::make_shared<SortPlan>(
        make_stub("b"), std::vector<SortKey>{SortKey{
                            .expression = ColumnValueExp(ColumnName("b", "k")),
                            .ascending = true}});
    size_t gb_ordered_opt_calls = 0;
    size_t ga_ordered_opt_calls = 0;
    auto impl = [&](GroupId g, const Memo&, const LogicalExpression& e,
                    const std::vector<BestPlan>& kids,
                    const PhysicalProperties& req,
                    const RuleContext&) -> std::vector<PlanAlternative> {
      if (e.operation == LogicalOperator::kDerivedPlan) {
        return {PlanAlternative{.plan = e.derived_plan,
                                .local_cost = 100.0,
                                .estimated_rows = 10.0}};
      }
      if (e.operation == LogicalOperator::kScan) {
        if (e.table == "a") {
          if (g == ga_sorted && !req.ordering.empty()) {
            ++ga_ordered_opt_calls;
            return {PlanAlternative{.plan = ordered_a,
                                    .local_cost = 120.0,
                                    .estimated_rows = 10.0}};
          }
          return {PlanAlternative{.plan = make_stub("a"),
                                  .local_cost = 5.0,
                                  .estimated_rows = 10.0}};
        }
        if (g == gb_sorted && !req.ordering.empty()) {
          ++gb_ordered_opt_calls;
          return {PlanAlternative{
              .plan = ordered_b, .local_cost = 10.0, .estimated_rows = 10.0}};
        }
        return {PlanAlternative{.plan = make_stub("b"),
                                .local_cost = 10.0,
                                .estimated_rows = 10.0}};
      }
      if (e.operation == LogicalOperator::kSort && kids.size() == 1) {
        const bool is_a = e.target_list[0].expression->ToString().find("a.") !=
                          std::string::npos;
        return {PlanAlternative{.plan = is_a ? ordered_a : ordered_b,
                                .local_cost = is_a ? 115.0 : 50.0,
                                .estimated_rows = 10.0}};
      }
      if (e.operation == LogicalOperator::kOuterJoin && kids.size() == 2) {
        return {PlanAlternative{.plan = make_stub("join"),
                                .local_cost = 200.0,
                                .estimated_rows = 10.0}};
      }
      return {};
    };

    SearchEngine eng(std::move(memo), empty_rules);
    eng.SetBranchAndBoundForTest(true);
    const auto best_root =
        eng.Optimize(root, PhysicalProperties{}, impl, RuleContext{});
    ASSERT_TRUE(best_root.has_value());
    EXPECT_DOUBLE_EQ(best_root->cost, 100.0);
    EXPECT_GT(ga_ordered_opt_calls, 0U);
    EXPECT_EQ(gb_ordered_opt_calls, 0U);
  }
}

TEST(CascadesTest,
     BranchAndBoundPrunesAcyclicJoinWhenLpSnapshotCannotCoverDerivedLeaf) {
  const std::string db_name = "bnb_cyclic_fallback_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  {
    TransactionContext wtx = db->BeginContext();
    const Schema sb("b", {Column("k", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey))});
    const Schema sc("c", {Column("k", ValueType::kInt64,
                                 Constraint(Constraint::kPrimaryKey))});
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->CreateTable(wtx, sb));
    ASSIGN_OR_ASSERT_FAIL(Table, tc, db->CreateTable(wtx, sc));
    for (int64_t i = 0; i < 32; ++i) {
      ASSERT_SUCCESS(tb.Insert(wtx.txn_, Row({Value(i)})).GetStatus());
      ASSERT_SUCCESS(tc.Insert(wtx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  {
    TransactionContext stx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(stx, "b"));
    ASSERT_SUCCESS(db->RefreshStatistics(stx, "c"));
    ASSERT_SUCCESS(stx.PreCommit());
  }

  TransactionContext ctx_tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, ctx_tx.GetTable("b"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tc, ctx_tx.GetTable("c"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_b,
                        ctx_tx.GetStats("b"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_c,
                        ctx_tx.GetStats("c"));

  auto make_stub = [](const std::string& name) -> Plan {
    return std::make_shared<ValuesPlan>(
        Schema(name, {Column("k", ValueType::kInt64)}), std::vector<Row>{});
  };
  const Expression eq_ab = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "k")));
  const Expression eq_bc = BinaryExpressionExp(
      ColumnValueExp(ColumnName("b", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("c", "k")));
  const Expression eq_ca = BinaryExpressionExp(
      ColumnValueExp(ColumnName("c", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("a", "k")));

  auto run_case =
      [&](bool cyclic) -> std::pair<std::optional<BestPlan>, size_t> {
    std::vector<ConjunctInfo> conjs = {
        ConjunctInfo{.conjunct = eq_ab, .relations = {"a", "b"}},
        ConjunctInfo{.conjunct = eq_bc, .relations = {"b", "c"}},
    };
    if (cyclic) {
      conjs.push_back(ConjunctInfo{.conjunct = eq_ca, .relations = {"a", "c"}});
    }

    Memo memo;
    const GroupId root = memo.Build({"a", "b", "c"}, conjs);
    const GroupId ga = memo.EnsureGroup({"a"});
    const GroupId gb = memo.EnsureGroup({"b"});
    const GroupId gc = memo.EnsureGroup({"c"});
    const GroupId gab = memo.EnsureGroup({"a", "b"});
    EXPECT_TRUE(memo.AddExpression(
        gab, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {ga, gb}}));
    // Place a cheap baseline alternative before the binary join whose child
    // costs 250 > 100.
    EXPECT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kDerivedPlan,
                                .derived_plan = make_stub("baseline")}));
    EXPECT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kJoin,
                                .children = {gab, gc}}));

    RuleContext rc;
    rc.transaction = &ctx_tx;
    rc.tables = {{"b", tb}, {"c", tc}};
    rc.statistics = {{"b", st_b}, {"c", st_c}};
    rc.ce_cache = MakeJoinCeCache();
    // Prime lp_snap on {b, c} only (omitting derived leaf "a") so
    // EvalCachedLpSnapshotMayBeCyclic returns true conservatively for {a,b,c}.
    EXPECT_TRUE(
        PrimeJoinCeCache(*rc.ce_cache, memo, {"b", "c"}, {eq_bc}, rc, true));
    EXPECT_NE(rc.ce_cache->lp_snap, nullptr);
    EXPECT_TRUE(
        EvalCachedLpSnapshotMayBeCyclic(rc.ce_cache, memo.Get(root).rel_bits));

    Plan pa = make_stub("a");
    Plan pb = make_stub("b");
    Plan pc = make_stub("c");
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "derived_plan", Pattern::Op(LogicalOperator::kDerivedPlan, {}),
        [](GroupId, const Memo&, const Bindings&, const LogicalExpression& e,
           const std::vector<BestPlan>&, const PhysicalProperties&,
           const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{.plan = e.derived_plan,
                                  .local_cost = 100.0,
                                  .estimated_rows = 10.0,
                                  .cost_breakdown = {.cpu = 100.0}}};
        },
        LogicalOperator::kDerivedPlan));
    impl.Add(ImplementationRule(
        "scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression& e,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          Plan p = e.table == "a" ? pa : (e.table == "b" ? pb : pc);
          return {PlanAlternative{.plan = p,
                                  .local_cost = 10.0,
                                  .estimated_rows = 10.0,
                                  .cost_breakdown = {.seq_io = 10.0}}};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "hash_join",
        Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
        [&](GroupId g, const Memo& m, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          const double lc = m.Get(g).relations.size() == 2 ? 230.0 : 50.0;
          return {PlanAlternative{.plan = make_stub("bin_join"),
                                  .local_cost = lc,
                                  .estimated_rows = 500.0,
                                  .cost_breakdown = {.cpu = lc}}};
        },
        LogicalOperator::kJoin));
    impl.Add(ImplementationRule(
        "free_join",
        Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
        [&](GroupId g, const Memo& m, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (!cyclic || m.Get(g).relations.size() != 3) {
            return {};
          }
          std::vector<FreeJoinAtom> atoms;
          atoms.push_back(FreeJoinAtom{.input = pa});
          atoms.push_back(FreeJoinAtom{.input = pb});
          atoms.push_back(FreeJoinAtom{.input = pc});
          Schema out_sc("fj", {Column("k", ValueType::kInt64)});
          Plan fj = std::make_shared<FreeJoinPlan>(
              std::move(atoms), std::vector<FreeJoinLevel>{},
              std::vector<FreeJoinOutputRef>{}, 1, Expression{}, out_sc,
              pa->GetStats());
          return {PlanAlternative{.plan = std::move(fj),
                                  .local_cost = 15.0,
                                  .estimated_rows = 10.0,
                                  .child_cost_override = 30.0,
                                  .cost_breakdown = {.cpu = 15.0}}};
        },
        LogicalOperator::kJoin));

    const RuleSet empty_rules;
    SearchEngine eng(std::move(memo), empty_rules);
    eng.SetBranchAndBoundForTest(true);
    rc.implementation_rules = &impl;
    const auto best = eng.Optimize(root, PhysicalProperties{}, impl, rc);
    return {best, eng.PrunedBranchesForTest()};
  };

  const auto [acyclic_best, acyclic_pruned] = run_case(false);
  const auto [cyclic_best, cyclic_pruned] = run_case(true);

  ASSERT_TRUE(acyclic_best.has_value());
  EXPECT_DOUBLE_EQ(acyclic_best->cost, 100.0);
  EXPECT_GT(acyclic_pruned, 0U);

  ASSERT_TRUE(cyclic_best.has_value());
  EXPECT_EQ(cyclic_best->plan->NodeKind(), PlanKind::kFreeJoin);
  EXPECT_DOUBLE_EQ(cyclic_best->cost, 45.0);
  EXPECT_EQ(cyclic_pruned, 0U);
  ASSERT_SUCCESS(ctx_tx.Abort());
}

TEST(CascadesTest, Stage1bPushFilterThroughSemiAntiAndLeftJoinOnRhs) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("id", ValueType::kInt64),
                                           Column("v", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("id", ValueType::kInt64),
                                           Column("w", ValueType::kInt64)})}});

  // 1) LEFT JOIN ON-clause RHS filter pushes onto right child (`b.w > 10`).
  {
    auto tree = normalize::LogicalTree{
        .root = normalize::MakeLogicalNode(
            LogicalExpression{
                .operation = LogicalOperator::kOuterJoin,
                .predicate = BinaryExpressionExp(
                    BinaryExpressionExp(ColumnValueExp("a.id"),
                                        BinaryOperation::kEquals,
                                        ColumnValueExp("b.id")),
                    BinaryOperation::kAnd,
                    BinaryExpressionExp(ColumnValueExp("b.w"),
                                        BinaryOperation::kGreaterThan,
                                        ConstantValueExp(Value(int64_t{10})))),
                .join_type = 0},
            [] {
              std::vector<std::unique_ptr<normalize::LogicalNode>> k;
              k.push_back(normalize::MakeLogicalNode(
                  LogicalExpression{.operation = LogicalOperator::kScan,
                                    .table = "a"},
                  {}, {"a"}));
              k.push_back(normalize::MakeLogicalNode(
                  LogicalExpression{.operation = LogicalOperator::kScan,
                                    .table = "b"},
                  {}, {"b"}));
              return k;
            }(),
            {"a", "b"}),
        .context_memo = &memo};

    ASSIGN_OR_ASSERT_FAIL(std::vector<normalize::PassStats>, rbo_stats,
                          normalize::NormalizeLogicalTree(tree));
    EXPECT_TRUE(std::ranges::any_of(rbo_stats, [](const auto& ps) {
      return ps.name == "push_filter_through_ops" && ps.rewrites > 0;
    }));
    ASSERT_EQ(tree.root->expr.operation, LogicalOperator::kOuterJoin);
    ASSERT_TRUE(tree.root->expr.predicate.has_value());
    EXPECT_EQ((*tree.root->expr.predicate)->ToString().find("b.w"),
              std::string::npos);
    ASSERT_TRUE(tree.root->kids[1]->scan_filter != nullptr);
    EXPECT_NE(tree.root->kids[1]->scan_filter->ToString().find("b.w > 10"),
              std::string::npos);
  }

  // 2) Selection L-only filter pushes below SemiJoin, and ON R-only filter
  //    pushes onto SemiJoin's right child; NullAwareAnti pushes L-only filter
  //    to left child without touching its ON predicate.
  for (bool is_naa : {false, true}) {
    auto join = normalize::MakeLogicalNode(
        LogicalExpression{
            .operation = is_naa ? LogicalOperator::kAntiJoin
                                : LogicalOperator::kSemiJoin,
            .predicate = BinaryExpressionExp(
                BinaryExpressionExp(ColumnValueExp("a.id"),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp("b.id")),
                BinaryOperation::kAnd,
                BinaryExpressionExp(ColumnValueExp("b.w"),
                                    BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(int64_t{5})))),
            .join_type = is_naa ? static_cast<uint8_t>(JoinKind::kNullAwareAnti)
                                : uint8_t{0}},
        [] {
          std::vector<std::unique_ptr<normalize::LogicalNode>> k;
          k.push_back(normalize::MakeLogicalNode(
              LogicalExpression{.operation = LogicalOperator::kScan,
                                .table = "a"},
              {}, {"a"}));
          k.push_back(normalize::MakeLogicalNode(
              LogicalExpression{.operation = LogicalOperator::kScan,
                                .table = "b"},
              {}, {"b"}));
          return k;
        }(),
        {"a", "b"});
    auto sel = normalize::MakeUnaryLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kSelection,
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("a.v"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{7})))},
        std::move(join));
    normalize::LogicalTree tree{.root = std::move(sel), .context_memo = &memo};

    ASSIGN_OR_ASSERT_FAIL(std::vector<normalize::PassStats>, rbo_stats,
                          normalize::NormalizeLogicalTree(tree));
    (void)rbo_stats;
    ASSERT_EQ(tree.root->expr.operation,
              is_naa ? LogicalOperator::kAntiJoin : LogicalOperator::kSemiJoin);
    ASSERT_TRUE(tree.root->kids[0]->scan_filter != nullptr);
    EXPECT_NE(tree.root->kids[0]->scan_filter->ToString().find("a.v = 7"),
              std::string::npos);
    if (!is_naa) {
      ASSERT_TRUE(tree.root->kids[1]->scan_filter != nullptr);
      EXPECT_NE(tree.root->kids[1]->scan_filter->ToString().find("b.w > 5"),
                std::string::npos);
    } else {
      EXPECT_EQ(tree.root->kids[1]->scan_filter, nullptr);
    }
  }
}

TEST(CascadesTest, Stage1bMultiTurnOuterJoinReductionAndTransitiveEdges) {
  Memo memo;
  (void)memo.Build({"a", "b", "c"});
  memo.SetTableSchemas({{"a", Schema("a", {Column("id", ValueType::kInt64),
                                           Column("k", ValueType::kInt64)})},
                        {"b", Schema("b", {Column("id", ValueType::kInt64),
                                           Column("k", ValueType::kInt64)})},
                        {"c", Schema("c", {Column("k", ValueType::kInt64),
                                           Column("v", ValueType::kInt64)})}});

  // ((a LEFT JOIN b ON a.id = b.id) LEFT JOIN c ON b.k = c.k) WHERE c.v > 0:
  // outer WHERE rejects nulls on `c` -> outer LEFT becomes INNER, exposing
  // `b.k = c.k` which rejects nulls on `b` -> inner LEFT becomes INNER too.
  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> ab_kids;
    ab_kids.push_back(normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "a"},
        {}, {"a"}));
    ab_kids.push_back(normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "b"},
        {}, {"b"}));
    auto ab = normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("a.id"), BinaryOperation::kEquals,
                              ColumnValueExp("b.id")),
                          .join_type = 0},
        std::move(ab_kids), {"a", "b"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> abc_kids;
    abc_kids.push_back(std::move(ab));
    abc_kids.push_back(normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "c"},
        {}, {"c"}));
    auto abc = normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("b.k"), BinaryOperation::kEquals,
                              ColumnValueExp("c.k")),
                          .join_type = 0},
        std::move(abc_kids), {"a", "b", "c"});
    auto sel = normalize::MakeUnaryLogicalNode(
        LogicalExpression{
            .operation = LogicalOperator::kSelection,
            .predicate = BinaryExpressionExp(
                ColumnValueExp("c.v"), BinaryOperation::kGreaterThan,
                ConstantValueExp(Value(int64_t{0})))},
        std::move(abc));
    normalize::LogicalTree tree{.root = std::move(sel), .context_memo = &memo};

    ASSIGN_OR_ASSERT_FAIL(std::vector<normalize::PassStats>, rbo_stats,
                          normalize::NormalizeLogicalTree(tree));
    EXPECT_TRUE(std::ranges::any_of(rbo_stats, [](const auto& ps) {
      return ps.name == "outer_join_reduce_tree" && ps.rewrites >= 2;
    }));
    ASSERT_EQ(tree.root->expr.operation, LogicalOperator::kJoin);
    ASSERT_EQ(tree.root->kids[0]->expr.operation, LogicalOperator::kJoin);
  }

  // Transitive equi-join edge synthesis: (a JOIN b ON a.k = b.k) JOIN c ON
  // b.k = c.k synthesizes `a.k = c.k` onto the top join.
  {
    std::vector<std::unique_ptr<normalize::LogicalNode>> ab_kids;
    ab_kids.push_back(normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "a"},
        {}, {"a"}));
    ab_kids.push_back(normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "b"},
        {}, {"b"}));
    auto ab = normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("a.k"), BinaryOperation::kEquals,
                              ColumnValueExp("b.k"))},
        std::move(ab_kids), {"a", "b"});
    std::vector<std::unique_ptr<normalize::LogicalNode>> abc_kids;
    abc_kids.push_back(std::move(ab));
    abc_kids.push_back(normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "c"},
        {}, {"c"}));
    auto abc = normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("b.k"), BinaryOperation::kEquals,
                              ColumnValueExp("c.k"))},
        std::move(abc_kids), {"a", "b", "c"});
    normalize::LogicalTree tree{.root = std::move(abc), .context_memo = &memo};

    ASSIGN_OR_ASSERT_FAIL(std::vector<normalize::PassStats>, rbo_stats,
                          normalize::NormalizeLogicalTree(tree));
    EXPECT_TRUE(std::ranges::any_of(rbo_stats, [](const auto& ps) {
      return ps.name == "tree_equivalence_propagate" && ps.rewrites > 0;
    }));
    ASSERT_EQ(tree.root->expr.operation, LogicalOperator::kJoin);
    ASSERT_TRUE(tree.root->expr.predicate.has_value());
    const std::string p = (*tree.root->expr.predicate)->ToString();
    EXPECT_NE(p.find("a.k = c.k"), std::string::npos) << p;
  }
}

TEST(CascadesTest, Stage1bIdempotentOuterJoinElimAndCompositePkSelfJoinRemap) {
  Memo memo;
  const Schema comp_sc(
      "t", {Column("k1", ValueType::kInt64, Constraint(Constraint::kNotNull)),
            Column("k2", ValueType::kInt64, Constraint(Constraint::kNotNull)),
            Column("v", ValueType::kInt64)});
  const Schema dim_sc(
      "d", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  memo.SetTableSchemas({{"t1", comp_sc}, {"t2", comp_sc}, {"d", dim_sc}});
  memo.SetTableUniqueKeys({{"t1", {{"k1", "k2"}}}, {"t2", {{"k1", "k2"}}}});

  // 1) Idempotent aggregate (MIN) drops unreferenced non-unique LEFT JOIN;
  //    non-idempotent aggregate (SUM) preserves it.
  for (bool idempotent : {true, false}) {
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "t1"},
        {}, {"t1"}));
    jkids.push_back(normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "d"},
        {}, {"d"}));
    auto oj = normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                          .predicate = BinaryExpressionExp(
                              ColumnValueExp("t1.k1"), BinaryOperation::kEquals,
                              ColumnValueExp("d.k")),
                          .join_type = 0},
        std::move(jkids), {"t1", "d"});
    auto agg = normalize::MakeUnaryLogicalNode(
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .target_list = {NamedExpression(
                "m", AggregateExpressionExp(idempotent ? AggregationType::kMin
                                                       : AggregationType::kSum,
                                            ColumnValueExp("t1.v"), false))},
            .grouping_sets = {ColumnValueExp("t1.k1")}},
        std::move(oj));
    normalize::LogicalTree tree{.root = std::move(agg), .context_memo = &memo};

    ASSIGN_OR_ASSERT_FAIL(std::vector<normalize::PassStats>, rbo_stats,
                          normalize::NormalizeLogicalTree(tree));
    (void)rbo_stats;
    if (idempotent) {
      EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"t1"}));
    } else {
      EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"d", "t1"}));
    }
  }

  // 2) Composite-PK self-join eliminates `t2`, remaps `t2.v` -> `t1.v`, and
  //    retains `t2`'s scan filter remapped onto `t1`; partial-PK self-join
  //    stays intact.
  for (bool full_pk : {true, false}) {
    auto s1 = normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "t1"},
        {}, {"t1"});
    auto s2 = normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "t2"},
        {}, {"t2"});
    s2->scan_filter = BinaryExpressionExp(ColumnValueExp("t2.v"),
                                          BinaryOperation::kGreaterThan,
                                          ConstantValueExp(Value(int64_t{50})));
    Expression jpred =
        BinaryExpressionExp(ColumnValueExp("t1.k1"), BinaryOperation::kEquals,
                            ColumnValueExp("t2.k1"));
    if (full_pk) {
      jpred = BinaryExpressionExp(
          std::move(jpred), BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("t1.k2"), BinaryOperation::kEquals,
                              ColumnValueExp("t2.k2")));
    }
    std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
    jkids.push_back(std::move(s1));
    jkids.push_back(std::move(s2));
    auto join = normalize::MakeLogicalNode(
        LogicalExpression{.operation = LogicalOperator::kJoin,
                          .predicate = std::move(jpred)},
        std::move(jkids), {"t1", "t2"});
    auto proj = normalize::MakeUnaryLogicalNode(
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .target_list = {NamedExpression("v2", ColumnValueExp("t2.v"))}},
        std::move(join));
    normalize::LogicalTree tree{.root = std::move(proj), .context_memo = &memo};

    ASSIGN_OR_ASSERT_FAIL(std::vector<normalize::PassStats>, rbo_stats,
                          normalize::NormalizeLogicalTree(tree));
    (void)rbo_stats;
    if (full_pk) {
      EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"t1"}));
      ASSERT_EQ(tree.root->expr.operation, LogicalOperator::kProjection);
      EXPECT_EQ(tree.root->expr.target_list[0].expression->ToString(), "t1.v");
      ASSERT_EQ(tree.root->kids[0]->expr.operation, LogicalOperator::kScan);
      ASSERT_TRUE(tree.root->kids[0]->scan_filter != nullptr);
      EXPECT_NE(tree.root->kids[0]->scan_filter->ToString().find("t1.v > 50"),
                std::string::npos);
    } else {
      EXPECT_EQ(tree.root->relations, (std::vector<std::string>{"t1", "t2"}));
    }
  }
}

TEST(CascadesTest, SelfJoinAggToWindowMatchesDirectJoinAndCteWrapper) {
  Memo memo;
  (void)memo.Build({"s", "s_1", "d"});
  const Schema sales_schema(
      "sales", {Column("g", ValueType::kInt64), Column("v", ValueType::kInt64),
                Column("id", ValueType::kInt64)});
  const Schema cte_schema("", {Column("g", ValueType::kInt64),
                               Column("avg_v", ValueType::kDouble)});
  memo.SetTableSchemas(
      {{"s", sales_schema}, {"s_1", sales_schema}, {"d", cte_schema}});
  const GroupId gs = memo.EnsureGroup({"s"});
  memo.AddExpression(
      gs, LogicalExpression{.operation = LogicalOperator::kScan, .table = "s"});
  const GroupId gb_scan = memo.EnsureGroup({"s_1"});
  memo.AddExpression(
      gb_scan,
      LogicalExpression{.operation = LogicalOperator::kScan, .table = "s_1"});
  const GroupId gb_pba = memo.EnsureDerivedGroup({"s_1"}, "proj_below_agg:s_1");
  memo.AddExpression(
      gb_pba,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {gb_scan},
          .target_list = {
              NamedExpression("", ColumnValueExp(ColumnName("s_1", "g"))),
              NamedExpression("", ColumnValueExp(ColumnName("s_1", "v")))}});
  const GroupId gb_agg = memo.EnsureDerivedGroup({"s_1"}, "b_agg");
  memo.AddExpression(
      gb_agg, LogicalExpression{
                  .operation = LogicalOperator::kAggregation,
                  .children = {gb_pba},
                  .target_list = {NamedExpression(
                      "__gw_agg_0",
                      AggregateExpressionExp(
                          AggregationType::kAvg,
                          ColumnValueExp(ColumnName("s_1", "v")), false))},
                  .grouping_sets = {ColumnValueExp(ColumnName("s_1", "g"))}});
  const GroupId gb_proj = memo.EnsureDerivedGroup({"s_1"}, "b_proj");
  memo.AddExpression(
      gb_proj,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {gb_agg},
          .target_list = {
              NamedExpression("g", ColumnValueExp(ColumnName("s_1", "g"))),
              NamedExpression("avg_v",
                              ColumnValueExp(ColumnName("", "__gw_agg_0")))}});
  const GroupId gd_cte = memo.EnsureDerivedGroup({"d"}, "cte_d");
  memo.AddExpression(
      gd_cte, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                                .children = {gb_proj},
                                .table = "d",
                                .cte_id = plan_ir::CteId{1}});
  // Predicate lives directly on kJoin (no enclosing kSelection).
  const GroupId j = memo.EnsureDerivedGroup({"d", "s"}, "direct_join");
  memo.AddExpression(
      j,
      LogicalExpression{
          .operation = LogicalOperator::kJoin,
          .children = {gs, gd_cte},
          .predicate = BinaryExpressionExp(
              BinaryExpressionExp(ColumnValueExp(ColumnName("s", "g")),
                                  BinaryOperation::kEquals,
                                  ColumnValueExp(ColumnName("d", "g"))),
              BinaryOperation::kAnd,
              BinaryExpressionExp(ColumnValueExp(ColumnName("s", "v")),
                                  BinaryOperation::kGreaterThan,
                                  ColumnValueExp(ColumnName("d", "avg_v"))))});
  const GroupId proj = memo.EnsureDerivedGroup({"d", "s"}, "root_proj");
  memo.AddExpression(
      proj,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {j},
          .target_list = {
              NamedExpression("id", ColumnValueExp(ColumnName("s", "id"))),
              NamedExpression("v", ColumnValueExp(ColumnName("s", "v")))}});

  SearchEngine search(std::move(memo), RuleSet::Default());
  search.ExploreForTest(proj);
  EXPECT_TRUE(search.AppliedRuleNames().contains("self_join_agg_to_window"));
  bool found_win_alt = false;
  for (const auto& pe : search.GetMemo().Get(proj).expressions) {
    if (pe.operation == LogicalOperator::kProjection &&
        pe.children.size() == 1 &&
        search.GetMemo()
            .Get(pe.children[0])
            .tag.starts_with("self_join_win_sel:")) {
      found_win_alt = true;
      break;
    }
  }
  EXPECT_TRUE(found_win_alt);
}

TEST(CascadesTest, SafePlannerPushdownExpressionAllowsTypedParamSlotsInJoin) {
  Memo memo;
  const Schema sx(
      "x", {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
            Column("d", ValueType::kDate)});
  const Schema sy(
      "y", {Column("id", ValueType::kInt64), Column("b", ValueType::kInt64)});
  (void)memo.Build({"x", "y"});
  memo.SetTableSchemas({{"x", sx}, {"y", sy}});

  const Expression safe_eq = BinaryExpressionExp(
      ColumnValueExp(ColumnName("x", "a")), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(0, Value(int64_t{7})));
  const Expression unsafe_div = BinaryExpressionExp(
      BinaryExpressionExp(
          ConstantValueExp(Value(int64_t{1})), BinaryOperation::kDivide,
          std::make_shared<ParameterSlot>(1, Value(int64_t{1}))),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
  const Expression unsafe_date_str = BinaryExpressionExp(
      ColumnValueExp(ColumnName("x", "d")), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(2, Value("2020-01-01")));

  EXPECT_FALSE(rule_detail::SafePlannerExpression(memo, safe_eq));
  EXPECT_TRUE(rule_detail::SafePlannerPushdownExpression(memo, safe_eq));
  EXPECT_FALSE(rule_detail::SafePlannerPushdownExpression(memo, unsafe_div));
  EXPECT_FALSE(
      rule_detail::SafePlannerPushdownExpression(memo, unsafe_date_str));

  auto sx_node = normalize::MakeLogicalNode(
      LogicalExpression{.operation = LogicalOperator::kScan, .table = "x"}, {},
      {"x"});
  auto sy_node = normalize::MakeLogicalNode(
      LogicalExpression{.operation = LogicalOperator::kScan, .table = "y"}, {},
      {"y"});
  std::vector<std::unique_ptr<normalize::LogicalNode>> jkids;
  jkids.push_back(std::move(sx_node));
  jkids.push_back(std::move(sy_node));
  auto jnode = normalize::MakeLogicalNode(
      LogicalExpression{
          .operation = LogicalOperator::kJoin,
          .predicate = BinaryExpressionExp(
              ColumnValueExp(ColumnName("x", "id")), BinaryOperation::kEquals,
              ColumnValueExp(ColumnName("y", "id")))},
      std::move(jkids), {"x", "y"});
  const Expression sel_pred = BinaryExpressionExp(
      safe_eq, BinaryOperation::kAnd,
      BinaryExpressionExp(
          ColumnValueExp(ColumnName("y", "b")), BinaryOperation::kEquals,
          std::make_shared<ParameterSlot>(3, Value(int64_t{9}))));
  auto root = normalize::MakeUnaryLogicalNode(
      LogicalExpression{.operation = LogicalOperator::kSelection,
                        .predicate = sel_pred},
      std::move(jnode));
  normalize::LogicalTree tree{.root = std::move(root), .context_memo = &memo};
  ASSIGN_OR_ASSERT_FAIL(std::vector<normalize::PassStats>, rbo_stats,
                        normalize::NormalizeLogicalTree(tree));
  (void)rbo_stats;

  ASSERT_NE(tree.root, nullptr);
  EXPECT_EQ(tree.root->expr.operation, LogicalOperator::kJoin);
  ASSERT_EQ(tree.root->kids.size(), 2U);
  ASSERT_NE(tree.root->kids[0]->scan_filter, nullptr);
  ASSERT_NE(tree.root->kids[1]->scan_filter, nullptr);
  EXPECT_TRUE(ContainsParameterSlot(tree.root->kids[0]->scan_filter));
  EXPECT_TRUE(ContainsParameterSlot(tree.root->kids[1]->scan_filter));
}

TEST(CascadesTest, AttenuatedLimitHintPropagatesThroughSelectionAndJoins) {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  PhysicalProperties req;
  req.limit_hint = 10;

  const Expression pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "a")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{1})));
  const LogicalExpression sel{.operation = LogicalOperator::kSelection,
                              .children = {0},
                              .predicate = pred};
  const LogicalExpression sel_true{
      .operation = LogicalOperator::kSelection,
      .children = {0},
      .predicate = ConstantValueExp(Value(int64_t{1}))};
  const LogicalExpression inner{.operation = LogicalOperator::kJoin,
                                .children = {0, 1}};
  const LogicalExpression left_outer{.operation = LogicalOperator::kOuterJoin,
                                     .children = {0, 1},
                                     .join_type = 0};
  const LogicalExpression right_outer{.operation = LogicalOperator::kOuterJoin,
                                      .children = {0, 1},
                                      .join_type = 1};
  const LogicalExpression full_outer{.operation = LogicalOperator::kOuterJoin,
                                     .children = {0, 1},
                                     .join_type = 2};
  const LogicalExpression cross{.operation = LogicalOperator::kCrossJoin,
                                .children = {0, 1}};
  const LogicalExpression semi{.operation = LogicalOperator::kSemiJoin,
                               .children = {0, 1}};
  const LogicalExpression anti{.operation = LogicalOperator::kAntiJoin,
                               .children = {0, 1}};
  const LogicalExpression rec{.operation = LogicalOperator::kRecursiveCte,
                              .children = {0, 1}};

  EXPECT_EQ(SearchEngine::RequiredChildProperties(sel, req)[0].limit_hint,
            100U);
  EXPECT_EQ(SearchEngine::RequiredChildProperties(sel_true, req)[0].limit_hint,
            10U);
  const auto inner_kids = SearchEngine::RequiredChildProperties(inner, req);
  EXPECT_EQ(inner_kids[0].limit_hint, 40U);
  EXPECT_EQ(inner_kids[1].limit_hint, kMax);
  const auto lo_kids = SearchEngine::RequiredChildProperties(left_outer, req);
  EXPECT_EQ(lo_kids[0].limit_hint, 10U);
  EXPECT_EQ(lo_kids[1].limit_hint, kMax);
  const auto ro_kids = SearchEngine::RequiredChildProperties(right_outer, req);
  EXPECT_EQ(ro_kids[0].limit_hint, kMax);
  EXPECT_EQ(ro_kids[1].limit_hint, 10U);
  const auto fo_kids = SearchEngine::RequiredChildProperties(full_outer, req);
  EXPECT_EQ(fo_kids[0].limit_hint, kMax);
  EXPECT_EQ(fo_kids[1].limit_hint, kMax);
  const auto cross_kids = SearchEngine::RequiredChildProperties(cross, req);
  EXPECT_EQ(cross_kids[0].limit_hint, 10U);
  EXPECT_EQ(cross_kids[1].limit_hint, kMax);
  EXPECT_EQ(SearchEngine::RequiredChildProperties(semi, req)[0].limit_hint,
            40U);
  EXPECT_EQ(SearchEngine::RequiredChildProperties(semi, req)[1].limit_hint,
            kMax);
  EXPECT_EQ(SearchEngine::RequiredChildProperties(anti, req)[0].limit_hint,
            40U);
  EXPECT_EQ(SearchEngine::RequiredChildProperties(anti, req)[1].limit_hint,
            kMax);
  EXPECT_EQ(SearchEngine::RequiredChildProperties(rec, req)[0].limit_hint,
            kMax);

  PhysicalProperties zero_req;
  zero_req.limit_hint = 0;
  EXPECT_EQ(SearchEngine::RequiredChildProperties(sel, zero_req)[0].limit_hint,
            0U);
  EXPECT_EQ(
      SearchEngine::RequiredChildProperties(inner, zero_req)[0].limit_hint, 0U);
  const auto fo_zero =
      SearchEngine::RequiredChildProperties(full_outer, zero_req);
  EXPECT_EQ(fo_zero[0].limit_hint, 0U);
  EXPECT_EQ(fo_zero[1].limit_hint, 0U);
  PhysicalProperties unbounded_req;
  unbounded_req.limit_hint = kMax;
  EXPECT_EQ(
      SearchEngine::RequiredChildProperties(sel, unbounded_req)[0].limit_hint,
      kMax);
  PhysicalProperties huge_req;
  huge_req.limit_hint = kMax - 1;
  EXPECT_EQ(SearchEngine::RequiredChildProperties(sel, huge_req)[0].limit_hint,
            kMax);

  // End-to-end: under LIMIT 5 above Selection(a = 1) -> Scan(t), the streaming
  // low-startup scan beats a blocking high-startup scan even when the blocking
  // scan has lower total cost, because Selection propagates an attenuated
  // limit_hint instead of resetting to kMaxSize.
  const Schema sc("t", {Column("a", ValueType::kInt64)});
  Memo memo;
  const GroupId scan_g = memo.Build({"t"});
  memo.SetTableSchemas({{"t", sc}});
  const GroupId sel_g = memo.EnsureDerivedGroup({"t"}, "sel_lim");
  ASSERT_TRUE(memo.AddExpression(
      sel_g, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {scan_g},
                               .predicate = pred}));
  const GroupId lim_g = memo.EnsureDerivedGroup({"t"}, "lim_root");
  ASSERT_TRUE(memo.AddExpression(
      lim_g, LogicalExpression{.operation = LogicalOperator::kLimit,
                               .children = {sel_g},
                               .limit_count = 5}));

  const Schema blocking_sc("blocking", {Column("a", ValueType::kInt64)});
  const Schema streaming_sc("streaming", {Column("a", ValueType::kInt64)});
  ImplementationRuleSet impl;
  std::vector<size_t> seen_scan_limits;
  impl.Add(ImplementationRule(
      "scan_startup_vs_total", Pattern::Op(LogicalOperator::kScan, {}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties& p,
          const RuleContext&) -> std::vector<PlanAlternative> {
        seen_scan_limits.push_back(p.limit_hint);
        return {
            PlanAlternative{
                .plan = std::make_shared<ValuesPlan>(blocking_sc,
                                                     std::vector<Row>{}),
                .local_cost = 100.0,
                .estimated_rows = 10000.0,
                .rule_name = "blocking_scan",
                .startup_cost = 100.0,
                .has_startup_cost = true,
                .cost_breakdown = {.cpu = 100.0},
            },
            PlanAlternative{
                .plan = std::make_shared<ValuesPlan>(streaming_sc,
                                                     std::vector<Row>{}),
                .local_cost = 500.0,
                .estimated_rows = 10000.0,
                .rule_name = "streaming_scan",
                .startup_cost = 1.0,
                .has_startup_cost = true,
                .cost_breakdown = {.cpu = 500.0},
            },
        };
      },
      LogicalOperator::kScan));
  impl.Add(ImplementationRule(
      "sel_pass", Pattern::Op(LogicalOperator::kSelection, {Pattern::Any()}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>& kids, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = kids[0].plan,
            .local_cost = 1.0,
            .estimated_rows = 1000.0,
            .rule_name = "sel_pass",
            .cost_breakdown = {.cpu = 1.0},
        }};
      },
      LogicalOperator::kSelection));
  impl.Add(ImplementationRule(
      "lim_pass", Pattern::Op(LogicalOperator::kLimit, {Pattern::Any()}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>& kids, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = kids[0].plan,
            .local_cost = 0.1,
            .estimated_rows = 5.0,
            .rule_name = "lim_pass",
            .cost_breakdown = {.cpu = 0.1},
        }};
      },
      LogicalOperator::kLimit));

  const RuleSet no_rules;
  SearchEngine search(std::move(memo), no_rules);
  const auto best =
      search.Optimize(lim_g, PhysicalProperties{}, impl, RuleContext::Empty());
  ASSERT_TRUE(best.has_value());
  EXPECT_NE(std::ranges::find(seen_scan_limits, 50U), seen_scan_limits.end());
  EXPECT_EQ(best->plan->GetSchema().Name(), "streaming");
}

TEST(CascadesTest, CandidateChildPropsExploresIndexJoinProbeOrder) {
  const std::string prefix = "cascades_ij_probe_ord_" + RandomString();
  auto db = Database::Create(prefix).MoveValue();
  const Schema sl(
      "l", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  const Schema sr(
      "r", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tl, db->CreateTable(tx, sl));
    ASSIGN_OR_ASSERT_FAIL(Table, tr, db->CreateTable(tx, sr));
    // Right has composite index (b, a) — reversed relative to predicate order
    // (l.a = r.a AND l.b = r.b) so MergeJoin's predicate-order candidate
    // cannot accidentally match it!
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "l", IndexSchema("idx_l_ba", {1, 0}, {})));
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "r", IndexSchema("idx_r_ba", {1, 0}, {})));
    ASSERT_SUCCESS(tl.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{2}),
                                           Value("x")}))
                       .GetStatus());
    ASSERT_SUCCESS(tr.Insert(tx.txn_, Row({Value(int64_t{1}), Value(int64_t{2}),
                                           Value("y")}))
                       .GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, tx.GetTable("l"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, tx.GetTable("r"));
  auto stl = std::make_shared<TableStatistics>(sl);
  stl->Assign(
      500,
      {ColumnStats::FromRawParts(ValueType::kInt64, 500, 0, 500, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 500, 0, 500, {}, {}, {}, {},
                                 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kVarChar, 500, 0, 500, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 32.0, 0, false, true)},
      tl->LayoutGeneration(), true);
  auto str = std::make_shared<TableStatistics>(sr);
  str->Assign(
      500000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 500000, 0, 500000, {}, {},
                                 {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 500000, 0, 500000, {}, {},
                                 {}, {}, 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kVarChar, 500000, 0, 500000, {}, {},
                                 {}, {}, 0.0, 0.0, 0.0, 32.0, 0, false, true)},
      tr->LayoutGeneration(), true);

  for (LogicalOperator jop :
       {LogicalOperator::kJoin, LogicalOperator::kOuterJoin}) {
    Memo memo;
    (void)memo.Build({"l", "r"});
    memo.SetTableSchemas({{"l", sl}, {"r", sr}});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "a")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("r", "a"))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("l", "b")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("r", "b"))));
    const GroupId jg = memo.EnsureDerivedGroup({"l", "r"}, "ij_root");
    ASSERT_TRUE(memo.AddExpression(jg, LogicalExpression{.operation = jop,
                                                         .children = {gl, gr},
                                                         .predicate = pred,
                                                         .join_type = 0}));

    RuleContext ctx;
    ctx.tables = {{"l", tl}, {"r", tr}};
    ctx.statistics = {{"l", stl}, {"r", str}};

    // Record every ordering requested on the left child group `gl`.
    std::vector<std::vector<ColumnName>> requested_left_orderings;
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "probe_scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties& p,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (g == gl) {
            requested_left_orderings.push_back(p.ordering);
          }
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(g == gl ? sl : sr,
                                                   std::vector<Row>{}),
              .local_cost = 10.0,
              .estimated_rows = g == gl ? 500.0 : 500000.0,
              .rule_name = "dummy_scan",
              .cost_breakdown = {.seq_io = 10.0},
          }};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "probe_join", Pattern::Op(jop, {Pattern::Any(), Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sl + sr, std::vector<Row>{}),
              .local_cost = 100.0,
              .estimated_rows = 500.0,
              .rule_name = "dummy_join",
              .cost_breakdown = {.cpu = 100.0},
          }};
        },
        jop));

    const RuleSet no_rules;
    SearchEngine search(std::move(memo), no_rules);
    const auto best = search.Optimize(jg, PhysicalProperties{}, impl, ctx);
    ASSERT_TRUE(best.has_value());
    const std::vector<ColumnName> expected_ba{ColumnName("l", "b"),
                                              ColumnName("l", "a")};
    EXPECT_NE(std::ranges::find(requested_left_orderings, expected_ba),
              requested_left_orderings.end())
        << "Expected IndexJoin probe-order CandidateChildProps (l.b, l.a) to "
           "be "
           "explored without root ORDER BY";
  }
}

TEST(CascadesTest, TopDownDemandDrivenSearchSkipsExploringPrunedSubtrees) {
  const Schema sc("t", {Column("a", ValueType::kInt64)});

  auto run_case = [&](double left_cost, size_t* right_rule_fires,
                      double* best_cost, size_t* pruned_out) {
    Memo memo;
    const GroupId root = memo.Build({"l", "r"});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kValues,
                                .output_schema = sc}));

    RuleSet rules;
    size_t fires = 0;
    rules.Add(Rule(
        "probe_right_rewrite", Pattern::Op(LogicalOperator::kScan, {}),
        [&](const Bindings&, Memo& m, GroupId g, const LogicalExpression&) {
          if (g == gr) {
            ++fires;
            m.AddExpression(
                g, LogicalExpression{.operation = LogicalOperator::kValues,
                                     .output_schema = sc});
          }
        }));

    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "impl_values", Pattern::Op(LogicalOperator::kValues, {}),
        [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          const double cost = (g == root) ? 10.0 : 2.0;
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = cost,
              .estimated_rows = 1.0,
              .rule_name = "values",
              .cost_breakdown = {.cpu = cost},
          }};
        },
        LogicalOperator::kValues));
    impl.Add(ImplementationRule(
        "impl_scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          const double cost = (g == gl) ? left_cost : 50.0;
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = cost,
              .estimated_rows = 1.0,
              .rule_name = "scan",
              .cost_breakdown = {.seq_io = cost},
          }};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "impl_join",
        Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 1.0,
              .estimated_rows = 1.0,
              .rule_name = "join",
              .cost_breakdown = {.cpu = 1.0},
          }};
        },
        LogicalOperator::kJoin));

    SearchEngine search(std::move(memo), rules);
    const auto best =
        search.Optimize(root, PhysicalProperties{}, impl, RuleContext::Empty());
    ASSERT_TRUE(best.has_value());
    *right_rule_fires = fires;
    *best_cost = best->cost;
    *pruned_out = search.PrunedBranchesForTest();
  };

  size_t pruned_fires = 99;
  double pruned_best = 0.0;
  size_t pruned_count = 0;
  run_case(500.0, &pruned_fires, &pruned_best, &pruned_count);

  size_t unpruned_fires = 0;
  double unpruned_best = 0.0;
  size_t unpruned_count = 0;
  run_case(1.0, &unpruned_fires, &unpruned_best, &unpruned_count);

  EXPECT_EQ(pruned_fires, 0U);
  EXPECT_DOUBLE_EQ(pruned_best, 10.0);
  EXPECT_GT(pruned_count, 0U);

  EXPECT_EQ(unpruned_fires, 1U);
  EXPECT_DOUBLE_EQ(unpruned_best, 4.0);
}

TEST(CascadesTest, SharedCteOrderingNeverOmitsSortEnforcer) {
  const Schema base_sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema cte_sc(
      "c", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});

  auto make_sorted_rename = [&](bool shared_cte) {
    Plan values = std::make_shared<ValuesPlan>(base_sc, std::vector<Row>{});
    Plan sorted = MakeSortPlan(
        std::move(values),
        std::vector<SortKey>{SortKey{ColumnValueExp(ColumnName("t", "a")), true,
                                     std::nullopt, Collation::kNone}},
        100.0);
    auto rename =
        std::make_shared<RelationRenamePlan>(std::move(sorted), "c", "t");
    rename->SetSharedCte(shared_cte);
    return rename;
  };

  auto shared_rename = make_sorted_rename(/*shared_cte=*/true);
  auto plain_rename = make_sorted_rename(/*shared_cte=*/false);

  Memo memo_check;
  const GroupId gc = memo_check.Build({"c"});
  memo_check.SetTableSchemas({{"c", cte_sc}});

  std::vector<OrderAtom> shared_atoms;
  EXPECT_FALSE(ExtractProvidedOrderAtoms(memo_check, memo_check.Get(gc),
                                         *shared_rename, &shared_atoms));
  EXPECT_TRUE(shared_atoms.empty());
  EXPECT_FALSE(OrderCollationFastPathSafe(*shared_rename));

  std::vector<OrderAtom> plain_atoms;
  EXPECT_TRUE(ExtractProvidedOrderAtoms(memo_check, memo_check.Get(gc),
                                        *plain_rename, &plain_atoms));
  ASSERT_EQ(plain_atoms.size(), 1U);
  EXPECT_EQ(plain_atoms[0].column,
            memo_check.ResolveColumnId(ColumnName("c", "a")));
  EXPECT_TRUE(OrderCollationFastPathSafe(*plain_rename));

  auto optimize_ordered = [&](const Plan& leaf_plan) {
    Memo memo;
    const GroupId root = memo.Build({"c"});
    memo.SetTableSchemas({{"c", cte_sc}});
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "emit_cte_leaf", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{.plan = leaf_plan,
                                  .local_cost = 10.0,
                                  .estimated_rows = 100.0,
                                  .rule_name = "emit_cte_leaf",
                                  .cost_breakdown = {.seq_io = 10.0}}};
        },
        LogicalOperator::kScan));
    PhysicalProperties req;
    req.ordering = {ColumnName("c", "a")};
    req.sort_ascending = {true};
    req.ordering_required = true;
    const RuleSet no_rules;
    SearchEngine search(std::move(memo), no_rules);
    return search.Optimize(root, req, impl, RuleContext::Empty());
  };

  const auto shared_best = optimize_ordered(shared_rename);
  ASSERT_TRUE(shared_best.has_value());
  ASSERT_NE(shared_best->plan, nullptr);
  EXPECT_EQ(shared_best->plan->NodeKind(), PlanKind::kSort);

  const auto plain_best = optimize_ordered(plain_rename);
  ASSERT_TRUE(plain_best.has_value());
  ASSERT_NE(plain_best->plan, nullptr);
  EXPECT_EQ(plain_best->plan->NodeKind(), PlanKind::kRelationRename);
}

TEST(CascadesTest, OrderCollationFastPathSafeHandlesProductSampleVectorSearch) {
  const std::string suffix = RandomString();
  auto db = Database::Create("order_util_" + suffix).MoveValue();
  const Schema lsc(
      "l", {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
            Column("v", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
            Column("x", ValueType::kInt64)});
  Column vec_col("emb", ValueType::kBytes);
  vec_col.SetVectorDimension(4);
  const Schema vsc(
      "vt", {Column("id", ValueType::kInt64, Constraint(Constraint::kNotNull)),
             vec_col});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tl, db->CreateTable(tx, lsc));
    ASSIGN_OR_ASSERT_FAIL(Table, tr, db->CreateTable(tx, rsc));
    ASSIGN_OR_ASSERT_FAIL(Table, tv, db->CreateTable(tx, vsc));
    for (int64_t i = 1; i <= 8; ++i) {
      ASSERT_SUCCESS(
          tl.Insert(tx.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
      ASSERT_SUCCESS(
          tr.Insert(tx.txn_, Row({Value(i), Value(i * 20)})).GetStatus());
    }
    ASSERT_SUCCESS(db->CreateIndex(
        tx, "l", IndexSchema("pk_l", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        tx, "r", IndexSchema("pk_r", {0}, {}, IndexMode::kUnique)));
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "l"));
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "r"));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  {
    TransactionContext rtx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, rtx.GetTable("l"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, rtx.GetTable("r"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tv, rtx.GetTable("vt"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stl,
                          rtx.GetStats("l"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, str,
                          rtx.GetStats("r"));

    Plan clustered_fs = std::make_shared<FullScanPlan>(*tl, *stl);
    ASSERT_TRUE(static_cast<const FullScanPlan&>(*clustered_fs)
                    .ReportsClusteredOrder());
    EXPECT_FALSE(OrderCollationFastPathSafe(*clustered_fs));

    Plan sorted_left = MakeSortPlan(
        clustered_fs,
        std::vector<SortKey>{SortKey{ColumnValueExp(ColumnName("l", "id")),
                                     true, std::nullopt, Collation::kNone}},
        8.0);
    EXPECT_TRUE(OrderCollationFastPathSafe(*sorted_left));

    const Index& r_idx = tr->GetIndex(0);
    Plan lookup_over_clustered = std::make_shared<ProductPlan>(
        clustered_fs, std::vector<ColumnName>{ColumnName("l", "id")}, *tr,
        r_idx, std::vector<ColumnName>{ColumnName("r", "id")}, *str, size_t{8});
    Plan lookup_over_sorted = std::make_shared<ProductPlan>(
        sorted_left, std::vector<ColumnName>{ColumnName("l", "id")}, *tr, r_idx,
        std::vector<ColumnName>{ColumnName("r", "id")}, *str, size_t{8});
    Plan hash_join = std::make_shared<ProductPlan>(
        sorted_left, std::vector<ColumnName>{ColumnName("l", "id")},
        std::make_shared<FullScanPlan>(*tr, *str),
        std::vector<ColumnName>{ColumnName("r", "id")}, HashJoinMode::kInMemory,
        JoinKind::kInner, size_t{8});

    EXPECT_FALSE(OrderCollationFastPathSafe(*lookup_over_clustered));
    EXPECT_TRUE(OrderCollationFastPathSafe(*lookup_over_sorted));
    EXPECT_FALSE(OrderCollationFastPathSafe(*hash_join));

    TableSampleSpec res_spec;
    res_spec.method = TableSampleMethod::kReservoir;
    res_spec.unit = TableSampleUnit::kRows;
    res_spec.size = ConstantValueExp(Value(int64_t{4}));
    TableSampleSpec sys_spec;
    sys_spec.method = TableSampleMethod::kSystem;
    sys_spec.unit = TableSampleUnit::kPercent;
    sys_spec.size = ConstantValueExp(Value(50.0));
    TableSampleSpec bern_spec;
    bern_spec.method = TableSampleMethod::kBernoulli;
    bern_spec.unit = TableSampleUnit::kPercent;
    bern_spec.size = ConstantValueExp(Value(50.0));
    Plan sample_res = std::make_shared<SamplePlan>(sorted_left, res_spec);
    Plan sample_sys = std::make_shared<SamplePlan>(sorted_left, sys_spec);
    Plan sample_bern_sorted =
        std::make_shared<SamplePlan>(sorted_left, bern_spec);
    Plan sample_bern_clustered =
        std::make_shared<SamplePlan>(clustered_fs, bern_spec);

    EXPECT_FALSE(OrderCollationFastPathSafe(*sample_res));
    EXPECT_FALSE(OrderCollationFastPathSafe(*sample_sys));
    EXPECT_TRUE(OrderCollationFastPathSafe(*sample_bern_sorted));
    EXPECT_FALSE(OrderCollationFastPathSafe(*sample_bern_clustered));

    const float raw_vec[4] = {1.0F, 0.0F, 0.0F, 0.0F};
    TableStatistics vst(vsc);
    Plan vs = std::make_shared<VectorSearchPlan>(
        *tv, vst, "vt", "idx_v", "emb", size_t{1},
        Value::VectorFromPayload(std::string_view(
            reinterpret_cast<const char*>(raw_vec), sizeof(raw_vec))),
        size_t{5}, size_t{16});
    EXPECT_TRUE(OrderCollationFastPathSafe(*vs));

    Memo vmemo;
    const GroupId vg = vmemo.Build({"vt"});
    vmemo.SetTableSchemas({{"vt", vs->GetSchema()}});
    std::vector<OrderAtom> vs_atoms;
    EXPECT_TRUE(
        ExtractProvidedOrderAtoms(vmemo, vmemo.Get(vg), *vs, &vs_atoms));
    ASSERT_EQ(vs_atoms.size(), 1U);
    EXPECT_EQ(vs_atoms[0].column,
              vmemo.ResolveColumnId(ColumnName("vt", "distance")));
    EXPECT_TRUE(vs_atoms[0].ascending);
    EXPECT_FALSE(vs_atoms[0].nulls_first);

    ASSERT_SUCCESS(rtx.Abort());
  }
  db->DeleteAll();
}

TEST(CascadesTest, DemandDrivenSearchOptimizesNewExpressionAddedToActiveGroup) {
  const Schema sc("t", {Column("a", ValueType::kInt64)});

  Memo memo;
  const GroupId g_leaf = memo.Build({"t"});
  const GroupId root = memo.EnsureDerivedGroup({"t"}, "active_root");
  const Expression pred = EqExp("t.a", Value(int64_t{1}));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {g_leaf},
                              .predicate = pred}));

  // When `g_leaf` is lazily explored while `root` is active on `frames`, the
  // leaf rule adds a `kValues` alternative to `g_leaf`, which makes `root`
  // dirty and triggers `parent_shortcut` to append a strictly cheaper
  // `kDummyScan` expression directly into the active `root` group.
  RuleSet rules;
  rules.Add(
      Rule("leaf_expand", Pattern::Op(LogicalOperator::kScan, {}),
           [&](const Bindings&, Memo& m, GroupId g, const LogicalExpression&) {
             if (g == g_leaf) {
               m.AddExpression(
                   g, LogicalExpression{.operation = LogicalOperator::kValues,
                                        .output_schema = sc});
             }
           }));
  rules.Add(Rule(
      "parent_shortcut",
      Pattern::Op(LogicalOperator::kSelection,
                  {Pattern::Op(LogicalOperator::kValues, {})}),
      [&](const Bindings&, Memo& m, GroupId g, const LogicalExpression&) {
        if (g == root) {
          m.AddExpression(
              g, LogicalExpression{.operation = LogicalOperator::kDummyScan,
                                   .output_schema = sc});
        }
      }));

  ImplementationRuleSet impl;
  impl.Add(ImplementationRule(
      "impl_scan", Pattern::Op(LogicalOperator::kScan, {}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = 50.0,
            .estimated_rows = 10.0,
            .rule_name = "scan",
            .cost_breakdown = {.seq_io = 50.0},
        }};
      },
      LogicalOperator::kScan));
  impl.Add(ImplementationRule(
      "impl_values", Pattern::Op(LogicalOperator::kValues, {}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = 40.0,
            .estimated_rows = 10.0,
            .rule_name = "values",
            .cost_breakdown = {.cpu = 40.0},
        }};
      },
      LogicalOperator::kValues));
  impl.Add(ImplementationRule(
      "impl_sel", Pattern::Op(LogicalOperator::kSelection, {Pattern::Any()}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>& ch, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = ch[0].plan,
            .local_cost = 10.0,
            .estimated_rows = 10.0,
            .rule_name = "sel",
            .cost_breakdown = {.cpu = 10.0},
        }};
      },
      LogicalOperator::kSelection));
  impl.Add(ImplementationRule(
      "impl_dummy", Pattern::Op(LogicalOperator::kDummyScan, {}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = 3.0,
            .estimated_rows = 10.0,
            .rule_name = "shortcut",
            .cost_breakdown = {.cpu = 3.0},
        }};
      },
      LogicalOperator::kDummyScan));

  SearchEngine search(std::move(memo), rules);
  const auto best =
      search.Optimize(root, PhysicalProperties{}, impl, RuleContext::Empty());

  ASSERT_TRUE(best.has_value());
  EXPECT_DOUBLE_EQ(best->cost, 3.0);
}

TEST(CascadesTest, DemandDrivenSearchInvalidatesAncestorCachesOnChildUpdate) {
  const Schema sc("t", {Column("a", ValueType::kInt64)});

  // DAG over {"s", "a", "b"}:
  //   - `parent_p` ({"s"}): Selection(g_shared).
  //   - `g_ab` ({"a", "b"}): cheap Values (cost 5).
  //   - `g_sb` ({"s", "b"}): Join(parent_p, g_b).
  //   - `root` ({"s", "a", "b"}) has two expressions:
  //       (0) Join(g_ab, parent_p) -- higher promise (larger left_rels = 2),
  //           so it runs FIRST, caching best_[parent_p] = 105 and
  //           group_min_lb_[parent_p] = 105 (root cost = 5 + 105 + 1 = 111).
  //       (1) Join(g_a, g_sb) -- runs SECOND; exploring g_a fires a rule that
  //           adds a cost-1 Values to `g_shared`, which MUST invalidate cached
  //           `g_shared`, its inactive ancestor `parent_p`, and active `root`
  //           so `parent_p` re-optimizes to 6 and `root` converges to 12!
  Memo memo;
  (void)memo.Build({"s", "a", "b"});
  const GroupId g_shared = memo.EnsureGroup({"s"});
  const GroupId g_a = memo.EnsureGroup({"a"});
  const GroupId g_b = memo.EnsureGroup({"b"});
  const GroupId parent_p = memo.EnsureDerivedGroup({"s"}, "parent_p");
  const GroupId g_ab = memo.EnsureDerivedGroup({"a", "b"}, "ab_fast");
  const GroupId g_sb = memo.EnsureDerivedGroup({"s", "b"}, "sb_mid");
  const GroupId root = memo.EnsureDerivedGroup({"s", "a", "b"}, "dag_root");
  const Expression pred = EqExp("s.a", Value(int64_t{1}));
  ASSERT_TRUE(memo.AddExpression(
      parent_p, LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {g_shared},
                                  .predicate = pred}));
  ASSERT_TRUE(memo.AddExpression(
      g_ab, LogicalExpression{.operation = LogicalOperator::kValues,
                              .output_schema = sc}));
  ASSERT_TRUE(memo.AddExpression(
      g_sb, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {parent_p, g_b}}));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {g_ab, parent_p}}));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {g_a, g_sb}}));

  RuleSet rules;
  rules.Add(Rule(
      "trigger_improves_shared_child", Pattern::Op(LogicalOperator::kScan, {}),
      [&](const Bindings&, Memo& m, GroupId g, const LogicalExpression&) {
        if (g == g_a) {
          m.AddExpression(
              g_shared, LogicalExpression{.operation = LogicalOperator::kValues,
                                          .output_schema = sc});
        }
      }));

  ImplementationRuleSet impl;
  impl.Add(ImplementationRule(
      "impl_scan", Pattern::Op(LogicalOperator::kScan, {}),
      [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        const double cost = (g == g_shared) ? 100.0 : 2.0;
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = cost,
            .estimated_rows = 10.0,
            .rule_name = "scan",
            .cost_breakdown = {.seq_io = cost},
        }};
      },
      LogicalOperator::kScan));
  impl.Add(ImplementationRule(
      "impl_values", Pattern::Op(LogicalOperator::kValues, {}),
      [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        const double cost = (g == g_ab) ? 5.0 : 1.0;
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = cost,
            .estimated_rows = 10.0,
            .rule_name = "values",
            .cost_breakdown = {.cpu = cost},
        }};
      },
      LogicalOperator::kValues));
  impl.Add(ImplementationRule(
      "impl_sel", Pattern::Op(LogicalOperator::kSelection, {Pattern::Any()}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>& ch, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = ch[0].plan,
            .local_cost = 5.0,
            .estimated_rows = 10.0,
            .rule_name = "sel",
            .cost_breakdown = {.cpu = 5.0},
        }};
      },
      LogicalOperator::kSelection));
  impl.Add(ImplementationRule(
      "impl_join",
      Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
      [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression& le,
          const std::vector<BestPlan>& ch, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        const double local = (g == root && le.children[0] == g_ab) ? 1.0 : 20.0;
        return {PlanAlternative{
            .plan = ch[0].plan,
            .local_cost = local,
            .estimated_rows = 10.0,
            .rule_name = "join",
            .cost_breakdown = {.cpu = local},
        }};
      },
      LogicalOperator::kJoin));

  SearchEngine search(std::move(memo), rules);
  const auto best =
      search.Optimize(root, PhysicalProperties{}, impl, RuleContext::Empty());

  ASSERT_TRUE(best.has_value());
  // Join(g_ab[5], parent_p[1+5=6])[+1] = 12.0 (not stale 111.0).
  EXPECT_DOUBLE_EQ(best->cost, 12.0);
}

TEST(CascadesTest, DemandDrivenSearchHandlesMergeGroupsOnActiveFrame) {
  const Schema sc("t", {Column("a", ValueType::kInt64)});

  for (const bool keep_active_root : {true, false}) {
    Memo memo;
    const GroupId g_leaf = memo.Build({"t"});
    const GroupId root = memo.EnsureDerivedGroup({"t"}, "merge_root");
    const GroupId other = memo.EnsureDerivedGroup({"t"}, "merge_other");
    const Expression pred = EqExp("t.a", Value(int64_t{1}));
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {g_leaf},
                                .predicate = pred}));
    ASSERT_TRUE(memo.AddExpression(
        other, LogicalExpression{.operation = LogicalOperator::kDummyScan,
                                 .output_schema = sc}));

    RuleSet rules;
    rules.Add(Rule(
        "leaf_triggers_merge", Pattern::Op(LogicalOperator::kScan, {}),
        [&](const Bindings&, Memo& m, GroupId g, const LogicalExpression&) {
          if (g == g_leaf) {
            if (keep_active_root) {
              (void)m.MergeGroups(root, other);
            } else {
              (void)m.MergeGroups(other, root);
            }
          }
        }));

    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "impl_scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 80.0,
              .estimated_rows = 10.0,
              .rule_name = "scan",
              .cost_breakdown = {.seq_io = 80.0},
          }};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "impl_sel", Pattern::Op(LogicalOperator::kSelection, {Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& ch, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = ch[0].plan,
              .local_cost = 10.0,
              .estimated_rows = 10.0,
              .rule_name = "sel",
              .cost_breakdown = {.cpu = 10.0},
          }};
        },
        LogicalOperator::kSelection));
    impl.Add(ImplementationRule(
        "impl_dummy", Pattern::Op(LogicalOperator::kDummyScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 4.0,
              .estimated_rows = 10.0,
              .rule_name = "merged_dummy",
              .cost_breakdown = {.cpu = 4.0},
          }};
        },
        LogicalOperator::kDummyScan));

    SearchEngine search(std::move(memo), rules);
    const auto best =
        search.Optimize(root, PhysicalProperties{}, impl, RuleContext::Empty());

    ASSERT_TRUE(best.has_value()) << "keep_active_root=" << keep_active_root;
    EXPECT_DOUBLE_EQ(best->cost, 4.0)
        << "keep_active_root=" << keep_active_root;
  }
}

TEST(CascadesTest,
     PreservesRawEstimatedRowsAcrossOverridesAndTemplateMultipliers) {
  const std::string db_name = "raw_est_rows_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const Schema sc("Items", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(tx, sc).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(tx, "Items"));
    for (int64_t i = 0; i < 200; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(i), Value(i % 10)})).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "Items"));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("Items"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Items"));

  RuleContext base_rc;
  base_rc.transaction = &ctx;
  base_rc.tables = {{"it", tbl}};
  base_rc.statistics = {{"it", stats}};

  auto run_scan = [&](const RuleContext& rc, Expression filter = {},
                      PhysicalProperties props = {},
                      std::optional<GroupCardinality>* gc_out = nullptr) {
    Memo m;
    const GroupId g = m.Build({"it"});
    m.SetTableSchemas({{"it", sc}});
    if (filter) {
      (void)m.MergeScanFilter(g, std::move(filter));
    }
    const RuleSet empty_rules;
    SearchEngine eng(std::move(m), empty_rules);
    auto res = eng.Optimize(g, props, DefaultImplementationRules(), rc);
    if (gc_out != nullptr) {
      *gc_out = eng.CachedGroupCardinalityForTest(g);
    }
    return res;
  };

  // 1. Leaf kScan: baseline raw estimate vs cardinality_oracle & exact
  //    ce_feedback overrides & template multiplier & Sort enforcer.
  const auto plain = run_scan(base_rc);
  ASSERT_TRUE(plain.has_value());
  ASSERT_TRUE(plain->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*plain->plan->RawEstimatedRows(), plain->estimated_rows);
  const double raw_unfiltered = plain->estimated_rows;

  RuleContext oracle_rc = base_rc;
  oracle_rc.cardinality_oracle = [](const std::vector<std::string>&) {
    return std::optional<double>(50000.0);
  };
  std::optional<GroupCardinality> oracle_gc;
  const auto with_oracle = run_scan(oracle_rc, {}, {}, &oracle_gc);
  ASSERT_TRUE(with_oracle.has_value());
  ASSERT_TRUE(with_oracle->plan->ExplainInfo().estimated_rows.has_value());
  EXPECT_DOUBLE_EQ(*with_oracle->plan->ExplainInfo().estimated_rows, 50000.0);
  ASSERT_TRUE(with_oracle->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*with_oracle->plan->RawEstimatedRows(), raw_unfiltered);
  ASSERT_TRUE(oracle_gc.has_value() && oracle_gc->raw_rows.has_value());
  EXPECT_DOUBLE_EQ(*oracle_gc->raw_rows, raw_unfiltered);

  const std::vector<feedback::RelationInstance> single_inst{
      {.alias = "it",
       .physical_table = "Items",
       .layout_generation = tbl->LayoutGeneration()}};
  feedback::CeFeedbackCache cache;
  const auto scan_key = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), single_inst, {});
  ASSERT_TRUE(scan_key.has_value());
  cache.Record(*scan_key, 10.0, 40000.0);

  RuleContext fb_rc = base_rc;
  fb_rc.ce_feedback = &cache;
  const auto with_exact_fb = run_scan(fb_rc);
  ASSERT_TRUE(with_exact_fb.has_value());
  EXPECT_DOUBLE_EQ(*with_exact_fb->plan->ExplainInfo().estimated_rows, 40000.0);
  ASSERT_TRUE(with_exact_fb->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*with_exact_fb->plan->RawEstimatedRows(), raw_unfiltered);
  // Inner scan under RelationRenamePlan also preserves raw estimate.
  if (with_exact_fb->plan->NodeKind() == PlanKind::kRelationRename) {
    const auto& rn =
        static_cast<const RelationRenamePlan&>(*with_exact_fb->plan);
    ASSERT_TRUE(rn.GetSource()->RawEstimatedRows().has_value());
    EXPECT_DOUBLE_EQ(*rn.GetSource()->RawEstimatedRows(), raw_unfiltered);
  }

  // Sort enforcer over feedback-overridden scan preserves raw estimate.
  PhysicalProperties ord_props;
  ord_props.ordering = {ColumnName("it", "v")};
  ord_props.sort_ascending = {true};
  ord_props.ordering_required = true;
  const auto with_sort_enforcer = run_scan(fb_rc, {}, ord_props);
  ASSERT_TRUE(with_sort_enforcer.has_value());
  EXPECT_EQ(with_sort_enforcer->plan->NodeKind(), PlanKind::kSort);
  EXPECT_DOUBLE_EQ(*with_sort_enforcer->plan->ExplainInfo().estimated_rows,
                   40000.0);
  ASSERT_TRUE(with_sort_enforcer->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*with_sort_enforcer->plan->RawEstimatedRows(),
                   raw_unfiltered);

  // Leaf kScan template multiplier: different literal hits template multiplier
  // while preserving pre-multiplier raw_estimated_rows.
  const Expression filt_rec = EqExp("it.k", Value(int64_t{3}));
  const Expression filt_query = EqExp("it.k", Value(int64_t{7}));
  const auto plain_filt = run_scan(base_rc, filt_query);
  ASSERT_TRUE(plain_filt.has_value());
  const double raw_filtered = plain_filt->estimated_rows;

  const std::vector<Expression> filt_rec_vec{filt_rec};
  const auto tmpl_scan_key = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), single_inst, filt_rec_vec);
  ASSERT_TRUE(tmpl_scan_key.has_value());
  feedback::CeFeedbackCache tmpl_cache;
  tmpl_cache.RecordTemplate(*tmpl_scan_key, 10.0, 100.0);
  RuleContext tmpl_rc = base_rc;
  tmpl_rc.ce_feedback = &tmpl_cache;
  const auto with_tmpl_scan = run_scan(tmpl_rc, filt_query);
  ASSERT_TRUE(with_tmpl_scan.has_value());
  EXPECT_GT(*with_tmpl_scan->plan->ExplainInfo().estimated_rows,
            raw_filtered * 1.5);
  ASSERT_TRUE(with_tmpl_scan->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*with_tmpl_scan->plan->RawEstimatedRows(), raw_filtered);

  // 2. Join wrapped by root Projection: both exact override and template
  //    multiplier preserve raw join estimate on both ProductPlan and root
  //    ProjectionPlan.
  const Expression join_eq = BinaryExpressionExp(
      ColumnValueExp("a.k"), BinaryOperation::kEquals, ColumnValueExp("b.k"));
  const std::vector<feedback::RelationInstance> join_inst{
      {.alias = "a",
       .physical_table = "Items",
       .layout_generation = tbl->LayoutGeneration()},
      {.alias = "b",
       .physical_table = "Items",
       .layout_generation = tbl->LayoutGeneration()}};

  RuleContext join_base_rc;
  join_base_rc.transaction = &ctx;
  join_base_rc.tables = {{"a", tbl}, {"b", tbl}};
  join_base_rc.statistics = {{"a", stats}, {"b", stats}};

  auto run_proj_join = [&](const RuleContext& rc,
                           std::vector<ConjunctInfo> conjs) {
    Memo jm;
    const GroupId jg = jm.Build({"a", "b"}, conjs);
    jm.SetTableSchemas({{"a", sc}, {"b", sc}});
    const GroupId pg = jm.EnsureDerivedGroup({"a", "b"}, "proj_root");
    (void)jm.AddExpression(
        pg, LogicalExpression{
                .operation = LogicalOperator::kProjection,
                .children = {jg},
                .target_list = {NamedExpression("ak", ColumnValueExp("a.k")),
                                NamedExpression("bk", ColumnValueExp("b.k"))}});
    const RuleSet empty_rules;
    SearchEngine jeng(std::move(jm), empty_rules);
    return jeng.Optimize(pg, PhysicalProperties{}, DefaultImplementationRules(),
                         rc);
  };

  const auto plain_join = run_proj_join(join_base_rc, {{join_eq, {"a", "b"}}});
  ASSERT_TRUE(plain_join.has_value());
  const double raw_join = plain_join->estimated_rows;

  const std::vector<Expression> join_eq_vec{join_eq};
  const auto join_exact_key = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kJoin), join_inst, join_eq_vec);
  ASSERT_TRUE(join_exact_key.has_value());
  feedback::CeFeedbackCache join_exact_cache;
  join_exact_cache.Record(*join_exact_key, 10.0, 7777.0);
  RuleContext join_exact_rc = join_base_rc;
  join_exact_rc.ce_feedback = &join_exact_cache;
  const auto with_join_exact =
      run_proj_join(join_exact_rc, {{join_eq, {"a", "b"}}});
  ASSERT_TRUE(with_join_exact.has_value());
  EXPECT_EQ(with_join_exact->plan->NodeKind(), PlanKind::kProjection);
  EXPECT_DOUBLE_EQ(*with_join_exact->plan->ExplainInfo().estimated_rows,
                   7777.0);
  ASSERT_TRUE(with_join_exact->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*with_join_exact->plan->RawEstimatedRows(), raw_join);
  ASSERT_EQ(with_join_exact->plan->PlanChildren().size(), 1U);
  const PlanBase* join_child = with_join_exact->plan->PlanChildren()[0];
  ASSERT_TRUE(join_child->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*join_child->RawEstimatedRows(), raw_join);

  const Expression j_pred_rec = BinaryExpressionExp(
      ColumnValueExp("a.v"), BinaryOperation::kEquals,
      BinaryExpressionExp(ColumnValueExp("b.v"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1}))));
  const Expression j_pred_qry = BinaryExpressionExp(
      ColumnValueExp("a.v"), BinaryOperation::kEquals,
      BinaryExpressionExp(ColumnValueExp("b.v"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{2}))));
  const auto plain_tjoin = run_proj_join(
      join_base_rc, {{join_eq, {"a", "b"}}, {j_pred_qry, {"a", "b"}}});
  ASSERT_TRUE(plain_tjoin.has_value());
  const double raw_tjoin = plain_tjoin->estimated_rows;

  const std::vector<Expression> join_tmpl_vec{join_eq, j_pred_rec};
  const auto join_tmpl_key = feedback::BuildTemplateFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kJoin), join_inst, join_tmpl_vec);
  ASSERT_TRUE(join_tmpl_key.has_value());
  feedback::CeFeedbackCache join_tmpl_cache;
  join_tmpl_cache.RecordTemplate(*join_tmpl_key, 10.0, 100.0);
  RuleContext join_tmpl_rc = join_base_rc;
  join_tmpl_rc.ce_feedback = &join_tmpl_cache;
  const auto with_join_tmpl = run_proj_join(
      join_tmpl_rc, {{join_eq, {"a", "b"}}, {j_pred_qry, {"a", "b"}}});
  ASSERT_TRUE(with_join_tmpl.has_value());
  EXPECT_GT(*with_join_tmpl->plan->ExplainInfo().estimated_rows,
            raw_tjoin * 1.5);
  ASSERT_TRUE(with_join_tmpl->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*with_join_tmpl->plan->RawEstimatedRows(), raw_tjoin);
  ASSERT_EQ(with_join_tmpl->plan->PlanChildren().size(), 1U);
  const PlanBase* tjoin_child = with_join_tmpl->plan->PlanChildren()[0];
  ASSERT_TRUE(tjoin_child->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*tjoin_child->RawEstimatedRows(), raw_tjoin);

  ASSERT_SUCCESS(ctx.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, LateMatOrderExtractionAndExhaustiveColumnIdentity) {
  auto db = Database::Create("lm_order_" + RandomString()).MoveValue();
  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64)});
  const Schema rsc("r", {Column("k", ValueType::kInt64),
                         Column("payload", ValueType::kInt64)});
  TransactionContext ctx = db->BeginContext();
  ASSERT_TRUE(db->CreateTable(ctx, rsc).HasValue());
  ASSERT_SUCCESS(db->CreateIndex(ctx, "r", IndexSchema("idx_r_k", {0}, {})));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rtbl, ctx.GetTable("r"));
  ASSERT_SUCCESS(ctx.PreCommit());

  Memo memo;
  memo.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  const GroupId jg = memo.Build({"l", "r"});
  const Group& grp = memo.Get(jg);
  const auto lk_cid = memo.ResolveColumnId(ColumnName("l", "k"));
  const auto la_cid = memo.ResolveColumnId(ColumnName("l", "a"));
  ASSERT_TRUE(lk_cid.has_value());
  ASSERT_TRUE(la_cid.has_value());

  const Plan l_scan = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan l_sorted = std::make_shared<BufferedSortPlan>(
      l_scan, std::vector<SortKey>{
                  SortKey{ColumnValueExp(ColumnName("l", "k")), true, true},
                  SortKey{ColumnValueExp(ColumnName("l", "a")), true, true}});
  const Plan lm_equi = std::make_shared<LateMaterializationJoinPlan>(
      l_sorted, std::vector<ColumnName>{ColumnName("l", "k")}, *rtbl,
      rtbl->GetIndex(0), std::vector<ColumnName>{ColumnName("r", "k")},
      TableStatistics(rsc), nullptr);

  std::vector<OrderAtom> atoms;
  EXPECT_TRUE(ExtractProvidedOrderAtoms(memo, grp, *lm_equi, &atoms));
  ASSERT_EQ(atoms.size(), 1U);
  EXPECT_EQ(atoms[0].column, *lk_cid);
  EXPECT_TRUE(atoms[0].ascending);
  EXPECT_TRUE(OrderCollationFastPathSafe(*lm_equi));

  const Plan l_shadow = std::make_shared<ProjectionPlan>(
      l_sorted, std::vector<NamedExpression>{
                    NamedExpression("k", ColumnValueExp(ColumnName("l", "k"))),
                    NamedExpression("a", ConstantValueExp(Value(int64_t{5})))});
  const Plan r_scan = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const Plan prod_shadow = std::make_shared<ProductPlan>(
      l_shadow, std::vector<ColumnName>{ColumnName("l", "k")}, r_scan,
      std::vector<ColumnName>{ColumnName("r", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner, 1);
  const Plan prod_clean = std::make_shared<ProductPlan>(
      l_sorted, std::vector<ColumnName>{ColumnName("l", "k")}, r_scan,
      std::vector<ColumnName>{ColumnName("r", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner, 1);
  const Plan lm_shadow = std::make_shared<LateMaterializationJoinPlan>(
      l_shadow, std::vector<ColumnName>{ColumnName("l", "k")}, *rtbl,
      rtbl->GetIndex(0), std::vector<ColumnName>{ColumnName("r", "k")},
      TableStatistics(rsc), nullptr);
  const Plan mj_shadow = std::make_shared<MergeJoinPlan>(
      l_shadow, std::vector<ColumnName>{ColumnName("l", "k")}, r_scan,
      std::vector<ColumnName>{ColumnName("r", "k")}, JoinKind::kInner);

  EXPECT_TRUE(SearchEngine::PlanPreservesColumnIdentity(
      memo, grp, *prod_clean, ColumnName("l", "a"), *la_cid));
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      memo, grp, *prod_shadow, ColumnName("l", "a"), *la_cid));
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      memo, grp, *lm_shadow, ColumnName("l", "a"), *la_cid));
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      memo, grp, *mj_shadow, ColumnName("l", "a"), *la_cid));
  EXPECT_TRUE(SearchEngine::PlanPreservesColumnIdentity(
      memo, grp, *lm_shadow, ColumnName("l", "k"), *lk_cid));

  Memo rename_memo;
  rename_memo.SetTableSchemas({{"p", rsc}});
  const GroupId pg = rename_memo.Build({"p"});
  const Group& pgrp = rename_memo.Get(pg);
  const auto pk_cid = rename_memo.ResolveColumnId(ColumnName("p", "k"));
  ASSERT_TRUE(pk_cid.has_value());
  const Schema rsc_qual(
      "r", {Column(ColumnName("r", "k"), ValueType::kInt64),
            Column(ColumnName("r", "payload"), ValueType::kInt64)});
  const Plan r_scan_qual =
      std::make_shared<ValuesPlan>(rsc_qual, std::vector<Row>{});
  const Plan r_proj_qual = std::make_shared<ProjectionPlan>(
      r_scan_qual, std::vector<ColumnName>{ColumnName("r", "k")});
  const Plan r_renamed =
      std::make_shared<RelationRenamePlan>(r_proj_qual, "p", "r");
  const Plan r_proj_shadow = std::make_shared<ProjectionPlan>(
      r_scan,
      std::vector<NamedExpression>{
          NamedExpression("k", ConstantValueExp(Value(int64_t{7}))),
          NamedExpression("k_real", ColumnValueExp(ColumnName("r", "k")))});
  const Plan r_renamed_shadow =
      std::make_shared<RelationRenamePlan>(r_proj_shadow, "p", "r");
  const Plan r_proj_dup = std::make_shared<ProjectionPlan>(
      r_scan, std::vector<NamedExpression>{
                  NamedExpression("k", ColumnValueExp(ColumnName("r", "k"))),
                  NamedExpression("k", ConstantValueExp(Value(int64_t{7})))});
  const Plan r_renamed_dup =
      std::make_shared<RelationRenamePlan>(r_proj_dup, "p", "r");
  EXPECT_TRUE(SearchEngine::PlanPreservesColumnIdentity(
      rename_memo, pgrp, *r_renamed, ColumnName("p", "k"), *pk_cid));
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      rename_memo, pgrp, *r_renamed_shadow, ColumnName("p", "k"), *pk_cid));
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      rename_memo, pgrp, *r_renamed_dup, ColumnName("p", "k"), *pk_cid));

  db->DeleteAll();
}

TEST(CascadesTest, MergeEmptyUnreferencedDerivedGroupSkipsInvalidation) {
  const Schema sc("t", {Column("a", ValueType::kInt64)});
  Memo memo;
  const GroupId leaf = memo.Build({"t"});
  memo.SetTableSchemas({{"t", sc}});
  const Expression pred = EqExp("t.a", Value(int64_t{7}));
  const GroupId keep = memo.EnsureDerivedGroup({"t"}, "sel_keep");
  ASSERT_TRUE(memo.AddExpression(
      keep, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {leaf},
                              .predicate = pred}));
  const GroupId parent = memo.EnsureDerivedGroup({"t"}, "proj_parent");
  ASSERT_TRUE(memo.AddExpression(
      parent, LogicalExpression{.operation = LogicalOperator::kProjection,
                                .children = {keep},
                                .target_list = {NamedExpression(
                                    "a", ColumnValueExp("t.a"))}}));
  (void)memo.DrainInvalidatedGroups();
  (void)memo.DrainTouchedGroups();
  const size_t rev_before = memo.Revision();

  const GroupId drop = memo.EnsureDerivedGroup({"t"}, "sel_dup_fresh");
  ASSERT_TRUE(memo.AddExpression(
      drop, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {leaf},
                              .predicate = pred}));

  EXPECT_EQ(memo.FindGroup(drop), memo.FindGroup(keep));
  EXPECT_TRUE(memo.DrainInvalidatedGroups().empty());
  EXPECT_TRUE(memo.DrainTouchedGroups().empty());
  EXPECT_EQ(memo.Revision(), rev_before);

  // A non-empty derived group merge (even with duplicate expression) or a
  // referenced empty derived group still emits invalidation.
  const GroupId ref_drop = memo.EnsureDerivedGroup({"t"}, "sel_ref_drop");
  const GroupId holder = memo.EnsureDerivedGroup({"t"}, "holder");
  ASSERT_TRUE(memo.AddExpression(
      holder, LogicalExpression{.operation = LogicalOperator::kLimit,
                                .children = {ref_drop},
                                .limit_count = 5}));
  (void)memo.DrainInvalidatedGroups();
  (void)memo.MergeGroups(keep, ref_drop);
  EXPECT_FALSE(memo.DrainInvalidatedGroups().empty());
}

TEST(CascadesTest, TouchedGroupInvalidatesAncestorsEvenWithoutOwnBest) {
  const Schema sc("t", {Column("a", ValueType::kInt64)});

  Memo memo;
  (void)memo.Build({"s", "a", "b", "c"});
  const GroupId g_a = memo.EnsureGroup({"a"});
  const GroupId g_b = memo.EnsureGroup({"b"});
  const GroupId g_c = memo.EnsureGroup({"c"});
  const GroupId g_shared = memo.EnsureDerivedGroup({"s"}, "shared_unopt");
  ASSERT_TRUE(memo.AddExpression(
      g_shared, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                                  .table = "s",
                                  .output_schema = sc,
                                  .cte_id = 1}));
  const GroupId parent_p = memo.EnsureDerivedGroup({"s", "b"}, "parent_sb");
  ASSERT_TRUE(memo.AddExpression(
      parent_p, LogicalExpression{.operation = LogicalOperator::kValues,
                                  .output_schema = sc}));
  ASSERT_TRUE(memo.AddExpression(
      parent_p, LogicalExpression{.operation = LogicalOperator::kJoin,
                                  .children = {g_b, g_shared}}));
  const GroupId g_ac = memo.EnsureDerivedGroup({"a", "c"}, "ac_fast");
  ASSERT_TRUE(memo.AddExpression(
      g_ac, LogicalExpression{.operation = LogicalOperator::kValues,
                              .output_schema = sc}));
  const GroupId g_sbc = memo.EnsureDerivedGroup({"s", "b", "c"}, "sbc_mid");
  ASSERT_TRUE(memo.AddExpression(
      g_sbc, LogicalExpression{.operation = LogicalOperator::kJoin,
                               .children = {parent_p, g_c}}));
  const GroupId root =
      memo.EnsureDerivedGroup({"s", "a", "b", "c"}, "root_sabc");
  // Expr 0 runs first (left_rels = 2), caches best_[parent_p] = 50, while
  // g_b (cost 60) prunes Join(g_b, g_shared) before g_shared is optimized
  // (g_shared is pre-explored via kCteConsumer trigger, so erase_group_best
  // returns false when g_a's rule later appends to g_shared).
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {g_ac, parent_p}}));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {g_a, g_sbc}}));

  RuleSet rules;
  rules.Add(
      Rule("touch_unopt_shared", Pattern::Op(LogicalOperator::kScan, {}),
           [&](const Bindings&, Memo& m, GroupId g, const LogicalExpression&) {
             if (g == g_a) {
               (void)m.AddExpression(
                   g_shared,
                   LogicalExpression{.operation = LogicalOperator::kDummyScan,
                                     .output_schema = sc});
             }
           }));

  size_t parent_values_evals = 0;
  ImplementationRuleSet impl;
  impl.Add(ImplementationRule(
      "impl_scan", Pattern::Op(LogicalOperator::kScan, {}),
      [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        const double cost = (g == g_b) ? 60.0 : 2.0;
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = cost,
            .estimated_rows = 10.0,
            .cost_breakdown = {.seq_io = cost},
        }};
      },
      LogicalOperator::kScan));
  impl.Add(ImplementationRule(
      "impl_values", Pattern::Op(LogicalOperator::kValues, {}),
      [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        if (g == parent_p) {
          ++parent_values_evals;
        }
        const double cost = (g == parent_p) ? 50.0 : 5.0;
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = cost,
            .estimated_rows = 10.0,
            .cost_breakdown = {.cpu = cost},
        }};
      },
      LogicalOperator::kValues));
  impl.Add(ImplementationRule(
      "impl_dummy", Pattern::Op(LogicalOperator::kDummyScan, {}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = 1.0,
            .estimated_rows = 1.0,
            .cost_breakdown = {.cpu = 1.0},
        }};
      },
      LogicalOperator::kDummyScan));
  impl.Add(ImplementationRule(
      "impl_cte", Pattern::Op(LogicalOperator::kCteConsumer, {}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = 10.0,
            .estimated_rows = 10.0,
            .cost_breakdown = {.cpu = 10.0},
        }};
      },
      LogicalOperator::kCteConsumer));
  impl.Add(ImplementationRule(
      "impl_join",
      Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>& ch, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = ch[0].plan,
            .local_cost = 1.0,
            .estimated_rows = 10.0,
            .cost_breakdown = {.cpu = 1.0},
        }};
      },
      LogicalOperator::kJoin));

  SearchEngine search(std::move(memo), rules);
  const auto best =
      search.Optimize(root, PhysicalProperties{}, impl, RuleContext::Empty());

  ASSERT_TRUE(best.has_value());
  EXPECT_GE(parent_values_evals, 2U);
}

TEST(CascadesTest, EnforcerUsesReducedKeysSetsPlannerProofAndWalksWrappers) {
  const Schema sc(
      "t",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("d", ValueType::kInt64)});
  const RuleSet empty_rules;

  // 1. Hard-order enforcer drops redundant constant prefix `a = 1`.
  {
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId g = memo.Build({"t"});
    ASSERT_TRUE(memo.MergeScanFilter(g, EqExp("t.a", Value(int64_t{1}))));
    const Plan unord = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    SearchEngine engine(std::move(memo), empty_rules);
    PhysicalProperties req;
    req.ordering = {ColumnName("t", "a"), ColumnName("t", "b")};
    req.sort_ascending = {true, true};
    req.ordering_required = true;

    const auto best = engine.Optimize(
        g, req,
        [&](GroupId, const Memo&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) {
          return std::vector<PlanAlternative>{PlanAlternative{
              .plan = unord, .local_cost = 1.0, .estimated_rows = 100.0}};
        },
        RuleContext::Empty());

    ASSERT_TRUE(best.has_value());
    ASSERT_EQ(best->plan->NodeKind(), PlanKind::kSort);
    const auto& sp = static_cast<const SortPlan&>(*best->plan);
    ASSERT_EQ(sp.Keys().size(), 1U);
    EXPECT_EQ(sp.Keys()[0].expression->AsColumnValue().GetColumnName().name,
              "b");
  }

  // 2. IncrementalSort enforcer sets `prefix_order_proven_by_planner` when
  //    prefix is proven via OrderDfsa EC (`d = a`), and leaves it false for
  //    directly ordered `a`.
  for (const bool via_ec : {true, false}) {
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId g = memo.Build({"t"});
    ASSERT_TRUE(memo.MergeScanFilter(
        g, BinaryExpressionExp(ColumnValueExp(ColumnName("t", "d")),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName("t", "a")))));
    const Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    const Plan sorted_prefix = std::make_shared<BufferedSortPlan>(
        leaf, std::vector<SortKey>{
                  SortKey{ColumnValueExp(ColumnName("t", via_ec ? "d" : "a")),
                          true, true, Collation::kBinary}});
    SearchEngine engine(std::move(memo), empty_rules);
    PhysicalProperties req;
    req.ordering = {ColumnName("t", "a"), ColumnName("t", "b")};
    req.sort_ascending = {true, true};
    req.sort_nulls_first = {true, true};
    req.ordering_required = true;

    const auto best = engine.Optimize(
        g, req,
        [&](GroupId, const Memo&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) {
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = sorted_prefix,
                              .local_cost = 1.0,
                              .estimated_rows = 100.0}};
        },
        RuleContext::Empty());

    ASSERT_TRUE(best.has_value());
    ASSERT_EQ(best->plan->NodeKind(), PlanKind::kIncrementalSort) << via_ec;
    const auto& inc = static_cast<const IncrementalSortPlan&>(*best->plan);
    EXPECT_EQ(inc.PrefixOrderProvenByPlanner(), via_ec);
  }

  // 3. `share_hard` walks through Selection and Limit wrappers above a
  //    renaming Projection (`b AS a`) so `ORDER BY a` still sorts.
  for (const bool use_limit : {false, true}) {
    Memo memo;
    memo.SetTableSchemas({{"t", sc}});
    const GroupId g_scan = memo.Build({"t"});
    ASSERT_TRUE(memo.MergeScanFilter(g_scan, EqExp("t.a", Value(int64_t{1}))));
    const GroupId g_proj = memo.EnsureDerivedGroup({"t"}, "proj_rename");
    ASSERT_TRUE(memo.AddExpression(
        g_proj,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {g_scan},
            .target_list = {
                NamedExpression("id", ColumnValueExp(ColumnName("t", "id"))),
                NamedExpression("a", ColumnValueExp(ColumnName("t", "b")))}}));
    const GroupId g_wrap = memo.EnsureDerivedGroup({"t"}, "wrap_top");
    if (use_limit) {
      const GroupId g_sel = memo.EnsureDerivedGroup({"t"}, "wrap_sel");
      ASSERT_TRUE(memo.AddExpression(
          g_sel,
          LogicalExpression{.operation = LogicalOperator::kSelection,
                            .children = {g_proj},
                            .predicate = EqExp("t.a", Value(int64_t{1}))}));
      ASSERT_TRUE(memo.AddExpression(
          g_wrap, LogicalExpression{.operation = LogicalOperator::kLimit,
                                    .children = {g_sel},
                                    .limit_count = 10}));
    } else {
      ASSERT_TRUE(memo.AddExpression(
          g_wrap,
          LogicalExpression{.operation = LogicalOperator::kSelection,
                            .children = {g_proj},
                            .predicate = EqExp("t.a", Value(int64_t{1}))}));
    }
    const Plan leaf = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
    SearchEngine engine(std::move(memo), empty_rules);
    PhysicalProperties req;
    req.ordering = {ColumnName("", "a")};
    req.sort_ascending = {true};
    req.ordering_required = true;

    const auto impl_fn =
        [&](GroupId, const Memo&, const LogicalExpression& le,
            const std::vector<BestPlan>& kids, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
      if (le.operation == LogicalOperator::kScan) {
        return {PlanAlternative{
            .plan = leaf, .local_cost = 1.0, .estimated_rows = 10.0}};
      }
      if (le.operation == LogicalOperator::kProjection) {
        return {PlanAlternative{.plan = std::make_shared<ProjectionPlan>(
                                    kids[0].plan, le.target_list),
                                .local_cost = 1.0,
                                .estimated_rows = 10.0}};
      }
      if (le.operation == LogicalOperator::kSelection) {
        return {PlanAlternative{.plan = std::make_shared<SelectionPlan>(
                                    kids[0].plan, *le.predicate),
                                .local_cost = 1.0,
                                .estimated_rows = 10.0}};
      }
      return {PlanAlternative{
          .plan = std::make_shared<LimitPlan>(kids[0].plan, 10, 0),
          .local_cost = 1.0,
          .estimated_rows = 10.0}};
    };
    const auto unord = engine.Optimize(g_wrap, PhysicalProperties{}, impl_fn,
                                       RuleContext::Empty());
    ASSERT_TRUE(unord.has_value()) << use_limit;
    auto plan_has_sort = [](auto& self, const PlanBase* p) -> bool {
      if (p == nullptr) {
        return false;
      }
      if (p->NodeKind() == PlanKind::kSort ||
          p->NodeKind() == PlanKind::kIncrementalSort) {
        return true;
      }
      return std::ranges::any_of(p->PlanChildren(), [&](const PlanBase* ch) {
        return self(self, ch);
      });
    };
    EXPECT_FALSE(plan_has_sort(plan_has_sort, unord->plan.get())) << use_limit;

    const auto best =
        engine.Optimize(g_wrap, req, impl_fn, RuleContext::Empty());

    ASSERT_TRUE(best.has_value()) << use_limit;
    EXPECT_TRUE(plan_has_sort(plan_has_sort, best->plan.get()))
        << use_limit << " plan=" << best->plan->ToString();
    EXPECT_TRUE(
        best->plan->IsOrderedBy({ColumnValueExp(ColumnName("", "a"))}, {true}))
        << use_limit;
  }
}

TEST(CascadesTest, VectorSearchMarksDistanceNotNullInLogicalProperties) {
  const Schema base_sc("vec_t", {Column("id", ValueType::kInt64),
                                 Column("emb", ValueType::kVarChar)});
  const Schema vs_sc = VectorSearchPlan::BuildOutputSchema(base_sc, "vs");
  Memo memo;
  memo.SetTableSchemas({{"vs", vs_sc}});
  (void)memo.Build({"vs"});
  const GroupId vg = memo.EnsureDerivedGroup({"vs"}, "vs_leaf");
  auto spec = std::make_shared<VectorSearchLogicalSpec>(
      VectorSearchLogicalSpec{.table = "vs",
                              .index_name = "idx_vs",
                              .vector_column = "emb",
                              .vector_col_idx = 1,
                              .query_vector = Value(),
                              .top_k = 5,
                              .ef_search = 0,
                              .pushed_where = nullptr});
  ASSERT_TRUE(memo.AddExpression(
      vg, LogicalExpression{.operation = LogicalOperator::kVectorSearch,
                            .table = "vs",
                            .vector_search = std::move(spec),
                            .output_schema = vs_sc}));
  const GroupId pg = memo.EnsureDerivedGroup({"vs"}, "vs_proj");
  ASSERT_TRUE(memo.AddExpression(
      pg, LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {vg},
              .target_list = {NamedExpression(
                  "distance", ColumnValueExp(ColumnName("vs", "distance")))}}));

  memo.EnsureLogicalProperties(vg);
  memo.EnsureLogicalProperties(pg);
  const auto dist_cid = memo.ResolveColumnId(ColumnName("vs", "distance"));
  ASSERT_TRUE(dist_cid.has_value());

  const auto& lp = memo.Get(vg).logical_properties;
  EXPECT_TRUE(lp.IsNotNull("vs.distance"));
  EXPECT_TRUE(lp.not_null_column_ids.Test(dist_cid->value));
  const auto& plp = memo.Get(pg).logical_properties;
  EXPECT_TRUE(plp.IsNotNull("distance"));
  EXPECT_TRUE(plp.not_null_column_ids.Test(dist_cid->value));
}

TEST(CascadesTest, SolveJoinOrderIndexJoinCoversNonInnerFanoutAndLeafIo) {
  auto db = Database::Create("dp_idx_ni_" + RandomString()).MoveValue();
  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("u", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("u", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  TransactionContext ctx = db->BeginContext();
  ASSERT_TRUE(db->CreateTable(ctx, lsc).HasValue());
  ASSERT_TRUE(db->CreateTable(ctx, rsc).HasValue());
  ASSERT_SUCCESS(db->CreateIndex(ctx, "r", IndexSchema("idx_r_k", {0}, {})));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, ctx.GetTable("l"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, ctx.GetTable("r"));
  ASSERT_SUCCESS(ctx.PreCommit());

  const auto make_stats = [](const Schema& sc, size_t rows,
                             uint64_t leaf_pages) {
    auto st = std::make_shared<TableStatistics>(sc);
    std::vector<ColumnStats> cs;
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cs.push_back(ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, rows,
                                             {}, {}, {}, {}, 0.0));
    }
    st->Assign(rows, std::move(cs), 0, true);
    if (leaf_pages > 0) {
      IndexStats is;
      is.index_name = "idx_r_k";
      is.leaf_page_count = leaf_pages;
      is.entry_count = rows;
      st->SetIndexStats({is});
    }
    return st;
  };

  auto run_non_inner = [&](JoinKind kind, const Expression& pred,
                           const std::vector<ConjunctInfo>& extra_inner,
                           double out_rows, uint64_t leaf_pages,
                           bool attach_ctx) {
    Memo m;
    m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
    m.SetRelationRows({{"l", 10.0}, {"r", 1000000.0}});
    EXPECT_TRUE(m.TryBuild({"l", "r"}, extra_inner).HasValue());
    m.SetJoinCardinalityCallback(
        [out_rows](const join_order::JoinCardinalityInput&) {
          return out_rows;
        });
    std::vector<join_order::CdcEdge> edges{join_order::CdcEdge{
        .pred_id = 0,
        .kind = kind,
        .ses =
            plan_ir::RelBitSet::Single(0).Union(plan_ir::RelBitSet::Single(1)),
        .tes =
            plan_ir::RelBitSet::Single(0).Union(plan_ir::RelBitSet::Single(1)),
        .left = plan_ir::RelBitSet::Single(0),
        .right = plan_ir::RelBitSet::Single(1),
        .selectivity = 1e-6,
    }};
    std::vector<Expression> preds{pred};
    RuleContext rc;
    rc.tables = {{"l", tl}, {"r", tr}};
    rc.statistics = {{"l", make_stats(lsc, 10, 0)},
                     {"r", make_stats(rsc, 1000000, leaf_pages)}};
    if (attach_ctx) {
      m.SetActiveRuleContext(&rc);
    }
    const auto res = m.SolveJoinOrder({"l", "r"}, 1000, &edges, nullptr, {},
                                      nullptr, nullptr, &preds);
    m.SetActiveRuleContext(nullptr);
    EXPECT_NE(res.root, nullptr);
    return res.root ? res.root->cost : -1.0;
  };

  const Expression eq_idx = BinaryExpressionExp(
      ColumnValueExp("l.k"), BinaryOperation::kEquals, ColumnValueExp("r.k"));
  const Expression eq_unidx = BinaryExpressionExp(
      ColumnValueExp("l.u"), BinaryOperation::kEquals, ColumnValueExp("r.u"));

  for (const JoinKind kind :
       {JoinKind::kLeftOuter, JoinKind::kSemi, JoinKind::kAnti}) {
    const double hj = run_non_inner(kind, eq_idx, {}, 10.0, 0, false);
    const double ij = run_non_inner(kind, eq_idx, {}, 10.0, 0, true);
    EXPECT_LT(ij * 100.0, hj) << static_cast<int>(kind);
  }
  // Unindexed LEFT JOIN must NOT misfire on an unrelated inner conjunct.
  const double unidx_hj = run_non_inner(JoinKind::kLeftOuter, eq_unidx,
                                        {{eq_idx, {"l", "r"}}}, 10.0, 0, false);
  const double unidx_with_ctx = run_non_inner(
      JoinKind::kLeftOuter, eq_unidx, {{eq_idx, {"l", "r"}}}, 10.0, 0, true);
  EXPECT_DOUBLE_EQ(unidx_with_ctx, unidx_hj);

  // 1:N fanout and leaf-page I/O both raise IndexJoin cost.
  const double fan1 =
      run_non_inner(JoinKind::kLeftOuter, eq_idx, {}, 10.0, 0, true);
  const double fan100 =
      run_non_inner(JoinKind::kLeftOuter, eq_idx, {}, 1000.0, 0, true);
  const double fan100_leaf =
      run_non_inner(JoinKind::kLeftOuter, eq_idx, {}, 1000.0, 50000, true);
  EXPECT_GT(fan100, fan1 * 5.0);
  EXPECT_GT(fan100_leaf, fan100);

  db->DeleteAll();
}

TEST(CascadesTest, LimitHintBuildLeftCteConsumerAndEmptyStartupPruneGuards) {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  auto db = Database::Create("bb_guards_" + RandomString()).MoveValue();
  const Schema sc("t", {Column("k", ValueType::kInt64)});
  TransactionContext ctx = db->BeginContext();
  ASSERT_TRUE(db->CreateTable(ctx, sc).HasValue());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("t"));
  ASSERT_SUCCESS(ctx.PreCommit());

  const auto make_st = [&](size_t rows) {
    auto st = std::make_shared<TableStatistics>(sc);
    st->Assign(rows,
               {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, rows, {},
                                          {}, {}, {}, 0.0)},
               0, true);
    return st;
  };
  const RuleSet empty_rules;

  // 1. Potential BuildLeft child (`small JOIN big LIMIT 5`) receives kMax
  //    limit_hint, while probe child (`big JOIN small LIMIT 5`) receives a
  //    finite limit_hint.
  auto run_join_limit = [&](size_t left_rows, size_t right_rows) {
    Memo memo;
    (void)memo.Build({"l", "r"});
    memo.SetTableSchemas({{"l", sc}, {"r", sc}});
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp("l.k"), BinaryOperation::kEquals, ColumnValueExp("r.k"));
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr = memo.EnsureGroup({"r"});
    const GroupId jg = memo.EnsureDerivedGroup({"l", "r"}, "j_lim");
    EXPECT_TRUE(memo.AddExpression(
        jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {gl, gr},
                              .predicate = eq}));
    const GroupId lim_g = memo.EnsureDerivedGroup({"l", "r"}, "lim_top");
    EXPECT_TRUE(memo.AddExpression(
        lim_g, LogicalExpression{.operation = LogicalOperator::kLimit,
                                 .children = {jg},
                                 .limit_count = 5}));
    RuleContext rc;
    rc.tables = {{"l", tbl}, {"r", tbl}};
    rc.statistics = {{"l", make_st(left_rows)}, {"r", make_st(right_rows)}};
    std::vector<size_t> left_limits;
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties& p,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (g == gl) {
            left_limits.push_back(p.limit_hint);
          }
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 10.0,
              .estimated_rows =
                  static_cast<double>(g == gl ? left_rows : right_rows),
              .cost_breakdown = {.seq_io = 10.0}}};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "join",
        Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& kids, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{.plan = kids[0].plan,
                                  .local_cost = 1.0,
                                  .estimated_rows = 5.0,
                                  .cost_breakdown = {.cpu = 1.0}}};
        },
        LogicalOperator::kJoin));
    impl.Add(ImplementationRule(
        "lim", Pattern::Op(LogicalOperator::kLimit, {Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& kids, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{.plan = kids[0].plan,
                                  .local_cost = 0.1,
                                  .estimated_rows = 5.0,
                                  .cost_breakdown = {.cpu = 0.1}}};
        },
        LogicalOperator::kLimit));
    rc.implementation_rules = &impl;
    SearchEngine engine(std::move(memo), empty_rules);
    EXPECT_TRUE(
        engine.Optimize(lim_g, PhysicalProperties{}, impl, rc).has_value());
    return left_limits;
  };
  const auto small_left = run_join_limit(10, 100000);
  ASSERT_FALSE(small_left.empty());
  EXPECT_TRUE(
      std::ranges::all_of(small_left, [&](size_t v) { return v == kMax; }));
  const auto big_left = run_join_limit(100000, 10);
  ASSERT_FALSE(big_left.empty());
  EXPECT_TRUE(std::ranges::any_of(
      big_left, [&](size_t v) { return v != kMax && v > 0; }));

  // 2. Startup pruning must NOT prune a join over an empty right child group
  //    whose join alternative collapses to a 0-cost EmptyPlan.
  {
    Memo memo;
    (void)memo.Build({"l", "r"});
    memo.SetTableSchemas({{"l", sc}, {"r", sc}});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr_scan = memo.EnsureGroup({"r"});
    const GroupId gr = memo.EnsureDerivedGroup({"r"}, "empty_r");
    ASSERT_TRUE(memo.AddExpression(
        gr, LogicalExpression{.operation = LogicalOperator::kEmpty,
                              .children = {gr_scan},
                              .output_schema = sc}));
    const GroupId jg = memo.EnsureDerivedGroup({"l", "r"}, "j_empty");
    // Alternative 0: cheap dummy scan (cost 5) sets tight upper bound 5.
    ASSERT_TRUE(memo.AddExpression(
        jg, LogicalExpression{.operation = LogicalOperator::kDummyScan,
                              .output_schema = sc}));
    // Alternative 1: Join(expensive l [startup 100], empty r) -> EmptyPlan (0).
    ASSERT_TRUE(memo.AddExpression(
        jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {gl, gr}}));
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "dummy", Pattern::Op(LogicalOperator::kDummyScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 5.0,
              .estimated_rows = 10.0,
              .startup_cost = 5.0,
              .has_startup_cost = true,
              .cost_breakdown = {.cpu = 5.0}}};
        },
        LogicalOperator::kDummyScan));
    impl.Add(ImplementationRule(
        "scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 100.0,
              .estimated_rows = 1000.0,
              .startup_cost = 100.0,
              .has_startup_cost = true,
              .cost_breakdown = {.seq_io = 100.0}}};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "empty", Pattern::Op(LogicalOperator::kEmpty, {Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{.plan = std::make_shared<EmptyPlan>(sc),
                                  .local_cost = 0.0,
                                  .estimated_rows = 0.0,
                                  .child_cost_override = 0.0,
                                  .startup_cost = 0.0,
                                  .has_startup_cost = true}};
        },
        LogicalOperator::kEmpty));
    impl.Add(ImplementationRule(
        "join",
        Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& kids, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (kids[1].plan->NodeKind() == PlanKind::kEmpty) {
            return {PlanAlternative{.plan = std::make_shared<EmptyPlan>(sc),
                                    .local_cost = 0.0,
                                    .estimated_rows = 0.0,
                                    .child_cost_override = 0.0,
                                    .startup_cost = 0.0,
                                    .has_startup_cost = true}};
          }
          return {PlanAlternative{.plan = kids[0].plan,
                                  .local_cost = 10.0,
                                  .estimated_rows = 100.0,
                                  .cost_breakdown = {.cpu = 10.0}}};
        },
        LogicalOperator::kJoin));
    RuleContext rc;
    rc.implementation_rules = &impl;
    PhysicalProperties req;
    req.limit_hint = 5;
    SearchEngine engine(std::move(memo), empty_rules);
    const auto best = engine.Optimize(jg, req, impl, rc);
    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan->NodeKind(), PlanKind::kEmpty);
    EXPECT_DOUBLE_EQ(best->cost, 0.0);
  }

  // 3. kCteConsumer must not be treated as a leaf group that reuses an
  //    unbounded startup LB when a cheaper low-startup plan appears under
  //    LIMIT.
  {
    Memo memo;
    memo.SetTableSchemas({{"c", sc}});
    (void)memo.Build({"c"});
    const GroupId cg = memo.EnsureDerivedGroup({"c"}, "cte_cons");
    ASSERT_TRUE(memo.AddExpression(
        cg, LogicalExpression{.operation = LogicalOperator::kCteConsumer,
                              .table = "c",
                              .output_schema = sc,
                              .cte_id = 1}));
    const GroupId root = memo.EnsureDerivedGroup({"c"}, "cte_root");
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kDummyScan,
                                .output_schema = sc}));
    ASSERT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {cg},
                                .predicate = EqExp("c.k", Value(int64_t{1}))}));
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "dummy", Pattern::Op(LogicalOperator::kDummyScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 10.0,
              .estimated_rows = 10.0,
              .startup_cost = 10.0,
              .has_startup_cost = true,
              .cost_breakdown = {.cpu = 10.0}}};
        },
        LogicalOperator::kDummyScan));
    impl.Add(ImplementationRule(
        "cte", Pattern::Op(LogicalOperator::kCteConsumer, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties& p,
            const RuleContext&) -> std::vector<PlanAlternative> {
          const double total_cost = (p.limit_hint == kMax) ? 50.0 : 5.0;
          const double st_cost = (p.limit_hint == kMax) ? 50.0 : 1.0;
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = total_cost,
              .estimated_rows = 1000.0,
              .startup_cost = st_cost,
              .has_startup_cost = true,
              .cost_breakdown = {.cpu = total_cost}}};
        },
        LogicalOperator::kCteConsumer));
    impl.Add(ImplementationRule(
        "sel", Pattern::Op(LogicalOperator::kSelection, {Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& kids, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{.plan = kids[0].plan,
                                  .local_cost = 0.0,
                                  .estimated_rows = 1000.0}};
        },
        LogicalOperator::kSelection));
    RuleContext rc;
    rc.implementation_rules = &impl;
    SearchEngine engine(std::move(memo), empty_rules);
    // Prime unbounded group_min_startup_lb_[cg] = 50.0.
    ASSERT_TRUE(
        engine.Optimize(cg, PhysicalProperties{}, impl, rc).has_value());
    PhysicalProperties req;
    req.limit_hint = 5;
    const auto best = engine.Optimize(root, req, impl, rc);
    ASSERT_TRUE(best.has_value());
    EXPECT_LT(best->startup_cost, 10.0);
  }

  db->DeleteAll();
}

TEST(CascadesTest, LogicalExpressionRankingLimitSlotAffectsHashAndEquality) {
  Memo memo;
  const GroupId scan_g = memo.Build({"t"});
  const GroupId wg = memo.EnsureDerivedGroup({"t"}, "win_rls");

  LogicalExpression base{.operation = LogicalOperator::kWindow,
                         .children = {scan_g},
                         .ranking_limit = 5};
  EXPECT_FALSE(base.ranking_limit_slot.has_value());
  LogicalExpression slot0 = base;
  slot0.ranking_limit_slot = 0;
  LogicalExpression slot1 = base;
  slot1.ranking_limit_slot = 1;
  LogicalExpression slot0_copy = slot0;

  EXPECT_TRUE(slot0.StructurallyEquals(slot0_copy));
  EXPECT_EQ(slot0.StructuralHash(), slot0_copy.StructuralHash());
  EXPECT_EQ(slot0.Fingerprint(), slot0_copy.Fingerprint());

  EXPECT_FALSE(base.StructurallyEquals(slot0));
  EXPECT_FALSE(slot0.StructurallyEquals(slot1));
  EXPECT_NE(base.Fingerprint(), slot0.Fingerprint());
  EXPECT_NE(slot0.Fingerprint(), slot1.Fingerprint());

  ASSERT_TRUE(memo.AddExpression(wg, base));
  ASSERT_TRUE(memo.AddExpression(wg, slot0));
  ASSERT_TRUE(memo.AddExpression(wg, slot1));
  EXPECT_FALSE(memo.AddExpression(wg, slot0_copy));
  EXPECT_EQ(memo.Get(wg).expressions.size(), 3U);
}

TEST(CascadesTest, InjectMatViewRegistersMvAliasSchemaAndUniqueKeysInMemo) {
  auto db = Database::Create("mv_reg_" + RandomString()).MoveValue();
  const Schema base_sc(
      "orders",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("v", ValueType::kInt64)});
  const Schema mv_sc(
      "mv_orders_k",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("k", ValueType::kInt64, Constraint(Constraint::kNotNull)),
       Column("v", ValueType::kInt64)});
  TransactionContext ctx = db->BeginContext();
  ASSERT_TRUE(db->CreateTable(ctx, base_sc).HasValue());
  ASSERT_TRUE(db->CreateTable(ctx, mv_sc).HasValue());
  ASSERT_SUCCESS(
      db->CreateIndex(ctx, "mv_orders_k",
                      IndexSchema("uniq_mv_k", {1}, {}, IndexMode::kUnique)));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, base_tbl,
                        ctx.GetTable("orders"));
  ASSERT_SUCCESS(ctx.PreCommit());

  TransactionContext ro = db->BeginContext();
  Memo memo;
  memo.SetTableSchemas({{"o", base_sc}});
  const GroupId scan_g = memo.Build({"o"});
  const GroupId proj_g = memo.EnsureDerivedGroup({"o"}, "mv_proj_root");
  ASSERT_TRUE(memo.AddExpression(
      proj_g,
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {scan_g},
          .target_list = {
              NamedExpression("id", ColumnValueExp(ColumnName("o", "id"))),
              NamedExpression("k", ColumnValueExp(ColumnName("o", "k"))),
              NamedExpression("v", ColumnValueExp(ColumnName("o", "v")))},
          .output_schema = base_sc}));

  plan_ir::MatViewCandidate cand{
      .mv_name = "mv_orders_k",
      .mv_schema = mv_sc,
      .base_tables = {{"o", "orders"}},
      .group_by_cols = {ColumnName("o", "id"), ColumnName("o", "k"),
                        ColumnName("o", "v")},
      .group_by_output_cols = {"id", "k", "v"},
      .is_grouped = false,
  };
  RuleContext rctx;
  rctx.transaction = &ro;
  rctx.tables = {{"o", base_tbl}};
  rctx.statistics = {{"o", std::make_shared<TableStatistics>(base_sc)}};

  const size_t injected = InjectMatViewAlternatives(memo, proj_g, {cand}, rctx);
  ASSERT_GT(injected, 0U);

  const std::string mv_alias = "$mv$mv_orders_k";
  EXPECT_TRUE(memo.GetTableSchemas().contains(mv_alias));
  EXPECT_NE(rule_detail::LookupMemoCol(memo, ColumnName(mv_alias, "id")),
            nullptr);
  EXPECT_NE(rule_detail::LookupMemoCol(memo, ColumnName(mv_alias, "k")),
            nullptr);
  EXPECT_TRUE(memo.ResolveColumnId(ColumnName(mv_alias, "k")).has_value());
  const auto ukit = memo.GetTableUniqueKeys().find(mv_alias);
  ASSERT_NE(ukit, memo.GetTableUniqueKeys().end());
  EXPECT_NE(std::ranges::find(ukit->second, std::vector<std::string>{"id"}),
            ukit->second.end());
  EXPECT_NE(std::ranges::find(ukit->second, std::vector<std::string>{"k"}),
            ukit->second.end());

  ASSERT_SUCCESS(ro.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, ParentRawRowsIgnoresChildFeedbackAndUnwrapsSelection) {
  auto db = Database::Create("raw_fb_p_" + RandomString()).MoveValue();
  const Schema sc(
      "Items",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  TransactionContext ctx = db->BeginContext();
  ASSERT_TRUE(db->CreateTable(ctx, sc).HasValue());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, ctx.GetTable("Items"));
  ASSERT_SUCCESS(ctx.PreCommit());

  auto stats = std::make_shared<TableStatistics>(sc);
  stats->Assign(1000,
                {ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 1000, {},
                                           {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 100, {},
                                           {}, {}, {}, 0.0),
                 ColumnStats::FromRawParts(ValueType::kInt64, 1000, 0, 100, {},
                                           {}, {}, {}, 0.0)},
                tbl->LayoutGeneration(), true);

  TransactionContext ro = db->BeginContext();
  const std::vector<feedback::RelationInstance> inst_a{
      {.alias = "a",
       .physical_table = "Items",
       .layout_generation = tbl->LayoutGeneration()}};
  const auto scan_a_key = feedback::BuildCanonicalFeedbackKey(
      static_cast<uint8_t>(LogicalOperator::kScan), inst_a, {});
  ASSERT_TRUE(scan_a_key.has_value());
  feedback::CeFeedbackCache child_fb;
  child_fb.Record(*scan_a_key, 1000.0, 50000.0);

  RuleContext base_rc;
  base_rc.transaction = &ro;
  base_rc.tables = {{"a", tbl}, {"b", tbl}};
  base_rc.statistics = {{"a", stats}, {"b", stats}};
  RuleContext fb_rc = base_rc;
  fb_rc.ce_feedback = &child_fb;
  const RuleSet empty_rules;

  // 1. Selection above a feedback-overridden scan keeps raw_rows at baseline.
  const Expression sel_pred = EqExp("a.v", Value(int64_t{7}));
  auto run_sel = [&](const RuleContext& rc) {
    Memo m;
    const GroupId ga = m.Build({"a"});
    m.SetTableSchemas({{"a", sc}});
    const GroupId sg = m.EnsureDerivedGroup({"a"}, "sel_top");
    EXPECT_TRUE(m.AddExpression(
        sg, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {ga},
                              .predicate = sel_pred}));
    SearchEngine eng(std::move(m), empty_rules);
    return eng.Optimize(sg, PhysicalProperties{}, DefaultImplementationRules(),
                        rc);
  };
  const auto sel_plain = run_sel(base_rc);
  const auto sel_fb = run_sel(fb_rc);
  ASSERT_TRUE(sel_plain.has_value() && sel_fb.has_value());
  EXPECT_GT(sel_fb->estimated_rows, sel_plain->estimated_rows * 10.0);
  ASSERT_TRUE(sel_fb->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*sel_fb->plan->RawEstimatedRows(),
                   sel_plain->estimated_rows);

  // 2. Join above a feedback-overridden left child keeps raw_rows at baseline
  //    (and WrapSel SelectionPlan propagates raw_rows to the inner node).
  const Expression join_eq = BinaryExpressionExp(
      ColumnValueExp("a.k"), BinaryOperation::kEquals, ColumnValueExp("b.k"));
  const Expression join_res =
      BinaryExpressionExp(ColumnValueExp("a.v"), BinaryOperation::kGreaterThan,
                          ColumnValueExp("b.v"));
  auto run_join = [&](const RuleContext& rc, bool with_residual) {
    Memo m;
    std::vector<ConjunctInfo> conjs{{join_eq, {"a", "b"}}};
    if (with_residual) {
      conjs.push_back({join_res, {"a", "b"}});
    }
    const GroupId jg = m.Build({"a", "b"}, conjs);
    m.SetTableSchemas({{"a", sc}, {"b", sc}});
    SearchEngine eng(std::move(m), empty_rules);
    return eng.Optimize(jg, PhysicalProperties{}, DefaultImplementationRules(),
                        rc);
  };
  const auto j_plain = run_join(base_rc, false);
  const auto j_fb = run_join(fb_rc, false);
  ASSERT_TRUE(j_plain.has_value() && j_fb.has_value());
  EXPECT_GT(j_fb->estimated_rows, j_plain->estimated_rows * 10.0);
  ASSERT_TRUE(j_fb->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*j_fb->plan->RawEstimatedRows(), j_plain->estimated_rows);

  const auto jr_plain = run_join(base_rc, true);
  const auto jr_fb = run_join(fb_rc, true);
  ASSERT_TRUE(jr_plain.has_value() && jr_fb.has_value());
  ASSERT_TRUE(jr_fb->plan->RawEstimatedRows().has_value());
  EXPECT_DOUBLE_EQ(*jr_fb->plan->RawEstimatedRows(), jr_plain->estimated_rows);
  if (jr_fb->plan->NodeKind() == PlanKind::kSelection) {
    const PlanBase* inner =
        static_cast<const SelectionPlan&>(*jr_fb->plan).Src().get();
    ASSERT_NE(inner, nullptr);
    ASSERT_TRUE(inner->RawEstimatedRows().has_value());
    EXPECT_DOUBLE_EQ(*inner->RawEstimatedRows(), jr_plain->estimated_rows);
  }

  ASSERT_SUCCESS(ro.Abort());
  db->DeleteAll();
}

TEST(CascadesTest, SolveJoinOrderLeadIndexPrefersMeasuredOverUnmeasured) {
  auto db = Database::Create("dp_lead_meas_" + RandomString()).MoveValue();
  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("k2", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  TransactionContext ctx = db->BeginContext();
  ASSERT_TRUE(db->CreateTable(ctx, lsc).HasValue());
  ASSERT_TRUE(db->CreateTable(ctx, rsc).HasValue());
  ASSERT_SUCCESS(
      db->CreateIndex(ctx, "r", IndexSchema("idx_r_k_first", {0}, {})));
  ASSERT_SUCCESS(
      db->CreateIndex(ctx, "r", IndexSchema("idx_r_k_second", {0, 2}, {})));
  ASSERT_SUCCESS(db->CreateIndex(ctx, "r", IndexSchema("idx_r_k2", {1}, {})));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tl, ctx.GetTable("l"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tr, ctx.GetTable("r"));
  ASSERT_SUCCESS(ctx.PreCommit());

  const auto make_stats = [](const Schema& sc, size_t rows,
                             std::vector<IndexStats> idx_stats) {
    auto st = std::make_shared<TableStatistics>(sc);
    std::vector<ColumnStats> cs;
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      cs.push_back(ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, rows,
                                             {}, {}, {}, {}, 0.0));
    }
    st->Assign(rows, std::move(cs), 0, true);
    if (!idx_stats.empty()) {
      st->SetIndexStats(std::move(idx_stats));
    }
    return st;
  };
  const auto make_is = [](std::string name, uint64_t leaf_pages) {
    IndexStats is;
    is.index_name = std::move(name);
    is.leaf_page_count = leaf_pages;
    is.entry_count = 1000000;
    return is;
  };

  auto run = [&](std::vector<IndexStats> r_idx_stats, bool two_edges) {
    Memo m;
    m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
    m.SetRelationRows({{"l", 10.0}, {"r", 1000000.0}});
    const Expression eq_k = BinaryExpressionExp(
        ColumnValueExp("l.k"), BinaryOperation::kEquals, ColumnValueExp("r.k"));
    const Expression eq_k2 =
        BinaryExpressionExp(ColumnValueExp("l.k2"), BinaryOperation::kEquals,
                            ColumnValueExp("r.k2"));
    std::vector<ConjunctInfo> conjs{{eq_k, {"l", "r"}}};
    if (two_edges) {
      conjs.push_back({eq_k2, {"l", "r"}});
    }
    EXPECT_TRUE(m.TryBuild({"l", "r"}, conjs).HasValue());
    m.SetJoinCardinalityCallback(
        [](const join_order::JoinCardinalityInput&) { return 1000.0; });
    RuleContext rc;
    rc.tables = {{"l", tl}, {"r", tr}};
    rc.statistics = {{"l", make_stats(lsc, 10, {})},
                     {"r", make_stats(rsc, 1000000, std::move(r_idx_stats))}};
    m.SetActiveRuleContext(&rc);
    const auto res = m.SolveJoinOrder({"l", "r"}, 1000);
    m.SetActiveRuleContext(nullptr);
    EXPECT_NE(res.root, nullptr);
    return res.root ? res.root->cost : -1.0;
  };

  const double unmeasured_cost = run({}, /*two_edges=*/false);
  const double measured_first =
      run({make_is("idx_r_k_first", 50000)}, /*two_edges=*/false);
  const double measured_second =
      run({make_is("idx_r_k_second", 50000)}, /*two_edges=*/false);
  const double both_measured =
      run({make_is("idx_r_k_first", 50000), make_is("idx_r_k_second", 10000)},
          /*two_edges=*/false);
  const double smaller_only =
      run({make_is("idx_r_k_second", 10000)}, /*two_edges=*/false);
  const double two_edge_mixed =
      run({make_is("idx_r_k_first", 50000)}, /*two_edges=*/true);

  EXPECT_GT(measured_first, unmeasured_cost);
  EXPECT_DOUBLE_EQ(measured_first, measured_second);
  EXPECT_DOUBLE_EQ(both_measured, smaller_only);
  EXPECT_LT(both_measured, measured_first);
  EXPECT_DOUBLE_EQ(two_edge_mixed, measured_first);

  // Also exercise `consider_meta` across two distinct CdcEdge probes (one
  // measured, one unmeasured) on the same join cut.
  {
    Memo m;
    m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
    m.SetRelationRows({{"l", 10.0}, {"r", 1000000.0}});
    ASSERT_TRUE(m.TryBuild({"l", "r"}, {}).HasValue());
    m.SetJoinCardinalityCallback(
        [](const join_order::JoinCardinalityInput&) { return 1000.0; });
    const plan_ir::RelBitSet both =
        plan_ir::RelBitSet::Single(0).Union(plan_ir::RelBitSet::Single(1));
    std::vector<join_order::CdcEdge> edges{
        {.pred_id = 0,
         .kind = JoinKind::kInner,
         .ses = both,
         .tes = both,
         .left = plan_ir::RelBitSet::Single(0),
         .right = plan_ir::RelBitSet::Single(1),
         .selectivity = 1e-6}};
    std::vector<Expression> preds{BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp("l.k"), BinaryOperation::kEquals,
                            ColumnValueExp("r.k")),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp("l.k2"), BinaryOperation::kEquals,
                            ColumnValueExp("r.k2")))};
    RuleContext rc;
    rc.tables = {{"l", tl}, {"r", tr}};
    rc.statistics = {
        {"l", make_stats(lsc, 10, {})},
        {"r", make_stats(rsc, 1000000, {make_is("idx_r_k_first", 50000)})}};
    m.SetActiveRuleContext(&rc);
    const auto res = m.SolveJoinOrder({"l", "r"}, 1000, &edges, nullptr, {},
                                      nullptr, nullptr, &preds);
    m.SetActiveRuleContext(nullptr);
    ASSERT_NE(res.root, nullptr);
    EXPECT_DOUBLE_EQ(res.root->cost, measured_first);
  }

  db->DeleteAll();
}

TEST(CascadesTest, VectorSearchExactDistanceNotNullOrderAndIdentity) {
  const Schema base_sc("vec_t", {Column("id", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("emb", ValueType::kBytes)});
  const Schema vs_sc = VectorSearchPlan::BuildOutputSchema(base_sc, "vs");
  Memo memo;
  memo.SetTableSchemas({{"vs", vs_sc}});
  (void)memo.Build({"vs"});
  const GroupId vg = memo.EnsureDerivedGroup({"vs"}, "vs_leaf_alias");
  auto spec = std::make_shared<VectorSearchLogicalSpec>(
      VectorSearchLogicalSpec{.table = "vec_t",
                              .index_name = "idx_vs",
                              .vector_column = "emb",
                              .vector_col_idx = 1,
                              .query_vector = Value(),
                              .top_k = 5,
                              .ef_search = 16});
  ASSERT_TRUE(memo.AddExpression(
      vg, LogicalExpression{.operation = LogicalOperator::kVectorSearch,
                            .table = "vec_t",
                            .vector_search = spec,
                            .output_schema = vs_sc}));
  const GroupId pg = memo.EnsureDerivedGroup({"vs"}, "vs_proj_alias");
  ASSERT_TRUE(memo.AddExpression(
      pg, LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {vg},
              .target_list = {
                  NamedExpression("id", ColumnValueExp(ColumnName("vs", "id"))),
                  NamedExpression("distance", ColumnValueExp(ColumnName(
                                                  "vs", "distance")))}}));
  memo.EnsureLogicalProperties(pg);
  const auto dist_cid = memo.ResolveColumnId(ColumnName("vs", "distance"));
  ASSERT_TRUE(dist_cid.has_value());
  EXPECT_TRUE(memo.Get(vg).logical_properties.IsNotNull("vs.distance"));
  EXPECT_TRUE(memo.Get(vg).logical_properties.not_null_column_ids.Test(
      dist_cid->value));
  EXPECT_TRUE(memo.Get(pg).logical_properties.not_null_column_ids.Test(
      dist_cid->value));

  const Plan scan = std::make_shared<ValuesPlan>(base_sc, std::vector<Row>{});
  const Plan inner_proj = std::make_shared<ProjectionPlan>(
      scan,
      std::vector<NamedExpression>{
          NamedExpression("id", ColumnValueExp(ColumnName("vec_t", "id"))),
          NamedExpression("emb", ColumnValueExp(ColumnName("vec_t", "emb"))),
          NamedExpression(
              "distance",
              FunctionCallExp("cosine_distance",
                              {ColumnValueExp(ColumnName("vec_t", "emb")),
                               ConstantValueExp(Value())}))});
  const Expression dist_col = ColumnValueExp("distance");
  const Plan inner_sel = std::make_shared<SelectionPlan>(
      inner_proj,
      BinaryExpressionExp(
          UnaryExpressionExp(dist_col, UnaryOperation::kIsNotNull),
          BinaryOperation::kAnd,
          BinaryExpressionExp(dist_col, BinaryOperation::kEquals, dist_col)));
  auto topn = std::make_shared<TopNPlan>(
      inner_sel,
      std::vector<TopNKey>{TopNKey{
          .expression = dist_col, .ascending = true, .nulls_first = true}},
      size_t{5}, size_t{0});
  topn->SetExplainLabel(
      "VectorSearchExact(table=vec_t, index=idx_vs, column=emb, top_k=5)");
  const Plan renamed = std::make_shared<RelationRenamePlan>(topn, "vs", "");
  const Plan outer_proj = std::make_shared<ProjectionPlan>(
      renamed,
      std::vector<NamedExpression>{
          NamedExpression("id", ColumnValueExp(ColumnName("vs", "id"))),
          NamedExpression("distance",
                          ColumnValueExp(ColumnName("vs", "distance")))});
  const Plan shadowed_proj = std::make_shared<ProjectionPlan>(
      renamed,
      std::vector<NamedExpression>{
          NamedExpression("id", ColumnValueExp(ColumnName("vs", "id"))),
          NamedExpression(
              "distance",
              FunctionCallExp("cosine_distance",
                              {ColumnValueExp(ColumnName("vs", "emb")),
                               ConstantValueExp(Value())}))});
  auto unlabeled_topn = std::make_shared<TopNPlan>(
      inner_sel,
      std::vector<TopNKey>{TopNKey{
          .expression = dist_col, .ascending = true, .nulls_first = true}},
      size_t{5}, size_t{0});

  EXPECT_TRUE(topn->IsOrderedBy({dist_col}, {true}, {true}));
  EXPECT_TRUE(topn->IsOrderedBy({dist_col}, {true}, {false}));
  EXPECT_FALSE(topn->IsOrderedBy({dist_col}, {false}, {false}));
  EXPECT_TRUE(SearchEngine::PlanPreservesColumnIdentity(
      memo, memo.Get(vg), *renamed, ColumnName("vs", "distance"), *dist_cid));
  EXPECT_TRUE(SearchEngine::PlanPreservesColumnIdentity(
      memo, memo.Get(pg), *outer_proj, ColumnName("", "distance"), *dist_cid));
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      memo, memo.Get(pg), *shadowed_proj, ColumnName("", "distance"),
      *dist_cid));
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      memo, memo.Get(vg), *unlabeled_topn, ColumnName("", "distance"),
      *dist_cid));

  // Nullable TopN key without IS NOT NULL guard must still reject mismatched
  // NULLS placement.
  const Schema null_sc("ns", {Column("x", ValueType::kInt64)});
  const Plan null_scan =
      std::make_shared<ValuesPlan>(null_sc, std::vector<Row>{});
  const Expression x_col = ColumnValueExp(ColumnName("ns", "x"));
  const TopNPlan null_topn(
      null_scan,
      std::vector<TopNKey>{
          TopNKey{.expression = x_col, .ascending = true, .nulls_first = true}},
      size_t{5}, size_t{0});
  EXPECT_TRUE(null_topn.IsOrderedBy({x_col}, {true}, {true}));
  EXPECT_FALSE(null_topn.IsOrderedBy({x_col}, {true}, {false}));

  // End-to-end SqlEngine verification: VECTOR_SEARCH ... ORDER BY distance ASC
  // NULLS LAST elides redundant Sort/ParallelSort with or without outer
  // Projection, table alias, or column alias, while keeping Sort for DESC.
  if (GoogleSqlFrontend::Available()) {
    auto db = Database::Create("vs_exact_ord_" + RandomString()).MoveValue();
    SqlEngine engine(*db);
    engine.SetBypassPlanCache(true);
    engine.SetBypassTemplateCache(true);
    TransactionContext tx = db->BeginContext();
    ASSERT_TRUE(engine
                    .Execute(tx,
                             "CREATE TABLE vec_t (id INT64 PRIMARY KEY, "
                             "emb VECTOR(3))")
                    .HasValue())
        << engine.LastError();
    ASSERT_TRUE(engine
                    .Execute(tx,
                             "INSERT INTO vec_t VALUES "
                             "(1, CAST('[1,0,0]' AS VECTOR(3))), "
                             "(2, CAST('[0,1,0]' AS VECTOR(3))), "
                             "(3, CAST('[0.8,0.6,0]' AS VECTOR(3)))")
                    .HasValue())
        << engine.LastError();
    ASSERT_TRUE(
        engine.Execute(tx, "CREATE VECTOR INDEX idx_vec_t ON vec_t (emb)")
            .HasValue())
        << engine.LastError();
    ASSERT_TRUE(engine.Execute(tx, "ANALYZE TABLE vec_t").HasValue())
        << engine.LastError();
    ASSERT_SUCCESS(tx.PreCommit());

    auto explain = [&](const std::string& sql) {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res = engine.Execute(ro, "EXPLAIN " + sql);
      EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
      std::string out;
      if (res.HasValue()) {
        for (const Row& r : res.Value().Collect()) {
          if (r.Count() > 0) {
            out += r[0].AsString();
            out.push_back('\n');
          }
        }
      }
      return out;
    };
    const std::string p_proj = explain(
        "SELECT id, distance FROM VECTOR_SEARCH("
        "TABLE vec_t, 'emb', CAST('[1,0,0]' AS VECTOR(3)), top_k => 5) "
        "ORDER BY distance ASC NULLS LAST");
    const std::string p_star = explain(
        "SELECT * FROM VECTOR_SEARCH("
        "TABLE vec_t, 'emb', CAST('[1,0,0]' AS VECTOR(3)), top_k => 5) "
        "ORDER BY distance ASC NULLS LAST");
    const std::string p_alias = explain(
        "SELECT id, vs.distance AS d FROM VECTOR_SEARCH("
        "TABLE vec_t, 'emb', CAST('[1,0,0]' AS VECTOR(3)), top_k => 5) AS vs "
        "ORDER BY d ASC NULLS LAST");
    const std::string p_talias = explain(
        "SELECT vs.id, vs.distance FROM VECTOR_SEARCH("
        "TABLE vec_t, 'emb', CAST('[1,0,0]' AS VECTOR(3)), top_k => 5) AS vs "
        "ORDER BY vs.distance ASC NULLS LAST");
    const std::string p_desc = explain(
        "SELECT id, distance FROM VECTOR_SEARCH("
        "TABLE vec_t, 'emb', CAST('[1,0,0]' AS VECTOR(3)), top_k => 5) "
        "ORDER BY distance DESC");

    for (const std::string& p : {p_proj, p_star, p_alias, p_talias}) {
      EXPECT_NE(p.find("VectorSearchExact"), std::string::npos) << p;
      EXPECT_EQ(p.find("op=order"), std::string::npos) << p;
      EXPECT_EQ(p.find("ParallelSort"), std::string::npos) << p;
      EXPECT_EQ(p.find("BufferedSort"), std::string::npos) << p;
      EXPECT_EQ(p.find("ExternalMergeSort"), std::string::npos) << p;
    }
    EXPECT_NE(p_desc.find("op=order"), std::string::npos) << p_desc;
    db->DeleteAll();
  }
}

TEST(CascadesTest, PlanPreservesColumnIdentityLeftOnlyForSemiAntiMarkJoins) {
  auto db = Database::Create("semi_id_" + RandomString()).MoveValue();
  const Schema lsc(
      "a", {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rsc(
      "b", {Column("id", ValueType::kInt64), Column("w", ValueType::kInt64)});
  TransactionContext ctx = db->BeginContext();
  ASSERT_TRUE(db->CreateTable(ctx, rsc).HasValue());
  ASSERT_SUCCESS(db->CreateIndex(ctx, "b", IndexSchema("idx_b_id", {0}, {})));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rtbl, ctx.GetTable("b"));
  ASSERT_SUCCESS(ctx.PreCommit());

  Memo memo;
  memo.SetTableSchemas({{"a", lsc}, {"b", rsc}});
  (void)memo.Build({"a", "b"});
  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});
  const GroupId jg = memo.EnsureDerivedGroup({"a", "b"}, "semi_anti_mark");
  ASSERT_TRUE(memo.AddExpression(
      jg, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                            .children = {ga, gb}}));
  const Group& grp = memo.Get(jg);
  const auto a_id = memo.ResolveColumnId(ColumnName("a", "id"));
  const auto b_id = memo.ResolveColumnId(ColumnName("b", "id"));
  const auto b_w = memo.ResolveColumnId(ColumnName("b", "w"));
  ASSERT_TRUE(a_id.has_value() && b_id.has_value() && b_w.has_value());

  const Plan l_scan = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{});
  const Plan r_scan = std::make_shared<ValuesPlan>(rsc, std::vector<Row>{});
  const Plan l_shadow = std::make_shared<ProjectionPlan>(
      l_scan, std::vector<NamedExpression>{
                  NamedExpression("id", ColumnValueExp(ColumnName("a", "v"))),
                  NamedExpression("v", ColumnValueExp(ColumnName("a", "id")))});
  const std::vector<ColumnName> lk{ColumnName("a", "id")};
  const std::vector<ColumnName> rk{ColumnName("b", "id")};
  const Expression eq = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("b", "id")));

  auto check_left_only = [&](const PlanBase& p, std::string_view label) {
    EXPECT_TRUE(SearchEngine::PlanPreservesColumnIdentity(
        memo, grp, p, ColumnName("", "id"), *a_id))
        << label;
    EXPECT_TRUE(SearchEngine::PlanPreservesColumnIdentity(
        memo, grp, p, ColumnName("a", "id"), *a_id))
        << label;
    EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
        memo, grp, p, ColumnName("", "id"), *b_id))
        << label;
    EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
        memo, grp, p, ColumnName("b", "id"), *b_id))
        << label;
    EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
        memo, grp, p, ColumnName("", "w"), *b_w))
        << label;
    EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
        memo, grp, p, ColumnName("b", "w"), *b_w))
        << label;
  };

  for (const JoinKind kind : {JoinKind::kSemi, JoinKind::kAnti,
                              JoinKind::kNullAwareAnti, JoinKind::kMark}) {
    const ProductPlan prod(l_scan, lk, r_scan, rk, HashJoinMode::kInMemory,
                           kind, 1);
    check_left_only(prod, "product");
    if (kind == JoinKind::kMark) {
      EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
          memo, grp, prod, ColumnName("", "__mark"), *a_id));
      EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
          memo, grp, prod, ColumnName("", "__mark"), *b_id));
    }
    const Schema apply_sc = plan_detail::BuildJoinOutputSchema(lsc, rsc, kind);
    const ApplyPlan ap(l_scan, r_scan, eq, kind, apply_sc);
    check_left_only(ap, "apply");
  }
  const Expression lt = BinaryExpressionExp(
      ColumnValueExp(ColumnName("a", "id")), BinaryOperation::kLessThan,
      ColumnValueExp(ColumnName("b", "id")));
  for (const JoinKind kind :
       {JoinKind::kSemi, JoinKind::kAnti, JoinKind::kNullAwareAnti}) {
    const MergeJoinPlan mj(l_scan, lk, r_scan, rk, kind);
    check_left_only(mj, "merge_join");
    if (kind != JoinKind::kNullAwareAnti) {
      const BandJoinPlan bj(l_scan, lk, r_scan, rk, kind,
                            BinaryOperation::kLessThan, lt);
      check_left_only(bj, "band_join");
    }
    const ProductPlan lookup(l_scan, lk, *rtbl, rtbl->GetIndex(0), rk,
                             TableStatistics(rsc), lsc, 1, kind);
    check_left_only(lookup, "lookup_join");
  }
  // Shadowed left column under SEMI join must still be rejected.
  const ProductPlan semi_shadow(l_shadow, lk, r_scan, rk,
                                HashJoinMode::kInMemory, JoinKind::kSemi, 1);
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      memo, grp, semi_shadow, ColumnName("", "id"), *a_id));

  // Two-sided joins (INNER / SINGLE) still reject ambiguous unqualified `id`.
  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kSingle}) {
    const ProductPlan prod(l_scan, lk, r_scan, rk, HashJoinMode::kInMemory,
                           kind, 1);
    EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
        memo, grp, prod, ColumnName("", "id"), *a_id));
    EXPECT_TRUE(SearchEngine::PlanPreservesColumnIdentity(
        memo, grp, prod, ColumnName("a", "id"), *a_id));
  }

  // Mark column colliding with a left column bare name rejects unqualified
  // lookup, and single-child Apply rejects appended declared right columns.
  const Schema mark_collide("",
                            {Column(ColumnName("a", "id"), ValueType::kInt64),
                             Column(ColumnName("a", "v"), ValueType::kInt64),
                             Column(ColumnName("", "id"), ValueType::kInt64)});
  const ApplyPlan ap_mark_collide(l_scan, r_scan, eq, JoinKind::kMark,
                                  mark_collide);
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      memo, grp, ap_mark_collide, ColumnName("", "id"), *a_id));
  const Schema apply_extra = lsc + rsc;
  const ApplyPlan ap_single(l_scan, nullptr, eq, JoinKind::kLeftOuter,
                            apply_extra);
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      memo, grp, ap_single, ColumnName("b", "w"), *b_w));
  EXPECT_FALSE(SearchEngine::PlanPreservesColumnIdentity(
      memo, grp, ap_single, ColumnName("", "id"), *a_id));

  db->DeleteAll();
}

TEST(CascadesTest, MakeGroupPropKeyShareHardWalksAllLogicalOperators) {
  const Schema t1sc(
      "t1", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
             Column("c", ValueType::kInt64)});
  const Schema t2sc(
      "t2", {Column("d", ValueType::kInt64), Column("e", ValueType::kInt64)});
  const Schema t1_bare(
      "", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
           Column("c", ValueType::kInt64)});
  const Plan p_t1 = std::make_shared<ValuesPlan>(t1sc, std::vector<Row>{});
  const Plan p_t2 = std::make_shared<ValuesPlan>(t2sc, std::vector<Row>{});
  const Plan p_t1_bare =
      std::make_shared<ValuesPlan>(t1_bare, std::vector<Row>{});
  const Plan p_join =
      std::make_shared<ProductPlan>(p_t1, p_t2, JoinKind::kInner, size_t{10});
  const Expression const_t1a_t2d = BinaryExpressionExp(
      EqExp("t1.a", Value(int64_t{1})), BinaryOperation::kAnd,
      EqExp("t2.d", Value(int64_t{3})));
  const RuleSet empty_rules;

  // Wraps `inner_g` in a Selection holding `const_pred`, then requests a
  // 2-key hard order `(const_col, free_col)` where `const_col` is reduced away
  // by `OrderDfsa::ReduceRequired`. Returning a mock `root_plan` that preserves
  // both columns means the sort enforcer emits 1 key iff `share_hard` is true
  // and 2 keys iff `share_hard` fails closed.
  auto enforcer_key_count =
      [&](Memo memo, GroupId inner_g, const std::vector<std::string>& rels,
          const Expression& const_pred, const ColumnName& const_col,
          const ColumnName& free_col, const Plan& root_plan) -> size_t {
    const GroupId top_g = memo.EnsureDerivedGroup(rels, "sel_wrap");
    EXPECT_TRUE(memo.AddExpression(
        top_g, LogicalExpression{.operation = LogicalOperator::kSelection,
                                 .children = {inner_g},
                                 .predicate = const_pred}));
    SearchEngine engine(std::move(memo), empty_rules);
    const auto impl_fn =
        [&](GroupId g, const Memo&, const LogicalExpression& le,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
      if (g == top_g) {
        return {PlanAlternative{
            .plan = root_plan, .local_cost = 1.0, .estimated_rows = 10.0}};
      }
      if (le.operation == LogicalOperator::kScan) {
        return {PlanAlternative{.plan = (le.table == "t2" ? p_t2 : p_t1),
                                .local_cost = 1.0,
                                .estimated_rows = 10.0}};
      }
      return {PlanAlternative{
          .plan = root_plan, .local_cost = 1.0, .estimated_rows = 10.0}};
    };
    PhysicalProperties req;
    req.ordering = {const_col, free_col};
    req.sort_ascending = {true, true};
    req.sort_nulls_first = {true, true};
    req.ordering_required = true;
    const auto best =
        engine.Optimize(top_g, req, impl_fn, RuleContext::Empty());
    if (!best.has_value()) {
      return 0U;
    }
    if (best->plan->NodeKind() == PlanKind::kSort) {
      return static_cast<const SortPlan&>(*best->plan).Keys().size();
    }
    if (best->plan->NodeKind() == PlanKind::kIncrementalSort) {
      const auto& inc = static_cast<const IncrementalSortPlan&>(*best->plan);
      return inc.PrefixKeys().size() + inc.SuffixKeys().size();
    }
    return 0U;
  };

  auto make_memo = [&](GroupId* out_s1, GroupId* out_s2) {
    Memo m;
    m.SetTableSchemas({{"t1", t1sc}, {"t2", t2sc}});
    (void)m.Build({"t1", "t2"});
    *out_s1 = m.EnsureGroup({"t1"});
    if (out_s2 != nullptr) {
      *out_s2 = m.EnsureGroup({"t2"});
    }
    EXPECT_TRUE(m.MergeScanFilter(*out_s1, EqExp("t1.a", Value(int64_t{1}))));
    return m;
  };

  // 1. LO::kAggregation: clean grouping keys share; non-key, renamed key, and
  //    shadowing aggregate fail closed.
  const Expression const_t1a = EqExp("t1.a", Value(int64_t{1}));
  const auto run_agg = [&](std::vector<Expression> gkeys,
                           std::vector<NamedExpression> targets) {
    GroupId scan = kInvalidGroup;
    Memo m = make_memo(&scan, nullptr);
    const GroupId ag = m.EnsureDerivedGroup({"t1"}, "agg");
    EXPECT_TRUE(m.AddExpression(
        ag, LogicalExpression{.operation = LogicalOperator::kAggregation,
                              .children = {scan},
                              .target_list = std::move(targets),
                              .grouping_sets = std::move(gkeys)}));
    return enforcer_key_count(std::move(m), ag, {"t1"}, const_t1a,
                              ColumnName("t1", "a"), ColumnName("t1", "c"),
                              p_t1);
  };
  const Expression cnt_star =
      AggregateExpressionExp(AggregationType::kCount, nullptr);
  EXPECT_EQ(run_agg({ColumnValueExp("t1.a"), ColumnValueExp("t1.c")},
                    {NamedExpression("cnt", cnt_star)}),
            1U);
  EXPECT_EQ(
      run_agg({ColumnValueExp("t1.a")}, {NamedExpression("cnt", cnt_star)}),
      2U);
  EXPECT_EQ(run_agg({ColumnValueExp("t1.a"), ColumnValueExp("t1.c")},
                    {NamedExpression("x", ColumnValueExp("t1.a")),
                     NamedExpression("cnt", cnt_star)}),
            2U);
  EXPECT_EQ(run_agg({ColumnValueExp("t1.a"), ColumnValueExp("t1.c")},
                    {NamedExpression("a", cnt_star)}),
            2U);

  // 2. LO::kJoin: clean children share; renaming left projection or
  //    unqualified-shadowing right projection fails closed.
  const auto run_join = [&](bool rename_left, bool rename_right_to_a,
                            LogicalOperator op, uint8_t join_type,
                            const ColumnName& mark_col,
                            const ColumnName& const_col,
                            const ColumnName& free_col) {
    GroupId s1 = kInvalidGroup;
    GroupId s2 = kInvalidGroup;
    Memo m = make_memo(&s1, &s2);
    GroupId left = s1;
    if (rename_left) {
      left = m.EnsureDerivedGroup({"t1"}, "lp");
      EXPECT_TRUE(m.AddExpression(
          left,
          LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {s1},
              .target_list = {NamedExpression("a", ColumnValueExp("t1.b")),
                              NamedExpression("real_a", ColumnValueExp("t1.a")),
                              NamedExpression("c", ColumnValueExp("t1.c"))}}));
    }
    GroupId right = s2;
    if (rename_right_to_a) {
      right = m.EnsureDerivedGroup({"t2"}, "rp");
      EXPECT_TRUE(m.AddExpression(
          right,
          LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {s2},
              .target_list = {NamedExpression("a", ColumnValueExp("t2.d")),
                              NamedExpression("e", ColumnValueExp("t2.e"))}}));
    }
    const GroupId jg = m.EnsureDerivedGroup({"t1", "t2"}, "j");
    EXPECT_TRUE(
        m.AddExpression(jg, LogicalExpression{.operation = op,
                                              .children = {left, right},
                                              .join_type = join_type,
                                              .mark_column = mark_col}));
    return enforcer_key_count(std::move(m), jg, {"t1", "t2"}, const_t1a_t2d,
                              const_col, free_col, p_join);
  };
  EXPECT_EQ(run_join(false, false, LogicalOperator::kJoin, 0, {},
                     ColumnName("t1", "a"), ColumnName("t1", "c")),
            1U);
  EXPECT_EQ(run_join(true, false, LogicalOperator::kJoin, 0, {},
                     ColumnName("t1", "a"), ColumnName("t1", "c")),
            2U);
  EXPECT_EQ(run_join(false, true, LogicalOperator::kJoin, 0, {},
                     ColumnName("", "a"), ColumnName("t1", "c")),
            2U);
  EXPECT_EQ(run_join(false, true, LogicalOperator::kJoin, 0, {},
                     ColumnName("t1", "a"), ColumnName("t1", "c")),
            1U);

  // 3. Semi/Anti/Mark joins ignore right-only renames, reject left renames,
  //    reject right-side columns, and reject colliding mark column names.
  EXPECT_EQ(run_join(false, true, LogicalOperator::kSemiJoin, 0, {},
                     ColumnName("", "a"), ColumnName("", "c")),
            1U);
  EXPECT_EQ(run_join(false, true, LogicalOperator::kAntiJoin, 0, {},
                     ColumnName("", "a"), ColumnName("", "c")),
            1U);
  EXPECT_EQ(run_join(true, false, LogicalOperator::kSemiJoin, 0, {},
                     ColumnName("t1", "a"), ColumnName("t1", "c")),
            2U);
  EXPECT_EQ(run_join(false, false, LogicalOperator::kSemiJoin, 0, {},
                     ColumnName("t2", "d"), ColumnName("t1", "c")),
            2U);
  EXPECT_EQ(
      run_join(false, true, LogicalOperator::kJoin,
               static_cast<uint8_t>(JoinKind::kMark), ColumnName("", "__mark"),
               ColumnName("", "a"), ColumnName("", "c")),
      1U);
  EXPECT_EQ(run_join(false, false, LogicalOperator::kJoin,
                     static_cast<uint8_t>(JoinKind::kMark), ColumnName("", "a"),
                     ColumnName("", "a"), ColumnName("", "c")),
            2U);

  // 4. Set operations and LO::kUnnest fail closed.
  for (const LogicalOperator setop :
       {LogicalOperator::kUnion, LogicalOperator::kUnionAll,
        LogicalOperator::kIntersect, LogicalOperator::kIntersectAll,
        LogicalOperator::kExcept, LogicalOperator::kExceptAll}) {
    GroupId s1 = kInvalidGroup;
    Memo m = make_memo(&s1, nullptr);
    const GroupId ug = m.EnsureDerivedGroup({"t1"}, "setop");
    EXPECT_TRUE(m.AddExpression(
        ug, LogicalExpression{.operation = setop, .children = {s1, s1}}));
    EXPECT_EQ(
        enforcer_key_count(std::move(m), ug, {"t1"}, const_t1a,
                           ColumnName("", "a"), ColumnName("", "c"), p_t1_bare),
        2U)
        << static_cast<int>(setop);
  }
  {
    GroupId s1 = kInvalidGroup;
    Memo m = make_memo(&s1, nullptr);
    const GroupId ung = m.EnsureDerivedGroup({"t1"}, "unnest");
    EXPECT_TRUE(m.AddExpression(
        ung, LogicalExpression{.operation = LogicalOperator::kUnnest,
                               .children = {s1}}));
    EXPECT_EQ(
        enforcer_key_count(std::move(m), ung, {"t1"}, const_t1a,
                           ColumnName("t1", "a"), ColumnName("t1", "c"), p_t1),
        2U);
  }
}

TEST(CascadesTest, StartupPruneSafeSkipsConstJoinPredsAndRefreshesStaleChild) {
  const Schema lsc("l", {Column("k", ValueType::kInt64)});
  const Schema rsc("r", {Column("k", ValueType::kInt64)});
  const Expression one_eq_zero = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{0})));
  const Expression null_pred = ConstantValueExp(Value());
  const Expression conj_false = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("l.k"), BinaryOperation::kEquals,
                          ColumnValueExp("r.k")),
      BinaryOperation::kAnd, one_eq_zero);
  const RuleSet empty_rules;

  auto make_base_impl = [&]() {
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "dummy", Pattern::Op(LogicalOperator::kDummyScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(lsc, std::vector<Row>{}),
              .local_cost = 5.0,
              .estimated_rows = 10.0,
              .startup_cost = 5.0,
              .has_startup_cost = true,
              .cost_breakdown = {.cpu = 5.0}}};
        },
        LogicalOperator::kDummyScan));
    impl.Add(ImplementationRule(
        "scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression& le,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          const Schema& sc = le.table == "r" ? rsc : lsc;
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 100.0,
              .estimated_rows = 1000.0,
              .startup_cost = 100.0,
              .has_startup_cost = true,
              .cost_breakdown = {.seq_io = 100.0}}};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "empty", Pattern::Op(LogicalOperator::kEmpty, {Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{.plan = std::make_shared<EmptyPlan>(rsc),
                                  .local_cost = 0.0,
                                  .estimated_rows = 0.0,
                                  .child_cost_override = 0.0,
                                  .startup_cost = 0.0,
                                  .has_startup_cost = true}};
        },
        LogicalOperator::kEmpty));
    impl.Add(ImplementationRule(
        "proj", Pattern::Op(LogicalOperator::kProjection, {Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& kids, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (kids[0].plan->NodeKind() == PlanKind::kEmpty) {
            return {PlanAlternative{.plan = std::make_shared<EmptyPlan>(rsc),
                                    .local_cost = 0.0,
                                    .estimated_rows = 0.0,
                                    .child_cost_override = 0.0,
                                    .startup_cost = 0.0,
                                    .has_startup_cost = true}};
          }
          return {PlanAlternative{.plan = kids[0].plan,
                                  .local_cost = 1.0,
                                  .estimated_rows = 1000.0}};
        },
        LogicalOperator::kProjection));
    return impl;
  };

  // 1. Constant FALSE/NULL (or conjunct with 1 = 0) join predicates on kJoin
  //    and kSemiJoin must not be startup-pruned before emitting 0-cost Empty.
  for (const LogicalOperator op :
       {LogicalOperator::kJoin, LogicalOperator::kSemiJoin}) {
    for (const Expression& pred : {one_eq_zero, null_pred, conj_false}) {
      Memo memo;
      memo.SetTableSchemas({{"l", lsc}, {"r", rsc}});
      (void)memo.Build({"l", "r"});
      const GroupId gl = memo.EnsureGroup({"l"});
      const GroupId gr = memo.EnsureGroup({"r"});
      const GroupId jg = memo.EnsureDerivedGroup({"l", "r"}, "j_const_pred");
      ASSERT_TRUE(memo.AddExpression(
          jg, LogicalExpression{.operation = LogicalOperator::kDummyScan,
                                .output_schema = lsc}));
      ASSERT_TRUE(memo.AddExpression(
          jg, LogicalExpression{
                  .operation = op, .children = {gl, gr}, .predicate = pred}));
      ImplementationRuleSet impl = make_base_impl();
      impl.Add(ImplementationRule(
          "join_empty", Pattern::Op(op, {Pattern::Any(), Pattern::Any()}),
          [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
              const std::vector<BestPlan>&, const PhysicalProperties&,
              const RuleContext&) -> std::vector<PlanAlternative> {
            return {PlanAlternative{.plan = std::make_shared<EmptyPlan>(lsc),
                                    .local_cost = 0.0,
                                    .estimated_rows = 0.0,
                                    .child_cost_override = 0.0,
                                    .startup_cost = 0.0,
                                    .has_startup_cost = true}};
          },
          op));
      RuleContext rc;
      rc.implementation_rules = &impl;
      PhysicalProperties req;
      req.limit_hint = 5;
      SearchEngine engine(std::move(memo), empty_rules);
      const auto best = engine.Optimize(jg, req, impl, rc);
      ASSERT_TRUE(best.has_value()) << static_cast<int>(op);
      EXPECT_EQ(best->plan->NodeKind(), PlanKind::kEmpty)
          << static_cast<int>(op);
      EXPECT_DOUBLE_EQ(best->cost, 0.0);
    }
  }

  // 2. Stale child wrapper `Projection(r)` invalidated after optimizing `l`
  //    refreshes its logical properties via EnsureLogicalProperties inside
  //    `group_may_be_empty` so `Join(l, Projection(r))` still yields EmptyPlan.
  //    A cyclic self-wrapper on `Projection(r)` also terminates safely.
  {
    Memo memo;
    memo.SetTableSchemas({{"l", lsc}, {"r", rsc}});
    (void)memo.Build({"l", "r"});
    const GroupId gl = memo.EnsureGroup({"l"});
    const GroupId gr_base = memo.EnsureGroup({"r"});
    const GroupId gr_inner = memo.EnsureDerivedGroup({"r"}, "inner_r");
    ASSERT_TRUE(memo.AddExpression(
        gr_inner, LogicalExpression{.operation = LogicalOperator::kLimit,
                                    .children = {gr_base},
                                    .limit_count = 100}));
    const GroupId gr = memo.EnsureDerivedGroup({"r"}, "proj_r");
    ASSERT_TRUE(memo.AddExpression(
        gr, LogicalExpression{
                .operation = LogicalOperator::kProjection,
                .children = {gr_inner},
                .target_list = {NamedExpression("k", ColumnValueExp("r.k"))}}));
    const GroupId gr_cyc = memo.EnsureDerivedGroup({"r"}, "cyc_r");
    const GroupId jg = memo.EnsureDerivedGroup({"l", "r"}, "j_stale_child");
    ASSERT_TRUE(memo.AddExpression(
        jg, LogicalExpression{.operation = LogicalOperator::kDummyScan,
                              .output_schema = lsc}));
    ASSERT_TRUE(memo.AddExpression(
        jg, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {gl, gr}}));

    bool fired = false;
    RuleSet rules;
    rules.Add(Rule(
        "invalidate_right_empty", Pattern::Op(LogicalOperator::kScan, {}),
        [&](const Bindings&, Memo& m, GroupId g, const LogicalExpression&) {
          if (g != gl || fired) {
            return;
          }
          fired = true;
          EXPECT_TRUE(m.AddExpression(
              gr_inner, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                          .children = {gr_base},
                                          .output_schema = rsc}));
          // Add a 2-group cycle `gr -> gr_cyc -> gr` to exercise re-entrancy
          // and cycle guards in EnsureLogicalProperties.
          EXPECT_TRUE(m.AddExpression(
              gr_cyc, LogicalExpression{.operation = LogicalOperator::kLimit,
                                        .children = {gr},
                                        .limit_count = 100}));
          EXPECT_TRUE(m.AddExpression(
              gr, LogicalExpression{.operation = LogicalOperator::kLimit,
                                    .children = {gr_cyc},
                                    .limit_count = 100}));
        }));

    ImplementationRuleSet impl = make_base_impl();
    impl.Add(ImplementationRule(
        "lim", Pattern::Op(LogicalOperator::kLimit, {Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& kids, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (kids[0].plan->NodeKind() == PlanKind::kEmpty) {
            return {PlanAlternative{.plan = std::make_shared<EmptyPlan>(rsc),
                                    .local_cost = 0.0,
                                    .estimated_rows = 0.0,
                                    .child_cost_override = 0.0,
                                    .startup_cost = 0.0,
                                    .has_startup_cost = true}};
          }
          return {PlanAlternative{.plan = kids[0].plan,
                                  .local_cost = 1.0,
                                  .estimated_rows = 100.0}};
        },
        LogicalOperator::kLimit));
    impl.Add(ImplementationRule(
        "join_on_empty_r",
        Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& kids, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (kids[1].plan->NodeKind() == PlanKind::kEmpty) {
            return {PlanAlternative{.plan = std::make_shared<EmptyPlan>(lsc),
                                    .local_cost = 0.0,
                                    .estimated_rows = 0.0,
                                    .child_cost_override = 0.0,
                                    .startup_cost = 0.0,
                                    .has_startup_cost = true}};
          }
          return {PlanAlternative{.plan = kids[0].plan,
                                  .local_cost = 10.0,
                                  .estimated_rows = 100.0,
                                  .cost_breakdown = {.cpu = 10.0}}};
        },
        LogicalOperator::kJoin));
    RuleContext rc;
    rc.implementation_rules = &impl;
    PhysicalProperties req;
    req.limit_hint = 5;
    SearchEngine engine(std::move(memo), rules);
    const auto best = engine.Optimize(jg, req, impl, rc);
    EXPECT_TRUE(fired);
    ASSERT_TRUE(best.has_value());
    EXPECT_EQ(best->plan->NodeKind(), PlanKind::kEmpty);
    EXPECT_DOUBLE_EQ(best->cost, 0.0);
  }
}

TEST(CascadesTest, MakeGroupPropKeyIsolatesShadowedUnqualifiedAndEcColumns) {
  const Schema t1sc(
      "t1", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
             Column("c", ValueType::kInt64)});
  const Schema t2sc(
      "t2", {Column("d", ValueType::kInt64), Column("e", ValueType::kInt64)});
  const Schema join_shadow_sc(
      "", {Column(ColumnName("t2", "d"), ValueType::kInt64),
           Column(ColumnName("", "a"), ValueType::kInt64),
           Column(ColumnName("t1", "a"), ValueType::kInt64),
           Column(ColumnName("t1", "b"), ValueType::kInt64),
           Column(ColumnName("t1", "c"), ValueType::kInt64)});
  const Schema join_clean_sc(
      "", {Column(ColumnName("t2", "d"), ValueType::kInt64),
           Column(ColumnName("t2", "e"), ValueType::kInt64),
           Column(ColumnName("t1", "a"), ValueType::kInt64),
           Column(ColumnName("t1", "b"), ValueType::kInt64),
           Column(ColumnName("t1", "c"), ValueType::kInt64)});
  const Plan p_t1 = std::make_shared<ValuesPlan>(t1sc, std::vector<Row>{});
  const Plan p_t2 = std::make_shared<ValuesPlan>(t2sc, std::vector<Row>{});
  const Plan p_shadow =
      std::make_shared<ValuesPlan>(join_shadow_sc, std::vector<Row>{});
  const Plan p_clean =
      std::make_shared<ValuesPlan>(join_clean_sc, std::vector<Row>{});
  const RuleSet empty_rules;

  auto make_hard_req = [](const ColumnName& col) {
    PhysicalProperties req;
    req.ordering = {col};
    req.sort_ascending = {true};
    req.sort_nulls_first = {true};
    req.ordering_required = true;
    return req;
  };
  auto sort_key_of = [](const std::optional<BestPlan>& bp) -> ColumnName {
    if (!bp.has_value() || !bp->plan ||
        bp->plan->NodeKind() != PlanKind::kSort) {
      return ColumnName("__not_sort__", "");
    }
    const auto& keys = static_cast<const SortPlan&>(*bp->plan).Keys();
    if (keys.size() != 1U || !keys[0].expression ||
        keys[0].expression->Type() != TypeTag::kColumnValue) {
      return ColumnName("__bad_key__", "");
    }
    return keys[0].expression->AsColumnValue().GetColumnName();
  };
  auto build_join_group = [&](bool with_shadow, bool with_ec, bool t1_first,
                              GroupId* top_out) {
    Memo m;
    if (t1_first) {
      m.SetTableSchemas({{"t1", t1sc}, {"t2", t2sc}});
      (void)m.Build({"t1", "t2"});
    } else {
      m.SetTableSchemas({{"t2", t2sc}, {"t1", t1sc}});
      (void)m.Build({"t2", "t1"});
    }
    const GroupId s1 = m.EnsureGroup({"t1"});
    const GroupId s2 = m.EnsureGroup({"t2"});
    GroupId left = s2;
    if (with_shadow) {
      left = m.EnsureDerivedGroup({"t2"}, "lp_shadow");
      EXPECT_TRUE(m.AddExpression(
          left,
          LogicalExpression{
              .operation = LogicalOperator::kProjection,
              .children = {s2},
              .target_list = {NamedExpression("d", ColumnValueExp("t2.d")),
                              NamedExpression("a", ColumnValueExp("t2.e"))}}));
    }
    const GroupId jg = m.EnsureDerivedGroup({"t1", "t2"}, "j");
    LogicalExpression je{.operation = LogicalOperator::kJoin,
                         .children = {left, s1},
                         .join_type = static_cast<uint8_t>(JoinKind::kInner)};
    if (with_ec) {
      je.predicate =
          BinaryExpressionExp(ColumnValueExp("t2.d"), BinaryOperation::kEquals,
                              ColumnValueExp("t1.a"));
    }
    EXPECT_TRUE(m.AddExpression(jg, std::move(je)));
    *top_out = jg;
    return m;
  };
  const Schema root_sc("", {Column("k", ValueType::kInt64)});
  const Plan p_root = std::make_shared<ValuesPlan>(root_sc, std::vector<Row>{});
  auto run_single_search =
      [&](bool with_shadow, bool with_ec, bool t1_first,
          const std::vector<ColumnName>& req_cols) -> std::vector<Plan> {
    GroupId jg = kInvalidGroup;
    Memo m = build_join_group(with_shadow, with_ec, t1_first, &jg);
    const GroupId root = m.EnsureDerivedGroup({"t1", "t2"}, "root_proj");
    for (const ColumnName& col : req_cols) {
      LogicalExpression pe{
          .operation = LogicalOperator::kProjection,
          .children = {jg},
          .target_list = {NamedExpression("k", ColumnValueExp(col))},
          .output_schema = root_sc};
      EXPECT_TRUE(m.AddExpression(root, std::move(pe)));
    }
    const Plan& root_plan = with_shadow ? p_shadow : p_clean;
    std::vector<Plan> seen(req_cols.size());
    SearchEngine engine(std::move(m), empty_rules);
    const auto impl = [&](GroupId g, const Memo&, const LogicalExpression& le,
                          const std::vector<BestPlan>& kids,
                          const PhysicalProperties& req, const RuleContext&) {
      if (g == root && le.operation == LogicalOperator::kProjection &&
          le.target_list.size() == 1U && kids.size() == 1U) {
        if (req.ordering_required) {
          const ColumnName got_col =
              le.target_list[0].expression->AsColumnValue().GetColumnName();
          for (size_t i = 0; i < req_cols.size(); ++i) {
            if (req_cols[i] == got_col) {
              seen[i] = kids[0].plan;
            }
          }
        }
        return std::vector<PlanAlternative>{PlanAlternative{
            .plan = p_root, .local_cost = 100.0, .estimated_rows = 10.0}};
      }
      if (g == jg) {
        return std::vector<PlanAlternative>{PlanAlternative{
            .plan = root_plan, .local_cost = 1.0, .estimated_rows = 10.0}};
      }
      if (le.operation == LogicalOperator::kScan) {
        return std::vector<PlanAlternative>{
            PlanAlternative{.plan = (le.table == "t2" ? p_t2 : p_t1),
                            .local_cost = 1.0,
                            .estimated_rows = 10.0}};
      }
      return std::vector<PlanAlternative>{PlanAlternative{
          .plan = root_plan, .local_cost = 1.0, .estimated_rows = 10.0}};
    };
    const auto best = engine.Optimize(root, make_hard_req(ColumnName("", "k")),
                                      impl, RuleContext::Empty());
    EXPECT_TRUE(best.has_value());
    return seen;
  };
  auto plan_sort_key = [&](const Plan& p) -> ColumnName {
    return sort_key_of(p ? std::optional<BestPlan>(BestPlan{.plan = p})
                         : std::nullopt);
  };

  const ColumnName col_unqual_a("", "a");
  const ColumnName col_qual_t1a("t1", "a");
  const ColumnName col_qual_t2d("t2", "d");

  // 1. No EC (`red_s == raw_s`): inside one SearchEngine::Optimize (shared
  //    `best_` table), `Col("", "a")` must not collide with `Col("t1", "a")` in
  //    either evaluation order.
  for (const bool forward : {true, false}) {
    const std::vector<ColumnName> cols =
        forward ? std::vector<ColumnName>{col_unqual_a, col_qual_t1a}
                : std::vector<ColumnName>{col_qual_t1a, col_unqual_a};
    const auto seen = run_single_search(/*with_shadow=*/true, /*with_ec=*/false,
                                        /*t1_first=*/true, cols);
    const Plan& p_u = seen[forward ? 0 : 1];
    const Plan& p_q = seen[forward ? 1 : 0];
    ASSERT_NE(p_u, nullptr);
    ASSERT_NE(p_q, nullptr);
    EXPECT_EQ(plan_sort_key(p_u), col_unqual_a);
    EXPECT_EQ(plan_sort_key(p_q), col_qual_t1a);
    EXPECT_NE(p_u.get(), p_q.get());
  }

  // 2. With EC `t2.d = t1.a` and `t1` registered first (`cid(t1.a) < cid(t2.d)`
  //    so `ReduceRequired(t2.d) == cid(t1.a)`): all 3 requests stay isolated in
  //    forward, reverse, and EC-first orders within the same `best_` table.
  const std::vector<std::vector<ColumnName>> orders = {
      {col_unqual_a, col_qual_t1a, col_qual_t2d},
      {col_qual_t2d, col_qual_t1a, col_unqual_a},
      {col_qual_t2d, col_unqual_a, col_qual_t1a},
  };
  for (const auto& cols : orders) {
    const auto seen = run_single_search(/*with_shadow=*/true, /*with_ec=*/true,
                                        /*t1_first=*/true, cols);
    ASSERT_EQ(seen.size(), 3U);
    for (size_t i = 0; i < 3U; ++i) {
      ASSERT_NE(seen[i], nullptr) << "i=" << i;
      EXPECT_EQ(plan_sort_key(seen[i]), cols[i]) << "i=" << i;
    }
    EXPECT_NE(seen[0].get(), seen[1].get());
    EXPECT_NE(seen[0].get(), seen[2].get());
    EXPECT_NE(seen[1].get(), seen[2].get());
  }

  // 3. With EC `t2.d = t1.a` and `t2` registered first (`cid(t2.d) <
  // cid(t1.a)`):
  //    `Col("", "a")` remains isolated from both qualified requests in forward
  //    and reverse orders.
  for (const auto& cols : orders) {
    const auto seen = run_single_search(/*with_shadow=*/true, /*with_ec=*/true,
                                        /*t1_first=*/false, cols);
    ASSERT_EQ(seen.size(), 3U);
    size_t u_idx = 0;
    for (size_t i = 0; i < 3U; ++i) {
      ASSERT_NE(seen[i], nullptr);
      if (cols[i] == col_unqual_a) {
        u_idx = i;
      }
    }
    EXPECT_EQ(plan_sort_key(seen[u_idx]), col_unqual_a);
    for (size_t i = 0; i < 3U; ++i) {
      if (i != u_idx) {
        EXPECT_NE(plan_sort_key(seen[i]), col_unqual_a);
        EXPECT_NE(seen[i].get(), seen[u_idx].get());
      }
    }
  }

  // 4. Non-shadowed join still shares OrderDfsa cache entries across
  //    unqualified `Col("", "a")`, qualified `Col("t1", "a")`, and EC
  //    `Col("t2", "d")` inside one search.
  {
    const auto seen = run_single_search(
        /*with_shadow=*/false, /*with_ec=*/true,
        /*t1_first=*/true, {col_qual_t1a, col_unqual_a, col_qual_t2d});
    ASSERT_EQ(seen.size(), 3U);
    ASSERT_NE(seen[0], nullptr);
    ASSERT_NE(seen[1], nullptr);
    ASSERT_NE(seen[2], nullptr);
    EXPECT_EQ(seen[0].get(), seen[1].get());
    EXPECT_EQ(seen[0].get(), seen[2].get());
  }
}

TEST(CascadesTest,
     CdcDateShiftEmitsOverflowGuardedImpliedEdgeAndPreservesResidual) {
  auto eq_cols = [](const std::string& l, const std::string& r) {
    return BinaryExpressionExp(ColumnValueExp(l), BinaryOperation::kEquals,
                               ColumnValueExp(r));
  };
  Memo m;
  m.SetTableSchemas({
      {"d1", Schema("d1", {Column("k", ValueType::kInt64),
                           Column("dt", ValueType::kDate)})},
      {"d3", Schema("d3", {Column("k", ValueType::kInt64),
                           Column("dt", ValueType::kDate)})},
      {"w", Schema("w", {Column("k", ValueType::kInt64)})},
  });
  m.SetRelationRows({{"d1", 100.0}, {"d3", 100.0}, {"w", 10.0}});
  ASSERT_SUCCESS(m.TryBuild({"d1", "d3", "w"}, {}).GetStatus());
  const GroupId gd1 = m.EnsureGroup({"d1"});
  const GroupId gd3 = m.EnsureGroup({"d3"});
  const GroupId gw = m.EnsureGroup({"w"});
  const GroupId g1w = m.EnsureDerivedGroup({"d1", "w"}, "j1w");
  ASSERT_TRUE(m.AddExpression(g1w, m.NewJoin(gd1, gw, eq_cols("d1.k", "w.k"))));

  // Pure inner block: d3.dt > d1.dt + INTERVAL 5 day emits a total implied
  // binary edge on {d1, d3} while keeping the original throwing predicate in
  // the residual over all 3 relations.
  const Expression shift_pred = BinaryExpressionExp(
      ColumnValueExp("d3.dt"), BinaryOperation::kGreaterThan,
      BinaryExpressionExp(
          ColumnValueExp("d1.dt"), BinaryOperation::kAdd,
          ConstantValueExp(Value::Interval(IntervalValue{.days = 5}))));
  const Expression top_pred = BinaryExpressionExp(
      eq_cols("d1.k", "d3.k"), BinaryOperation::kAnd, shift_pred);
  const GroupId gtop = m.EnsureDerivedGroup({"d1", "d3", "w"}, "jtop");
  ASSERT_TRUE(m.AddExpression(gtop, m.NewJoin(g1w, gd3, top_pred)));

  std::vector<Expression> preds;
  const auto cdc = m.GenerateCdcForRoot(gtop, {"d1", "d3", "w"}, {}, &preds);

  ASSERT_TRUE(cdc.has_value());
  bool saw_implied_d1_d3 = false;
  bool saw_original_residual = false;
  const Schema pair_sc = Schema("d1", {Column("dt", ValueType::kDate)}) +
                         Schema("d3", {Column("dt", ValueType::kDate)});
  for (const join_order::CdcEdge& ce : *cdc) {
    if (ce.pred_id >= preds.size() || !preds[ce.pred_id]) {
      continue;
    }
    const Expression& p = preds[ce.pred_id];
    if (!ce.residual && ce.ses.PopCount() == 2 && ce.ses.Test(0) &&
        ce.ses.Test(1) && !ExprStructEquals(p, eq_cols("d1.k", "d3.k"))) {
      saw_implied_d1_d3 = true;
      EXPECT_TRUE(rule_detail::SafePlannerExpression(m, p)) << p->ToString();
      // Normal in-range match and non-match.
      EXPECT_EQ(
          p->Evaluate(Row({Value::DateFromDays(10), Value::DateFromDays(20)}),
                      pair_sc),
          Value(int64_t{1}));
      EXPECT_EQ(
          p->Evaluate(Row({Value::DateFromDays(10), Value::DateFromDays(15)}),
                      pair_sc),
          Value(int64_t{0}));
      // Overflowing d1 (kDateMaxDays) MUST evaluate to TRUE (even if d3 is
      // NULL) so the original residual runs if later joins keep the row.
      EXPECT_EQ(p->Evaluate(Row({Value::DateFromDays(kDateMaxDays),
                                 Value::DateFromDays(0)}),
                            pair_sc),
                Value(int64_t{1}));
      EXPECT_EQ(p->Evaluate(Row({Value::DateFromDays(kDateMaxDays), Value()}),
                            pair_sc),
                Value(int64_t{1}));
      // NULL d1 stays NULL (dropped cleanly, never throws).
      EXPECT_TRUE(p->Evaluate(Row({Value(), Value::DateFromDays(20)}), pair_sc)
                      .IsNull());
    }
    if (ce.residual && ce.tes.PopCount() == 3 &&
        ExprStructEquals(p, shift_pred)) {
      saw_original_residual = true;
    }
  }
  EXPECT_TRUE(saw_implied_d1_d3);
  EXPECT_TRUE(saw_original_residual);

  // Underflow variant (d1.dt - INTERVAL 5 day) keeps kDateMinDays surviving.
  const Expression sub_pred = BinaryExpressionExp(
      ColumnValueExp("d3.dt"), BinaryOperation::kLessThan,
      BinaryExpressionExp(
          ColumnValueExp("d1.dt"), BinaryOperation::kSubtract,
          ConstantValueExp(Value::Interval(IntervalValue{.days = 5}))));
  const GroupId gsub = m.EnsureDerivedGroup({"d1", "d3", "w"}, "jtop_sub");
  ASSERT_TRUE(m.AddExpression(
      gsub, m.NewJoin(g1w, gd3,
                      BinaryExpressionExp(eq_cols("d1.k", "d3.k"),
                                          BinaryOperation::kAnd, sub_pred))));
  std::vector<Expression> sub_preds;
  const auto sub_cdc =
      m.GenerateCdcForRoot(gsub, {"d1", "d3", "w"}, {}, &sub_preds);
  ASSERT_TRUE(sub_cdc.has_value());
  bool saw_sub_implied = false;
  for (const join_order::CdcEdge& ce : *sub_cdc) {
    if (!ce.residual && ce.pred_id < sub_preds.size() &&
        sub_preds[ce.pred_id] && ce.ses.PopCount() == 2 && ce.ses.Test(0) &&
        ce.ses.Test(1) &&
        !ExprStructEquals(sub_preds[ce.pred_id], eq_cols("d1.k", "d3.k"))) {
      saw_sub_implied = true;
      EXPECT_EQ(sub_preds[ce.pred_id]->Evaluate(
                    Row({Value::DateFromDays(kDateMinDays), Value()}), pair_sc),
                Value(int64_t{1}));
      EXPECT_EQ(
          sub_preds[ce.pred_id]->Evaluate(
              Row({Value::DateFromDays(10), Value::DateFromDays(10)}), pair_sc),
          Value(int64_t{0}));
    }
  }
  EXPECT_TRUE(saw_sub_implied);

  // Never split across a descendant LEFT OUTER JOIN (`cur_has_non_inner`).
  const GroupId glo = m.EnsureDerivedGroup({"d1", "w"}, "jlo");
  ASSERT_TRUE(m.AddExpression(
      glo, Memo::NewOuterJoin(gd1, gw, eq_cols("d1.k", "w.k"), 0)));
  const GroupId glo_top = m.EnsureDerivedGroup({"d1", "d3", "w"}, "jlo_top");
  ASSERT_TRUE(m.AddExpression(glo_top, m.NewJoin(glo, gd3, top_pred)));
  std::vector<Expression> lo_preds;
  const auto lo_cdc =
      m.GenerateCdcForRoot(glo_top, {"d1", "d3", "w"}, {}, &lo_preds);
  ASSERT_TRUE(lo_cdc.has_value());
  for (const join_order::CdcEdge& ce : *lo_cdc) {
    if (ce.kind == JoinKind::kInner) {
      EXPECT_TRUE(ce.tes.Test(2));
    }
  }

  // End-to-end SQL parity: an overflowing/underflowing DATE row filtered out
  // by an inner join must NOT throw, while a surviving row MUST throw even when
  // d3.dt is NULL (including across PlanCache replay).
  if (GoogleSqlFrontend::Available()) {
    const std::string db_name = "cdc_date_ovf_" + RandomString();
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(db_name));
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    SqlEngine engine(*db);
    auto exec_dml = [&](TransactionContext& ctx, const std::string& stmt) {
      auto r = engine.Execute(ctx, stmt);
      ASSERT_TRUE(r.HasValue()) << stmt << ": " << engine.LastError();
      (void)r.Value().Drain();
      ASSERT_SUCCESS(r.Value().GetStatus()) << stmt;
    };
    auto expect_fails = [&](const std::string& stmt) {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto r = engine.Execute(ro, stmt);
      bool failed = !r.HasValue();
      if (!failed) {
        (void)r.Value().Drain();
        failed = !r.Value().GetStatus().ok();
      }
      EXPECT_TRUE(failed) << stmt;
      ASSERT_SUCCESS(ro.Abort());
    };
    {
      TransactionContext tx = db->BeginContext();
      ASSERT_NO_FATAL_FAILURE(
          exec_dml(tx, "CREATE TABLE d1 (k INT64, dt DATE)"));
      ASSERT_NO_FATAL_FAILURE(
          exec_dml(tx, "CREATE TABLE d3 (k INT64, dt DATE)"));
      ASSERT_NO_FATAL_FAILURE(exec_dml(tx, "CREATE TABLE w (k INT64)"));
      ASSERT_NO_FATAL_FAILURE(exec_dml(tx, "CREATE TABLE p (k INT64)"));
      ASSERT_NO_FATAL_FAILURE(
          exec_dml(tx,
                   "INSERT INTO d1 VALUES "
                   "(1, DATE '1970-01-01' + INTERVAL 11000000 day), "
                   "(2, DATE '9999-12-31'), "
                   "(3, NULL), "
                   "(4, DATE '2020-01-01'), "
                   "(5, DATE '1970-01-01' - INTERVAL 11000000 day)"));
      ASSERT_NO_FATAL_FAILURE(exec_dml(tx,
                                       "INSERT INTO d3 VALUES "
                                       "(1, NULL), "
                                       "(2, DATE '9999-12-31'), "
                                       "(3, DATE '2020-01-10'), "
                                       "(4, DATE '2020-01-10'), "
                                       "(5, NULL)"));
      // w contains only k=2,3,4 (filtering out k=1 overflow and k=5 underflow).
      ASSERT_NO_FATAL_FAILURE(
          exec_dml(tx, "INSERT INTO w VALUES (2), (3), (4)"));
      ASSERT_SUCCESS(tx.PreCommit());
    }

    const std::string sql =
        "SELECT d1.k FROM d1 "
        "JOIN w ON d1.k = w.k "
        "JOIN d3 ON d1.k = d3.k "
        "LEFT OUTER JOIN p ON d1.k = p.k "
        "WHERE d3.dt > d1.dt + INTERVAL 5 day";
    const std::string sql_sub =
        "SELECT d1.k FROM d1 "
        "JOIN w ON d1.k = w.k "
        "JOIN d3 ON d1.k = d3.k "
        "LEFT OUTER JOIN p ON d1.k = p.k "
        "WHERE d3.dt < d1.dt - INTERVAL 5 day";
    for (int iter = 0; iter < 2; ++iter) {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res_ok = engine.Execute(ro, sql);
      ASSERT_TRUE(res_ok.HasValue()) << engine.LastError();
      const std::vector<Row> rows_ok = res_ok.Value().Collect();
      ASSERT_SUCCESS(res_ok.Value().GetStatus());
      ASSERT_EQ(rows_ok.size(), 1U);
      EXPECT_EQ(rows_ok[0][0], Value(int64_t{4}));
      ASSERT_SUCCESS(ro.Abort());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res_exp = engine.Execute(ro, "EXPLAIN " + sql);
      ASSERT_TRUE(res_exp.HasValue()) << engine.LastError();
      std::string plan_text;
      for (const Row& r : res_exp.Value().Collect()) {
        if (r.Count() > 0) {
          plan_text += r[0].AsString();
          plan_text.push_back('\n');
        }
      }
      EXPECT_NE(plan_text.find("(d3.dt - d1.dt) > 5"), std::string::npos)
          << plan_text;
      EXPECT_NE(plan_text.find("d1.dt + INTERVAL 5 day"), std::string::npos)
          << plan_text;
      ASSERT_SUCCESS(ro.Abort());
    }
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res_sub = engine.Execute(ro, sql_sub);
      ASSERT_TRUE(res_sub.HasValue()) << engine.LastError();
      const std::vector<Row> rows_sub = res_sub.Value().Collect();
      ASSERT_SUCCESS(res_sub.Value().GetStatus());
      EXPECT_TRUE(rows_sub.empty());
      ASSERT_SUCCESS(ro.Abort());
    }

    // Insert k=1 (overflow with NULL d3.dt) -> sql throws; sql_sub still ok.
    {
      TransactionContext tx2 = db->BeginContext();
      ASSERT_NO_FATAL_FAILURE(exec_dml(tx2, "INSERT INTO w VALUES (1)"));
      ASSERT_SUCCESS(tx2.PreCommit());
    }
    expect_fails(sql);

    // Insert k=5 (underflow with NULL d3.dt) -> sql_sub throws.
    {
      TransactionContext tx3 = db->BeginContext();
      ASSERT_NO_FATAL_FAILURE(exec_dml(tx3, "INSERT INTO w VALUES (5)"));
      ASSERT_SUCCESS(tx3.PreCommit());
    }
    expect_fails(sql_sub);
  }
}

TEST(CascadesTest, SpecializedDiscriminatedUnionAllCtePushesFilterBelowJoin) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend unavailable";
  }
  const std::string db_name = "cte_spec_push_" + RandomString(12);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  SqlEngine engine(*db);
  auto exec_dml = [&](TransactionContext& tx, std::string_view sql) {
    auto r = engine.Execute(tx, sql);
    ASSERT_TRUE(r.HasValue()) << engine.LastError() << " for " << sql;
    (void)r.Value().Collect();
    ASSERT_SUCCESS(r.Value().GetStatus()) << sql;
  };
  {
    TransactionContext tx = db->BeginContext();
    ASSERT_NO_FATAL_FAILURE(
        exec_dml(tx, "CREATE TABLE c (c_sk INT64 PRIMARY KEY, c_id INT64)"));
    ASSERT_NO_FATAL_FAILURE(
        exec_dml(tx, "CREATE TABLE s (s_csk INT64, s_dsk INT64, s_amt INT64)"));
    ASSERT_NO_FATAL_FAILURE(
        exec_dml(tx, "CREATE TABLE w (w_csk INT64, w_dsk INT64, w_amt INT64)"));
    ASSERT_NO_FATAL_FAILURE(
        exec_dml(tx, "CREATE TABLE d (d_sk INT64, d_year INT64)"));
    ASSERT_NO_FATAL_FAILURE(
        exec_dml(tx, "INSERT INTO c VALUES (1, 100), (2, 200)"));
    ASSERT_NO_FATAL_FAILURE(exec_dml(
        tx,
        "INSERT INTO d VALUES (10, 1999), (20, 2000), (30, 2001), (99, 0)"));
    ASSERT_NO_FATAL_FAILURE(
        exec_dml(tx,
                 "INSERT INTO s VALUES (1, 10, 50), (1, 20, 70), "
                 "(2, 10, 10), (2, 999, 5)"));
    ASSERT_NO_FATAL_FAILURE(exec_dml(
        tx, "INSERT INTO w VALUES (1, 10, 5), (1, 20, 80), (2, 30, 9)"));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  auto query_rows = [&](std::string_view sql) {
    TransactionContext ro = db->BeginReadOnlyContext();
    auto r = engine.Execute(ro, sql);
    EXPECT_TRUE(r.HasValue()) << engine.LastError() << " for " << sql;
    std::vector<Row> rows;
    if (r.HasValue()) {
      rows = r.Value().Collect();
      EXPECT_SUCCESS(r.Value().GetStatus()) << sql;
    }
    EXPECT_SUCCESS(ro.Abort());
    return rows;
  };
  auto explain = [&](std::string_view sql) {
    std::string out;
    for (const Row& r : query_rows("EXPLAIN " + std::string(sql))) {
      if (r.Count() > 0) {
        out += r[0].AsString();
        out.push_back('\n');
      }
    }
    return out;
  };

  // Inner-join + GROUP BY discriminated UNION ALL CTE: d_year = 1999 / 2000
  // must push all the way down into the `d` scan instead of stopping above
  // HashJoin as `Selection: (__cte_sp_...d_year = ...)`. MAX never raises, so
  // the branches may be specialized; SUM could overflow (see below).
  constexpr std::string_view kInnerSql =
      "WITH yt AS ("
      "  SELECT c_id, d_year AS dyear, MAX(s_amt) AS total, 's' AS kind "
      "  FROM c, s, d WHERE c_sk = s_csk AND s_dsk = d_sk "
      "  GROUP BY c_id, d_year "
      "  UNION ALL "
      "  SELECT c_id, d_year AS dyear, MAX(w_amt) AS total, 'w' AS kind "
      "  FROM c, w, d WHERE c_sk = w_csk AND w_dsk = d_sk "
      "  GROUP BY c_id, d_year"
      ") "
      "SELECT a.c_id, a.total, b.total "
      "FROM yt a, yt b "
      "WHERE a.c_id = b.c_id AND a.kind = 's' AND b.kind = 'w' "
      "  AND a.dyear = 1999 AND b.dyear = 2000 "
      "ORDER BY a.c_id";
  const std::string inner_plan = explain(kInnerSql);
  EXPECT_NE(inner_plan.find("__cte_sp_"), std::string::npos) << inner_plan;
  EXPECT_EQ(inner_plan.find("Selection: (__cte_sp_"), std::string::npos)
      << inner_plan;
  EXPECT_NE(inner_plan.find("peek: [d_year = 1999]"), std::string::npos)
      << inner_plan;
  EXPECT_NE(inner_plan.find("peek: [d_year = 2000]"), std::string::npos)
      << inner_plan;
  const std::vector<Row> inner_rows = query_rows(kInnerSql);
  ASSERT_EQ(inner_rows.size(), 1U);
  EXPECT_EQ(inner_rows[0][0], Value(int64_t{100}));
  EXPECT_EQ(inner_rows[0][1], Value(int64_t{50}));
  EXPECT_EQ(inner_rows[0][2], Value(int64_t{80}));

  // With SUM the pruned branch groups could overflow, so the CTE keeps its
  // full UNION ALL (no `__cte_sp_` specialization) yet returns the same rows.
  std::string sum_inner(kInnerSql);
  for (size_t pos = 0; (pos = sum_inner.find("MAX(", pos)) != std::string::npos;
       pos += 4) {
    sum_inner.replace(pos, 4, "SUM(");
  }
  const std::string sum_inner_plan = explain(sum_inner);
  EXPECT_EQ(sum_inner_plan.find("__cte_sp_"), std::string::npos)
      << sum_inner_plan;
  const std::vector<Row> sum_inner_rows = query_rows(sum_inner);
  ASSERT_EQ(sum_inner_rows.size(), 1U);
  EXPECT_EQ(sum_inner_rows[0], inner_rows[0]);

  // Non-null-rejecting predicate on the nullable side of a LEFT JOIN must stay
  // above the outer join and preserve unmatched rows (s.s_dsk = 999).
  constexpr std::string_view kLeftNullSql =
      "WITH yt AS ("
      "  SELECT c_id, d_year AS dyear, SUM(s_amt) AS total, 's' AS kind "
      "  FROM c JOIN s ON c_sk = s_csk LEFT OUTER JOIN d ON s_dsk = d_sk "
      "  GROUP BY c_id, d_year "
      "  UNION ALL "
      "  SELECT c_id, d_year AS dyear, SUM(w_amt) AS total, 'w' AS kind "
      "  FROM c JOIN w ON c_sk = w_csk LEFT OUTER JOIN d ON w_dsk = d_sk "
      "  GROUP BY c_id, d_year"
      ") "
      "SELECT a.c_id, a.total FROM yt a, yt b "
      "WHERE a.kind = 's' AND b.kind = 'w' "
      "  AND a.dyear IS NULL AND b.dyear = 2001 "
      "ORDER BY a.c_id";
  const std::string left_null_plan = explain(kLeftNullSql);
  EXPECT_EQ(left_null_plan.find("Selection: (IS NULL d.d_year)"),
            std::string::npos)
      << left_null_plan;
  const std::vector<Row> left_null_rows = query_rows(kLeftNullSql);
  ASSERT_EQ(left_null_rows.size(), 1U);
  EXPECT_EQ(left_null_rows[0][0], Value(int64_t{200}));
  EXPECT_EQ(left_null_rows[0][1], Value(int64_t{5}));

  // Null-rejecting predicate on the nullable side of a LEFT JOIN preserves
  // inner-join semantics and excludes unmatched rows.
  constexpr std::string_view kLeftEqSql =
      "WITH yt AS ("
      "  SELECT c_id, d_year AS dyear, SUM(s_amt) AS total, 's' AS kind "
      "  FROM c JOIN s ON c_sk = s_csk LEFT OUTER JOIN d ON s_dsk = d_sk "
      "  GROUP BY c_id, d_year "
      "  UNION ALL "
      "  SELECT c_id, d_year AS dyear, SUM(w_amt) AS total, 'w' AS kind "
      "  FROM c JOIN w ON c_sk = w_csk LEFT OUTER JOIN d ON w_dsk = d_sk "
      "  GROUP BY c_id, d_year"
      ") "
      "SELECT a.c_id, a.total FROM yt a, yt b "
      "WHERE a.c_id = b.c_id AND a.kind = 's' AND b.kind = 'w' "
      "  AND a.dyear = 1999 AND b.dyear = 2000";
  const std::vector<Row> left_eq_rows = query_rows(kLeftEqSql);
  ASSERT_EQ(left_eq_rows.size(), 1U);
  EXPECT_EQ(left_eq_rows[0][0], Value(int64_t{100}));
  EXPECT_EQ(left_eq_rows[0][1], Value(int64_t{50}));

  // FULL OUTER JOIN with non-null-rejecting IS NULL predicate must preserve
  // unmatched rows on both sides without pushing IS NULL below the join.
  constexpr std::string_view kFullNullSql =
      "WITH yt AS ("
      "  SELECT s_amt AS amt, d_year AS dyear, 's' AS kind "
      "  FROM s FULL OUTER JOIN d ON s_dsk = d_sk "
      "  UNION ALL "
      "  SELECT w_amt AS amt, d_year AS dyear, 'w' AS kind "
      "  FROM w FULL OUTER JOIN d ON w_dsk = d_sk"
      ") "
      "SELECT a.amt, b.dyear FROM yt a, yt b "
      "WHERE a.kind = 's' AND b.kind = 'w' "
      "  AND a.dyear IS NULL AND b.dyear = 2000";
  const std::vector<Row> full_null_rows = query_rows(kFullNullSql);
  ASSERT_EQ(full_null_rows.size(), 1U);
  EXPECT_EQ(full_null_rows[0][0], Value(int64_t{5}));
  EXPECT_EQ(full_null_rows[0][1], Value(int64_t{2000}));

  // Throwing predicate on d_year must stay above the join: `d` contains an
  // unmatched row (99, 0) that would raise division-by-zero if pushed into the
  // `d` scan before joining with `s`.
  constexpr std::string_view kThrowingSql =
      "WITH yt AS ("
      "  SELECT c_id, d_year AS dyear, SUM(s_amt) AS total, 's' AS kind "
      "  FROM c, s, d WHERE c_sk = s_csk AND s_dsk = d_sk "
      "  GROUP BY c_id, d_year "
      "  UNION ALL "
      "  SELECT c_id, d_year AS dyear, SUM(w_amt) AS total, 'w' AS kind "
      "  FROM c, w, d WHERE c_sk = w_csk AND w_dsk = d_sk "
      "  GROUP BY c_id, d_year"
      ") "
      "SELECT a.c_id, a.total FROM yt a, yt b "
      "WHERE a.c_id = b.c_id AND a.kind = 's' AND b.kind = 'w' "
      "  AND DIV(1999, a.dyear) = 1 AND b.dyear = 2000";
  const std::string throwing_plan = explain(kThrowingSql);
  EXPECT_EQ(throwing_plan.find("Selection: (DIV(1999, d.d_year)"),
            std::string::npos)
      << throwing_plan;
  const std::vector<Row> throwing_rows = query_rows(kThrowingSql);
  ASSERT_EQ(throwing_rows.size(), 1U);
  EXPECT_EQ(throwing_rows[0][0], Value(int64_t{100}));
  EXPECT_EQ(throwing_rows[0][1], Value(int64_t{50}));
}

TEST(CascadesTest, UniqueSemiToInnerRejectsShadowedAndAmbiguousOutputColumns) {
  auto eq_col = [](const char* lrel, const char* lcol, const char* rrel,
                   const char* rcol) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(lrel, lcol)),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName(rrel, rcol)));
  };

  // 1. GROUP BY t.k with `t.k AS a, SUM(t.v) AS k` (explicit output_schema):
  //    joining on `o.x = k` or `o.x = t.k` must NOT fire (even when raw `t.k`
  //    is present in candidate_keys), while joining on `o.x = a` (the actual
  //    non-shadowing aliased group key) may fire.
  for (const bool qualified : {false, true}) {
    for (const bool wrap_sel : {false, true}) {
      Memo m;
      (void)m.Build({"o", "t"});
      m.SetTableSchemas({{"o", Schema("o", {Column("x", ValueType::kInt64)})},
                         {"t", Schema("t", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})}});
      const GroupId go = m.EnsureGroup({"o"});
      const GroupId gt = m.EnsureGroup({"t"});
      const GroupId agg = m.EnsureDerivedGroup({"t"}, "t_agg_shadow");
      const Schema agg_sc(
          "", {Column("a", ValueType::kInt64), Column("k", ValueType::kInt64)});
      ASSERT_TRUE(m.AddExpression(
          agg,
          LogicalExpression{
              .operation = LogicalOperator::kAggregation,
              .children = {gt},
              .target_list = {
                  NamedExpression("a", ColumnValueExp(ColumnName("t", "k"))),
                  NamedExpression(
                      "k", AggregateExpressionExp(
                               AggregationType::kSum,
                               ColumnValueExp(ColumnName("t", "v")), false))},
              .output_schema = agg_sc,
              .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
      GroupId rhs = agg;
      if (wrap_sel) {
        rhs = m.EnsureDerivedGroup({"t"}, "t_sel_shadow");
        ASSERT_TRUE(m.AddExpression(
            rhs, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {agg},
                                   .predicate = BinaryExpressionExp(
                                       ColumnValueExp(ColumnName("", "k")),
                                       BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(int64_t{0}))),
                                   .output_schema = agg_sc}));
      }
      const GroupId semi = m.EnsureDerivedGroup({"o", "t"}, "semi_shadow");
      ASSERT_TRUE(m.AddExpression(
          semi, LogicalExpression{
                    .operation = LogicalOperator::kSemiJoin,
                    .children = {go, rhs},
                    .predicate = eq_col("o", "x", qualified ? "t" : "", "k")}));

      SearchEngine search(std::move(m), RuleSet::Default());
      search.ExploreForTest(semi);

      EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"))
          << "qualified=" << qualified << " wrap_sel=" << wrap_sel;
    }
  }
  {
    Memo m;
    (void)m.Build({"o", "t"});
    m.SetTableSchemas({{"o", Schema("o", {Column("x", ValueType::kInt64)})},
                       {"t", Schema("t", {Column("k", ValueType::kInt64),
                                          Column("v", ValueType::kInt64)})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId agg = m.EnsureDerivedGroup({"t"}, "t_agg_alias_ok");
    ASSERT_TRUE(m.AddExpression(
        agg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gt},
            .target_list = {
                NamedExpression("a", ColumnValueExp(ColumnName("t", "k"))),
                NamedExpression(
                    "k", AggregateExpressionExp(
                             AggregationType::kSum,
                             ColumnValueExp(ColumnName("t", "v")), false))},
            .output_schema = Schema("", {Column("a", ValueType::kInt64),
                                         Column("k", ValueType::kInt64)}),
            .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}}));
    const GroupId semi = m.EnsureDerivedGroup({"o", "t"}, "semi_alias_ok");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {go, agg},
                                .predicate = eq_col("o", "x", "", "a")}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);

    EXPECT_TRUE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  }

  // 2. Renamed column `t.k AS a, t.v AS k` (without or with output_schema)
  //    must NOT bind `o.x = k` or `o.x = t.k` to raw `t.k` CK.
  for (const bool with_schema : {false, true}) {
    for (const bool qualified : {false, true}) {
      Memo m;
      (void)m.Build({"o", "t"});
      m.SetTableSchemas({{"o", Schema("o", {Column("x", ValueType::kInt64)})},
                         {"t", Schema("t", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})}});
      const GroupId go = m.EnsureGroup({"o"});
      const GroupId gt = m.EnsureGroup({"t"});
      const GroupId agg = m.EnsureDerivedGroup({"t"}, "t_agg_swap");
      LogicalExpression agg_expr{
          .operation = LogicalOperator::kAggregation,
          .children = {gt},
          .target_list = {
              NamedExpression("a", ColumnValueExp(ColumnName("t", "k"))),
              NamedExpression("k", ColumnValueExp(ColumnName("t", "v")))},
          .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}};
      if (with_schema) {
        agg_expr.output_schema = Schema("", {Column("a", ValueType::kInt64),
                                             Column("k", ValueType::kInt64)});
      }
      ASSERT_TRUE(m.AddExpression(agg, std::move(agg_expr)));
      const GroupId semi = m.EnsureDerivedGroup({"o", "t"}, "semi_swap");
      ASSERT_TRUE(m.AddExpression(
          semi, LogicalExpression{
                    .operation = LogicalOperator::kSemiJoin,
                    .children = {go, agg},
                    .predicate = eq_col("o", "x", qualified ? "t" : "", "k")}));

      SearchEngine search(std::move(m), RuleSet::Default());
      search.ExploreForTest(semi);

      EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"))
          << "with_schema=" << with_schema << " qualified=" << qualified;
    }
  }

  // 3. Duplicate output column name `t.k AS k, SUM(t.v) AS k` (both bare and
  //    qualified predicates) must fail closed as ambiguous.
  for (const bool with_schema : {false, true}) {
    for (const bool qualified : {false, true}) {
      Memo m;
      (void)m.Build({"o", "t"});
      m.SetTableSchemas({{"o", Schema("o", {Column("x", ValueType::kInt64)})},
                         {"t", Schema("t", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})}});
      const GroupId go = m.EnsureGroup({"o"});
      const GroupId gt = m.EnsureGroup({"t"});
      const GroupId agg = m.EnsureDerivedGroup({"t"}, "t_agg_dup");
      LogicalExpression agg_expr{
          .operation = LogicalOperator::kAggregation,
          .children = {gt},
          .target_list = {
              NamedExpression("k", ColumnValueExp(ColumnName("t", "k"))),
              NamedExpression(
                  "k", AggregateExpressionExp(
                           AggregationType::kSum,
                           ColumnValueExp(ColumnName("t", "v")), false))},
          .grouping_sets = {ColumnValueExp(ColumnName("t", "k"))}};
      if (with_schema) {
        agg_expr.output_schema =
            Schema("", {Column(ColumnName("t", "k"), ValueType::kInt64),
                        Column("k", ValueType::kInt64)});
      }
      ASSERT_TRUE(m.AddExpression(agg, std::move(agg_expr)));
      const GroupId semi = m.EnsureDerivedGroup({"o", "t"}, "semi_dup");
      ASSERT_TRUE(m.AddExpression(
          semi, LogicalExpression{
                    .operation = LogicalOperator::kSemiJoin,
                    .children = {go, agg},
                    .predicate = eq_col("o", "x", qualified ? "t" : "", "k")}));

      SearchEngine search(std::move(m), RuleSet::Default());
      search.ExploreForTest(semi);

      EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"))
          << "with_schema=" << with_schema << " qualified=" << qualified;
    }
  }

  // 4. Keyless aggregate `COUNT(*) AS k` must reject qualified `o.x = t.k`
  //    (not an output of the aggregate) while still permitting bare `o.x = k`.
  for (const bool qualified : {false, true}) {
    Memo m;
    (void)m.Build({"o", "t"});
    m.SetTableSchemas({{"o", Schema("o", {Column("x", ValueType::kInt64)})},
                       {"t", Schema("t", {Column("k", ValueType::kInt64)})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId agg = m.EnsureDerivedGroup({"t"}, "t_scalar_shadow");
    ASSERT_TRUE(m.AddExpression(
        agg,
        LogicalExpression{
            .operation = LogicalOperator::kAggregation,
            .children = {gt},
            .target_list = {NamedExpression(
                "k", AggregateExpressionExp(AggregationType::kCount,
                                            ConstantValueExp(Value(int64_t{1})),
                                            false))},
            .output_schema = Schema("", {Column("k", ValueType::kInt64)})}));
    const GroupId semi = m.EnsureDerivedGroup({"o", "t"}, "semi_scalar_k");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{
                  .operation = LogicalOperator::kSemiJoin,
                  .children = {go, agg},
                  .predicate = eq_col("o", "x", qualified ? "t" : "", "k")}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);

    EXPECT_EQ(search.AppliedRuleNames().contains("unique_semi_to_inner"),
              !qualified)
        << "qualified=" << qualified;
  }

  // 5. Projection renaming `t.k AS a, t.v AS k` over PK table must not bind
  //    `o.x = k` or `o.x = t.k` even when explicit output_schema has `[a, k]`.
  for (const bool qualified : {false, true}) {
    Memo m;
    (void)m.Build({"o", "t"});
    m.SetTableSchemas(
        {{"o", Schema("o", {Column("x", ValueType::kInt64)})},
         {"t", Schema("t", {Column("k", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey)),
                            Column("v", ValueType::kInt64)})}});
    const GroupId go = m.EnsureGroup({"o"});
    const GroupId gt = m.EnsureGroup({"t"});
    const GroupId proj = m.EnsureDerivedGroup({"t"}, "t_proj_shadow");
    ASSERT_TRUE(m.AddExpression(
        proj,
        LogicalExpression{
            .operation = LogicalOperator::kProjection,
            .children = {gt},
            .target_list = {
                NamedExpression("a", ColumnValueExp(ColumnName("t", "k"))),
                NamedExpression("k", ColumnValueExp(ColumnName("t", "v")))},
            .output_schema = Schema("", {Column("a", ValueType::kInt64),
                                         Column("k", ValueType::kInt64)})}));
    const GroupId semi = m.EnsureDerivedGroup({"o", "t"}, "semi_proj_shadow");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{
                  .operation = LogicalOperator::kSemiJoin,
                  .children = {go, proj},
                  .predicate = eq_col("o", "x", qualified ? "t" : "", "k")}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);

    EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"))
        << "qualified=" << qualified;
  }
}

TEST(CascadesTest,
     ResolveGroupSchemaRejectsBaseFallbackForSchemaChangingOperators) {
  auto eq_lr = []() {
    return BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k")),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName("r", "k")));
  };
  auto make_base = [](Memo& m, GroupId& gl, GroupId& gr) {
    (void)m.Build({"l", "r"});
    m.SetTableSchemas(
        {{"l", Schema("l", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})},
         {"r", Schema("r", {Column("k", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    gl = m.EnsureGroup({"l"});
    gr = m.EnsureGroup({"r"});
  };
  const auto make_op = [](Memo& m, LogicalOperator op, GroupId gl) {
    LogicalExpression ex{.operation = op};
    switch (op) {
      case LogicalOperator::kProjection:
        ex.children = {gl};
        ex.target_list = {
            NamedExpression("k", ColumnValueExp(ColumnName("l", "k")))};
        break;
      case LogicalOperator::kAggregation:
        ex.children = {gl};
        ex.target_list = {
            NamedExpression("k", ColumnValueExp(ColumnName("l", "k")))};
        ex.grouping_sets = {ColumnValueExp(ColumnName("l", "k"))};
        break;
      case LogicalOperator::kWindow:
      case LogicalOperator::kUnnest:
        ex.children = {gl};
        break;
      case LogicalOperator::kApply: {
        const GroupId gdummy = m.EnsureDerivedGroup({}, "dummy");
        (void)m.AddExpression(
            gdummy,
            LogicalExpression{.operation = LogicalOperator::kDummyScan});
        ex.children = {gl, gdummy};
        break;
      }
      case LogicalOperator::kCteConsumer:
        ex.children = {gl};
        ex.table = "l";
        break;
      default:
        break;
    }
    return ex;
  };

  // 1. All schema-changing single-rel LHS operators without output_schema must
  //    not fall back to table_schemas["l"] in unique_semi_to_inner (including
  //    when wrapped in a pass-through kSelection).
  for (const LogicalOperator op :
       {LogicalOperator::kProjection, LogicalOperator::kAggregation,
        LogicalOperator::kWindow, LogicalOperator::kUnnest,
        LogicalOperator::kApply, LogicalOperator::kCteConsumer}) {
    for (const bool wrap_sel : {false, true}) {
      Memo m;
      GroupId gl = kInvalidGroup;
      GroupId gr = kInvalidGroup;
      make_base(m, gl, gr);
      const GroupId lhs_op = m.EnsureDerivedGroup({"l"}, "l_op");
      ASSERT_TRUE(m.AddExpression(lhs_op, make_op(m, op, gl)));
      GroupId lhs = lhs_op;
      if (wrap_sel) {
        lhs = m.EnsureDerivedGroup({"l"}, "l_sel");
        ASSERT_TRUE(m.AddExpression(
            lhs, LogicalExpression{.operation = LogicalOperator::kSelection,
                                   .children = {lhs_op},
                                   .predicate = BinaryExpressionExp(
                                       ColumnValueExp(ColumnName("l", "k")),
                                       BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(int64_t{0})))}));
      }
      const GroupId semi = m.EnsureDerivedGroup({"l", "r"}, "semi_lhs_op");
      ASSERT_TRUE(m.AddExpression(
          semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                  .children = {lhs, gr},
                                  .predicate = eq_lr()}));

      SearchEngine search(std::move(m), RuleSet::Default());
      search.ExploreForTest(semi);

      EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"))
          << "op=" << static_cast<int>(op) << " wrap_sel=" << wrap_sel;
    }
  }

  // 2. Explicit output_schema on kWindow (preserving the added window column)
  //    and pass-through kSelection(kScan) continue to fire.
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId win = m.EnsureDerivedGroup({"l"}, "l_win_typed");
    ASSERT_TRUE(m.AddExpression(
        win, LogicalExpression{.operation = LogicalOperator::kWindow,
                               .children = {gl},
                               .output_schema = Schema(
                                   "", {Column("k", ValueType::kInt64),
                                        Column("v", ValueType::kInt64),
                                        Column("rn", ValueType::kInt64)})}));
    const GroupId semi = m.EnsureDerivedGroup({"l", "r"}, "semi_win_typed");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {win, gr},
                                .predicate = eq_lr()}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);

    EXPECT_TRUE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
    const Memo& out = search.GetMemo();
    const bool keeps_3_cols = std::ranges::any_of(
        out.Get(semi).expressions, [](const LogicalExpression& ex) {
          return ex.operation == LogicalOperator::kProjection &&
                 ex.target_list.size() == 3U &&
                 ex.output_schema.ColumnCount() == 3U;
        });
    EXPECT_TRUE(keeps_3_cols);
  }
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId sel = m.EnsureDerivedGroup({"l"}, "l_sel_scan");
    ASSERT_TRUE(m.AddExpression(
        sel, LogicalExpression{.operation = LogicalOperator::kSelection,
                               .children = {gl},
                               .predicate = BinaryExpressionExp(
                                   ColumnValueExp(ColumnName("l", "k")),
                                   BinaryOperation::kGreaterThan,
                                   ConstantValueExp(Value(int64_t{0})))}));
    const GroupId semi = m.EnsureDerivedGroup({"l", "r"}, "semi_sel_scan");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {sel, gr},
                                .predicate = eq_lr()}));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);

    EXPECT_TRUE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  }

  // 3. full_outer_join_decomposition also calls ResolveGroupSchema and must
  //    skip a single-rel kWindow child with empty output_schema.
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId win = m.EnsureDerivedGroup({"l"}, "l_win_foj");
    ASSERT_TRUE(m.AddExpression(
        win, LogicalExpression{.operation = LogicalOperator::kWindow,
                               .children = {gl}}));
    const GroupId foj = m.EnsureDerivedGroup({"l", "r"}, "foj_win");
    ASSERT_TRUE(m.AddExpression(
        foj, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                               .children = {win, gr},
                               .predicate = eq_lr(),
                               .join_type = 2}));
    RuleSet rules;
    for (const auto& r : RuleSet::Default().Rules()) {
      if (r.Name() == "full_outer_join_decomposition") {
        rules.Add(r);
      }
    }

    SearchEngine search(std::move(m), rules);
    search.ExploreForTest(foj);

    EXPECT_FALSE(
        search.AppliedRuleNames().contains("full_outer_join_decomposition"));
  }

  // 4. kEmpty (0-child or wrapping schema-changing op), set ops (where later
  //    branches can widen types), empty groups, and mismatched kScan table
  //    names must all fail closed instead of falling back to table_schemas.
  auto expect_semi_blocked = [&](Memo& m, GroupId lhs, GroupId gr,
                                 const char* label) {
    const GroupId semi = m.EnsureDerivedGroup({"l", "r"}, label);
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {lhs, gr},
                                .predicate = eq_lr()}));
    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);
    EXPECT_FALSE(search.AppliedRuleNames().contains("unique_semi_to_inner"))
        << label;
  };
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId emp0 = m.EnsureDerivedGroup({"l"}, "l_empty_0");
    // Memo::AddExpression rejects 0-child kEmpty, and GroupHasSchemaChangingOp
    // fails closed on both empty groups and any 0-child kEmpty.
    EXPECT_FALSE(m.AddExpression(
        emp0, LogicalExpression{.operation = LogicalOperator::kEmpty}));
    expect_semi_blocked(m, emp0, gr, "semi_empty_0");
  }
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId proj = m.EnsureDerivedGroup({"l"}, "l_emp_proj");
    ASSERT_TRUE(
        m.AddExpression(proj, make_op(m, LogicalOperator::kProjection, gl)));
    const GroupId emp1 = m.EnsureDerivedGroup({"l"}, "l_empty_proj");
    ASSERT_TRUE(m.AddExpression(
        emp1, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                .children = {proj}}));
    expect_semi_blocked(m, emp1, gr, "semi_empty_proj");
  }
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId emp_scan = m.EnsureDerivedGroup({"l"}, "l_empty_scan");
    ASSERT_TRUE(m.AddExpression(
        emp_scan, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                    .children = {gl}}));
    const GroupId semi = m.EnsureDerivedGroup({"l", "r"}, "semi_empty_scan");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {emp_scan, gr},
                                .predicate = eq_lr()}));
    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);
    EXPECT_TRUE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  }
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId rhs_widen = m.EnsureDerivedGroup({"l"}, "l_widen");
    ASSERT_TRUE(m.AddExpression(
        rhs_widen,
        LogicalExpression{.operation = LogicalOperator::kProjection,
                          .children = {gl},
                          .target_list = {NamedExpression(
                              "k", ColumnValueExp(ColumnName("l", "k")))}}));
    const GroupId u = m.EnsureDerivedGroup({"l"}, "l_union");
    ASSERT_TRUE(m.AddExpression(
        u, LogicalExpression{.operation = LogicalOperator::kUnionAll,
                             .children = {gl, rhs_widen}}));
    expect_semi_blocked(m, u, gr, "semi_union");
  }
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId bare = m.EnsureDerivedGroup({"l"}, "l_no_exprs");
    expect_semi_blocked(m, bare, gr, "semi_no_exprs");
  }
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    m.SetTableSchemas(
        {{"l", Schema("other", {Column("k", ValueType::kInt64),
                                Column("v", ValueType::kInt64)})},
         {"r", Schema("r", {Column("k", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    const GroupId mismatch = m.EnsureDerivedGroup({"l"}, "l_scan_mismatch");
    ASSERT_TRUE(m.AddExpression(
        mismatch, LogicalExpression{.operation = LogicalOperator::kScan,
                                    .table = "other"}));
    expect_semi_blocked(m, mismatch, gr, "semi_scan_mismatch");
  }
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    m.SetTableSchemas(
        {{"l", Schema("L", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kInt64)})},
         {"r", Schema("r", {Column("k", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    const GroupId upper_scan = m.EnsureDerivedGroup({"l"}, "l_scan_upper");
    ASSERT_TRUE(m.AddExpression(
        upper_scan,
        LogicalExpression{.operation = LogicalOperator::kScan, .table = "L"}));
    const GroupId semi = m.EnsureDerivedGroup({"l", "r"}, "semi_scan_upper");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {upper_scan, gr},
                                .predicate = eq_lr()}));
    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);
    EXPECT_TRUE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  }
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId sampled_w = m.EnsureDerivedGroup({"l"}, "l_sample_weight");
    ASSERT_TRUE(m.AddExpression(
        sampled_w,
        LogicalExpression{.operation = LogicalOperator::kSample,
                          .children = {gl},
                          .sample_size = ConstantValueExp(Value(100.0)),
                          .sample_with_weight = true,
                          .sample_weight_alias = "w"}));
    expect_semi_blocked(m, sampled_w, gr, "semi_sample_with_weight");
  }
  {
    Memo m;
    GroupId gl = kInvalidGroup;
    GroupId gr = kInvalidGroup;
    make_base(m, gl, gr);
    const GroupId sampled = m.EnsureDerivedGroup({"l"}, "l_sample_noweight");
    ASSERT_TRUE(m.AddExpression(
        sampled,
        LogicalExpression{.operation = LogicalOperator::kSample,
                          .children = {gl},
                          .sample_size = ConstantValueExp(Value(100.0)),
                          .sample_with_weight = false}));
    const GroupId semi = m.EnsureDerivedGroup({"l", "r"}, "semi_sample");
    ASSERT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {sampled, gr},
                                .predicate = eq_lr()}));
    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);
    EXPECT_TRUE(search.AppliedRuleNames().contains("unique_semi_to_inner"));
  }
}

TEST(CascadesTest, UniqueSemiToInnerRejectsSampleWeightShadowingUniqueKey) {
  const auto to_inner = [](bool with_weight, const std::string& alias) {
    Memo m;
    (void)m.Build({"l", "r"});
    m.SetTableSchemas(
        {{"l", Schema("l", {Column("x", ValueType::kInt64)})},
         {"r", Schema("r", {Column("w", ValueType::kInt64,
                                   Constraint(Constraint::kPrimaryKey))})}});
    const GroupId sample = m.EnsureDerivedGroup({"r"}, "r_sample");
    EXPECT_TRUE(m.AddExpression(
        sample, LogicalExpression{.operation = LogicalOperator::kSample,
                                  .children = {m.EnsureGroup({"r"})},
                                  .sample_size = ConstantValueExp(Value(100.0)),
                                  .sample_with_weight = with_weight,
                                  .sample_weight_alias = alias}));
    const GroupId semi = m.EnsureDerivedGroup({"l", "r"}, "semi_sample_key");
    EXPECT_TRUE(m.AddExpression(
        semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {m.EnsureGroup({"l"}), sample},
                                .predicate = BinaryExpressionExp(
                                    ColumnValueExp(ColumnName("l", "x")),
                                    BinaryOperation::kEquals,
                                    ColumnValueExp(ColumnName("r", "w")))}));
    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(semi);
    return search.AppliedRuleNames().contains("unique_semi_to_inner");
  };

  EXPECT_FALSE(to_inner(true, "w"));
  EXPECT_FALSE(to_inner(true, "W"));
  EXPECT_FALSE(to_inner(true, ""));
  EXPECT_TRUE(to_inner(true, "weight"));
  EXPECT_TRUE(to_inner(false, ""));
}

TEST(CascadesTest,
     ExtractCdcJoinBlockRejectsIneligibleAndPredicatelessNonInnerJoins) {
  auto eq_cols = [](const char* lrel, const char* rrel) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(lrel, "k")),
                               BinaryOperation::kEquals,
                               ColumnValueExp(ColumnName(rrel, "k")));
  };
  auto k_schema = [](const char* name) {
    return Schema(name, {Column("k", ValueType::kInt64)});
  };

  // 1. GenerateCdcForRoot (allow_opaque_leaves=false) fails closed on every
  //    predicate-less non-inner join kind (both at root and nested below
  //    inner).
  const std::vector<std::pair<LogicalOperator, uint8_t>> non_inner_kinds = {
      {LogicalOperator::kOuterJoin, 0},
      {LogicalOperator::kOuterJoin, 1},
      {LogicalOperator::kOuterJoin, 2},
      {LogicalOperator::kSemiJoin, 0},
      {LogicalOperator::kAntiJoin, 0},
      {LogicalOperator::kAntiJoin, 1},
      {LogicalOperator::kJoin, static_cast<uint8_t>(JoinKind::kMark)},
      {LogicalOperator::kJoin, static_cast<uint8_t>(JoinKind::kSingle)},
  };
  for (const auto& [op, jt] : non_inner_kinds) {
    for (const bool nested : {false, true}) {
      Memo m;
      (void)m.Build({"a", "b", "c"});
      m.SetTableSchemas(
          {{"a", k_schema("a")}, {"b", k_schema("b")}, {"c", k_schema("c")}});
      const GroupId ga = m.EnsureGroup({"a"});
      const GroupId gb = m.EnsureGroup({"b"});
      const GroupId gc = m.EnsureGroup({"c"});
      const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "ab_nopred");
      ASSERT_TRUE(m.AddExpression(
          gab, LogicalExpression{
                   .operation = op, .children = {ga, gb}, .join_type = jt}));
      GroupId root = gab;
      std::vector<std::string> rels = {"a", "b"};
      if (nested) {
        root = m.EnsureDerivedGroup({"a", "b", "c"}, "abc_top");
        ASSERT_TRUE(
            m.AddExpression(root, m.NewJoin(gab, gc, eq_cols("a", "c"))));
        rels = {"a", "b", "c"};
      }

      EXPECT_FALSE(m.GenerateCdcForRoot(root, rels).has_value())
          << "op=" << static_cast<int>(op) << " jt=" << static_cast<int>(jt)
          << " nested=" << nested;
    }
  }

  // 2. GenerateCdcForRoot fails closed on target_list, output_schema,
  //    correlated_columns, and demand_guard even when a join has a predicate
  //    (and even if an eligible sibling follows in the same group).
  for (int mode = 0; mode < 4; ++mode) {
    Memo m;
    (void)m.Build({"a", "b"});
    m.SetTableSchemas({{"a", k_schema("a")}, {"b", k_schema("b")}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "ab_inelig");
    LogicalExpression inelig = m.NewJoin(ga, gb, eq_cols("a", "b"));
    if (mode == 0) {
      inelig.target_list = {
          NamedExpression("k", ColumnValueExp(ColumnName("a", "k")))};
    } else if (mode == 1) {
      inelig.output_schema =
          Schema("", {Column(ColumnName("a", "k"), ValueType::kInt64)});
    } else if (mode == 2) {
      inelig.correlated_columns = {ColumnName("outer", "x")};
    } else {
      inelig.demand_guard = ConstantValueExp(Value(int64_t{1}));
    }
    ASSERT_TRUE(m.AddExpression(gab, std::move(inelig)));
    ASSERT_TRUE(m.AddExpression(gab, m.NewJoin(gb, ga, eq_cols("a", "b"))));

    EXPECT_FALSE(m.GenerateCdcForRoot(gab, {"a", "b"}).has_value())
        << "mode=" << mode;
  }

  // 3. Predicate-less inner / cross joins and predicated kSingle still succeed
  //    in GenerateCdcForRoot.
  {
    Memo m;
    (void)m.Build({"a", "b"});
    m.SetTableSchemas({{"a", k_schema("a")}, {"b", k_schema("b")}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId g_cross = m.EnsureDerivedGroup({"a", "b"}, "ab_cross");
    ASSERT_TRUE(m.AddExpression(
        g_cross, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                                   .children = {ga, gb}}));
    const GroupId g_single = m.EnsureDerivedGroup({"a", "b"}, "ab_single_ok");
    ASSERT_TRUE(m.AddExpression(
        g_single, LogicalExpression{
                      .operation = LogicalOperator::kJoin,
                      .children = {ga, gb},
                      .predicate = eq_cols("a", "b"),
                      .join_type = static_cast<uint8_t>(JoinKind::kSingle)}));

    EXPECT_TRUE(m.GenerateCdcForRoot(g_cross, {"a", "b"}).has_value());
    EXPECT_TRUE(m.GenerateCdcForRoot(g_single, {"a", "b"}).has_value());
  }

  // 4. With allow_opaque_leaves=true, a predicate-less LEFT OUTER join stays
  //    an opaque leaf so the enclosing 4-table block can still reorder around
  //    it without pulling it apart.
  {
    Memo m;
    (void)m.Build({"a", "b", "c", "d"});
    m.SetTableSchemas({{"a", k_schema("a")},
                       {"b", k_schema("b")},
                       {"c", k_schema("c")},
                       {"d", k_schema("d")}});
    const GroupId ga = m.EnsureGroup({"a"});
    const GroupId gb = m.EnsureGroup({"b"});
    const GroupId gc = m.EnsureGroup({"c"});
    const GroupId gd = m.EnsureGroup({"d"});
    const GroupId gab = m.EnsureDerivedGroup({"a", "b"}, "ab_lo_nopred");
    ASSERT_TRUE(m.AddExpression(
        gab, LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                               .children = {ga, gb},
                               .join_type = 0}));
    const GroupId gabc = m.EnsureDerivedGroup({"a", "b", "c"}, "abc_in");
    ASSERT_TRUE(m.AddExpression(gabc, m.NewJoin(gab, gc, eq_cols("a", "c"))));
    const GroupId root = m.EnsureDerivedGroup({"a", "b", "c", "d"}, "abcd_in");
    ASSERT_TRUE(m.AddExpression(root, m.NewJoin(gabc, gd, eq_cols("c", "d"))));

    SearchEngine search(std::move(m), RuleSet::Default());
    search.ExploreForTest(root);
    const Memo& out = search.GetMemo();

    EXPECT_TRUE(out.JoinEnumerationClaimed(root));
    bool saw_opaque_ab_with_cd = false;
    bool saw_split_ab = false;
    for (const LogicalExpression& e : out.Get(root).expressions) {
      if (e.children.size() != 2) {
        continue;
      }
      const auto& lr = out.Get(e.children[0]).relations;
      const auto& rr = out.Get(e.children[1]).relations;
      const std::vector<std::string> ab{"a", "b"};
      const std::vector<std::string> cd{"c", "d"};
      if ((lr == ab && rr == cd) || (lr == cd && rr == ab)) {
        saw_opaque_ab_with_cd = true;
      }
      if (e.operation == LogicalOperator::kOuterJoin) {
        saw_split_ab = true;
      }
    }
    EXPECT_TRUE(saw_opaque_ab_with_cd);
    EXPECT_FALSE(saw_split_ab);
  }
}

TEST(CascadesTest, SolveJoinOrderAlignsFloorBudgetHybridProjAndAutoDop) {
  struct BudgetGuard {
    size_t prev_q{QueryMemoryBudget::Global().Limit()};
    bool prev_spill{ProcessMemoryBudget::Global().AlwaysSpillEnabled()};
    ~BudgetGuard() {
      QueryMemoryBudget::Global().ResetForTest(prev_q);
      ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_spill);
    }
  } guard;

  const auto& w = cost_model::kDefaultWeights;
  const Schema narrow("t", {Column("k", ValueType::kInt64)});
  const Expression eq_lr = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "k")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("r", "k")));

  auto solve_pair = [&](double lr, double rr, size_t mem, size_t dop,
                        RuleContext* rc = nullptr,
                        const Schema* lsc = nullptr) {
    Memo m;
    m.SetTableSchemas({{"l", lsc ? *lsc : narrow}, {"r", narrow}});
    m.SetRelationRows({{"l", lr}, {"r", rr}});
    EXPECT_TRUE(m.TryBuild({"l", "r"}, {{eq_lr, {"l", "r"}}}).HasValue());
    m.SetJoinCardinalityCallback(
        [](const join_order::JoinCardinalityInput&) { return 100.0; });
    m.SetJoinCostBudget(mem, dop);
    m.SetActiveRuleContext(rc);
    const auto res = m.SolveJoinOrder({"l", "r"});
    m.SetActiveRuleContext(nullptr);
    EXPECT_NE(res.root, nullptr);
    return res.root ? res.root->cost : -1.0;
  };

  // (a) side_bytes floor is 64 B (not 24 B): 1000 narrow rows = 64 KiB spills
  // under a 48 KiB budget and stays in-memory under a 128 KiB budget.
  const double fit_narrow = solve_pair(1000.0, 1000.0, size_t{128} << 10, 1);
  const double spill_narrow = solve_pair(1000.0, 1000.0, size_t{48} << 10, 1);
  EXPECT_GT(spill_narrow, fit_narrow);

  // (c) Hybrid overhead adds `br * 0.05` on top of build + probe spill.
  const double br = 1000.0;
  const double bb = 64.0;
  const double mem = static_cast<double>(size_t{48} << 10);
  const double build_bytes = br * bb;
  MemoryBudget mb;
  mb.max_memory_bytes = mem;
  mb.row_size_bytes = bb;
  const double build_spill =
      EstimateMemorySpillCost(OperatorCostKind::kSort, br, mb);
  const double spill_frac = (build_bytes - mem) / build_bytes;
  const double fan = std::clamp(mem / 65536.0, 2.0, 32.0);
  const double passes = std::log(build_bytes / mem) / std::log(fan);
  const double probe_spill =
      br * bb * spill_frac * (1.0 + passes) * w.spill_byte_factor;
  EXPECT_NEAR(spill_narrow - fit_narrow,
              build_spill + probe_spill + (br * 0.05), 1e-6);

  // (b) join_cost_mem_bytes_ == 0 reflects EffectiveOperatorMemoryBudgetBytes,
  // QueryMemoryBudget::Global().Limit() / 4, and AlwaysSpillEnabled.
  QueryMemoryBudget::Global().ResetForTest(size_t{192} << 10);  // /4 = 48 KiB
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(false);
  EXPECT_DOUBLE_EQ(solve_pair(1000.0, 1000.0, 0, 1), spill_narrow);

  RuleContext explicit_rc;
  explicit_rc.operator_memory_budget_bytes = size_t{128} << 10;
  EXPECT_DOUBLE_EQ(solve_pair(1000.0, 1000.0, 0, 1, &explicit_rc), fit_narrow);

  QueryMemoryBudget::Global().ResetForTest(0);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);  // 256 KiB
  const double fit_10k = solve_pair(10000.0, 10000.0, size_t{64} << 20, 1);
  EXPECT_GT(solve_pair(10000.0, 10000.0, 0, 1), fit_10k);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(false);

  // (d) scan_projections narrows leaf width instead of costing dropped columns.
  const Schema wide_l(
      "l",
      {Column("k", ValueType::kInt64), Column("pad1", ValueType::kVarChar),
       Column("pad2", ValueType::kVarChar), Column("pad3", ValueType::kVarChar),
       Column("pad4", ValueType::kVarChar)});
  RuleContext proj_rc;
  proj_rc.scan_projections["l"] = {NamedExpression(ColumnName("l", "k"))};
  const double wide_all =
      solve_pair(1000.0, 1000.0, size_t{64} << 20, 1, nullptr, &wide_l);
  const double wide_proj =
      solve_pair(1000.0, 1000.0, size_t{64} << 20, 1, &proj_rc, &wide_l);
  EXPECT_LT(wide_proj, wide_all);
  EXPECT_DOUBLE_EQ(wide_proj, fit_narrow);

  // (e) effective_dop == 0 applies EffectivePlannerDop work-size scaling
  // (ceil(rows / 16384)) while still ignoring transient in-flight contention.
  size_t hw_cap = 1;
  {
    const ScopedQueryParallelismBudget uncontended(nullptr, 1);
    hw_cap = ParallelWorkerCount(std::numeric_limits<size_t>::max());
  }
  const size_t cap8 = std::min(hw_cap, size_t{8});
  std::atomic<size_t> outstanding{16};
  const ScopedQueryParallelismBudget budget(&outstanding, 8);
  EXPECT_DOUBLE_EQ(solve_pair(1000.0, 1000.0, size_t{64} << 20, 0),
                   solve_pair(1000.0, 1000.0, size_t{64} << 20, 1));
  EXPECT_DOUBLE_EQ(solve_pair(10000.0, 10000.0, size_t{64} << 20, 0),
                   solve_pair(10000.0, 10000.0, size_t{64} << 20,
                              std::min(cap8, size_t{2})));
  EXPECT_DOUBLE_EQ(solve_pair(100000.0, 100000.0, size_t{64} << 20, 0),
                   solve_pair(100000.0, 100000.0, size_t{64} << 20, cap8));
  RuleContext opt_rc;
  opt_rc.effective_dop = 0;
  // Mirrors Optimizer passing ConfiguredJoinCostDop(0) while rc keeps 0.
  EXPECT_DOUBLE_EQ(
      solve_pair(10000.0, 10000.0, size_t{64} << 20, cap8, &opt_rc),
      solve_pair(10000.0, 10000.0, size_t{64} << 20,
                 std::min(cap8, size_t{2})));
}

TEST(CascadesTest, ProjectionRemapsTypedEquivalenceClasses) {
  const Schema lsc(
      "l", {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
            Column("drop_me", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("rk", ValueType::kInt64), Column("b", ValueType::kInt64)});
  Memo m;
  m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  (void)m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const auto l_id = m.ResolveColumnId(ColumnName("l", "id"));
  const auto l_a = m.ResolveColumnId(ColumnName("l", "a"));
  const auto l_drop = m.ResolveColumnId(ColumnName("l", "drop_me"));
  const auto r_rk = m.ResolveColumnId(ColumnName("r", "rk"));
  ASSERT_TRUE(l_id && l_a && l_drop && r_rk);

  LogicalProperties child_props;
  child_props.single_relation = false;
  child_props.equivalence_classes = {{"l.id", "l.a", "l.drop_me", "r.rk"}};
  child_props.typed_equivalence_classes = {
      TypedEquivalenceClass{.column_ids = {*l_id, *l_a, *l_drop, *r_rk},
                            .columns = {"l.a", "l.drop_me", "l.id", "r.rk"},
                            .type = ValueType::kInt64}};
  const std::vector<std::string> lr_rels{"l", "r"};
  const LogicalChildView c0{.props = &child_props, .relations = &lr_rels};

  // Preserves passthrough members (with ColumnIds), drops l.drop_me and
  // excludes computed expressions.
  const LogicalProperties kept = DeriveNodeLogicalProperties(
      m, lr_rels, Expression{},
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {gl},
          .target_list = {
              NamedExpression("l.id", ColumnValueExp(ColumnName("l", "id"))),
              NamedExpression("r.rk", ColumnValueExp(ColumnName("r", "rk"))),
              NamedExpression(
                  "expr_out",
                  BinaryExpressionExp(ColumnValueExp(ColumnName("l", "a")),
                                      BinaryOperation::kAdd,
                                      ConstantValueExp(Value(int64_t{1}))))}},
      {c0});
  ASSERT_EQ(kept.typed_equivalence_classes.size(), 1U);
  EXPECT_EQ(kept.typed_equivalence_classes[0].columns,
            (std::vector<std::string>{"l.id", "r.rk"}));
  EXPECT_EQ(kept.typed_equivalence_classes[0].column_ids,
            (std::vector<plan_ir::ColumnId>{*l_id, *r_rk}));

  // Aliased projections keep non-shadowing alias names without leaking raw
  // ColumnIds under a renamed output.
  const LogicalProperties aliased = DeriveNodeLogicalProperties(
      m, lr_rels, Expression{},
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {gl},
          .target_list = {
              NamedExpression("lid_alias",
                              ColumnValueExp(ColumnName("l", "id"))),
              NamedExpression("rrk_alias",
                              ColumnValueExp(ColumnName("r", "rk")))}},
      {c0});
  ASSERT_EQ(aliased.typed_equivalence_classes.size(), 1U);
  EXPECT_EQ(aliased.typed_equivalence_classes[0].columns,
            (std::vector<std::string>{"lid_alias", "rrk_alias"}));
  EXPECT_TRUE(aliased.typed_equivalence_classes[0].column_ids.empty());

  // Duplicate output aliases fail closed.
  const LogicalProperties dup_alias = DeriveNodeLogicalProperties(
      m, lr_rels, Expression{},
      LogicalExpression{
          .operation = LogicalOperator::kProjection,
          .children = {gl},
          .target_list = {
              NamedExpression("dup_x", ColumnValueExp(ColumnName("l", "id"))),
              NamedExpression("dup_x", ColumnValueExp(ColumnName("r", "rk")))}},
      {c0});
  EXPECT_TRUE(dup_alias.typed_equivalence_classes.empty());

  // Keeping fewer than 2 members drops the class.
  const LogicalProperties single_kept = DeriveNodeLogicalProperties(
      m, lr_rels, Expression{},
      LogicalExpression{.operation = LogicalOperator::kProjection,
                        .children = {gl},
                        .target_list = {NamedExpression(
                            "l.id", ColumnValueExp(ColumnName("l", "id")))}},
      {c0});
  EXPECT_TRUE(single_kept.typed_equivalence_classes.empty());
}

TEST(CascadesTest, LogicalPropertiesOuterMarkSingleAndAggregationGaps) {
  const Schema lsc(
      "l",
      {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
       Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Schema rsc("r", {Column("id", ValueType::kInt64,
                                Constraint(Constraint::kPrimaryKey)),
                         Column("z", ValueType::kInt64)});
  Memo m;
  m.SetTableSchemas({{"l", lsc}, {"r", rsc}});
  (void)m.Build({"l", "r"});
  const GroupId gl = m.EnsureGroup({"l"});
  const GroupId gr = m.EnsureGroup({"r"});
  const auto l_id = m.ResolveColumnId(ColumnName("l", "id"));
  const auto l_x = m.ResolveColumnId(ColumnName("l", "x"));
  ASSERT_TRUE(l_id && l_x);

  // (a) FULL OUTER drops both sides' ECs; LEFT/RIGHT/MARK/SINGLE keep only
  // preserved-side qualified ECs (covered also by
  // TwoChildJoinsDropUnqualifiedColumnProperties).
  LogicalProperties lp;
  lp.equivalence_classes = {{"l.id", "l.x"}};
  lp.typed_equivalence_classes = {
      TypedEquivalenceClass{.column_ids = {*l_id, *l_x},
                            .columns = {"l.id", "l.x"},
                            .type = ValueType::kInt64}};
  LogicalProperties rp;
  const auto r_id = m.ResolveColumnId(ColumnName("r", "id"));
  const auto r_z = m.ResolveColumnId(ColumnName("r", "z"));
  ASSERT_TRUE(r_id && r_z);
  rp.equivalence_classes = {{"r.id", "r.z"}};
  rp.typed_equivalence_classes = {
      TypedEquivalenceClass{.column_ids = {*r_id, *r_z},
                            .columns = {"r.id", "r.z"},
                            .type = ValueType::kInt64}};
  const std::vector<std::string> l_rels{"l"};
  const std::vector<std::string> r_rels{"r"};
  const std::vector<std::string> lr_rels{"l", "r"};
  const LogicalChildView lv{.props = &lp, .relations = &l_rels};
  const LogicalChildView rv{.props = &rp, .relations = &r_rels};
  const LogicalProperties full_oj = DeriveNodeLogicalProperties(
      m, lr_rels, Expression{},
      LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                        .children = {gl, gr},
                        .join_type = 2},
      {lv, rv});
  EXPECT_TRUE(full_oj.equivalence_classes.empty());
  EXPECT_TRUE(full_oj.typed_equivalence_classes.empty());

  // (b) Ungrouped scalar aggregation copies free_variables from its child.
  LogicalProperties child_fv;
  child_fv.free_variables.Set(r_id->value);
  child_fv.is_empty = true;
  child_fv.min_1_row = true;
  const LogicalProperties scalar_agg = DeriveNodeLogicalProperties(
      m, l_rels, Expression{},
      LogicalExpression{.operation = LogicalOperator::kAggregation,
                        .children = {gl},
                        .target_list = {NamedExpression(
                            "cnt", AggregateExpressionExp(
                                       AggregationType::kCount,
                                       ColumnValueExp(ColumnName("l", "x"))))}},
      {LogicalChildView{.props = &child_fv, .relations = &l_rels}});
  EXPECT_TRUE(scalar_agg.free_variables.Test(r_id->value));
  EXPECT_FALSE(scalar_agg.is_empty);
  EXPECT_TRUE(scalar_agg.min_1_row);

  // (c) Non-column GROUP BY preserves is_empty, min_1_row, free_variables,
  // candidate keys, and FDs.
  LogicalProperties child_grp;
  child_grp.is_empty = true;
  child_grp.min_1_row = true;
  child_grp.free_variables.Set(r_id->value);
  child_grp.candidate_keys = {{"l.id"}};
  child_grp.single_relation = true;
  const Expression x_plus_1 = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "x")), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{1})));
  const LogicalProperties expr_gb_all = DeriveNodeLogicalProperties(
      m, l_rels, Expression{},
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {gl},
          .target_list = {NamedExpression("k_expr", x_plus_1),
                          NamedExpression("cnt", AggregateExpressionExp(
                                                     AggregationType::kCount,
                                                     ColumnValueExp(ColumnName(
                                                         "l", "y"))))},
          .output_schema = Schema("", {Column("k_expr", ValueType::kInt64),
                                       Column("cnt", ValueType::kInt64)}),
          .grouping_sets = {x_plus_1}},
      {LogicalChildView{.props = &child_grp, .relations = &l_rels}});
  EXPECT_TRUE(expr_gb_all.is_empty);
  EXPECT_TRUE(expr_gb_all.min_1_row);
  EXPECT_TRUE(expr_gb_all.free_variables.Test(r_id->value));
  ASSERT_EQ(expr_gb_all.candidate_keys.size(), 1U);
  EXPECT_EQ(expr_gb_all.candidate_keys[0],
            (std::unordered_set<std::string>{"k_expr"}));
  ASSERT_EQ(expr_gb_all.functional_dependencies.size(), 1U);
  EXPECT_EQ(expr_gb_all.functional_dependencies[0].determinant,
            (std::unordered_set<std::string>{"k_expr"}));
  EXPECT_EQ(expr_gb_all.functional_dependencies[0].dependent,
            (std::unordered_set<std::string>{"cnt"}));

  // Unprojected non-column GROUP BY still preserves child flags and any
  // input non-null candidate key covered by projected bare-column group keys.
  const LogicalProperties expr_gb_ck = DeriveNodeLogicalProperties(
      m, l_rels, Expression{},
      LogicalExpression{
          .operation = LogicalOperator::kAggregation,
          .children = {gl},
          .target_list = {
              NamedExpression("id", ColumnValueExp(ColumnName("l", "id"))),
              NamedExpression("cnt",
                              AggregateExpressionExp(
                                  AggregationType::kCount,
                                  ColumnValueExp(ColumnName("l", "y"))))},
          .grouping_sets = {ColumnValueExp(ColumnName("l", "id")), x_plus_1}},
      {LogicalChildView{.props = &child_grp, .relations = &l_rels}});
  EXPECT_TRUE(expr_gb_ck.is_empty);
  EXPECT_TRUE(expr_gb_ck.min_1_row);
  EXPECT_TRUE(expr_gb_ck.free_variables.Test(r_id->value));
  ASSERT_EQ(expr_gb_ck.candidate_keys.size(), 1U);
  EXPECT_EQ(expr_gb_ck.candidate_keys[0],
            (std::unordered_set<std::string>{"l.id"}));
  ASSERT_EQ(expr_gb_ck.functional_dependencies.size(), 1U);
  EXPECT_EQ(expr_gb_ck.functional_dependencies[0].determinant,
            (std::unordered_set<std::string>{"l.id"}));
  EXPECT_EQ(expr_gb_ck.functional_dependencies[0].dependent,
            (std::unordered_set<std::string>{"cnt"}));
}

TEST(CascadesTest, SetOpCandidateChildPropsRequestsOrderedChildren) {
  auto db = Database::Create("setop_ord_cands_" + RandomString()).MoveValue();
  const Schema s1(
      "t1", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema s2(
      "t2", {Column("c", ValueType::kInt64), Column("d", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t1, db->CreateTable(tx, s1));
    ASSIGN_OR_ASSERT_FAIL(Table, t2, db->CreateTable(tx, s2));
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "t1", IndexSchema("idx_t1_ab", {0, 1}, {})));
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "t2", IndexSchema("idx_t2_cd", {0, 1}, {})));
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "t1", IndexSchema("idx_t1_ba", {1, 0}, {})));
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "t2", IndexSchema("idx_t2_dc", {1, 0}, {})));
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_SUCCESS(
          t1.Insert(tx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
      ASSERT_SUCCESS(
          t2.Insert(tx.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "t1"));
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "t2"));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t1, tx.GetTable("t1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t2, tx.GetTable("t2"));
  auto st1 = std::make_shared<TableStatistics>(s1);
  st1->Assign(
      10000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10000, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10000, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0, 0, false, true)},
      t1->LayoutGeneration(), true);
  auto st2 = std::make_shared<TableStatistics>(s2);
  st2->Assign(
      10000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10000, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 10000, 0, 10000, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0, 0, false, true)},
      t2->LayoutGeneration(), true);

  const RuleSet empty_rules;
  const ImplementationRuleSet& impl = DefaultImplementationRules();
  RuleContext ctx;
  ctx.tables = {{"t1", t1}, {"t2", t2}};
  ctx.statistics = {{"t1", st1}, {"t2", st2}};
  ctx.implementation_rules = &impl;

  for (const LogicalOperator op :
       {LogicalOperator::kUnion, LogicalOperator::kIntersect,
        LogicalOperator::kIntersectAll, LogicalOperator::kExcept,
        LogicalOperator::kExceptAll}) {
    for (const bool req_reversed : {false, true}) {
      Memo memo;
      (void)memo.Build({"t1", "t2"});
      memo.SetTableSchemas({{"t1", s1}, {"t2", s2}});
      const GroupId g1 = memo.EnsureGroup({"t1"});
      const GroupId g2 = memo.EnsureGroup({"t2"});
      const GroupId root = memo.EnsureDerivedGroup({"t1", "t2"}, "setop_root");
      ASSERT_TRUE(memo.AddExpression(
          root,
          LogicalExpression{
              .operation = op, .children = {g1, g2}, .output_schema = s1}));

      RuleContext run_ctx = ctx;
      PhysicalProperties req;
      if (req_reversed) {
        req.ordering = {ColumnName("t1", "b"), ColumnName("t1", "a")};
        req.sort_ascending = {true, true};
        req.sort_nulls_first = {true, true};
        req.ordering_required = true;
      } else {
        // Force hash spill so streaming natural-order SetOp wins on cost.
        run_ctx.operator_memory_budget_bytes = 4096;
      }

      SearchEngine eng(std::move(memo), empty_rules);
      const auto best = eng.Optimize(root, req, impl, run_ctx);

      ASSERT_TRUE(best.has_value()) << static_cast<int>(op);
      const auto* sp = dynamic_cast<const SetOperationPlan*>(best->plan.get());
      ASSERT_NE(sp, nullptr) << static_cast<int>(op);
      EXPECT_EQ(sp->OrderKeys().size(), 2U)
          << static_cast<int>(op) << " reversed=" << req_reversed;
      EXPECT_EQ(
          sp->OrderKeys()[0].expression->AsColumnValue().GetColumnName().name,
          req_reversed ? "b" : "a");
    }
  }
}

TEST(CascadesTest, SetOpCandidateChildPropsScanProjectionsCollationAndAliases) {
  auto db = Database::Create("setop_sp_coll_" + RandomString()).MoveValue();
  Column s_ci("s", ValueType::kVarChar);
  s_ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema s1("t1", {s_ci, Column("k", ValueType::kInt64)});
  const Schema s2("t2", {s_ci, Column("k", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t1, db->CreateTable(tx, s1));
    ASSIGN_OR_ASSERT_FAIL(Table, t2, db->CreateTable(tx, s2));
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "t1", IndexSchema("idx_t1_sk", {0, 1}, {})));
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "t2", IndexSchema("idx_t2_sk", {0, 1}, {})));
    ASSERT_SUCCESS(
        t1.Insert(tx.txn_, Row({Value("a"), Value(int64_t{1})})).GetStatus());
    ASSERT_SUCCESS(
        t2.Insert(tx.txn_, Row({Value("b"), Value(int64_t{2})})).GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t1, tx.GetTable("t1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t2, tx.GetTable("t2"));
  const RuleSet empty_rules;

  auto run_case =
      [&](std::unordered_map<std::string, std::vector<NamedExpression>>
              scan_proj,
          const std::vector<std::string>& t1_rels, const std::string& t1_tag,
          const PhysicalProperties& req) {
        Memo memo;
        std::vector<std::string> root_rels = t1_rels;
        root_rels.push_back("t2");
        memo.SetTableSchemas({{"t1", s1}, {"t1_alias", s1}, {"t2", s2}});
        (void)memo.Build(root_rels);
        const GroupId g1 = t1_tag.empty()
                               ? memo.EnsureGroup(t1_rels)
                               : memo.EnsureDerivedGroup(t1_rels, t1_tag);
        if (!t1_tag.empty()) {
          EXPECT_TRUE(memo.AddExpression(
              g1, LogicalExpression{.operation = LogicalOperator::kScan,
                                    .table = "t1"}));
          if (t1_tag == "alias_scan") {
            const Schema s1_alias = s1.WithName("t1_alias");
            const std::vector<SortKey> keys{
                SortKey{ColumnValueExp(ColumnName("t1_alias", "s")), true, true,
                        Collation::kCaseInsensitive},
                SortKey{ColumnValueExp(ColumnName("t1_alias", "k")), true, true,
                        Collation::kNone}};
            EXPECT_TRUE(memo.AddExpression(
                g1, LogicalExpression{
                        .operation = LogicalOperator::kDerivedPlan,
                        .derived_plan = std::make_shared<BufferedSortPlan>(
                            std::make_shared<ValuesPlan>(s1_alias,
                                                         std::vector<Row>{}),
                            keys)}));
          }
        }
        const GroupId g2 = memo.EnsureGroup({"t2"});
        const GroupId root = memo.EnsureDerivedGroup(root_rels, "setop_sp");
        const Schema out_sc =
            t1_tag.empty() && t1_rels == std::vector<std::string>{"t1"}
                ? Schema("t1", {s_ci})
                : s1;
        EXPECT_TRUE(memo.AddExpression(
            root, LogicalExpression{.operation = LogicalOperator::kUnion,
                                    .children = {g1, g2},
                                    .output_schema = out_sc}));

        std::vector<std::pair<std::string, std::string>> t1_seen_orders;
        ImplementationRuleSet impl;
        impl.Add(ImplementationRule(
            "rec_scan", Pattern::Op(LogicalOperator::kScan, {}),
            [&](GroupId, const Memo&, const Bindings&,
                const LogicalExpression& le, const std::vector<BestPlan>&,
                const PhysicalProperties& r,
                const RuleContext&) -> std::vector<PlanAlternative> {
              if (le.table == "t1" && !r.ordering.empty()) {
                const std::string c = r.sort_collations.empty()
                                          ? r.collation
                                          : r.sort_collations[0];
                t1_seen_orders.emplace_back(r.ordering[0].name, c);
              }
              const Schema& sc = le.table == "t1" ? s1 : s2;
              return {PlanAlternative{
                  .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
                  .local_cost = 1.0,
                  .estimated_rows = 1.0,
                  .cost_breakdown = {.cpu = 1.0}}};
            },
            LogicalOperator::kScan));
        impl.Add(ImplementationRule(
            "rec_union",
            Pattern::Op(LogicalOperator::kUnion,
                        {Pattern::Any(), Pattern::Any()}),
            [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
                const std::vector<BestPlan>& ch, const PhysicalProperties&,
                const RuleContext&) -> std::vector<PlanAlternative> {
              return {PlanAlternative{.plan = ch[0].plan,
                                      .local_cost = 1.0,
                                      .estimated_rows = 1.0,
                                      .cost_breakdown = {.cpu = 1.0}}};
            },
            LogicalOperator::kUnion));

        RuleContext ctx;
        ctx.tables = {{"t1", t1}, {"t2", t2}};
        ctx.scan_projections = std::move(scan_proj);
        ctx.implementation_rules = &impl;
        SearchEngine eng(std::move(memo), empty_rules);
        EXPECT_TRUE(eng.Optimize(root, req, impl, ctx).has_value());
        return t1_seen_orders;
      };

  PhysicalProperties req_s_ci;
  req_s_ci.ordering = {ColumnName("t1", "s")};
  req_s_ci.sort_ascending = {true};
  req_s_ci.sort_nulls_first = {true};
  req_s_ci.sort_collations = {"und:ci"};
  req_s_ci.collation = "und:ci";
  req_s_ci.ordering_required = true;

  PhysicalProperties req_sk_ci;
  req_sk_ci.ordering = {ColumnName("t1", "s"), ColumnName("t1", "k")};
  req_sk_ci.sort_ascending = {true, true};
  req_sk_ci.sort_nulls_first = {true, true};
  req_sk_ci.sort_collations = {"und:ci", ""};
  req_sk_ci.ordering_required = false;

  // 1. Bare column in scan_projections preserves schema und:ci collation.
  {
    const auto seen = run_case(
        {{"t1", {NamedExpression("", ColumnValueExp(ColumnName("t1", "s")))}},
         {"t2", {NamedExpression("", ColumnValueExp(ColumnName("t2", "s")))}}},
        {"t1"}, "", req_s_ci);
    EXPECT_TRUE(std::ranges::any_of(seen, [](const auto& p) {
      return p.first == "s" && p.second == "und:ci";
    }));
  }

  // 2. Non-empty ne.name alias is respected: requesting "s" must not match an
  //    output aliased as "s_out".
  {
    const auto seen = run_case(
        {{"t1",
          {NamedExpression("s_out", ColumnValueExp(ColumnName("t1", "s")))}},
         {"t2",
          {NamedExpression("s_out", ColumnValueExp(ColumnName("t2", "s")))}}},
        {"t1"}, "", req_s_ci);
    EXPECT_FALSE(std::ranges::any_of(
        seen, [](const auto& p) { return p.first == "s"; }));
  }

  // 3. self_join_win_base: bypasses scan_projections and resolves base schema.
  {
    const auto seen = run_case(
        {{"t1",
          {NamedExpression("k_only", ColumnValueExp(ColumnName("t1", "k")))}},
         {"t2",
          {NamedExpression("s", ColumnValueExp(ColumnName("t2", "s"))),
           NamedExpression("k", ColumnValueExp(ColumnName("t2", "k")))}}},
        {"t1"}, "self_join_win_base:1:t1", req_sk_ci);
    EXPECT_TRUE(std::ranges::any_of(seen, [](const auto& p) {
      return p.first == "s" && p.second == "und:ci";
    }));
  }

  // 4. out_rel != ce.table (aliased scan group) bypasses scan_projections and
  //    qualifies resolved columns with out_rel.
  {
    PhysicalProperties req_alias_sk_ci = req_sk_ci;
    req_alias_sk_ci.ordering = {ColumnName("t1_alias", "s"),
                                ColumnName("t1_alias", "k")};
    const auto seen = run_case(
        {{"t1",
          {NamedExpression("k_only", ColumnValueExp(ColumnName("t1", "k")))}},
         {"t2",
          {NamedExpression("s", ColumnValueExp(ColumnName("t2", "s"))),
           NamedExpression("k", ColumnValueExp(ColumnName("t2", "k")))}}},
        {"t1_alias"}, "alias_scan", req_alias_sk_ci);
    EXPECT_TRUE(std::ranges::any_of(seen, [](const auto& p) {
      return p.first == "s" && p.second == "und:ci";
    }));
  }

  // 5. Aliased scan where ctx.tables["u"] = t1 (base->Name() == "t1") and
  //    scan_projections["u"] stores physical-table-qualified t1.s (ne.name ==
  //    ""): resolves und:ci against *base and rewrites output qualifier to "u".
  {
    Memo memo;
    memo.SetTableSchemas({{"u", s1}, {"t2", s2}});
    (void)memo.Build({"u", "t2"});
    const GroupId g1 = memo.EnsureGroup({"u"});
    const GroupId g2 = memo.EnsureGroup({"t2"});
    const GroupId root = memo.EnsureDerivedGroup({"u", "t2"}, "setop_alias");
    EXPECT_TRUE(memo.AddExpression(
        root, LogicalExpression{.operation = LogicalOperator::kUnion,
                                .children = {g1, g2},
                                .output_schema = Schema("u", {s_ci})}));

    std::vector<std::tuple<std::string, std::string, std::string>> u_orders;
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "rec_scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression& le,
            const std::vector<BestPlan>&, const PhysicalProperties& r,
            const RuleContext&) -> std::vector<PlanAlternative> {
          if (le.table == "u" && !r.ordering.empty()) {
            const std::string c =
                r.sort_collations.empty() ? r.collation : r.sort_collations[0];
            u_orders.emplace_back(r.ordering[0].schema, r.ordering[0].name, c);
          }
          const Schema sc = le.table == "u" ? s1.WithName("u") : s2;
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 1.0,
              .estimated_rows = 1.0,
              .cost_breakdown = {.cpu = 1.0}}};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "rec_union",
        Pattern::Op(LogicalOperator::kUnion, {Pattern::Any(), Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& ch, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{.plan = ch[0].plan,
                                  .local_cost = 1.0,
                                  .estimated_rows = 1.0,
                                  .cost_breakdown = {.cpu = 1.0}}};
        },
        LogicalOperator::kUnion));

    RuleContext ctx;
    ctx.tables = {{"u", t1}, {"t2", t2}};
    ctx.scan_projections = {{"u", {NamedExpression(ColumnName("t1", "s"))}},
                            {"t2", {NamedExpression(ColumnName("t2", "s"))}}};
    ctx.implementation_rules = &impl;
    PhysicalProperties req_u_ci;
    req_u_ci.ordering = {ColumnName("u", "s")};
    req_u_ci.sort_ascending = {true};
    req_u_ci.sort_nulls_first = {true};
    req_u_ci.sort_collations = {"und:ci"};
    req_u_ci.collation = "und:ci";
    req_u_ci.ordering_required = true;
    SearchEngine eng(std::move(memo), empty_rules);
    EXPECT_TRUE(eng.Optimize(root, req_u_ci, impl, ctx).has_value());
    EXPECT_TRUE(std::ranges::any_of(u_orders, [](const auto& t) {
      return t == std::make_tuple(std::string("u"), std::string("s"),
                                  std::string("und:ci"));
    }));
  }
}

TEST(CascadesTest, WindowCandidateChildPropsInspectsAllTargetsAndCaps) {
  auto db = Database::Create("win_multi_cands_" + RandomString()).MoveValue();
  std::vector<Column> cols;
  cols.reserve(10);
  for (int i = 0; i < 10; ++i) {
    cols.emplace_back("c" + std::to_string(i), ValueType::kInt64);
  }
  const Schema sc("t", cols);
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
    for (int i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(
          db->CreateIndex(tx, "t",
                          IndexSchema("idx_c" + std::to_string(i),
                                      {static_cast<slot_t>(i)}, {})));
    }
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "t", IndexSchema("idx_c2_c3", {2, 3}, {})));
    ASSERT_SUCCESS(
        tbl.Insert(tx.txn_,
                   Row({Value(int64_t{0}), Value(int64_t{1}), Value(int64_t{2}),
                        Value(int64_t{3}), Value(int64_t{4}), Value(int64_t{5}),
                        Value(int64_t{6}), Value(int64_t{7}), Value(int64_t{8}),
                        Value(int64_t{9})}))
            .GetStatus());
    ASSERT_SUCCESS(tx.PreCommit());
  }
  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable("t"));
  const RuleSet empty_rules;

  auto run_case = [&](std::vector<NamedExpression> targets,
                      const PhysicalProperties& req = PhysicalProperties{}) {
    Memo memo;
    const GroupId g_scan = memo.Build({"t"});
    memo.SetTableSchemas({{"t", sc}});
    const GroupId g_win = memo.EnsureDerivedGroup({"t"}, "win_multi");
    EXPECT_TRUE(memo.AddExpression(
        g_win, LogicalExpression{.operation = LogicalOperator::kWindow,
                                 .children = {g_scan},
                                 .target_list = std::move(targets)}));
    std::vector<std::vector<std::string>> seen_orders;
    ImplementationRuleSet impl;
    impl.Add(ImplementationRule(
        "rec_scan", Pattern::Op(LogicalOperator::kScan, {}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>&, const PhysicalProperties& r,
            const RuleContext&) -> std::vector<PlanAlternative> {
          std::vector<std::string> ord;
          ord.reserve(r.ordering.size());
          for (const ColumnName& cn : r.ordering) {
            ord.push_back(cn.name);
          }
          seen_orders.push_back(std::move(ord));
          return {PlanAlternative{
              .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
              .local_cost = 1.0,
              .estimated_rows = 1.0,
              .cost_breakdown = {.cpu = 1.0}}};
        },
        LogicalOperator::kScan));
    impl.Add(ImplementationRule(
        "rec_win", Pattern::Op(LogicalOperator::kWindow, {Pattern::Any()}),
        [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
            const std::vector<BestPlan>& ch, const PhysicalProperties&,
            const RuleContext&) -> std::vector<PlanAlternative> {
          return {PlanAlternative{.plan = ch[0].plan,
                                  .local_cost = 1.0,
                                  .estimated_rows = 1.0,
                                  .cost_breakdown = {.cpu = 1.0}}};
        },
        LogicalOperator::kWindow));

    RuleContext ctx;
    ctx.tables = {{"t", tbl}};
    ctx.implementation_rules = &impl;
    SearchEngine eng(std::move(memo), empty_rules);
    const auto best = eng.Optimize(g_win, req, impl, ctx);
    EXPECT_TRUE(best.has_value());
    return seen_orders;
  };

  // Non-window target_list[0] must not suppress window target_list[1].
  const auto seen_second = run_case(
      {NamedExpression("passthru", ColumnValueExp(ColumnName("t", "c0"))),
       NamedExpression(
           "rn1", WindowFunctionCallExp(
                      "row_number", {}, {ColumnValueExp(ColumnName("t", "c2"))},
                      {WindowOrderTerm{ColumnValueExp(ColumnName("t", "c3")),
                                       true, true}}))});
  EXPECT_TRUE(std::ranges::any_of(seen_second, [](const auto& ord) {
    return ord == std::vector<std::string>{"c2", "c3"};
  }));

  // Ten distinct window specs must be capped at kMaxOrderCands (8 total), and
  // parent req.ordering must not be starved by >= 7 window specs.
  std::vector<NamedExpression> ten_targets;
  ten_targets.reserve(10);
  for (int i = 0; i < 10; ++i) {
    const std::string col = "c" + std::to_string(i);
    ten_targets.emplace_back(
        "rn" + std::to_string(i),
        WindowFunctionCallExp("row_number", {},
                              {ColumnValueExp(ColumnName("t", col))}, {}));
  }
  PhysicalProperties parent_req;
  parent_req.ordering = {ColumnName("t", "c9")};
  parent_req.sort_ascending = {true};
  parent_req.sort_nulls_first = {true};
  parent_req.ordering_required = false;
  const auto seen_capped = run_case(std::move(ten_targets), parent_req);
  std::vector<std::vector<std::string>> unique_orders = seen_capped;
  std::ranges::sort(unique_orders);
  const auto dup = std::ranges::unique(unique_orders);
  unique_orders.erase(dup.begin(), dup.end());
  EXPECT_LE(unique_orders.size(), 8U);
  EXPECT_GT(unique_orders.size(), 2U);
  EXPECT_TRUE(std::ranges::any_of(seen_capped, [](const auto& ord) {
    return ord == std::vector<std::string>{"c9"};
  }));
}

TEST(CascadesTest, EnforcerPrefixBranchAndBoundMatchesExhaustive) {
  auto db = Database::Create("enf_pfx_bnb_" + RandomString()).MoveValue();
  const Schema sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
    ASSERT_SUCCESS(db->CreateIndex(tx, "t", IndexSchema("idx_t_a", {0}, {})));
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(tx.txn_, Row({Value(i / 4), Value(i % 4)})).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(tx, "t"));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, tx.GetTable("t"));
  auto st = std::make_shared<TableStatistics>(sc);
  st->Assign(
      5000,
      {ColumnStats::FromRawParts(ValueType::kInt64, 5000, 0, 100, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0, 0, false, true),
       ColumnStats::FromRawParts(ValueType::kInt64, 5000, 0, 5000, {}, {}, {},
                                 {}, 0.0, 0.0, 0.0, 8.0, 0, false, true)},
      tbl->LayoutGeneration(), true);

  const RuleSet empty_rules;
  const ImplementationRuleSet& impl = DefaultImplementationRules();
  RuleContext ctx;
  ctx.tables = {{"t", tbl}};
  ctx.statistics = {{"t", st}};
  ctx.implementation_rules = &impl;

  for (const size_t lim : {std::numeric_limits<size_t>::max(), size_t{5}}) {
    auto solve = [&](bool bnb) {
      Memo memo;
      const GroupId root = memo.Build({"t"});
      memo.SetTableSchemas({{"t", sc}});
      PhysicalProperties req;
      req.ordering = {ColumnName("t", "a"), ColumnName("t", "b")};
      req.sort_ascending = {true, true};
      req.sort_nulls_first = {true, true};
      req.ordering_required = true;
      req.limit_hint = lim;
      SearchEngine eng(std::move(memo), empty_rules);
      eng.SetBranchAndBoundForTest(bnb);
      return eng.Optimize(root, req, impl, ctx);
    };

    const auto exhaust = solve(false);
    const auto bounded = solve(true);

    ASSERT_TRUE(exhaust.has_value());
    ASSERT_TRUE(bounded.has_value());
    EXPECT_EQ(bounded->plan->NodeKind(), exhaust->plan->NodeKind());
    EXPECT_NEAR(bounded->cost, exhaust->cost, 1e-9);
    EXPECT_NEAR(bounded->startup_cost, exhaust->startup_cost, 1e-9);
  }
}

TEST(CascadesTest, GroupBestReverseIndexInvalidatesOnlyTargetGroup) {
  const Schema sc("t", {Column("a", ValueType::kInt64)});
  Memo memo;
  (void)memo.Build({"k", "m", "t"});
  const GroupId g_keep = memo.EnsureGroup({"k"});
  const GroupId g_inv = memo.EnsureGroup({"m"});
  const GroupId g_trig = memo.EnsureGroup({"t"});
  const GroupId root = memo.EnsureDerivedGroup({"k", "m", "t"}, "rev_root");
  const GroupId g_km = memo.EnsureDerivedGroup({"k", "m"}, "rev_km");
  const GroupId g_mt = memo.EnsureDerivedGroup({"m", "t"}, "rev_mt");
  const GroupId g_fast_t = memo.EnsureDerivedGroup({"t"}, "rev_fast_t");
  ASSERT_TRUE(memo.AddExpression(
      g_fast_t, LogicalExpression{.operation = LogicalOperator::kValues,
                                  .output_schema = sc}));
  ASSERT_TRUE(memo.AddExpression(
      g_km, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {g_keep, g_inv}}));
  ASSERT_TRUE(memo.AddExpression(
      g_mt, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {g_inv, g_trig}}));
  // Expression 0 (larger left_rels = 2) runs first, caching best_[g_keep],
  // best_[g_inv], and best_[g_km]. Expression 1 explores g_trig second,
  // mutating g_inv and invalidating g_inv/g_km/root without touching g_keep.
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {g_km, g_fast_t}}));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kJoin,
                              .children = {g_keep, g_mt}}));

  RuleSet rules;
  rules.Add(Rule(
      "improve_inv", Pattern::Op(LogicalOperator::kScan, {}),
      [&](const Bindings&, Memo& m, GroupId g, const LogicalExpression&) {
        if (g == g_trig) {
          m.AddExpression(
              g_inv, LogicalExpression{.operation = LogicalOperator::kValues,
                                       .output_schema = sc});
        }
      }));

  size_t keep_scan_calls = 0;
  ImplementationRuleSet impl;
  impl.Add(ImplementationRule(
      "impl_scan", Pattern::Op(LogicalOperator::kScan, {}),
      [&](GroupId g, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        if (g == g_keep) {
          ++keep_scan_calls;
        }
        const double cost = (g == g_inv) ? 100.0 : 5.0;
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = cost,
            .estimated_rows = 10.0,
            .cost_breakdown = {.seq_io = cost}}};
      },
      LogicalOperator::kScan));
  impl.Add(ImplementationRule(
      "impl_values", Pattern::Op(LogicalOperator::kValues, {}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>&, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = 1.0,
            .estimated_rows = 10.0,
            .cost_breakdown = {.cpu = 1.0}}};
      },
      LogicalOperator::kValues));
  impl.Add(ImplementationRule(
      "impl_join",
      Pattern::Op(LogicalOperator::kJoin, {Pattern::Any(), Pattern::Any()}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>& ch, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{.plan = ch[0].plan,
                                .local_cost = 1.0,
                                .estimated_rows = 10.0,
                                .cost_breakdown = {.cpu = 1.0}}};
      },
      LogicalOperator::kJoin));

  SearchEngine eng(std::move(memo), rules);
  RuleContext ctx;
  ctx.implementation_rules = &impl;
  const auto best = eng.Optimize(root, PhysicalProperties{}, impl, ctx);

  ASSERT_TRUE(best.has_value());
  // g_keep(5) + g_inv(1) + g_km_join(1) + g_fast_t(1) + root_join(1) = 9.
  EXPECT_DOUBLE_EQ(best->cost, 9.0);
  // Reverse index invalidation leaves unrelated g_keep cached (evaluated once).
  EXPECT_EQ(keep_scan_calls, 1U);
}

TEST(CascadesTest, ApplyRulePromiseOrdersMatViewBeforeExpensiveRules) {
  Memo memo;
  (void)memo.Build({"a", "b"});
  const GroupId ga = memo.EnsureGroup({"a"});
  const GroupId gb = memo.EnsureGroup({"b"});
  const GroupId g_semi = memo.EnsureDerivedGroup({"a", "b"}, "promise_semi");
  ASSERT_TRUE(memo.AddExpression(
      g_semi, LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                .children = {ga, gb}}));

  std::vector<std::string> order;
  RuleSet rules;
  for (const char* name :
       {"join_enumeration", "or_to_union", "custom_first", "custom_second",
        "unique_semi_to_inner", "matview_match"}) {
    rules.Add(Rule(name, Pattern::Any(),
                   [&order, g_semi, name](const Bindings&, Memo&, GroupId g,
                                          const LogicalExpression& e) {
                     if (e.operation == LogicalOperator::kSemiJoin &&
                         g == g_semi) {
                       order.emplace_back(name);
                     }
                   },
                   {LogicalOperator::kSemiJoin}));
  }

  SearchEngine eng(std::move(memo), rules);
  eng.ExploreForTest(g_semi);

  EXPECT_EQ(order, (std::vector<std::string>{
                       "matview_match", "unique_semi_to_inner", "custom_first",
                       "custom_second", "or_to_union", "join_enumeration"}));
}

TEST(CascadesTest, SetOpCandidateChildPropsUsesOutRelIdentityNotTableMap) {
  auto db = Database::Create("setop_outrel_id_" + RandomString()).MoveValue();
  const Schema s1(
      "t1", {Column("s", ValueType::kVarChar), Column("k", ValueType::kInt64)});
  const Schema s2(
      "t2", {Column("s", ValueType::kVarChar), Column("k", ValueType::kInt64)});
  {
    TransactionContext tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t1, db->CreateTable(tx, s1));
    ASSIGN_OR_ASSERT_FAIL(Table, t2, db->CreateTable(tx, s2));
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "t1", IndexSchema("idx_t1_sk", {0, 1}, {})));
    ASSERT_SUCCESS(
        db->CreateIndex(tx, "t2", IndexSchema("idx_t2_sk", {0, 1}, {})));
    ASSERT_SUCCESS(tx.PreCommit());
  }

  TransactionContext tx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t1, tx.GetTable("t1"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t2, tx.GetTable("t2"));
  Memo memo;
  memo.SetTableSchemas({{"t1", s1}, {"t1_alias", s1}, {"t2", s2}});
  (void)memo.Build({"t1_alias", "t2"});
  const GroupId g1 = memo.EnsureDerivedGroup({"t1_alias"}, "ctx_shadow_alias");
  ASSERT_TRUE(memo.AddExpression(
      g1,
      LogicalExpression{.operation = LogicalOperator::kScan, .table = "t1"}));
  const GroupId g2 = memo.EnsureGroup({"t2"});
  const GroupId root = memo.EnsureDerivedGroup({"t1_alias", "t2"}, "setop_id");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kUnion,
                              .children = {g1, g2},
                              .output_schema = s1.WithName("t1_alias")}));

  std::vector<std::vector<ColumnName>> t1_seen_orders;
  ImplementationRuleSet impl;
  impl.Add(ImplementationRule(
      "rec_scan", Pattern::Op(LogicalOperator::kScan, {}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression& le,
          const std::vector<BestPlan>&, const PhysicalProperties& r,
          const RuleContext&) -> std::vector<PlanAlternative> {
        if (le.table == "t1" && !r.ordering.empty()) {
          t1_seen_orders.push_back(r.ordering);
        }
        const Schema& sc = le.table == "t1" ? s1 : s2;
        return {PlanAlternative{
            .plan = std::make_shared<ValuesPlan>(sc, std::vector<Row>{}),
            .local_cost = 1.0,
            .estimated_rows = 1.0,
            .cost_breakdown = {.cpu = 1.0}}};
      },
      LogicalOperator::kScan));
  impl.Add(ImplementationRule(
      "rec_union",
      Pattern::Op(LogicalOperator::kUnion, {Pattern::Any(), Pattern::Any()}),
      [&](GroupId, const Memo&, const Bindings&, const LogicalExpression&,
          const std::vector<BestPlan>& ch, const PhysicalProperties&,
          const RuleContext&) -> std::vector<PlanAlternative> {
        return {PlanAlternative{.plan = ch[0].plan,
                                .local_cost = 1.0,
                                .estimated_rows = 1.0,
                                .cost_breakdown = {.cpu = 1.0}}};
      },
      LogicalOperator::kUnion));

  PhysicalProperties req;
  req.ordering = {ColumnName("t1_alias", "s"), ColumnName("t1_alias", "k")};
  req.sort_ascending = {true, true};
  req.sort_nulls_first = {true, true};
  req.ordering_required = false;

  RuleContext ctx;
  ctx.tables = {{"t1", t1}, {"t1_alias", t1}, {"t2", t2}};
  ctx.scan_projections = {
      {"t1",
       {NamedExpression("k_only", ColumnValueExp(ColumnName("t1", "k")))}},
      {"t2",
       {NamedExpression("s", ColumnValueExp(ColumnName("t2", "s"))),
        NamedExpression("k", ColumnValueExp(ColumnName("t2", "k")))}}};
  ctx.implementation_rules = &impl;
  const RuleSet empty_rules;
  SearchEngine eng(std::move(memo), empty_rules);
  ASSERT_TRUE(eng.Optimize(root, req, impl, ctx).has_value());

  EXPECT_TRUE(std::ranges::any_of(t1_seen_orders, [](const auto& ord) {
    return ord.size() == 2U && ord[0] == ColumnName("t1_alias", "s") &&
           ord[1] == ColumnName("t1_alias", "k");
  }));
}

}  // namespace tinylamb::cascades
